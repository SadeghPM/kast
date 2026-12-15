package ws

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"kast/internal/config"
	"kast/internal/core"
	"kast/internal/metrics"
)

const (
	writeWait  = 10 * time.Second
	pongWait   = 120 * time.Second
	pingPeriod = 60 * time.Second
	// readGrace gives clients that use activity_timeout instead of control
	// pongs a margin before the read deadline expires. Without it, a client
	// pinging exactly at 120s races the server's own deadline.
	readGrace      = 30 * time.Second
	maxMessageSize = 32 * 1024

	// errorCodeApplicationNotFound is the Pusher protocol code for an app
	// that no longer exists (for example, after it was removed from config).
	errorCodeApplicationNotFound = 4001
	// errorCodeConnectionQuotaExceeded is the Pusher protocol code for an app
	// that has reached its configured concurrent-connection limit.
	errorCodeConnectionQuotaExceeded = 4004
	// errorCodeInvalidVersionFormat and errorCodeUnsupportedProtocol describe
	// invalid protocol query parameters.
	errorCodeInvalidVersionFormat = 4006
	errorCodeUnsupportedProtocol  = 4007
	errorCodeNoProtocolVersion    = 4008
	// errorCodeUnauthorized is the Pusher protocol code for authentication
	// failures. See the Pusher Channels Protocol documentation.
	errorCodeUnauthorized = 4009
	// errorCodeOverCapacity reports that a channel cannot accept more members.
	errorCodeOverCapacity = 4100
	// errorCodePongNotReceived is sent when the client stops responding to
	// connection pings.
	errorCodePongNotReceived = 4201
	// errorCodeClientEventRateLimit reports that client events are arriving
	// faster than the per-connection limit allows.
	errorCodeClientEventRateLimit = 4301
	// errorCodeWatchlistLimit reports that a watchlist was truncated to the
	// official 100-user limit.
	errorCodeWatchlistLimit = 4302

	// earliestSupportedProtocol and latestSupportedProtocol bound the protocol
	// versions this server implements. Protocols 1-3 are retired by Pusher.
	earliestSupportedProtocol = 4
	latestSupportedProtocol   = 7
)

type PusherEvent struct {
	Event   string          `json:"event"`
	Channel string          `json:"channel,omitempty"`
	Data    json.RawMessage `json:"data"`
}

type PusherSubscribeData struct {
	Channel     string `json:"channel"`
	Auth        string `json:"auth,omitempty"`
	ChannelData string `json:"channel_data,omitempty"`
}

type PusherUnsubscribeData struct {
	Channel string `json:"channel"`
}

type PusherSigninData struct {
	Auth     string `json:"auth"`
	UserData string `json:"user_data"`
}

type SigninUserData struct {
	ID        json.RawMessage   `json:"id"`
	UserInfo  json.RawMessage   `json:"user_info,omitempty"`
	Watchlist []json.RawMessage `json:"watchlist,omitempty"`
}

type ChannelData struct {
	UserID   string          `json:"user_id"`
	UserInfo json.RawMessage `json:"user_info,omitempty"`
}

// UnmarshalJSON accepts both string and integer user_id values. Laravel's
// Pusher broadcaster sends the authenticated model's primary key directly, so
// integer IDs are common even though the Pusher protocol documents user_id as
// a string. Numeric IDs are normalized to their decimal string form.
func (c *ChannelData) UnmarshalJSON(data []byte) error {
	var raw struct {
		UserID   json.RawMessage `json:"user_id"`
		UserInfo json.RawMessage `json:"user_info"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	userID, err := parseUserID(raw.UserID)
	if err != nil {
		return err
	}

	c.UserID = userID
	c.UserInfo = raw.UserInfo
	return nil
}

func parseUserID(raw json.RawMessage) (string, error) {
	if len(raw) == 0 {
		return "", fmt.Errorf("user_id is required")
	}

	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return "", err
	}

	switch v := value.(type) {
	case string:
		return v, nil
	case json.Number:
		literal := v.String()
		// Accept integer identifiers only; a float or exponent is not a
		// meaningful user ID and would not match Pusher's string convention.
		if _, err := strconv.ParseInt(literal, 10, 64); err != nil {
			if _, err := strconv.ParseUint(literal, 10, 64); err != nil {
				return "", fmt.Errorf("user_id must be a string or integer")
			}
		}
		return literal, nil
	default:
		return "", fmt.Errorf("user_id must be a string or integer")
	}
}

type Server struct {
	globalHub     *core.GlobalHub
	configManager *config.Manager
}

// allowedOriginsKey is a request-context key for the per-connection list of
// allowed Origins. It is set once in HandleWebSocket so the single shared
// upgrader can enforce origin checks without being reallocated per
// connection.
type allowedOriginsKey struct{}

// wsUpgrader is shared by every WebSocket connection. The origin check reads
// per-app allowed origins from the request context, so the value can be
// updated per connection without allocating a new Upgrader each time.
var wsUpgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		origins, ok := r.Context().Value(allowedOriginsKey{}).([]string)
		if !ok || len(origins) == 0 {
			return true
		}
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		if origin == "" {
			return true
		}
		origin = strings.TrimSuffix(origin, "/")
		for _, allowed := range origins {
			if allowed == "*" || strings.EqualFold(strings.TrimSuffix(allowed, "/"), origin) {
				return true
			}
		}
		return false
	},
}

func NewServer(globalHub *core.GlobalHub, manager *config.Manager) *Server {
	return &Server{
		globalHub:     globalHub,
		configManager: manager,
	}
}

func (s *Server) HandleWebSocket(w http.ResponseWriter, r *http.Request, appKey string) {
	protocol, protocolErr := negotiateProtocol(r)
	appCfg := s.configManager.GetAppByKey(appKey)
	if appCfg != nil {
		// The shared upgrader reads allowed origins from the request context,
		// set once here so a single Upgrader serves every connection without
		// being reallocated per connection. Set it before the error path too,
		// so a rejected connection still enforces the app's origin policy.
		r = r.WithContext(context.WithValue(r.Context(), allowedOriginsKey{}, appCfg.AllowedOrigins))
	}

	conn, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		slog.Error("WebSocket upgrade failed", "error", err)
		if appCfg != nil {
			s.globalHub.Debugger.Notify(appCfg.AppID, "connection_error", "", "", "WebSocket upgrade failed", err.Error())
		}
		return
	}

	if protocolErr != nil {
		s.closeWithError(conn, protocolErr.code, protocolErr.message, protocol)
		return
	}
	if appCfg == nil {
		s.closeWithError(conn, errorCodeApplicationNotFound, "Application does not exist.", protocol)
		return
	}

	release, ok := s.configManager.AcquireApp(appCfg)
	if !ok {
		s.closeWithError(conn, errorCodeApplicationNotFound, "Application does not exist.", protocol)
		return
	}
	defer release()

	appHub := s.globalHub.GetOrCreateAppHub(appCfg.AppID)
	socketID := generateSocketID()

	client := core.NewClient(appHub, conn, socketID)
	if err := appHub.RegisterClient(client); err != nil {
		if errors.Is(err, core.ErrConnectionQuotaExceeded) {
			s.closeWithError(conn, errorCodeConnectionQuotaExceeded, "Application is over connection quota.", protocol)
		}
		return
	}

	establishedData := map[string]any{"socket_id": socketID}
	if protocol >= 7 {
		establishedData["activity_timeout"] = int(pongWait.Seconds())
	}

	establishedPayload := core.MarshalEvent(
		"pusher:connection_established",
		"",
		core.EncodeDataString(establishedData),
		"",
	)
	// TrySend: if the send buffer is full the connection is unusable anyway,
	// and a client that is being torn down concurrently must not panic.
	client.TrySend(establishedPayload)

	s.globalHub.Debugger.Notify(appCfg.AppID, "connection", socketID, "", "", "")

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		s.writePump(client)
	}()
	go s.readPump(client, appKey, writerDone)
}

// negotiateProtocol validates the protocol query parameter. A missing
// protocol is rejected with 4008, a non-numeric one with 4006, and versions
// this server does not implement with 4007.
func negotiateProtocol(r *http.Request) (int, *protocolError) {
	raw := r.URL.Query().Get("protocol")
	if raw == "" {
		return 0, &protocolError{
			code:    errorCodeNoProtocolVersion,
			message: "No protocol version supplied.",
		}
	}

	version, err := strconv.Atoi(raw)
	if err != nil {
		return 0, &protocolError{
			code:    errorCodeInvalidVersionFormat,
			message: "Invalid protocol version format.",
		}
	}
	if version < earliestSupportedProtocol || version > latestSupportedProtocol {
		return version, &protocolError{
			code:    errorCodeUnsupportedProtocol,
			message: "Unsupported protocol version.",
		}
	}
	return version, nil
}

type protocolError struct {
	code    int
	message string
}

// closeWithError sends a pusher:error event for legacy clients that cannot
// consume close codes, then closes the connection with the given protocol
// close code.
func (s *Server) closeWithError(conn *websocket.Conn, code int, message string, protocol int) {
	defer conn.Close()

	if protocol > 0 && protocol < 6 {
		conn.SetWriteDeadline(time.Now().Add(writeWait))
		_ = conn.WriteMessage(websocket.TextMessage, core.MarshalEvent(
			"pusher:error",
			"",
			core.EncodeDataString(map[string]any{
				"message": message,
				"code":    code,
			}),
			"",
		))
	}

	closeWithCode(conn, code, message)
}

// closeWithCode closes a connection with a protocol close code without
// emitting an error event. It is used for runtime failures such as a missing
// pong, where the code carries the failure reason.
func closeWithCode(conn *websocket.Conn, code int, message string) {
	if len(message) > 120 {
		message = message[:120]
	}
	_ = conn.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(code, message),
		time.Now().Add(writeWait),
	)
}

var socketIDCounter uint64

func generateSocketID() string {
	counter := atomic.AddUint64(&socketIDCounter, 1)
	return fmt.Sprintf("%d.%d", time.Now().Unix(), counter)
}

func (s *Server) readPump(client *core.Client, appKey string, writerDone <-chan struct{}) {
	defer func() {
		client.Conn.Close()
		client.CloseSend()
		<-writerDone
		s.globalHub.Debugger.Notify(client.AppHub.AppID(), "disconnection", client.SocketID, "", "", "")
		client.AppHub.UnregisterClient(client)
	}()

	client.Conn.SetReadLimit(maxMessageSize)
	client.Conn.SetReadDeadline(time.Now().Add(pongWait + readGrace))
	client.Conn.SetPongHandler(func(string) error {
		client.Conn.SetReadDeadline(time.Now().Add(pongWait + readGrace))
		return nil
	})

	for {
		messageType, message, err := client.Conn.ReadMessage()
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				closeWithCode(client.Conn, errorCodePongNotReceived, "Pong reply not received.")
			}
			if websocket.IsUnexpectedCloseError(err,
				websocket.CloseNormalClosure,
				websocket.CloseGoingAway,
				websocket.CloseNoStatusReceived,
				websocket.CloseAbnormalClosure,
			) {
				slog.Error("WebSocket read error",
					"error", err,
					"app_id", client.AppHub.AppID(),
					"socket_id", client.SocketID,
				)
				metrics.WebsocketErrorsTotal.WithLabelValues(client.AppHub.AppID(), "read").Inc()
				s.globalHub.Debugger.Notify(client.AppHub.AppID(), "connection_error", client.SocketID, "", "WebSocket read error", err.Error())
			}
			break
		}
		if messageType != websocket.TextMessage {
			closeWithCode(client.Conn, websocket.CloseUnsupportedData, "WebSocket events must be text frames.")
			return
		}

		// Any frame from the client proves the connection is alive. Pusher
		// clients commonly send pusher:ping instead of relying on control
		// pongs, so only extending the deadline on pong would disconnect them.
		client.Conn.SetReadDeadline(time.Now().Add(pongWait + readGrace))
		s.handleMessage(client, message, appKey)
	}
}

func (s *Server) writePump(client *core.Client) {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		client.Conn.Close()
	}()

	for {
		select {
		case message, ok := <-client.Send:
			client.Conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				client.Conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			if err := client.Conn.WriteMessage(websocket.TextMessage, message); err != nil {
				metrics.WebsocketErrorsTotal.WithLabelValues(client.AppHub.AppID(), "write").Inc()
				return
			}

		case <-ticker.C:
			client.Conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := client.Conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				metrics.WebsocketErrorsTotal.WithLabelValues(client.AppHub.AppID(), "ping").Inc()
				return
			}
		}
	}
}

func (s *Server) handlePing(client *core.Client) {
	// TrySend disconnects a stalled client instead of blocking the read pump
	// behind a full send buffer.
	client.TrySend(core.MarshalEvent("pusher:pong", "", json.RawMessage(`"{}"`), ""))
}

func decodeEventData(raw json.RawMessage, dst any) error {
	var dataStr string
	if err := json.Unmarshal(raw, &dataStr); err == nil {
		return json.Unmarshal([]byte(dataStr), dst)
	}
	return json.Unmarshal(raw, dst)
}

func (s *Server) handleSubscribe(client *core.Client, event PusherEvent, appKey string) {
	appCfg := s.configManager.GetAppByKey(appKey)
	if appCfg == nil {
		// The app was removed or its key was rotated while this connection was
		// alive. Tell the client so it reconnects instead of waiting forever.
		s.sendError(client, errorCodeApplicationNotFound, "Application does not exist.")
		return
	}
	appSecret := appCfg.AppSecret

	var subData PusherSubscribeData
	if err := decodeEventData(event.Data, &subData); err != nil {
		s.sendError(client, 0, "Invalid subscribe data: could not parse data.")
		return
	}

	if subData.Channel == "" {
		s.sendError(client, 0, "Invalid subscribe data: missing channel.")
		return
	}
	isServerToUser := strings.HasPrefix(subData.Channel, core.ServerToUserChannelPrefix)
	if isServerToUser {
		// The reserved user channel may only be joined by the signed-in user
		// it belongs to. It does not use a channel authorization signature.
		signedInID, _ := client.AppHub.SignedInUser(client)
		if signedInID == "" || subData.Channel != core.ServerToUserChannelPrefix+signedInID {
			s.sendError(client, errorCodeUnauthorized, "Not authorized to subscribe to this user channel.")
			return
		}
	} else if !core.IsValidChannelName(subData.Channel) {
		s.sendError(client, 0, "Invalid channel name.")
		return
	}

	// A single connection must not be able to create unbounded channels.
	channelCount, alreadySubscribed := client.AppHub.SubscriptionInfo(client, subData.Channel)
	if !alreadySubscribed && channelCount >= core.MaxChannelsPerConnection {
		s.sendError(client, 0, "Too many channels for this connection.")
		return
	}

	isPrivate := strings.HasPrefix(subData.Channel, "private-")
	isPresence := strings.HasPrefix(subData.Channel, "presence-")

	var member *core.ChannelMember

	if isPrivate || isPresence {
		if !s.verifySubscriptionSignature(client, subData, appSecret, appKey, isPresence) {
			return
		}
		if isPresence {
			var ok bool
			member, ok = s.resolvePresenceMember(client, subData.ChannelData)
			if !ok {
				return
			}
		}
	}

	ack := s.buildSubscriptionAck(client, subData.Channel, isPresence)
	if _, accepted := client.AppHub.TrySubscribeWithAck(client, subData.Channel, member, ack); !accepted {
		s.sendError(client, errorCodeOverCapacity, "Presence channel is full.")
		return
	}

	s.globalHub.Debugger.Notify(client.AppHub.AppID(), "subscription", client.SocketID, subData.Channel, "", "")
}

// resolvePresenceMember builds the presence member from channel_data and the
// signed-in user. It sends a protocol error and returns false when the data is
// invalid. Presence size is enforced atomically in TrySubscribeWithAck, which
// counts distinct user IDs rather than connections.
func (s *Server) resolvePresenceMember(client *core.Client, channelData string) (*core.ChannelMember, bool) {
	signedInID, rawUserData := client.AppHub.SignedInUser(client)

	var userID string
	var userInfo json.RawMessage

	if channelData == "" {
		// Official clients allow a signed-in user to join a presence channel
		// with an authorization response that omits channel_data. The user
		// authentication object then supplies both the member id and user_info.
		if signedInID == "" {
			s.sendError(client, errorCodeUnauthorized, "Presence channels require channel_data or a signed-in user.")
			return nil, false
		}
		userID = signedInID
	} else {
		if len(channelData) > core.MaxPresenceChannelDataBytes {
			s.sendError(client, errorCodeUnauthorized, "channel_data is too large.")
			return nil, false
		}

		var presenceData ChannelData
		if err := json.Unmarshal([]byte(channelData), &presenceData); err != nil || presenceData.UserID == "" {
			s.sendError(client, errorCodeUnauthorized, "Invalid channel_data for presence channel.")
			return nil, false
		}
		if len(presenceData.UserID) > core.MaxPresenceUserIDLength {
			s.sendError(client, errorCodeUnauthorized, "Presence user_id is too long.")
			return nil, false
		}
		if len(presenceData.UserInfo) > core.MaxPresenceUserInfoBytes {
			s.sendError(client, errorCodeUnauthorized, "Presence user_info is too large.")
			return nil, false
		}
		userID = presenceData.UserID
		userInfo = presenceData.UserInfo
	}

	if len(userInfo) == 0 && signedInID != "" && signedInID == userID {
		// A signed-in user's user_data.user_info is shared with the presence
		// channels they join when channel_data omits it. Supplying user_info in
		// channel_data overrides it.
		var signinUser SigninUserData
		if err := json.Unmarshal(rawUserData, &signinUser); err == nil {
			userInfo = signinUser.UserInfo
		}
	}
	if len(userInfo) > core.MaxPresenceUserInfoBytes {
		s.sendError(client, errorCodeUnauthorized, "Presence user_info is too large.")
		return nil, false
	}

	return &core.ChannelMember{UserID: userID, UserInfo: userInfo}, true
}

// buildSubscriptionAck returns the callback that queues the subscription ack.
// Cache channels deliver their last event, or a cache miss, directly to the
// newly subscribed connection after the subscription ack.
func (s *Server) buildSubscriptionAck(client *core.Client, channel string, isPresence bool) func(core.SubscribeResult) {
	return func(result core.SubscribeResult) {
		if isPresence {
			s.sendPresenceSubscriptionSuccess(client, channel, result.Members)
		} else {
			client.TrySend(core.MarshalEvent(
				"pusher_internal:subscription_succeeded",
				channel,
				json.RawMessage(`"{}"`),
				"",
			))
		}

		if !core.IsCacheChannel(channel) {
			return
		}
		if result.Cache != nil {
			client.TrySend(core.MarshalEvent(
				result.Cache.EventName,
				channel,
				result.Cache.WireData,
				"",
			))
			return
		}
		client.TrySend(core.MarshalEvent(
			"pusher:cache_miss",
			channel,
			json.RawMessage(`"{}"`),
			"",
		))
	}
}

func (s *Server) verifySubscriptionSignature(client *core.Client, subData PusherSubscribeData, appSecret, appKey string, isPresence bool) bool {
	toSign := fmt.Sprintf("%s:%s", client.SocketID, subData.Channel)
	if isPresence && subData.ChannelData != "" {
		toSign = fmt.Sprintf("%s:%s:%s", client.SocketID, subData.Channel, subData.ChannelData)
	}
	expectedSig := core.SignHMACSHA256Hex(appSecret, []byte(toSign))

	authParts := strings.Split(subData.Auth, ":")
	if len(authParts) != 2 || authParts[0] != appKey || !hmac.Equal([]byte(authParts[1]), []byte(expectedSig)) {
		slog.Error("Invalid signature",
			"app_id", client.AppHub.AppID(),
			"channel", subData.Channel,
			"socket_id", client.SocketID,
		)
		s.globalHub.Debugger.Notify(client.AppHub.AppID(), "auth_error", client.SocketID, subData.Channel, "Invalid signature", "The provided auth signature is invalid.")

		// Never echo the expected signature back to the client or into logs:
		// it is a secret-derived value and would make signature forgery easier.
		s.sendError(client, errorCodeUnauthorized, "Invalid signature.")
		return false
	}
	return true
}

// sendError sends a Pusher error event with a serialized error object as data.
// Per the protocol, the code field is optional: a code of 0 sends no code,
// which is right for generic client errors that have no documented code and
// must not close the connection.
func (s *Server) sendError(client *core.Client, code int, message string) {
	data := map[string]any{"message": message}
	if code != 0 {
		data["code"] = code
	}
	payload := core.MarshalEvent(
		"pusher:error",
		"",
		core.EncodeDataString(data),
		"",
	)
	// TrySend disconnects a stalled client rather than blocking the read pump.
	client.TrySend(payload)
}

// sendPresenceSubscriptionSuccess builds and queues the presence member
// snapshot. It is called from TrySubscribeWithAck while the hub lock is held,
// so the snapshot and the frame are consistent with the new subscription.
func (s *Server) sendPresenceSubscriptionSuccess(client *core.Client, channel string, membersMap map[string]json.RawMessage) {
	ids := make([]string, 0, len(membersMap))
	hash := make(map[string]json.RawMessage, len(membersMap))
	for id, info := range membersMap {
		ids = append(ids, id)
		// Normalize a missing user_info to an empty object so the hash never
		// mixes null values with objects (matches member_added handling).
		if len(info) == 0 {
			info = json.RawMessage(`{}`)
		}
		hash[id] = info
	}

	presenceHash := map[string]any{
		"presence": map[string]any{
			"ids":   ids,
			"hash":  hash,
			"count": len(ids),
		},
	}

	successPayload := core.MarshalEvent(
		"pusher_internal:subscription_succeeded",
		channel,
		core.EncodeDataString(presenceHash),
		"",
	)
	client.TrySend(successPayload)
}

func (s *Server) handleUnsubscribe(client *core.Client, event PusherEvent) {
	var unsubData PusherUnsubscribeData
	if err := decodeEventData(event.Data, &unsubData); err != nil {
		s.sendError(client, 0, "Invalid unsubscribe data: could not parse data.")
		return
	}

	if unsubData.Channel != "" {
		if !core.IsValidChannelName(unsubData.Channel) && !core.IsValidServerToUserChannel(unsubData.Channel) {
			s.sendError(client, 0, "Invalid channel name.")
			return
		}
		if client.AppHub.Unsubscribe(client, unsubData.Channel) {
			s.globalHub.Debugger.Notify(client.AppHub.AppID(), "unsubscription", client.SocketID, unsubData.Channel, "", "")
		}
	}
}

// handleSignin authenticates a connection as a user. The signature covers the
// exact user_data string supplied by the application server, so it is verified
// before the JSON is parsed.
func (s *Server) handleSignin(client *core.Client, event PusherEvent, appKey string) {
	appCfg := s.configManager.GetAppByKey(appKey)
	if appCfg == nil {
		s.sendError(client, errorCodeApplicationNotFound, "Application does not exist.")
		return
	}

	var signin PusherSigninData
	if err := decodeEventData(event.Data, &signin); err != nil {
		s.sendError(client, errorCodeUnauthorized, "Invalid signin data.")
		return
	}
	if signin.Auth == "" || signin.UserData == "" {
		s.sendError(client, errorCodeUnauthorized, "Missing authentication data.")
		return
	}

	toSign := fmt.Sprintf("%s::user::%s", client.SocketID, signin.UserData)
	expectedSig := core.SignHMACSHA256Hex(appCfg.AppSecret, []byte(toSign))
	authParts := strings.SplitN(signin.Auth, ":", 2)
	if len(authParts) != 2 || authParts[0] != appCfg.AppKey || !hmac.Equal([]byte(authParts[1]), []byte(expectedSig)) {
		s.sendError(client, errorCodeUnauthorized, "Invalid signature.")
		return
	}

	var data SigninUserData
	if err := json.Unmarshal([]byte(signin.UserData), &data); err != nil {
		s.sendError(client, errorCodeUnauthorized, "Invalid user_data.")
		return
	}
	userID, err := parseUserID(data.ID)
	if err != nil || !core.IsValidUserID(userID) {
		s.sendError(client, errorCodeUnauthorized, "Invalid user id.")
		return
	}

	watchlist, truncated := normalizeWatchlist(data.Watchlist)
	success := core.MarshalEvent(
		"pusher:signin_success",
		"",
		core.EncodeDataString(map[string]string{"user_data": signin.UserData}),
		"",
	)
	_, ok := client.AppHub.SignIn(client, userID, json.RawMessage(signin.UserData), watchlist, func(status core.WatchlistStatus) {
		client.TrySend(success)
		s.sendWatchlistStatus(client, status)
		if truncated {
			client.TrySend(core.MarshalEvent("pusher:error", "", core.EncodeDataString(map[string]any{
				"code":     errorCodeWatchlistLimit,
				"message":  "Watchlist limit exceeded. Only the first 100 user IDs are accepted.",
				"user_ids": watchlist,
			}), ""))
		}
	})
	if !ok {
		s.sendError(client, errorCodeUnauthorized, "Connection is already associated with a different user.")
	}
}

// normalizeWatchlist parses and validates watchlist entries, dropping
// duplicates and invalid IDs. It reports whether the supplied list exceeded
// the official 100-entry limit.
func normalizeWatchlist(raw []json.RawMessage) ([]string, bool) {
	truncated := len(raw) > core.MaxWatchlistSize
	if truncated {
		raw = raw[:core.MaxWatchlistSize]
	}
	watchlist := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))

	for _, entry := range raw {
		id, err := parseUserID(entry)
		if err != nil || !core.IsValidUserID(id) {
			continue
		}
		if _, duplicate := seen[id]; duplicate {
			continue
		}
		seen[id] = struct{}{}
		watchlist = append(watchlist, id)
	}

	return watchlist, truncated
}

// sendWatchlistStatus sends the initial online/offline snapshot for a newly
// signed-in user's watchlist.
func (s *Server) sendWatchlistStatus(client *core.Client, status core.WatchlistStatus) {
	events := make([]map[string]any, 0, 2)
	if len(status.Online) > 0 {
		events = append(events, map[string]any{
			"name":     "online",
			"user_ids": status.Online,
		})
	}
	if len(status.Offline) > 0 {
		events = append(events, map[string]any{
			"name":     "offline",
			"user_ids": status.Offline,
		})
	}
	if len(events) == 0 {
		return
	}

	client.TrySend(core.MarshalEvent(
		"pusher_internal:watchlist_events",
		"",
		core.EncodeDataString(map[string]any{"events": events}),
		"",
	))
}

func webhookDataString(raw json.RawMessage) string {
	var value string
	if err := json.Unmarshal(raw, &value); err == nil {
		return value
	}
	return string(raw)
}

func (s *Server) handleClientEvent(client *core.Client, event PusherEvent) {
	if !strings.HasPrefix(event.Event, "client-") {
		// Unknown connection-level events are ignored, but a channel event
		// with the wrong namespace is an invalid client event.
		if event.Channel != "" {
			s.sendError(client, 0, "Client events must be prefixed with client-.")
		}
		return
	}

	// Fixed-window rate limit, applied before any channel work so abusive
	// frames cannot consume broadcast resources.
	now := time.Now()
	if client.ClientEventWindowStart.IsZero() || now.Sub(client.ClientEventWindowStart) >= core.ClientEventWindow {
		client.ClientEventWindowStart = now
		client.ClientEventCount = 0
	}
	client.ClientEventCount++
	if client.ClientEventCount > core.ClientEventLimit {
		// Notify once per window instead of amplifying every dropped frame.
		if client.ClientEventCount == core.ClientEventLimit+1 {
			s.sendError(client, errorCodeClientEventRateLimit, "Client event rate limit exceeded.")
		}
		return
	}

	if !core.IsValidClientEventName(event.Event) {
		s.sendError(client, 0, "Event name is too long.")
		return
	}
	channelName := event.Channel
	if !core.IsValidChannelName(channelName) {
		s.sendError(client, 0, "Invalid channel name.")
		return
	}
	if strings.HasPrefix(channelName, "private-encrypted-") {
		s.sendError(client, errorCodeUnauthorized, "Client events are not supported on encrypted channels.")
		return
	}

	isPrivate := strings.HasPrefix(channelName, "private-")
	isPresence := strings.HasPrefix(channelName, "presence-")
	if !isPrivate && !isPresence {
		s.sendError(client, 0, "Client events can only be triggered on private or presence channels.")
		return
	}

	member, isSubscribed := client.AppHub.IsSubscribed(client, channelName)
	if !isSubscribed {
		s.sendError(client, 0, "Client events require a subscription to the channel.")
		return
	}

	userID := ""
	if isPresence && member != nil {
		userID = member.UserID
	}
	dataStr := webhookDataString(event.Data)
	if len(dataStr) > core.MaxEventDataBytes {
		s.sendError(client, 0, "Event message over 10k.")
		return
	}
	s.globalHub.Debugger.Notify(client.AppHub.AppID(), "client_event", client.SocketID, channelName, event.Event, string(event.Data))
	wireData := event.Data
	if len(event.Data) > 0 {
		if encoded, err := json.Marshal(dataStr); err == nil {
			wireData = encoded
		}
	}
	payload := core.MarshalEvent(event.Event, channelName, wireData, userID)
	metrics.MessagesPublishedTotal.WithLabelValues(client.AppHub.AppID()).Inc()
	client.AppHub.BroadcastToChannel(channelName, payload, client.SocketID)
	client.AppHub.DispatchWebhook([]core.WebhookEvent{
		{
			Name:     "client_event",
			Channel:  channelName,
			Event:    event.Event,
			Data:     dataStr,
			SocketID: client.SocketID,
			UserID:   userID,
		},
	})
}

func (s *Server) handleMessage(client *core.Client, message []byte, appKey string) {
	var event PusherEvent
	if err := json.Unmarshal(message, &event); err != nil {
		slog.Error("Invalid JSON received",
			"error", err,
			"app_id", client.AppHub.AppID(),
			"socket_id", client.SocketID,
		)
		s.globalHub.Debugger.Notify(client.AppHub.AppID(), "connection_error", client.SocketID, "", "Invalid JSON received", err.Error())
		return
	}

	switch event.Event {
	case "pusher:ping":
		s.handlePing(client)
	case "pusher:pong":
		// Clients may answer an emulated server ping with a pong event. The
		// server uses WebSocket control frames, but accepting the event keeps
		// older clients from receiving an unnecessary error.
	case "pusher:subscribe":
		s.handleSubscribe(client, event, appKey)
	case "pusher:unsubscribe":
		s.handleUnsubscribe(client, event)
	case "pusher:signin":
		s.handleSignin(client, event, appKey)
	default:
		s.handleClientEvent(client, event)
	}
}
