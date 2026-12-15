package api

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"kast/internal/config"
	"kast/internal/core"
	"kast/internal/metrics"
)

const (
	// authTimestampWindow is the maximum accepted clock skew for REST API
	// requests, as specified by the Pusher HTTP API.
	authTimestampWindow = 600 * time.Second

	// maxBatchEvents is the official limit for a batch_events request.
	maxBatchEvents = 10
)

// socketIDPattern is the socket ID format used by the Pusher protocol and
// enforced by the official server SDKs.
var socketIDPattern = regexp.MustCompile(`^\d+\.\d+$`)

type API struct {
	globalHub     *core.GlobalHub
	configManager *config.Manager
}

func NewAPI(globalHub *core.GlobalHub, manager *config.Manager) *API {
	return &API{
		globalHub:     globalHub,
		configManager: manager,
	}
}

// TriggerPayload is the request payload from Laravel and other Pusher server
// libraries.
type TriggerPayload struct {
	Name     string   `json:"name"`
	Data     *string  `json:"data"`
	Channels []string `json:"channels,omitempty"`
	Channel  string   `json:"channel,omitempty"`
	SocketID string   `json:"socket_id,omitempty"`
	Info     string   `json:"info,omitempty"`
}

type BatchPayload struct {
	Batch []TriggerPayload `json:"batch"`
}

func (a *API) HandleEvents(w http.ResponseWriter, r *http.Request, appID string) {
	appCfg, body, release := a.prepareRequest(w, r, appID, http.MethodPost, true)
	if release == nil {
		return
	}
	defer release()

	var payload TriggerPayload
	if len(bytes.TrimSpace(body)) == 0 {
		// The HTTP API allows POST parameters in the query string. Support
		// that form in addition to the recommended JSON body.
		payload = payloadFromQuery(r)
	} else if err := json.Unmarshal(body, &payload); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		a.globalHub.Debugger.Notify(appID, "api_error", "", "", "REST API Invalid JSON", err.Error())
		return
	}

	if !core.IsValidPublishEventName(payload.Name) {
		http.Error(w, "Invalid event name", http.StatusBadRequest)
		return
	}

	channels, err := normalizeChannels(payload.Channels, payload.Channel)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if payload.SocketID != "" && !socketIDPattern.MatchString(payload.SocketID) {
		http.Error(w, "Invalid socket_id", http.StatusBadRequest)
		return
	}

	if payload.Data == nil {
		http.Error(w, "Event data is required", http.StatusBadRequest)
		return
	}
	if len(*payload.Data) > core.MaxEventDataBytes {
		http.Error(w, "Event message over 10k", http.StatusRequestEntityTooLarge)
		return
	}

	infoFields, err := parseEventInfo(payload.Info)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := requireSubscriptionCountEnabled(appCfg, infoFields); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	escapedData, err := json.Marshal(payload.Data)
	if err != nil {
		http.Error(w, "Invalid data", http.StatusBadRequest)
		return
	}

	appHub := a.globalHub.GetOrCreateAppHub(appID)
	for _, channel := range channels {
		appHub.PublishToChannel(channel, payload.Name, escapedData, *payload.Data, payload.SocketID)
	}

	metrics.RestAPIEventsTotal.WithLabelValues(appID).Inc()

	for _, channel := range channels {
		a.globalHub.Debugger.Notify(appID, "api_message", payload.SocketID, channel, payload.Name, *payload.Data)
	}

	slog.Debug("Broadcasted event via REST API",
		"app_id", appID,
		"event", payload.Name,
		"channels", channels,
	)

	if len(infoFields) > 0 {
		response := make(map[string]map[string]any, len(channels))
		for _, channel := range channels {
			response[channel] = channelAttributes(appHub.ChannelInfo(channel), channel, infoFields)
		}
		writeJSON(w, http.StatusOK, map[string]any{"channels": response})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{})
}

func (a *API) HandleBatchEvents(w http.ResponseWriter, r *http.Request, appID string) {
	appCfg, body, release := a.prepareRequest(w, r, appID, http.MethodPost, true)
	if release == nil {
		return
	}
	defer release()

	var payload BatchPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}
	if len(payload.Batch) == 0 || len(payload.Batch) > maxBatchEvents {
		http.Error(w, "Invalid batch", http.StatusBadRequest)
		return
	}

	type batchResult struct {
		fields   []string
		wireData json.RawMessage
	}
	results := make([]batchResult, len(payload.Batch))
	hasInfo := false

	for i := range payload.Batch {
		event := &payload.Batch[i]
		if !core.IsValidPublishEventName(event.Name) {
			http.Error(w, "Invalid event name", http.StatusBadRequest)
			return
		}
		if event.Channel == "" || len(event.Channels) > 0 {
			http.Error(w, "Invalid channels", http.StatusBadRequest)
			return
		}
		if !core.IsValidPublishChannelName(event.Channel) {
			http.Error(w, "Invalid channels", http.StatusBadRequest)
			return
		}
		if event.SocketID != "" && !socketIDPattern.MatchString(event.SocketID) {
			http.Error(w, "Invalid socket_id", http.StatusBadRequest)
			return
		}
		if event.Data == nil {
			http.Error(w, "Event data is required", http.StatusBadRequest)
			return
		}
		if len(*event.Data) > core.MaxEventDataBytes {
			http.Error(w, "Event message over 10k", http.StatusRequestEntityTooLarge)
			return
		}

		fields, err := parseEventInfo(event.Info)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := requireSubscriptionCountEnabled(appCfg, fields); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		results[i].fields = fields
		hasInfo = hasInfo || len(fields) > 0

		wireData, err := json.Marshal(event.Data)
		if err != nil {
			http.Error(w, "Invalid data", http.StatusBadRequest)
			return
		}
		results[i].wireData = wireData
	}

	appHub := a.globalHub.GetOrCreateAppHub(appID)
	for i := range payload.Batch {
		event := &payload.Batch[i]
		appHub.PublishToChannel(event.Channel, event.Name, results[i].wireData, *event.Data, event.SocketID)
		metrics.RestAPIEventsTotal.WithLabelValues(appID).Inc()
		a.globalHub.Debugger.Notify(appID, "api_message", event.SocketID, event.Channel, event.Name, *event.Data)
	}

	if !hasInfo {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}

	batch := make([]map[string]any, len(payload.Batch))
	for i, event := range payload.Batch {
		batch[i] = channelAttributes(appHub.ChannelInfo(event.Channel), event.Channel, results[i].fields)
	}
	writeJSON(w, http.StatusOK, map[string]any{"batch": batch})
}

func (a *API) HandleChannels(w http.ResponseWriter, r *http.Request, appID string) {
	_, _, release := a.prepareRequest(w, r, appID, http.MethodGet, false)
	if release == nil {
		return
	}
	defer release()

	query := r.URL.Query()
	prefix := query.Get("filter_by_prefix")
	fields, err := parseInfoParam(query.Get("info"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if len(fields) > 0 {
		if len(fields) != 1 || fields[0] != "user_count" {
			http.Error(w, "Invalid info attribute for this endpoint", http.StatusBadRequest)
			return
		}
		// user_count only applies to presence channels, so the request must
		// be restricted to a presence prefix.
		if !strings.HasPrefix(prefix, "presence-") {
			http.Error(w, "user_count requires a presence channel filter", http.StatusBadRequest)
			return
		}
	}

	channels := make(map[string]map[string]any)
	if hub := a.globalHub.GetAppHub(appID); hub != nil {
		for name, userCount := range hub.OccupiedChannels(prefix) {
			attrs := make(map[string]any)
			if len(fields) > 0 {
				attrs["user_count"] = userCount
			}
			channels[name] = attrs
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{"channels": channels})
}

func (a *API) HandleChannel(w http.ResponseWriter, r *http.Request, appID, channel string) {
	appCfg, _, release := a.prepareRequest(w, r, appID, http.MethodGet, false)
	if release == nil {
		return
	}
	defer release()
	if !core.IsValidPublishChannelName(channel) {
		http.Error(w, "Invalid channel name", http.StatusBadRequest)
		return
	}

	fields, err := parseInfoParam(r.URL.Query().Get("info"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := requireSubscriptionCountEnabled(appCfg, fields); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	isPresence := strings.HasPrefix(channel, "presence-")
	for _, field := range fields {
		switch field {
		case "user_count":
			if !isPresence {
				http.Error(w, "user_count is only available for presence channels", http.StatusBadRequest)
				return
			}
		case "subscription_count":
			if isPresence {
				http.Error(w, "subscription_count is not available for presence channels", http.StatusBadRequest)
				return
			}
		case "cache":
			if !core.IsCacheChannel(channel) {
				http.Error(w, "cache is only available for cache channels", http.StatusBadRequest)
				return
			}
		}
	}

	hub := a.globalHub.GetAppHub(appID)
	info := core.ChannelInfo{}
	if hub != nil {
		info = hub.ChannelInfo(channel)
	}

	response := channelAttributes(info, channel, fields)
	response["occupied"] = info.Occupied

	writeJSON(w, http.StatusOK, response)
}

func (a *API) HandleChannelUsers(w http.ResponseWriter, r *http.Request, appID, channel string) {
	_, _, release := a.prepareRequest(w, r, appID, http.MethodGet, false)
	if release == nil {
		return
	}
	defer release()
	if !core.IsValidChannelName(channel) || !strings.HasPrefix(channel, "presence-") {
		http.Error(w, "Users are only available for presence channels", http.StatusBadRequest)
		return
	}

	ids := []string{}
	if hub := a.globalHub.GetAppHub(appID); hub != nil {
		ids = hub.PresenceUserIDs(channel)
	}

	users := make([]map[string]string, 0, len(ids))
	for _, id := range ids {
		users = append(users, map[string]string{"id": id})
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": users})
}

func (a *API) HandleTerminateUserConnections(w http.ResponseWriter, r *http.Request, appID, userID string) {
	_, _, release := a.prepareRequest(w, r, appID, http.MethodPost, true)
	if release == nil {
		return
	}
	defer release()
	if !core.IsValidUserID(userID) {
		http.Error(w, "Invalid user id", http.StatusBadRequest)
		return
	}

	if hub := a.globalHub.GetAppHub(appID); hub != nil {
		hub.TerminateUserConnections(userID)
	}
	writeJSON(w, http.StatusOK, map[string]any{})
}

func (a *API) prepareRequest(w http.ResponseWriter, r *http.Request, appID, method string, withBody bool) (*config.AppConfig, []byte, func()) {
	if r.Method != method {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return nil, nil, nil
	}

	appCfg := a.configManager.GetAppByID(appID)
	if appCfg == nil {
		http.Error(w, "App not found", http.StatusNotFound)
		return nil, nil, nil
	}

	var body []byte
	if withBody {
		var ok bool
		body, ok = readRequestBody(w, r)
		if !ok {
			return nil, nil, nil
		}
	}

	release, ok := a.configManager.AcquireApp(appCfg)
	if !ok {
		http.Error(w, "App configuration changed", http.StatusUnauthorized)
		return nil, nil, nil
	}
	if err := authenticateRequest(r, body, appCfg); err != nil {
		a.globalHub.Debugger.Notify(appCfg.AppID, "auth_error", "", "", "REST API Auth Failed", err.Error())
		release()
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return nil, nil, nil
	}
	return appCfg, body, release
}

func readRequestBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	// Limit request body to 1MB to prevent memory exhaustion DoS.
	r.Body = http.MaxBytesReader(w, r.Body, 1048576)
	defer r.Body.Close()

	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			http.Error(w, "Payload too large", http.StatusRequestEntityTooLarge)
			return nil, false
		}
		http.Error(w, "Bad request", http.StatusBadRequest)
		return nil, false
	}
	return body, true
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

// payloadFromQuery builds an event payload for POST requests that supply
// parameters in the query string instead of the body.
func payloadFromQuery(r *http.Request) TriggerPayload {
	query := r.URL.Query()
	payload := TriggerPayload{
		Name:     query.Get("name"),
		Channel:  query.Get("channel"),
		SocketID: query.Get("socket_id"),
		Info:     query.Get("info"),
	}
	if query.Has("data") {
		data := query.Get("data")
		payload.Data = &data
	}
	payload.Channels = append(payload.Channels, query["channels[]"]...)
	payload.Channels = append(payload.Channels, query["channels"]...)
	return payload
}

func normalizeChannels(channels []string, channel string) ([]string, error) {
	if channel != "" && len(channels) > 0 {
		// The HTTP API documents channel and channels as alternatives.
		return nil, fmt.Errorf("Invalid channels")
	}

	seen := make(map[string]struct{}, len(channels)+1)
	result := make([]string, 0, len(channels)+1)
	add := func(name string) {
		if _, ok := seen[name]; !ok {
			seen[name] = struct{}{}
			result = append(result, name)
		}
	}
	for _, name := range channels {
		add(name)
	}
	if channel != "" {
		add(channel)
	}

	if len(result) == 0 || len(result) > 100 {
		return nil, fmt.Errorf("Invalid channels")
	}
	for _, name := range result {
		if !core.IsValidPublishChannelName(name) {
			return nil, fmt.Errorf("Invalid channels")
		}
	}
	return result, nil
}

// requireSubscriptionCountEnabled enforces the dashboard opt-in for the
// subscription_count info attribute, matching the HTTP API reference.
func requireSubscriptionCountEnabled(appCfg *config.AppConfig, fields []string) error {
	if appCfg.SubscriptionCount {
		return nil
	}
	for _, field := range fields {
		if field == "subscription_count" {
			return fmt.Errorf("subscription_count is not enabled for this app")
		}
	}
	return nil
}

func parseEventInfo(raw string) ([]string, error) {
	fields, err := parseInfoParam(raw)
	if err != nil {
		return nil, err
	}
	if slices.Contains(fields, "cache") {
		return nil, fmt.Errorf("Invalid info attribute")
	}
	return fields, nil
}

func parseInfoParam(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}

	seen := make(map[string]struct{})
	fields := make([]string, 0, 2)
	for _, part := range strings.Split(raw, ",") {
		field := strings.TrimSpace(part)
		if field == "" {
			continue
		}
		switch field {
		case "user_count", "subscription_count", "cache":
		default:
			return nil, fmt.Errorf("Invalid info attribute %q", field)
		}
		if _, duplicate := seen[field]; duplicate {
			continue
		}
		seen[field] = struct{}{}
		fields = append(fields, field)
	}
	return fields, nil
}

// channelAttributes returns the requested info attributes that apply to a
// channel. Attributes that do not apply are omitted, matching the HTTP API's
// per-channel-type rules.
func channelAttributes(info core.ChannelInfo, channel string, fields []string) map[string]any {
	attrs := make(map[string]any)
	if len(fields) == 0 {
		return attrs
	}

	isPresence := strings.HasPrefix(channel, "presence-")

	for _, field := range fields {
		switch field {
		case "user_count":
			if isPresence {
				attrs["user_count"] = info.UserCount
			}
		case "subscription_count":
			if !isPresence {
				attrs["subscription_count"] = info.SubscriptionCount
			}
		case "cache":
			if core.IsCacheChannel(channel) {
				attrs["cache"] = cacheResponse(info.Cache)
			}
		}
	}
	return attrs
}

func cacheResponse(cached *core.CachedEvent) any {
	if cached == nil {
		return nil
	}

	ttl := int(time.Until(cached.ExpiresAt) / time.Second)
	if ttl < 1 {
		ttl = 1
	}
	return map[string]any{
		"data": cached.DataString,
		"ttl":  ttl,
	}
}

// authenticateRequest verifies the Pusher REST API request signature using the
// current time for the timestamp window.
func authenticateRequest(r *http.Request, body []byte, appCfg *config.AppConfig) error {
	return authenticateRequestAt(r, body, appCfg, time.Now())
}

// authenticateRequestAt verifies the Pusher REST API request signature. It is
// parameterized by time so tests can verify fixed official vectors.
func authenticateRequestAt(r *http.Request, body []byte, appCfg *config.AppConfig, now time.Time) error {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return errors.New("Invalid query string")
	}

	authKey := query.Get("auth_key")
	authTimestamp := query.Get("auth_timestamp")
	authVersion := query.Get("auth_version")
	bodyMD5 := query.Get("body_md5")
	authSignature := query.Get("auth_signature")

	if subtle.ConstantTimeCompare([]byte(authKey), []byte(appCfg.AppKey)) != 1 {
		return errors.New("Unauthorized")
	}

	if authVersion != "1.0" {
		return errors.New("Invalid auth_version")
	}

	timestamp, err := strconv.ParseInt(authTimestamp, 10, 64)
	if err != nil {
		return errors.New("Invalid auth_timestamp")
	}

	nowUnix := now.Unix()
	windowSeconds := int64(authTimestampWindow / time.Second)
	if timestamp < nowUnix-windowSeconds || timestamp > nowUnix+windowSeconds {
		return errors.New("Timestamp expired")
	}

	if len(body) > 0 && bodyMD5 == "" {
		return errors.New("Missing body MD5")
	}

	if bodyMD5 != "" {
		hasher := md5.New()
		hasher.Write(body)
		expectedMD5 := hex.EncodeToString(hasher.Sum(nil))

		if subtle.ConstantTimeCompare([]byte(bodyMD5), []byte(expectedMD5)) != 1 {
			return errors.New("Invalid body MD5")
		}
	}

	queryParams, err := canonicalQueryString(query)
	if err != nil {
		return err
	}

	stringToSign := fmt.Sprintf("%s\n%s\n%s", r.Method, r.URL.Path, queryParams)

	expectedSignature := core.SignHMACSHA256(appCfg.AppSecret, []byte(stringToSign))

	providedSignature, err := hex.DecodeString(authSignature)
	if err != nil {
		return errors.New("Invalid signature")
	}

	if !hmac.Equal(providedSignature, expectedSignature) {
		return errors.New("Invalid signature")
	}

	return nil
}

// canonicalQueryString reconstructs the string used for Pusher request
// signatures: every query parameter except auth_signature, sorted by key, with
// keys in lowercase and values left in their decoded form.
func canonicalQueryString(query url.Values) (string, error) {
	keys := make([]string, 0, len(query))

	for key, values := range query {
		if key == "" || key != strings.ToLower(key) || strings.ContainsAny(key, "&=\r\n") {
			return "", errors.New("Invalid query parameter name")
		}
		if len(values) != 1 && key != "channels[]" && key != "channels" {
			return "", fmt.Errorf("Duplicate query parameter %q", key)
		}
		for _, value := range values {
			if strings.ContainsAny(value, "&\r\n") {
				return "", fmt.Errorf("Invalid query parameter value for %q", key)
			}
		}
		if key != "auth_signature" {
			keys = append(keys, key)
		}
	}

	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		for _, value := range query[key] {
			parts = append(parts, key+"="+value)
		}
	}

	return strings.Join(parts, "&"), nil
}
