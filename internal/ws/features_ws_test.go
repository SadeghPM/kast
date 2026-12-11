package ws

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"kast/internal/config"
	"kast/internal/core"
)

type wsRecorder struct {
	mu     sync.Mutex
	events []core.WebhookEvent
}

func (r *wsRecorder) Dispatch(_ string, events []core.WebhookEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, events...)
}

func (r *wsRecorder) find(name, channel string) (core.WebhookEvent, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, event := range r.events {
		if event.Name == name && (channel == "" || event.Channel == channel) {
			return event, true
		}
	}
	return core.WebhookEvent{}, false
}

func waitForWebhook(t *testing.T, recorder *wsRecorder, name, channel string) core.WebhookEvent {
	t.Helper()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if event, ok := recorder.find(name, channel); ok {
			return event
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("Timed out waiting for %s webhook on %q", name, channel)
	return core.WebhookEvent{}
}

func setupFeatureServer(t *testing.T) (*httptest.Server, *Server, *wsRecorder, string) {
	t.Helper()

	const (
		appID     = "feature-app"
		appKey    = "feature-key"
		appSecret = "feature-secret"
	)

	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{{
			AppID:     appID,
			AppKey:    appKey,
			AppSecret: appSecret,
		}},
	}
	recorder := &wsRecorder{}
	globalHub := core.NewGlobalHub(recorder, nil)
	server := NewServer(globalHub, config.NewManagerFromConfig(cfg))

	mux := http.NewServeMux()
	mux.HandleFunc("/app/", func(w http.ResponseWriter, r *http.Request) {
		server.HandleWebSocket(w, r, strings.TrimPrefix(r.URL.Path, "/app/"))
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	return ts, server, recorder, appKey
}

func setupFeatureApp(t *testing.T, globalHub *core.GlobalHub) *Server {
	t.Helper()

	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{{
			AppID:     "feature-app",
			AppKey:    "feature-key",
			AppSecret: "feature-secret",
		}},
	}
	return NewServer(globalHub, config.NewManagerFromConfig(cfg))
}

func dialWithQuery(t *testing.T, ts *httptest.Server, appKey, query string) *websocket.Conn {
	t.Helper()

	url := "ws" + strings.TrimPrefix(ts.URL, "http") + "/app/" + appKey
	if query != "" {
		url += "?" + query
	}
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	conn, _, err := dialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("Failed to dial %s: %v", url, err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func readEvent(t *testing.T, conn *websocket.Conn) core.Event {
	t.Helper()

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read WebSocket message: %v", err)
	}
	var event core.Event
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatalf("Failed to unmarshal event %s: %v", payload, err)
	}
	return event
}

func readEventNamed(t *testing.T, conn *websocket.Conn, name string) core.Event {
	t.Helper()

	for i := 0; i < 10; i++ {
		event := readEvent(t, conn)
		if event.Event == name {
			return event
		}
	}
	t.Fatalf("Did not receive event %q", name)
	return core.Event{}
}

func readCloseCode(t *testing.T, conn *websocket.Conn) int {
	t.Helper()

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		_, _, err := conn.ReadMessage()
		if err == nil {
			continue
		}
		closeErr, ok := err.(*websocket.CloseError)
		if !ok {
			t.Fatalf("Expected close error, got %v", err)
		}
		return closeErr.Code
	}
}

func parseEventDataString(t *testing.T, raw json.RawMessage, dst any) {
	t.Helper()

	var data string
	if err := json.Unmarshal(raw, &data); err != nil {
		t.Fatalf("Expected string-encoded data, got %s: %v", raw, err)
	}
	if err := json.Unmarshal([]byte(data), dst); err != nil {
		t.Fatalf("Failed to unmarshal data %q: %v", data, err)
	}
}

func signUserAuth(appKey, appSecret, socketID, userData string) string {
	mac := hmac.New(sha256.New, []byte(appSecret))
	mac.Write([]byte(socketID + "::user::" + userData))
	return appKey + ":" + hex.EncodeToString(mac.Sum(nil))
}

func signinUser(t *testing.T, conn *websocket.Conn, appKey, appSecret, userData string) (core.Event, string) {
	t.Helper()

	// The first message on this connection must be connection_established.
	var established core.Event
	if established.Event == "" {
		established = readEvent(t, conn)
	}
	if established.Event != "pusher:connection_established" {
		t.Fatalf("Expected connection_established, got %q", established.Event)
	}
	var establishedData struct {
		SocketID string `json:"socket_id"`
	}
	parseEventDataString(t, established.Data, &establishedData)

	auth := signUserAuth(appKey, appSecret, establishedData.SocketID, userData)
	payload, _ := json.Marshal(map[string]any{
		"event": "pusher:signin",
		"data": map[string]string{
			"auth":      auth,
			"user_data": userData,
		},
	})
	if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
		t.Fatalf("Failed to send signin: %v", err)
	}
	return readEventNamed(t, conn, "pusher:signin_success"), establishedData.SocketID
}

func subscribe(t *testing.T, conn *websocket.Conn, channel string, data map[string]any) {
	t.Helper()

	subData := map[string]any{"channel": channel}
	for key, value := range data {
		subData[key] = value
	}
	payload, _ := json.Marshal(map[string]any{
		"event": "pusher:subscribe",
		"data":  subData,
	})
	if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
		t.Fatalf("Failed to subscribe: %v", err)
	}
}

func TestProtocolNegotiation(t *testing.T) {
	ts, _, _, appKey := setupFeatureServer(t)

	t.Run("missing protocol closes with 4008", func(t *testing.T) {
		conn := dialWithQuery(t, ts, appKey, "client=test&version=1.0.0")
		if code := readCloseCode(t, conn); code != errorCodeNoProtocolVersion {
			t.Fatalf("Close code = %d, want %d", code, errorCodeNoProtocolVersion)
		}
	})

	t.Run("invalid protocol format closes with 4006", func(t *testing.T) {
		conn := dialWithQuery(t, ts, appKey, "protocol=abc&client=test&version=1.0.0")
		if code := readCloseCode(t, conn); code != errorCodeInvalidVersionFormat {
			t.Fatalf("Close code = %d, want %d", code, errorCodeInvalidVersionFormat)
		}
	})

	t.Run("unsupported protocol sends error before close", func(t *testing.T) {
		conn := dialWithQuery(t, ts, appKey, "protocol=3&client=test&version=1.0.0")
		event := readEventNamed(t, conn, "pusher:error")
		requireErrorCode(t, event.Data, errorCodeUnsupportedProtocol)
		if code := readCloseCode(t, conn); code != errorCodeUnsupportedProtocol {
			t.Fatalf("Close code = %d, want %d", code, errorCodeUnsupportedProtocol)
		}
	})

	t.Run("protocol 6 has no activity_timeout and protocol 7 does", func(t *testing.T) {
		protocol6 := dialWithQuery(t, ts, appKey, "protocol=6&client=test&version=1.0.0")
		event6 := readEvent(t, protocol6)
		if event6.Event != "pusher:connection_established" {
			t.Fatalf("Expected connection_established, got %q", event6.Event)
		}
		var data6 map[string]any
		parseEventDataString(t, event6.Data, &data6)
		if _, ok := data6["activity_timeout"]; ok {
			t.Fatalf("Protocol 6 connection_established unexpectedly has activity_timeout: %v", data6)
		}

		protocol7 := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
		event7 := readEvent(t, protocol7)
		var data7 map[string]any
		parseEventDataString(t, event7.Data, &data7)
		if _, ok := data7["activity_timeout"]; !ok {
			t.Fatalf("Protocol 7 connection_established is missing activity_timeout: %v", data7)
		}
	})
}

func TestConnectionQuotaCloseCode(t *testing.T) {
	const (
		appKey    = "quota-key"
		appSecret = "quota-secret"
	)

	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{{
			AppID:          "quota-app",
			AppKey:         appKey,
			AppSecret:      appSecret,
			MaxConnections: 1,
		}},
	}
	manager := config.NewManagerFromConfig(cfg)
	globalHub := core.NewGlobalHub(nil, nil)
	globalHub.SetAppSettingsProvider(func(appID string) (bool, int) {
		app := manager.GetAppByID(appID)
		if app == nil {
			return false, 0
		}
		return app.SubscriptionCount, app.MaxConnections
	})
	server := NewServer(globalHub, manager)

	mux := http.NewServeMux()
	mux.HandleFunc("/app/", func(w http.ResponseWriter, r *http.Request) {
		server.HandleWebSocket(w, r, strings.TrimPrefix(r.URL.Path, "/app/"))
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	first := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	if event := readEvent(t, first); event.Event != "pusher:connection_established" {
		t.Fatalf("First connection event = %q, want connection_established", event.Event)
	}

	second := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	second.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err := second.ReadMessage()
	if !websocket.IsCloseError(err, errorCodeConnectionQuotaExceeded) {
		t.Fatalf("Second connection close error = %v, want code %d", err, errorCodeConnectionQuotaExceeded)
	}
}

func TestSigninWatchlistAndServerToUserChannel(t *testing.T) {
	ts, server, _, appKey := setupFeatureServer(t)
	appHub := server.globalHub.GetOrCreateAppHub("feature-app")

	// Bob is already online so Alice's initial watchlist snapshot is "online".
	bob := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	signinUser(t, bob, appKey, "feature-secret", `{"id":"bob"}`)

	alice := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	aliceData := `{"id":"alice","user_info":{"name":"Alice"},"watchlist":["bob","carol"]}`
	success, _ := signinUser(t, alice, appKey, "feature-secret", aliceData)
	var signinPayload struct {
		UserData string `json:"user_data"`
	}
	parseEventDataString(t, success.Data, &signinPayload)
	if signinPayload.UserData != aliceData {
		t.Fatalf("signin_success user_data = %q, want %q", signinPayload.UserData, aliceData)
	}

	watchlist := readEventNamed(t, alice, "pusher_internal:watchlist_events")
	var watchlistData struct {
		Events []struct {
			Name    string   `json:"name"`
			UserIDs []string `json:"user_ids"`
		} `json:"events"`
	}
	parseEventDataString(t, watchlist.Data, &watchlistData)
	if len(watchlistData.Events) != 2 {
		t.Fatalf("Initial watchlist events = %+v, want online bob and offline carol", watchlistData.Events)
	}
	statuses := map[string]string{}
	for _, event := range watchlistData.Events {
		for _, id := range event.UserIDs {
			statuses[id] = event.Name
		}
	}
	if statuses["bob"] != "online" || statuses["carol"] != "offline" {
		t.Fatalf("Initial watchlist status = %v", statuses)
	}

	// The signed-in user may join their own server-to-user channel.
	subscribe(t, alice, "#server-to-user-alice", nil)
	readEventNamed(t, alice, "pusher_internal:subscription_succeeded")

	appHub.PublishToChannel(
		"#server-to-user-alice",
		"server-message",
		core.EncodeDataString(map[string]string{"hello": "alice"}),
		`{"hello":"alice"}`,
		"",
	)
	message := readEventNamed(t, alice, "server-message")
	var messageData struct {
		Hello string `json:"hello"`
	}
	parseEventDataString(t, message.Data, &messageData)
	if messageData.Hello != "alice" {
		t.Fatalf("Server-to-user data = %+v", messageData)
	}

	// A different user cannot subscribe to Alice's channel.
	bobSubscribe := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	signinUser(t, bobSubscribe, appKey, "feature-secret", `{"id":"bob-other"}`)
	subscribe(t, bobSubscribe, "#server-to-user-alice", nil)
	errorEvent := readEventNamed(t, bobSubscribe, "pusher:error")
	requireErrorCode(t, errorEvent.Data, errorCodeUnauthorized)

	// Bob going offline notifies Alice's watchlist.
	bob.Close()
	offline := readEventNamed(t, alice, "pusher_internal:watchlist_events")
	var offlineData struct {
		Events []struct {
			Name    string   `json:"name"`
			UserIDs []string `json:"user_ids"`
		} `json:"events"`
	}
	parseEventDataString(t, offline.Data, &offlineData)
	if len(offlineData.Events) != 1 || offlineData.Events[0].Name != "offline" ||
		len(offlineData.Events[0].UserIDs) != 1 || offlineData.Events[0].UserIDs[0] != "bob" {
		t.Fatalf("Offline watchlist event = %+v", offlineData.Events)
	}

	// Terminating a user's connections closes them with 4009.
	if terminated := appHub.TerminateUserConnections("alice"); terminated != 1 {
		t.Fatalf("Terminated connections = %d, want 1", terminated)
	}
	if code := readCloseCode(t, alice); code != errorCodeUnauthorized {
		t.Fatalf("Termination close code = %d, want %d", code, errorCodeUnauthorized)
	}
}

func TestSigninRejectsInvalidSignature(t *testing.T) {
	ts, _, _, appKey := setupFeatureServer(t)
	conn := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	readEvent(t, conn)

	payload, _ := json.Marshal(map[string]any{
		"event": "pusher:signin",
		"data": map[string]string{
			"auth":      appKey + ":deadbeef",
			"user_data": `{"id":"alice"}`,
		},
	})
	if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
		t.Fatalf("Failed to send signin: %v", err)
	}

	errorEvent := readEventNamed(t, conn, "pusher:error")
	requireErrorCode(t, errorEvent.Data, errorCodeUnauthorized)
}

func TestPresenceSubscriptionWithoutChannelDataUsesSignedInUser(t *testing.T) {
	ts, _, _, appKey := setupFeatureServer(t)

	conn := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	_, socketID := signinUser(t, conn, appKey, "feature-secret", `{"id":"alice","user_info":{"name":"Alice"}}`)

	channel := fmt.Sprintf("presence-signed-in-%d", time.Now().UnixNano())
	// The official client supports presence authorization without
	// channel_data when the connection is signed in; the signature covers
	// only socket_id and channel.
	subscribe(t, conn, channel, map[string]any{
		"auth": generateTestAuth(appKey, "feature-secret", socketID, channel),
	})

	success := readEventNamed(t, conn, "pusher_internal:subscription_succeeded")
	var data struct {
		Presence struct {
			Count int `json:"count"`
			Hash  map[string]struct {
				Name string `json:"name"`
			} `json:"hash"`
		} `json:"presence"`
	}
	parseEventDataString(t, success.Data, &data)
	if data.Presence.Count != 1 {
		t.Fatalf("Presence count = %d, want 1", data.Presence.Count)
	}
	if data.Presence.Hash["alice"].Name != "Alice" {
		t.Fatalf("Presence hash = %+v, want alice with sign-in user_info", data.Presence.Hash)
	}
}

func TestPresenceSubscriptionWithoutChannelDataRequiresSignin(t *testing.T) {
	ts, _, _, appKey := setupFeatureServer(t)

	conn := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	established := readEvent(t, conn)
	var establishedData struct {
		SocketID string `json:"socket_id"`
	}
	parseEventDataString(t, established.Data, &establishedData)

	channel := fmt.Sprintf("presence-anonymous-%d", time.Now().UnixNano())
	subscribe(t, conn, channel, map[string]any{
		"auth": generateTestAuth(appKey, "feature-secret", establishedData.SocketID, channel),
	})

	errorEvent := readEventNamed(t, conn, "pusher:error")
	requireErrorCode(t, errorEvent.Data, errorCodeUnauthorized)
}

func TestClientEventDataIsBroadcastAsString(t *testing.T) {
	ts, _, _, appKey := setupFeatureServer(t)
	channel := fmt.Sprintf("private-client-wire-%d", time.Now().UnixNano())

	connect := func() *websocket.Conn {
		conn := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
		established := readEvent(t, conn)
		var establishedData struct {
			SocketID string `json:"socket_id"`
		}
		parseEventDataString(t, established.Data, &establishedData)
		subscribe(t, conn, channel, map[string]any{
			"auth": generateTestAuth(appKey, "feature-secret", establishedData.SocketID, channel),
		})
		readEventNamed(t, conn, "pusher_internal:subscription_succeeded")
		return conn
	}
	sender := connect()
	receiver := connect()

	payload, _ := json.Marshal(map[string]any{
		"event":   "client-typed",
		"channel": channel,
		"data":    map[string]string{"text": "hi"},
	})
	if err := sender.WriteMessage(websocket.TextMessage, payload); err != nil {
		t.Fatalf("Failed to send client event: %v", err)
	}

	event := readEventNamed(t, receiver, "client-typed")
	var data string
	if err := json.Unmarshal(event.Data, &data); err != nil {
		t.Fatalf("Client event data was not a JSON string: %s", event.Data)
	}
	if data != `{"text":"hi"}` {
		t.Fatalf("Client event data = %q, want %q", data, `{"text":"hi"}`)
	}
}

func TestCacheChannelSubscription(t *testing.T) {
	ts, server, recorder, appKey := setupFeatureServer(t)
	appHub := server.globalHub.GetOrCreateAppHub("feature-app")

	cacheChannel := fmt.Sprintf("cache-state-%d", time.Now().UnixNano())
	appHub.PublishToChannel(
		cacheChannel,
		"state",
		core.EncodeDataString(map[string]string{"value": "cached"}),
		`{"value":"cached"}`,
		"",
	)

	conn := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	readEvent(t, conn)
	subscribe(t, conn, cacheChannel, nil)
	readEventNamed(t, conn, "pusher_internal:subscription_succeeded")

	cached := readEventNamed(t, conn, "state")
	var cachedData struct {
		Value string `json:"value"`
	}
	parseEventDataString(t, cached.Data, &cachedData)
	if cachedData.Value != "cached" {
		t.Fatalf("Cached event data = %+v", cachedData)
	}

	emptyChannel := fmt.Sprintf("cache-empty-%d", time.Now().UnixNano())
	empty := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	readEvent(t, empty)
	subscribe(t, empty, emptyChannel, nil)
	readEventNamed(t, empty, "pusher_internal:subscription_succeeded")
	readEventNamed(t, empty, "pusher:cache_miss")
	waitForWebhook(t, recorder, "cache_miss", emptyChannel)
}

func TestClientEventWebhook(t *testing.T) {
	ts, _, recorder, appKey := setupFeatureServer(t)
	conn := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	established := readEvent(t, conn)
	var establishedData struct {
		SocketID string `json:"socket_id"`
	}
	parseEventDataString(t, established.Data, &establishedData)

	channel := fmt.Sprintf("private-client-event-%d", time.Now().UnixNano())
	subscribe(t, conn, channel, map[string]any{
		"auth": generateTestAuth(appKey, "feature-secret", establishedData.SocketID, channel),
	})
	readEventNamed(t, conn, "pusher_internal:subscription_succeeded")

	eventPayload, _ := json.Marshal(map[string]any{
		"event":   "client-typing",
		"channel": channel,
		"data":    map[string]string{"user": "john"},
	})
	if err := conn.WriteMessage(websocket.TextMessage, eventPayload); err != nil {
		t.Fatalf("Failed to send client event: %v", err)
	}

	// Client events are broadcast to other subscribers, not the sender.
	webhook := waitForWebhook(t, recorder, "client_event", channel)
	if webhook.Event != "client-typing" || webhook.SocketID != establishedData.SocketID {
		t.Fatalf("client_event webhook = %+v", webhook)
	}
	if webhook.Data != `{"user":"john"}` {
		t.Fatalf("client_event webhook data = %q", webhook.Data)
	}
}

func TestEncryptedChannelClientEventsAreRejected(t *testing.T) {
	ts, _, _, appKey := setupFeatureServer(t)
	conn := dialWithQuery(t, ts, appKey, "protocol=7&client=test&version=1.0.0")
	established := readEvent(t, conn)
	var establishedData struct {
		SocketID string `json:"socket_id"`
	}
	parseEventDataString(t, established.Data, &establishedData)

	channel := fmt.Sprintf("private-encrypted-%d", time.Now().UnixNano())
	subscribe(t, conn, channel, map[string]any{
		"auth": generateTestAuth(appKey, "feature-secret", establishedData.SocketID, channel),
	})
	readEventNamed(t, conn, "pusher_internal:subscription_succeeded")

	eventPayload, _ := json.Marshal(map[string]any{
		"event":   "client-typing",
		"channel": channel,
		"data":    map[string]string{"user": "john"},
	})
	if err := conn.WriteMessage(websocket.TextMessage, eventPayload); err != nil {
		t.Fatalf("Failed to send client event: %v", err)
	}

	errorEvent := readEventNamed(t, conn, "pusher:error")
	requireErrorCode(t, errorEvent.Data, errorCodeUnauthorized)
}
