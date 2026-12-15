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
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"kast/internal/config"
	"kast/internal/core"
)

func setupTestServer() (*httptest.Server, *Server, string, string, string) {
	appID := "test-app"
	appKey := "test-key"
	appSecret := "test-secret"

	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     appID,
				AppKey:    appKey,
				AppSecret: appSecret,
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	server := NewServer(globalHub, config.NewManagerFromConfig(cfg))

	mux := http.NewServeMux()
	mux.HandleFunc("/app/", func(w http.ResponseWriter, r *http.Request) {
		pathAppKey := strings.TrimPrefix(r.URL.Path, "/app/")
		server.HandleWebSocket(w, r, pathAppKey)
	})

	ts := httptest.NewServer(mux)
	return ts, server, appID, appKey, appSecret
}

func connectWebSocket(ts *httptest.Server, appKey string) (*websocket.Conn, *http.Response, error) {
	return connectWebSocketWithOrigin(ts, appKey, "")
}

func connectWebSocketWithOrigin(ts *httptest.Server, appKey string, origin string) (*websocket.Conn, *http.Response, error) {
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/app/" + appKey + "?protocol=7&client=test&version=1.0.0"
	dialer := websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
	}
	headers := http.Header{}
	if origin != "" {
		headers.Add("Origin", origin)
	}
	return dialer.Dial(wsURL, headers)
}

func TestConnectionEstablished(t *testing.T) {
	ts, _, _, appKey, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	// Set deadline for reading
	ws.SetReadDeadline(time.Now().Add(2 * time.Second))

	// Read first message (connection_established)
	_, p, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read message: %v", err)
	}

	var event PusherEvent
	err = json.Unmarshal(p, &event)
	if err != nil {
		t.Fatalf("Failed to unmarshal event: %v", err)
	}

	if event.Event != "pusher:connection_established" {
		t.Errorf("Expected event 'pusher:connection_established', got '%s'", event.Event)
	}

	// Verify data contains socket_id
	var data map[string]interface{}
	err = json.Unmarshal([]byte(strings.Trim(string(event.Data), "\"")), &data)
	// Usually event.Data for connection_established is an escaped JSON string: "{\"socket_id\":\"...\"}"
	// Let's try unmarshaling it safely.
	var dataStr string
	err = json.Unmarshal(event.Data, &dataStr)
	if err == nil {
		err = json.Unmarshal([]byte(dataStr), &data)
	} else {
		err = json.Unmarshal(event.Data, &data)
	}

	if err != nil {
		t.Fatalf("Failed to unmarshal data: %v", err)
	}

	if _, ok := data["socket_id"]; !ok {
		t.Errorf("Expected socket_id in data payload")
	}
}

func TestSubscribePublicChannel(t *testing.T) {
	ts, _, _, appKey, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = ws.ReadMessage() // Ignore connection_established
	if err != nil {
		t.Fatalf("Failed to read connection_established message: %v", err)
	}

	// Send subscribe event
	subEvent := `{"event":"pusher:subscribe","data":{"channel":"my-channel"}}`
	err = ws.WriteMessage(websocket.TextMessage, []byte(subEvent))
	if err != nil {
		t.Fatalf("Failed to write subscribe message: %v", err)
	}

	// Wait for subscription_succeeded event
	_, p, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read subscription_succeeded message: %v", err)
	}

	var event struct {
		Event   string          `json:"event"`
		Channel string          `json:"channel"`
		Data    json.RawMessage `json:"data"`
	}
	err = json.Unmarshal(p, &event)
	if err != nil {
		t.Fatalf("Failed to unmarshal event: %v", err)
	}

	if event.Event != "pusher_internal:subscription_succeeded" {
		t.Errorf("Expected event 'pusher_internal:subscription_succeeded', got '%s'", event.Event)
	}

	if event.Channel != "my-channel" {
		t.Errorf("Expected channel 'my-channel', got '%s'", event.Channel)
	}
}

func TestSubscribePrivateChannelSuccess(t *testing.T) {
	ts, _, _, appKey, appSecret := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, p, err := ws.ReadMessage() // Read connection_established
	if err != nil {
		t.Fatalf("Failed to read connection_established message: %v", err)
	}

	// Extract socket_id
	var connEvent PusherEvent
	json.Unmarshal(p, &connEvent)
	var dataStr string
	json.Unmarshal(connEvent.Data, &dataStr)
	var data map[string]interface{}
	json.Unmarshal([]byte(dataStr), &data)
	socketID := data["socket_id"].(string)

	channelName := "private-my-channel"
	toSign := fmt.Sprintf("%s:%s", socketID, channelName)

	mac := hmac.New(sha256.New, []byte(appSecret))
	mac.Write([]byte(toSign))
	signature := hex.EncodeToString(mac.Sum(nil))
	auth := fmt.Sprintf("%s:%s", appKey, signature)

	// Send subscribe event
	subEvent := fmt.Sprintf(`{"event":"pusher:subscribe","data":{"channel":"%s","auth":"%s"}}`, channelName, auth)
	err = ws.WriteMessage(websocket.TextMessage, []byte(subEvent))
	if err != nil {
		t.Fatalf("Failed to write subscribe message: %v", err)
	}

	// Wait for subscription_succeeded event
	_, p, err = ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read subscription_succeeded message: %v", err)
	}

	var event struct {
		Event   string `json:"event"`
		Channel string `json:"channel"`
	}
	json.Unmarshal(p, &event)

	if event.Event != "pusher_internal:subscription_succeeded" {
		t.Errorf("Expected event 'pusher_internal:subscription_succeeded', got '%s'", event.Event)
	}
	if event.Channel != channelName {
		t.Errorf("Expected channel '%s', got '%s'", channelName, event.Channel)
	}
}

func TestSubscribePrivateChannelInvalidSignature(t *testing.T) {
	ts, _, _, appKey, appSecret := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, p, err := ws.ReadMessage() // Read connection_established
	if err != nil {
		t.Fatalf("Failed to read connection_established message: %v", err)
	}

	var connEvent PusherEvent
	json.Unmarshal(p, &connEvent)
	var connDataStr string
	json.Unmarshal(connEvent.Data, &connDataStr)
	var connData map[string]interface{}
	json.Unmarshal([]byte(connDataStr), &connData)
	socketID := connData["socket_id"].(string)

	channelName := "private-my-channel"
	auth := fmt.Sprintf("%s:invalid-signature", appKey)

	// Send subscribe event
	subEvent := fmt.Sprintf(`{"event":"pusher:subscribe","data":{"channel":"%s","auth":"%s"}}`, channelName, auth)
	err = ws.WriteMessage(websocket.TextMessage, []byte(subEvent))
	if err != nil {
		t.Fatalf("Failed to write subscribe message: %v", err)
	}

	// Wait for error event
	_, p, err = ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read error message: %v", err)
	}

	var event struct {
		Event string          `json:"event"`
		Data  json.RawMessage `json:"data"`
	}
	json.Unmarshal(p, &event)

	if event.Event != "pusher:error" {
		t.Errorf("Expected event 'pusher:error', got '%s'", event.Event)
	}

	var dataStr string
	if err := json.Unmarshal(event.Data, &dataStr); err != nil {
		t.Fatalf("Expected string-encoded error data, got %s: %v", event.Data, err)
	}

	// The response must not disclose the expected secret-derived signature.
	expectedSignature := generateTestAuth(appKey, appSecret, socketID, channelName)
	if strings.Contains(dataStr, expectedSignature) || strings.Contains(dataStr, socketID+":"+channelName) {
		t.Errorf("Error response leaked signature material: %s", dataStr)
	}

	requireErrorCode(t, event.Data, errorCodeUnauthorized)
}

func TestSubscribeRejectsInvalidChannelName(t *testing.T) {
	ts, _, _, appKey, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := ws.ReadMessage(); err != nil {
		t.Fatalf("Failed to read connection_established: %v", err)
	}

	// Quotes are not valid Pusher channel-name characters; the server must
	// reject the subscribe rather than create an arbitrary channel key.
	channelName := `my-"quoted"-channel`
	message, err := json.Marshal(map[string]any{
		"event": "pusher:subscribe",
		"data":  map[string]string{"channel": channelName},
	})
	if err != nil {
		t.Fatalf("Failed to marshal subscribe message: %v", err)
	}
	if err := ws.WriteMessage(websocket.TextMessage, message); err != nil {
		t.Fatalf("Failed to write subscribe message: %v", err)
	}

	_, payload, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read error response: %v", err)
	}

	var event struct {
		Event string          `json:"event"`
		Data  json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatalf("Failed to unmarshal response: %v", err)
	}
	if event.Event != "pusher:error" {
		t.Fatalf("Expected pusher:error for an invalid channel, got %q: %s", event.Event, payload)
	}

	var dataStr string
	if err := json.Unmarshal(event.Data, &dataStr); err != nil {
		t.Fatalf("Failed to unmarshal error data: %v", err)
	}
	if !strings.Contains(dataStr, "Invalid channel name") {
		t.Errorf("Expected an invalid-channel error, got %s", dataStr)
	}
}

func TestSubscribePresenceChannelRequiresChannelData(t *testing.T) {
	ts, _, _, appKey, appSecret := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, p, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read connection_established: %v", err)
	}

	var connEvent PusherEvent
	json.Unmarshal(p, &connEvent)
	var dataStr string
	json.Unmarshal(connEvent.Data, &dataStr)
	var data map[string]interface{}
	json.Unmarshal([]byte(dataStr), &data)
	socketID := data["socket_id"].(string)

	channelName := "presence-test"
	auth := generateTestAuth(appKey, appSecret, socketID, channelName)

	message, _ := json.Marshal(map[string]any{
		"event": "pusher:subscribe",
		"data":  map[string]string{"channel": channelName, "auth": auth},
	})
	if err := ws.WriteMessage(websocket.TextMessage, message); err != nil {
		t.Fatalf("Failed to write subscribe message: %v", err)
	}

	_, payload, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read error message: %v", err)
	}

	var event PusherEvent
	json.Unmarshal(payload, &event)
	if event.Event != "pusher:error" {
		t.Errorf("Expected event 'pusher:error', got %q", event.Event)
	}

	requireErrorCode(t, event.Data, errorCodeUnauthorized)
}

func TestSubscribePrivateChannelMissingAuth(t *testing.T) {
	ts, _, _, appKey, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = ws.ReadMessage() // Read connection_established
	if err != nil {
		t.Fatalf("Failed to read connection_established message: %v", err)
	}

	channelName := "private-my-channel"

	// Send subscribe event WITHOUT auth
	subEvent := fmt.Sprintf(`{"event":"pusher:subscribe","data":{"channel":"%s"}}`, channelName)
	err = ws.WriteMessage(websocket.TextMessage, []byte(subEvent))
	if err != nil {
		t.Fatalf("Failed to write subscribe message: %v", err)
	}

	// Wait for error event
	_, p, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read error message: %v", err)
	}

	var event struct {
		Event string          `json:"event"`
		Data  json.RawMessage `json:"data"`
	}
	json.Unmarshal(p, &event)

	if event.Event != "pusher:error" {
		t.Errorf("Expected event 'pusher:error', got '%s'", event.Event)
	}

	requireErrorCode(t, event.Data, errorCodeUnauthorized)
}

func TestSubscribeMalformedData(t *testing.T) {
	ts, _, _, appKey, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = ws.ReadMessage() // Read connection_established
	if err != nil {
		t.Fatalf("Failed to read connection_established message: %v", err)
	}

	// Subscribe data that cannot be parsed must produce a pusher:error,
	// not silence.
	cases := []struct {
		name    string
		payload string
		wantMsg string
	}{
		{
			name:    "unparseable string data",
			payload: `{"event":"pusher:subscribe","data":"not-json"}`,
			wantMsg: "could not parse",
		},
		{
			name:    "missing channel",
			payload: `{"event":"pusher:subscribe","data":{"auth":"x:y"}}`,
			wantMsg: "missing channel",
		},
		{
			name:    "null data",
			payload: `{"event":"pusher:subscribe","data":null}`,
			wantMsg: "could not parse",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ws.WriteMessage(websocket.TextMessage, []byte(tc.payload)); err != nil {
				t.Fatalf("Failed to write subscribe message: %v", err)
			}

			_, p, err := ws.ReadMessage()
			if err != nil {
				t.Fatalf("Failed to read error event: %v", err)
			}

			var event PusherEvent
			if err := json.Unmarshal(p, &event); err != nil {
				t.Fatalf("Failed to unmarshal event: %v", err)
			}
			if event.Event != "pusher:error" {
				t.Fatalf("Expected event 'pusher:error', got '%s'", event.Event)
			}

			// The pusher:error data is double-encoded (a JSON string
			// containing the error object), per the protocol.
			var dataStr string
			if err := json.Unmarshal(event.Data, &dataStr); err != nil {
				t.Fatalf("Expected string-encoded error data, got %s: %v", event.Data, err)
			}

			var data map[string]any
			if err := json.Unmarshal([]byte(dataStr), &data); err != nil {
				t.Fatalf("Failed to unmarshal error data: %v", err)
			}
			if msg, _ := data["message"].(string); !strings.Contains(msg, tc.wantMsg) {
				t.Errorf("Expected message containing %q, got %q", tc.wantMsg, msg)
			}
			// Generic client errors must not carry a protocol close code.
			if _, ok := data["code"]; ok {
				t.Errorf("Expected no code for generic error, got %v", data["code"])
			}
		})
	}

	// The connection must remain usable after the errors.
	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"event":"pusher:ping","data":{}}`)); err != nil {
		t.Fatalf("Failed to write ping: %v", err)
	}
	_, p, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Connection did not survive malformed subscribe data: %v", err)
	}
	var event PusherEvent
	json.Unmarshal(p, &event)
	if event.Event != "pusher:pong" {
		t.Errorf("Expected 'pusher:pong' after errors, got '%s'", event.Event)
	}
}

func TestUnsubscribeMalformedData(t *testing.T) {
	ts, _, _, appKey, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = ws.ReadMessage() // Read connection_established
	if err != nil {
		t.Fatalf("Failed to read connection_established message: %v", err)
	}

	if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"event":"pusher:unsubscribe","data":"also-bad"}`)); err != nil {
		t.Fatalf("Failed to write unsubscribe message: %v", err)
	}

	_, p, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read error event: %v", err)
	}

	var event PusherEvent
	json.Unmarshal(p, &event)
	if event.Event != "pusher:error" {
		t.Fatalf("Expected event 'pusher:error', got '%s'", event.Event)
	}

	var dataStr string
	if err := json.Unmarshal(event.Data, &dataStr); err != nil {
		t.Fatalf("Expected string-encoded error data, got %s: %v", event.Data, err)
	}
	if !strings.Contains(dataStr, "could not parse") {
		t.Errorf("Unexpected error data: %s", dataStr)
	}
}

func TestPingPong(t *testing.T) {
	ts, _, _, appKey, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = ws.ReadMessage() // Read connection_established
	if err != nil {
		t.Fatalf("Failed to read connection_established message: %v", err)
	}

	// Send ping event
	pingEvent := `{"event":"pusher:ping","data":{}}`
	err = ws.WriteMessage(websocket.TextMessage, []byte(pingEvent))
	if err != nil {
		t.Fatalf("Failed to write ping message: %v", err)
	}

	// Wait for pong event
	_, p, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read pong message: %v", err)
	}

	var event PusherEvent
	json.Unmarshal(p, &event)

	if event.Event != "pusher:pong" {
		t.Errorf("Expected event 'pusher:pong', got '%s'", event.Event)
	}
}

func TestInvalidJSON(t *testing.T) {
	ts, _, _, appKey, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = ws.ReadMessage() // Read connection_established
	if err != nil {
		t.Fatalf("Failed to read connection_established message: %v", err)
	}

	// Send invalid JSON event
	invalidJSON := `{"event":"pusher:subscribe", data:{"channel":"my-channel"}}` // missing quotes around data
	err = ws.WriteMessage(websocket.TextMessage, []byte(invalidJSON))
	if err != nil {
		t.Fatalf("Failed to write invalid JSON message: %v", err)
	}

	// Wait a bit to ensure it doesn't crash
	time.Sleep(100 * time.Millisecond)

	// Still responsive to ping
	pingEvent := `{"event":"pusher:ping","data":{}}`
	err = ws.WriteMessage(websocket.TextMessage, []byte(pingEvent))
	if err != nil {
		t.Fatalf("Failed to write ping message: %v", err)
	}

	_, p, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read pong message after invalid JSON: %v", err)
	}

	var event PusherEvent
	json.Unmarshal(p, &event)
	if event.Event != "pusher:pong" {
		t.Errorf("Expected event 'pusher:pong', got '%s'", event.Event)
	}
}

func TestAppNotFound(t *testing.T) {
	ts, _, _, _, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, "invalid-app-key")
	if err != nil {
		t.Fatalf("Expected WebSocket upgrade to succeed before the close code: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = ws.ReadMessage()
	closeErr, ok := err.(*websocket.CloseError)
	if !ok {
		t.Fatalf("Expected close error, got %v", err)
	}
	if closeErr.Code != errorCodeApplicationNotFound {
		t.Errorf("Expected close code %d, got %d", errorCodeApplicationNotFound, closeErr.Code)
	}
}

func TestClientEventBroadcastPrivateChannel(t *testing.T) {
	ts, _, _, appKey, appSecret := setupTestServer()
	defer ts.Close()

	// Client 1
	ws1, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect ws1: %v", err)
	}
	defer ws1.Close()

	ws1.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, p1, err := ws1.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read connection_established ws1: %v", err)
	}

	var connEvent1 PusherEvent
	json.Unmarshal(p1, &connEvent1)
	var dataStr1 string
	json.Unmarshal(connEvent1.Data, &dataStr1)
	var data1 map[string]interface{}
	json.Unmarshal([]byte(dataStr1), &data1)
	socketID1 := data1["socket_id"].(string)

	// Client 2
	ws2, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect ws2: %v", err)
	}
	defer ws2.Close()

	ws2.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, p2, err := ws2.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read connection_established ws2: %v", err)
	}

	var connEvent2 PusherEvent
	json.Unmarshal(p2, &connEvent2)
	var dataStr2 string
	json.Unmarshal(connEvent2.Data, &dataStr2)
	var data2 map[string]interface{}
	json.Unmarshal([]byte(dataStr2), &data2)
	socketID2 := data2["socket_id"].(string)

	channelName := "private-client-test"

	// Subscribe ws1
	auth1 := generateTestAuth(appKey, appSecret, socketID1, channelName)
	subEvent1 := fmt.Sprintf(`{"event":"pusher:subscribe","data":{"channel":"%s","auth":"%s"}}`, channelName, auth1)
	ws1.WriteMessage(websocket.TextMessage, []byte(subEvent1))
	_, _, err = ws1.ReadMessage() // subscription_succeeded
	if err != nil {
		t.Fatalf("Failed to read subscription_succeeded ws1: %v", err)
	}

	// Subscribe ws2
	auth2 := generateTestAuth(appKey, appSecret, socketID2, channelName)
	subEvent2 := fmt.Sprintf(`{"event":"pusher:subscribe","data":{"channel":"%s","auth":"%s"}}`, channelName, auth2)
	ws2.WriteMessage(websocket.TextMessage, []byte(subEvent2))
	_, _, err = ws2.ReadMessage() // subscription_succeeded
	if err != nil {
		t.Fatalf("Failed to read subscription_succeeded ws2: %v", err)
	}

	// Client 1 sends a client event (double encoded)
	clientEvent := fmt.Sprintf(`{"event":"client-typing","channel":"%s","data":"{\"user\":\"john\"}"}`, channelName)
	err = ws1.WriteMessage(websocket.TextMessage, []byte(clientEvent))
	if err != nil {
		t.Fatalf("Failed to write client event: %v", err)
	}

	// Client 2 should receive the client event
	ws2.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, pReceived, err := ws2.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read client event on ws2: %v", err)
	}

	var receivedEvent PusherEvent
	json.Unmarshal(pReceived, &receivedEvent)

	if receivedEvent.Event != "client-typing" {
		t.Errorf("Expected event 'client-typing', got '%s'", receivedEvent.Event)
	}

	if receivedEvent.Channel != channelName {
		t.Errorf("Expected channel '%s', got '%s'", channelName, receivedEvent.Channel)
	}

	// Check if data is double encoded properly
	var receivedDataStr string
	err = json.Unmarshal(receivedEvent.Data, &receivedDataStr)
	if err != nil {
		t.Fatalf("Failed to unmarshal received data string: %v", err)
	}

	if receivedDataStr != `{"user":"john"}` {
		t.Errorf("Expected data '{\"user\":\"john\"}', got '%s'", receivedDataStr)
	}
}

func TestClientEventBroadcastPresenceChannel(t *testing.T) {
	ts, _, _, appKey, appSecret := setupTestServer()
	defer ts.Close()

	// Setup Client 1 (john)
	ws1, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect ws1: %v", err)
	}
	defer ws1.Close()

	ws1.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, p1, _ := ws1.ReadMessage()

	var connEvent1 PusherEvent
	json.Unmarshal(p1, &connEvent1)
	var dataStr1 string
	json.Unmarshal(connEvent1.Data, &dataStr1)
	var data1 map[string]interface{}
	json.Unmarshal([]byte(dataStr1), &data1)
	socketID1 := data1["socket_id"].(string)

	// Setup Client 2 (jane)
	ws2, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect ws2: %v", err)
	}
	defer ws2.Close()

	ws2.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, p2, _ := ws2.ReadMessage()

	var connEvent2 PusherEvent
	json.Unmarshal(p2, &connEvent2)
	var dataStr2 string
	json.Unmarshal(connEvent2.Data, &dataStr2)
	var data2 map[string]interface{}
	json.Unmarshal([]byte(dataStr2), &data2)
	socketID2 := data2["socket_id"].(string)

	channelName := "presence-client-test"

	// Subscribe ws1
	channelData1 := `{"user_id":"john_id","user_info":{"name":"John"}}`
	auth1 := generateTestPresenceAuth(appKey, appSecret, socketID1, channelName, channelData1)
	subEvent1 := fmt.Sprintf(`{"event":"pusher:subscribe","data":{"channel":"%s","auth":"%s","channel_data":"%s"}}`, channelName, auth1, strings.ReplaceAll(channelData1, `"`, `\"`))
	ws1.WriteMessage(websocket.TextMessage, []byte(subEvent1))
	_, _, err = ws1.ReadMessage() // subscription_succeeded
	if err != nil {
		t.Fatalf("Failed to read subscription_succeeded ws1: %v", err)
	}

	// Subscribe ws2
	channelData2 := `{"user_id":"jane_id","user_info":{"name":"Jane"}}`
	auth2 := generateTestPresenceAuth(appKey, appSecret, socketID2, channelName, channelData2)
	subEvent2 := fmt.Sprintf(`{"event":"pusher:subscribe","data":{"channel":"%s","auth":"%s","channel_data":"%s"}}`, channelName, auth2, strings.ReplaceAll(channelData2, `"`, `\"`))
	ws2.WriteMessage(websocket.TextMessage, []byte(subEvent2))

	// ws2 receives subscription_succeeded
	_, _, err = ws2.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read subscription_succeeded ws2: %v", err)
	}

	// ws1 should receive member_added
	_, _, err = ws1.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read member_added ws1: %v", err)
	}

	// Client 1 (john) sends a client event (double encoded)
	clientEvent := fmt.Sprintf(`{"event":"client-ping","channel":"%s","data":"{\"text\":\"ping\"}"}`, channelName)
	err = ws1.WriteMessage(websocket.TextMessage, []byte(clientEvent))
	if err != nil {
		t.Fatalf("Failed to write client event: %v", err)
	}

	// Client 2 (jane) should receive the client event
	ws2.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, pReceived, err := ws2.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read client event on ws2: %v", err)
	}

	var receivedEvent struct {
		Event   string          `json:"event"`
		Channel string          `json:"channel"`
		UserID  string          `json:"user_id"`
		Data    json.RawMessage `json:"data"`
	}
	json.Unmarshal(pReceived, &receivedEvent)

	if receivedEvent.Event != "client-ping" {
		t.Errorf("Expected event 'client-ping', got '%s'", receivedEvent.Event)
	}

	if receivedEvent.Channel != channelName {
		t.Errorf("Expected channel '%s', got '%s'", channelName, receivedEvent.Channel)
	}

	// The user_id should be appended to the event by the server
	if receivedEvent.UserID != "john_id" {
		t.Errorf("Expected user_id 'john_id', got '%s'", receivedEvent.UserID)
	}

	// Check if data is double encoded properly
	var receivedDataStr string
	err = json.Unmarshal(receivedEvent.Data, &receivedDataStr)
	if err != nil {
		t.Fatalf("Failed to unmarshal received data string: %v", err)
	}

	if receivedDataStr != `{"text":"ping"}` {
		t.Errorf("Expected data '{\"text\":\"ping\"}', got '%s'", receivedDataStr)
	}
}

func TestChannelDataUserIDTypes(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    string
		wantErr bool
	}{
		{name: "string", input: `{"user_id":"john"}`, want: "john"},
		{name: "integer", input: `{"user_id":42}`, want: "42"},
		{name: "max uint64", input: `{"user_id":18446744073709551615}`, want: "18446744073709551615"},
		{name: "float", input: `{"user_id":4.2}`, wantErr: true},
		{name: "boolean", input: `{"user_id":true}`, wantErr: true},
		{name: "missing", input: `{}`, wantErr: true},
		{name: "null", input: `{"user_id":null}`, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var data ChannelData
			err := json.Unmarshal([]byte(tc.input), &data)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Expected %s to be rejected, got user_id %q", tc.input, data.UserID)
				}
				return
			}
			if err != nil {
				t.Fatalf("Expected %s to be accepted: %v", tc.input, err)
			}
			if data.UserID != tc.want {
				t.Errorf("user_id = %q, want %q", data.UserID, tc.want)
			}
		})
	}
}

func TestSubscribePresenceWithNumericUserID(t *testing.T) {
	ts, _, _, appKey, appSecret := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read connection_established: %v", err)
	}

	var connEvent PusherEvent
	if err := json.Unmarshal(payload, &connEvent); err != nil {
		t.Fatalf("Failed to unmarshal connection_established: %v", err)
	}
	var connDataStr string
	if err := json.Unmarshal(connEvent.Data, &connDataStr); err != nil {
		t.Fatalf("Failed to unmarshal connection data: %v", err)
	}
	var connData map[string]any
	if err := json.Unmarshal([]byte(connDataStr), &connData); err != nil {
		t.Fatalf("Failed to parse connection data: %v", err)
	}
	socketID, _ := connData["socket_id"].(string)
	if socketID == "" {
		t.Fatalf("Connection data has no socket_id: %s", connDataStr)
	}

	channel := "presence-numeric-id"
	channelData := `{"user_id":42,"user_info":{"name":"Jane"}}`
	auth := generateTestPresenceAuth(appKey, appSecret, socketID, channel, channelData)
	subEvent := fmt.Sprintf(
		`{"event":"pusher:subscribe","data":{"channel":"%s","auth":"%s","channel_data":"%s"}}`,
		channel, auth, strings.ReplaceAll(channelData, `"`, `\"`),
	)
	if err := ws.WriteMessage(websocket.TextMessage, []byte(subEvent)); err != nil {
		t.Fatalf("Failed to write subscribe: %v", err)
	}

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, payload, err = ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read subscription_succeeded: %v", err)
	}

	var event PusherEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatalf("Failed to unmarshal subscription response: %v", err)
	}
	if event.Event != "pusher_internal:subscription_succeeded" {
		t.Fatalf("Expected subscription_succeeded, got %q", event.Event)
	}

	var dataStr string
	if err := json.Unmarshal(event.Data, &dataStr); err != nil {
		t.Fatalf("Failed to unmarshal subscription data: %v", err)
	}
	var success struct {
		Presence struct {
			IDs   []string                   `json:"ids"`
			Hash  map[string]json.RawMessage `json:"hash"`
			Count int                        `json:"count"`
		} `json:"presence"`
	}
	if err := json.Unmarshal([]byte(dataStr), &success); err != nil {
		t.Fatalf("Failed to parse subscription data: %v", err)
	}

	if success.Presence.Count != 1 || len(success.Presence.IDs) != 1 || success.Presence.IDs[0] != "42" {
		t.Fatalf("Presence = %+v, want one member with user_id 42", success.Presence)
	}
	if got := string(success.Presence.Hash["42"]); got != `{"name":"Jane"}` {
		t.Errorf("user_info = %s, want {\"name\":\"Jane\"}", got)
	}
}

func TestSubscribeAfterAppRemovedReturnsError(t *testing.T) {
	ts, s, _, appKey, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := ws.ReadMessage(); err != nil {
		t.Fatalf("Failed to read connection_established: %v", err)
	}

	// Simulate a hot-reload that removed the app while the socket stayed open.
	if err := s.configManager.DeleteApp("test-app"); err != nil {
		t.Fatalf("Failed to delete app: %v", err)
	}

	subEvent := `{"event":"pusher:subscribe","data":{"channel":"my-channel"}}`
	if err := ws.WriteMessage(websocket.TextMessage, []byte(subEvent)); err != nil {
		t.Fatalf("Failed to write subscribe: %v", err)
	}

	_, payload, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("Failed to read error response: %v", err)
	}

	var event PusherEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatalf("Failed to unmarshal response: %v", err)
	}
	if event.Event != "pusher:error" {
		t.Fatalf("Expected pusher:error, got %q", event.Event)
	}
	requireErrorCode(t, event.Data, errorCodeApplicationNotFound)
}

func generateTestAuth(appKey, appSecret, socketID, channel string) string {
	toSign := fmt.Sprintf("%s:%s", socketID, channel)
	mac := hmac.New(sha256.New, []byte(appSecret))
	mac.Write([]byte(toSign))
	signature := hex.EncodeToString(mac.Sum(nil))
	return fmt.Sprintf("%s:%s", appKey, signature)
}

func generateTestPresenceAuth(appKey, appSecret, socketID, channel, channelData string) string {
	toSign := fmt.Sprintf("%s:%s:%s", socketID, channel, channelData)
	mac := hmac.New(sha256.New, []byte(appSecret))
	mac.Write([]byte(toSign))
	signature := hex.EncodeToString(mac.Sum(nil))
	return fmt.Sprintf("%s:%s", appKey, signature)
}

func TestWebSocketOriginValidation(t *testing.T) {
	appID1 := "test-app-1"
	appKey1 := "test-key-1"
	appSecret1 := "test-secret-1"

	appID2 := "test-app-2"
	appKey2 := "test-key-2"
	appSecret2 := "test-secret-2"

	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:          appID1,
				AppKey:         appKey1,
				AppSecret:      appSecret1,
				AllowedOrigins: []string{"http://localhost:3000", "https://example.com"},
			},
			{
				AppID:          appID2,
				AppKey:         appKey2,
				AppSecret:      appSecret2,
				AllowedOrigins: []string{"*"},
			},
			{
				AppID:     "test-app-3",
				AppKey:    "test-key-3",
				AppSecret: "test-secret-3",
				// AllowedOrigins omitted
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	server := NewServer(globalHub, config.NewManagerFromConfig(cfg))

	mux := http.NewServeMux()
	mux.HandleFunc("/app/", func(w http.ResponseWriter, r *http.Request) {
		pathAppKey := strings.TrimPrefix(r.URL.Path, "/app/")
		server.HandleWebSocket(w, r, pathAppKey)
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	// Test app1 with valid origin
	ws, resp, err := connectWebSocketWithOrigin(ts, appKey1, "http://localhost:3000")
	if err != nil {
		t.Fatalf("Expected connection to succeed with valid origin, got error: %v", err)
	}
	ws.Close()

	// Test app1 with another valid origin
	ws, resp, err = connectWebSocketWithOrigin(ts, appKey1, "https://example.com")
	if err != nil {
		t.Fatalf("Expected connection to succeed with valid origin, got error: %v", err)
	}
	ws.Close()

	// Origins are matched case-insensitively and tolerate a trailing slash
	// from non-browser clients.
	ws, resp, err = connectWebSocketWithOrigin(ts, appKey1, "HTTPS://EXAMPLE.COM/")
	if err != nil {
		t.Fatalf("Expected connection to succeed with a normalized origin, got error: %v", err)
	}
	ws.Close()

	// Test app1 with invalid origin
	_, resp, err = connectWebSocketWithOrigin(ts, appKey1, "http://malicious.com")
	if err == nil {
		t.Fatalf("Expected connection to fail with invalid origin")
	}
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("Expected status %d for invalid origin, got %d", http.StatusForbidden, resp.StatusCode)
	}

	// Test app2 with any origin
	ws, resp, err = connectWebSocketWithOrigin(ts, appKey2, "http://malicious.com")
	if err != nil {
		t.Fatalf("Expected connection to succeed with * origin, got error: %v", err)
	}
	ws.Close()

	// Test app3 with no allowed origins config (should allow all)
	ws, resp, err = connectWebSocketWithOrigin(ts, "test-key-3", "http://malicious.com")
	if err != nil {
		t.Fatalf("Expected connection to succeed with no origins configured, got error: %v", err)
	}
	ws.Close()

	// Test no origin header (should allow)
	ws, resp, err = connectWebSocket(ts, appKey1)
	if err != nil {
		t.Fatalf("Expected connection to succeed with no origin header, got error: %v", err)
	}
	ws.Close()

	// Protocol errors are reported through the WebSocket close code, but the
	// app's origin policy must still be enforced before upgrading.
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	noProtocolURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/app/" + appKey1 + "?client=test&version=1.0.0"
	_, resp, err = dialer.Dial(noProtocolURL, http.Header{"Origin": []string{"http://malicious.com"}})
	if err == nil {
		t.Fatal("Expected connection to fail with invalid origin on protocol error")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("Expected status %d for invalid origin on protocol error, got %v", http.StatusForbidden, resp)
	}

	// Without an origin header the upgrade succeeds and the missing protocol
	// is reported through close code 4008.
	ws, _, err = dialer.Dial(noProtocolURL, nil)
	if err != nil {
		t.Fatalf("Expected upgrade for protocol error without origin, got error: %v", err)
	}
	defer ws.Close()
	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = ws.ReadMessage()
	if !websocket.IsCloseError(err, errorCodeNoProtocolVersion) {
		t.Fatalf("Expected close code %d for missing protocol, got %v", errorCodeNoProtocolVersion, err)
	}
}

// requireErrorCode decodes a pusher:error data payload and asserts that it
// contains the expected numeric protocol error code.
func requireErrorCode(t *testing.T, data json.RawMessage, want int) {
	t.Helper()

	var dataStr string
	if err := json.Unmarshal(data, &dataStr); err != nil {
		t.Fatalf("expected string-encoded error data, got %s: %v", data, err)
	}

	var payload struct {
		Code *int `json:"code"`
	}
	if err := json.Unmarshal([]byte(dataStr), &payload); err != nil {
		t.Fatalf("failed to decode error data: %v", err)
	}

	if payload.Code == nil {
		t.Fatalf("error payload has no numeric code: %s", dataStr)
	}
	if *payload.Code != want {
		t.Fatalf("error code = %d, want %d", *payload.Code, want)
	}
}

func TestSubscribeChannelLimitPerConnection(t *testing.T) {
	ts, _, _, appKey, _ := setupTestServer()
	defer ts.Close()

	ws, _, err := connectWebSocket(ts, appKey)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer ws.Close()

	ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := ws.ReadMessage(); err != nil {
		t.Fatalf("Failed to read connection_established: %v", err)
	}

	readEvent := func() struct {
		Event   string          `json:"event"`
		Data    json.RawMessage `json:"data"`
		Channel string          `json:"channel"`
	} {
		t.Helper()
		_, payload, err := ws.ReadMessage()
		if err != nil {
			t.Fatalf("Failed to read response: %v", err)
		}
		var event struct {
			Event   string          `json:"event"`
			Data    json.RawMessage `json:"data"`
			Channel string          `json:"channel"`
		}
		if err := json.Unmarshal(payload, &event); err != nil {
			t.Fatalf("Failed to unmarshal response: %v", err)
		}
		return event
	}

	for i := 0; i < core.MaxChannelsPerConnection; i++ {
		message := fmt.Sprintf(`{"event":"pusher:subscribe","data":{"channel":"ch-%d"}}`, i)
		if err := ws.WriteMessage(websocket.TextMessage, []byte(message)); err != nil {
			t.Fatalf("Failed to write subscribe: %v", err)
		}
		if event := readEvent(); event.Event != "pusher_internal:subscription_succeeded" {
			t.Fatalf("Subscribe %d failed: %s", i, event.Event)
		}
	}

	message := `{"event":"pusher:subscribe","data":{"channel":"ch-over-limit"}}`
	if err := ws.WriteMessage(websocket.TextMessage, []byte(message)); err != nil {
		t.Fatalf("Failed to write final subscribe: %v", err)
	}
	event := readEvent()
	if event.Event != "pusher:error" {
		t.Fatalf("Expected pusher:error when the channel limit is hit, got %q", event.Event)
	}
	var dataStr string
	if err := json.Unmarshal(event.Data, &dataStr); err != nil {
		t.Fatalf("Failed to unmarshal error data: %v", err)
	}
	if !strings.Contains(dataStr, "Too many channels") {
		t.Errorf("Expected a channel-limit error, got %s", dataStr)
	}
}

func TestClientEventRejectionsSendError(t *testing.T) {
	manager := config.NewManagerFromConfig(&config.Config{
		Apps: []config.AppConfig{{AppID: "test-app", AppKey: "test-key", AppSecret: "test-secret"}},
	})
	hub := core.NewGlobalHub(nil, nil)
	s := NewServer(hub, manager)
	appHub := hub.GetOrCreateAppHub("test-app")

	tests := []struct {
		name  string
		event PusherEvent
		want  string
	}{
		{
			name:  "missing client prefix",
			event: PusherEvent{Event: "typing", Channel: "private-room", Data: json.RawMessage(`{}`)},
			want:  "prefixed with client-",
		},
		{
			name:  "event name too long",
			event: PusherEvent{Event: "client-" + strings.Repeat("a", 194), Channel: "private-room", Data: json.RawMessage(`{}`)},
			want:  "too long",
		},
		{
			name:  "invalid channel name",
			event: PusherEvent{Event: "client-typing", Channel: "bad channel!", Data: json.RawMessage(`{}`)},
			want:  "Invalid channel name",
		},
		{
			name:  "public channel",
			event: PusherEvent{Event: "client-typing", Channel: "public-room", Data: json.RawMessage(`{}`)},
			want:  "private or presence",
		},
		{
			name:  "unsubscribed private channel",
			event: PusherEvent{Event: "client-typing", Channel: "private-room", Data: json.RawMessage(`{}`)},
			want:  "require a subscription",
		},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := core.NewClient(appHub, nil, fmt.Sprintf("9.%d", i))
			appHub.RegisterClient(client)

			s.handleClientEvent(client, tc.event)

			select {
			case frame := <-client.Send:
				var event struct {
					Event string          `json:"event"`
					Data  json.RawMessage `json:"data"`
				}
				if err := json.Unmarshal(frame, &event); err != nil {
					t.Fatalf("Failed to unmarshal error event: %v", err)
				}
				if event.Event != "pusher:error" {
					t.Fatalf("Expected pusher:error, got %q", event.Event)
				}
				var dataStr string
				if err := json.Unmarshal(event.Data, &dataStr); err != nil {
					t.Fatalf("Failed to unmarshal error data: %v", err)
				}
				if !strings.Contains(dataStr, tc.want) {
					t.Fatalf("Error %q does not contain %q", dataStr, tc.want)
				}
			default:
				t.Fatal("Expected a pusher:error response")
			}
		})
	}
}

func TestUnknownConnectionEventIsIgnored(t *testing.T) {
	manager := config.NewManagerFromConfig(&config.Config{
		Apps: []config.AppConfig{{AppID: "test-app", AppKey: "test-key", AppSecret: "test-secret"}},
	})
	hub := core.NewGlobalHub(nil, nil)
	s := NewServer(hub, manager)
	appHub := hub.GetOrCreateAppHub("test-app")
	client := core.NewClient(appHub, nil, "9.0")
	appHub.RegisterClient(client)

	s.handleClientEvent(client, PusherEvent{Event: "totally-unknown", Data: json.RawMessage(`{"x":1}`)})

	select {
	case frame := <-client.Send:
		t.Fatalf("Expected no response for a connection-level unknown event, got %s", frame)
	default:
	}
}

func TestClientEventRateLimit(t *testing.T) {
	manager := config.NewManagerFromConfig(&config.Config{
		Apps: []config.AppConfig{{AppID: "test-app", AppKey: "test-key", AppSecret: "test-secret"}},
	})
	hub := core.NewGlobalHub(nil, nil)
	s := NewServer(hub, manager)

	appHub := hub.GetOrCreateAppHub("test-app")
	client := core.NewClient(appHub, nil, "1.1")
	appHub.RegisterClient(client)
	appHub.TrySubscribeWithAck(client, "private-limited", nil, nil)

	// The sender is excluded from its own broadcast, so use a second client
	// to observe which events actually made it through.
	receiver := core.NewClient(appHub, nil, "1.2")
	appHub.RegisterClient(receiver)
	appHub.TrySubscribeWithAck(receiver, "private-limited", nil, nil)

	event := PusherEvent{
		Event:   "client-typing",
		Channel: "private-limited",
		Data:    json.RawMessage(`{}`),
	}
	for i := 0; i < core.ClientEventLimit+1; i++ {
		s.handleClientEvent(client, event)
	}

	if got := len(receiver.Send); got != core.ClientEventLimit {
		t.Errorf("Expected %d events to be forwarded, got %d", core.ClientEventLimit, got)
	}
	if client.ClientEventCount != core.ClientEventLimit+1 {
		t.Errorf("Expected the rate counter to include the dropped event, got %d", client.ClientEventCount)
	}
}
