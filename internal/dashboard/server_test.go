package dashboard

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kast/internal/config"
	"kast/internal/core"
)

func newDashboardTestServer() *Server {
	cfg := &config.Config{
		AdminToken: "secret-token-123456",
		Apps: []config.AppConfig{
			{AppID: "app1", AppKey: "key1", AppSecret: "secret1"},
		},
	}
	return NewServer(NewObserver(), config.NewManagerFromConfig(cfg), core.NewGlobalHub(nil, nil))
}

func TestWebSocketTicketFlow(t *testing.T) {
	s := newDashboardTestServer()

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/ticket", nil)
	req.Header.Set("Authorization", "Bearer secret-token-123456")
	s.handleTicket(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("Expected 201 for ticket issuance, got %d", rr.Code)
	}

	var body struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil || body.Ticket == "" {
		t.Fatalf("Expected a ticket in the response, got: %s", rr.Body.String())
	}

	// A ticket authorizes the WebSocket request...
	wsReq := httptest.NewRequest(http.MethodGet, "/ws?app_id=app1&ticket="+body.Ticket, nil)
	if s.authorizeWebSocket(wsReq, s.configManager.GetConfig()) != authAllowed {
		t.Fatal("Expected a fresh ticket to authorize the WebSocket request")
	}

	// ...exactly once.
	if s.authorizeWebSocket(wsReq, s.configManager.GetConfig()) != authRejected {
		t.Fatal("Expected a used ticket to be rejected on a second attempt")
	}
}

func TestWebSocketTicketExpiry(t *testing.T) {
	s := newDashboardTestServer()

	s.ticketsMu.Lock()
	s.tickets["expired-ticket"] = wsTicket{expiresAt: time.Now().Add(-time.Second), tokenDone: s.configManager.GetConfig().AdminTokenDone()}
	s.ticketsMu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/ws?app_id=app1&ticket=expired-ticket", nil)
	if s.authorizeWebSocket(req, s.configManager.GetConfig()) != authRejected {
		t.Fatal("Expected an expired ticket to be rejected")
	}
}

func TestWebSocketRejectsQueryToken(t *testing.T) {
	s := newDashboardTestServer()

	// The long-lived token must never be accepted in a URL: access logs and
	// browser history would leak it. Tickets are the only browser credential.
	if req := httptest.NewRequest(http.MethodGet, "/ws?app_id=app1&token=secret-token", nil); s.authorizeWebSocket(req, s.configManager.GetConfig()) != authRejected {
		t.Error("Expected the admin token in the query string to be rejected")
	}
	if req := httptest.NewRequest(http.MethodGet, "/ws?app_id=app1&token=wrong-token", nil); s.authorizeWebSocket(req, s.configManager.GetConfig()) != authRejected {
		t.Error("Expected a wrong token in the query string to be rejected")
	}
	if req := httptest.NewRequest(http.MethodGet, "/ws?app_id=app1", nil); s.authorizeWebSocket(req, s.configManager.GetConfig()) != authRejected {
		t.Error("Expected a request with no credentials to be rejected")
	}

	// A Bearer header remains available to non-browser clients.
	req := httptest.NewRequest(http.MethodGet, "/ws?app_id=app1", nil)
	req.Header.Set("Authorization", "Bearer secret-token-123456")
	if s.authorizeWebSocket(req, s.configManager.GetConfig()) != authAllowed {
		t.Error("Expected a Bearer token to authorize the request")
	}
}

func TestWebSocketBearerAttemptsAreThrottled(t *testing.T) {
	s := newDashboardTestServer()

	for i := 0; i < authMaxFailures; i++ {
		req := httptest.NewRequest(http.MethodGet, "/ws?app_id=app1", nil)
		req.Header.Set("Authorization", "Bearer wrong-token")
		if got := s.authorizeWebSocket(req, s.configManager.GetConfig()); got != authRejected {
			t.Fatalf("Attempt %d: expected unauthorized, got %v", i+1, got)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/ws?app_id=app1", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	if got := s.authorizeWebSocket(req, s.configManager.GetConfig()); got != authLockedOut {
		t.Fatalf("Expected the WebSocket path to honor the lockout, got %v", got)
	}

	// Even the correct token is refused while the lockout is active.
	req = httptest.NewRequest(http.MethodGet, "/ws?app_id=app1", nil)
	req.Header.Set("Authorization", "Bearer secret-token-123456")
	if got := s.authorizeWebSocket(req, s.configManager.GetConfig()); got != authLockedOut {
		t.Fatalf("Expected the correct token to be refused during lockout, got %v", got)
	}
}

func TestClientIPTrustsForwardedForOnlyFromProxy(t *testing.T) {
	cfg := &config.Config{
		AdminToken:     "secret-token",
		TrustedProxies: []string{"10.0.0.1", "192.0.2.0/24"},
	}
	s := NewServer(NewObserver(), config.NewManagerFromConfig(cfg), core.NewGlobalHub(nil, nil))

	tests := []struct {
		name       string
		remoteAddr string
		xff        string
		want       string
	}{
		{"direct client ignores XFF", "198.51.100.5:1234", "203.0.113.9", "198.51.100.5"},
		{"trusted proxy uses XFF", "10.0.0.1:1234", "203.0.113.9", "203.0.113.9"},
		{"rightmost untrusted in chain", "10.0.0.1:1234", "1.2.3.4, 198.51.100.7", "198.51.100.7"},
		{"skips trusted proxies", "10.0.0.1:1234", "203.0.113.9, 192.0.2.7", "203.0.113.9"},
		{"malformed XFF falls back to peer", "10.0.0.1:1234", "not-an-ip", "10.0.0.1"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/apps", nil)
			req.RemoteAddr = tc.remoteAddr
			req.Header.Set("X-Forwarded-For", tc.xff)
			if got := s.clientIP(req); got != tc.want {
				t.Errorf("clientIP() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAuthThrottleLocksAfterFailures(t *testing.T) {
	guard := newAuthThrottle()
	const expected = "valid-admin-token"
	for i := 0; i < authMaxFailures; i++ {
		if got := guard.authorize("192.0.2.10", "wrong", expected); got != authRejected {
			t.Fatalf("Attempt %d: got %v, want authRejected", i+1, got)
		}
	}
	if got := guard.authorize("192.0.2.10", "wrong", expected); got != authLockedOut {
		t.Errorf("Expected the IP to be locked after repeated failures, got %v", got)
	}
	if got := guard.authorize("192.0.2.11", expected, expected); got != authAllowed {
		t.Errorf("Other IPs must not be affected, got %v", got)
	}
}

func TestSecurityHeaders(t *testing.T) {
	handler := securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/admin", nil))

	for header, want := range map[string]string{
		"X-Content-Type-Options":       "nosniff",
		"X-Frame-Options":              "DENY",
		"Referrer-Policy":              "no-referrer",
		"Content-Security-Policy":      "default-src 'self'",
		"Cross-Origin-Resource-Policy": "same-origin",
	} {
		got := rr.Header().Get(header)
		if want == "default-src 'self'" {
			if !strings.Contains(got, want) {
				t.Errorf("%s = %q, want it to contain %q", header, got, want)
			}
			continue
		}
		if got != want {
			t.Errorf("%s = %q, want %q", header, got, want)
		}
	}
	if csp := rr.Header().Get("Content-Security-Policy"); strings.Contains(csp, "fonts.googleapis.com") {
		t.Errorf("CSP must not allow third-party font hosts: %s", csp)
	}
}

func TestHealthOmitsDeploymentDetails(t *testing.T) {
	cfg := &config.Config{
		AdminToken: "secret-token-123456",
		Port:       "6001",
		Host:       "https://internal.example.com",
		Apps:       []config.AppConfig{{AppID: "app1", AppKey: "key1", AppSecret: "secret1"}},
	}
	s := NewServer(NewObserver(), config.NewManagerFromConfig(cfg), core.NewGlobalHub(nil, nil))

	rr := httptest.NewRecorder()
	s.handleHealth(rr, httptest.NewRequest(http.MethodGet, "/api/health", nil))

	body := rr.Body.String()
	if !strings.Contains(body, `"status":"online"`) || !strings.Contains(body, `"apps_count":1`) {
		t.Errorf("Unexpected health body: %s", body)
	}
	if strings.Contains(body, "6001") || strings.Contains(body, "internal.example.com") {
		t.Errorf("Health endpoint leaked deployment details: %s", body)
	}
}

func TestAppErrorStatus(t *testing.T) {
	if got := appErrorStatus(config.ErrAppExists); got != http.StatusConflict {
		t.Errorf("Expected 409 for ErrAppExists, got %d", got)
	}
	if got := appErrorStatus(config.ErrAppInvalid); got != http.StatusBadRequest {
		t.Errorf("Expected 400 for ErrAppInvalid, got %d", got)
	}
	if got := appErrorStatus(config.ErrAppNotFound); got != http.StatusNotFound {
		t.Errorf("Expected 404 for ErrAppNotFound, got %d", got)
	}
	if got := appErrorStatus(nil); got != http.StatusInternalServerError {
		t.Errorf("Expected 500 for unknown errors, got %d", got)
	}
}

func newDiskDashboardTestServer(t *testing.T) *Server {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	initial := []byte("port: \"6001\"\nhost: \"https://pusher.example.com\"\nadmin_token: \"secret-token-123456\"\napps:\n  - app_id: \"app1\"\n    app_key: \"key1\"\n    app_secret: \"secret1\"\n")
	if err := os.WriteFile(cfgPath, initial, 0600); err != nil {
		t.Fatalf("Failed to write config: %v", err)
	}
	mgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("Failed to load config: %v", err)
	}
	return NewServer(NewObserver(), mgr, core.NewGlobalHub(nil, nil))
}

func TestDashboardAuthMiddleware(t *testing.T) {
	s := newDashboardTestServer()
	h, err := s.Handler()
	if err != nil {
		t.Fatalf("handler() failed: %v", err)
	}

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/apps", nil))
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("Expected 401 without token, got %d", rr.Code)
	}

	for i := 0; i < authMaxFailures; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/apps", nil)
		req.RemoteAddr = "198.51.100.5:1234"
		req.Header.Set("Authorization", "Bearer wrong")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("Expected 401 on attempt %d, got %d", i+1, rec.Code)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/api/apps", nil)
	req.RemoteAddr = "198.51.100.5:1234"
	req.Header.Set("Authorization", "Bearer secret-token-123456")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("Expected 429 after lockout, got %d", rec.Code)
	}

	emptyCfgServer := NewServer(NewObserver(), config.NewManagerFromConfig(&config.Config{}), core.NewGlobalHub(nil, nil))
	hEmpty, err := emptyCfgServer.Handler()
	if err != nil {
		t.Fatalf("handler() failed: %v", err)
	}
	recEmpty := httptest.NewRecorder()
	hEmpty.ServeHTTP(recEmpty, httptest.NewRequest(http.MethodGet, "/api/apps", nil))
	if recEmpty.Code != http.StatusServiceUnavailable {
		t.Fatalf("Expected 503 when admin_token is empty, got %d", recEmpty.Code)
	}
}

func TestDashboardAppsCRUDAndTrigger(t *testing.T) {
	s := newDiskDashboardTestServer(t)
	h, err := s.Handler()
	if err != nil {
		t.Fatalf("handler() failed: %v", err)
	}

	doReq := func(method, path string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Authorization", "Bearer secret-token-123456")
		req.Header.Set("Content-Type", "application/json")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}

	rr := doReq(http.MethodGet, "/api/apps", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /api/apps status = %d, want 200", rr.Code)
	}
	var listResp struct {
		Host string                   `json:"host"`
		Apps []map[string]interface{} `json:"apps"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("Invalid GET /api/apps JSON: %v", err)
	}
	if listResp.Host != "https://pusher.example.com" || len(listResp.Apps) != 1 {
		t.Fatalf("Unexpected GET /api/apps payload: %+v", listResp)
	}
	if _, hasName := listResp.Apps[0]["name"]; hasName {
		t.Fatalf("Expected name field to be omitted")
	}
	if _, hasHost := listResp.Apps[0]["host"]; hasHost {
		t.Fatalf("Expected per-app host field to be omitted")
	}

	rrCreate := doReq(http.MethodPost, "/api/apps", map[string]any{
		"app_id":             "app2",
		"subscription_count": true,
		"max_connections":    5,
	})
	if rrCreate.Code != http.StatusCreated {
		t.Fatalf("POST /api/apps status = %d, body = %s", rrCreate.Code, rrCreate.Body.String())
	}
	if created := s.configManager.GetAppByID("app2"); created == nil || !created.SubscriptionCount || created.MaxConnections != 5 {
		t.Fatalf("Expected app2 to enable subscription_count and set max_connections, got %+v", created)
	}

	rrUpdate := doReq(http.MethodPut, "/api/apps", map[string]any{
		"app_id":             "app2",
		"allowed_origins":    []string{"https://example.com"},
		"webhooks":           []string{},
		"subscription_count": false,
		"max_connections":    10,
	})
	if rrUpdate.Code != http.StatusOK {
		t.Fatalf("PUT /api/apps status = %d, body = %s", rrUpdate.Code, rrUpdate.Body.String())
	}
	if updated := s.configManager.GetAppByID("app2"); updated == nil || updated.SubscriptionCount || updated.MaxConnections != 10 {
		t.Fatalf("Expected app2 to disable subscription_count and update max_connections, got %+v", updated)
	}

	rrNegative := doReq(http.MethodPut, "/api/apps", map[string]any{
		"app_id":          "app2",
		"max_connections": -1,
	})
	if rrNegative.Code != http.StatusBadRequest {
		t.Fatalf("PUT /api/apps with negative max_connections status = %d, want 400", rrNegative.Code)
	}

	rrTrig := doReq(http.MethodPost, "/api/trigger", map[string]any{
		"app_id":  "app2",
		"channel": "news",
		"event":   "update",
		"data":    map[string]string{"msg": "hi"},
	})
	if rrTrig.Code != http.StatusOK {
		t.Fatalf("POST /api/trigger status = %d, body = %s", rrTrig.Code, rrTrig.Body.String())
	}

	rrTrigReserved := doReq(http.MethodPost, "/api/trigger", map[string]any{
		"app_id":  "app2",
		"channel": "news",
		"event":   "pusher:connection_established",
	})
	if rrTrigReserved.Code != http.StatusBadRequest {
		t.Fatalf("POST /api/trigger with a reserved event name status = %d, want 400", rrTrigReserved.Code)
	}

	rrTrigMissing := doReq(http.MethodPost, "/api/trigger", map[string]any{
		"app_id":  "unknown",
		"channel": "news",
		"event":   "update",
	})
	if rrTrigMissing.Code != http.StatusNotFound {
		t.Fatalf("Expected 404 for unknown app trigger, got %d", rrTrigMissing.Code)
	}

	rrDelete := doReq(http.MethodDelete, "/api/apps", map[string]string{"app_id": "app2"})
	if rrDelete.Code != http.StatusOK {
		t.Fatalf("DELETE /api/apps status = %d, body = %s", rrDelete.Code, rrDelete.Body.String())
	}
	if s.configManager.GetAppByID("app2") != nil {
		t.Fatal("Expected app2 to be deleted")
	}
}
