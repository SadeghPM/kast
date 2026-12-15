package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kast/internal/config"
	"kast/internal/core"
)

func newTestDispatcher() *Dispatcher {
	return NewDispatcher(config.NewManagerFromConfig(&config.Config{}), core.NoopDebugNotifier{})
}

func TestClientDoesNotFollowRedirects(t *testing.T) {
	d := newTestDispatcher()
	req, err := http.NewRequest(http.MethodPost, "https://example.com/hook", nil)
	if err != nil {
		t.Fatalf("Failed to build request: %v", err)
	}
	if err := d.client.CheckRedirect(req, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Fatalf("Expected redirects to be disabled, got %v", err)
	}
}

func TestClientRefusesPrivateDestinations(t *testing.T) {
	d := newTestDispatcher()
	transport, ok := d.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Unexpected transport type %T", d.client.Transport)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, addr := range []string{"127.0.0.1:80", "localhost:80", "10.0.0.1:80", "[::1]:80"} {
		conn, err := transport.DialContext(ctx, "tcp", addr)
		if conn != nil {
			conn.Close()
		}
		if err == nil {
			t.Errorf("Expected dial to %s to be refused", addr)
		}
	}
}

func TestClientAllowsConfiguredWebhookDestinations(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()

	d := NewDispatcher(config.NewManagerFromConfig(&config.Config{
		WebhookAllowlist: []string{"127.0.0.1", "localhost"},
	}), core.NoopDebugNotifier{})
	transport, ok := d.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Unexpected transport type %T", d.client.Transport)
	}

	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatalf("Failed to split test server address: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, host := range []string{"127.0.0.1", "localhost"} {
		conn, err := transport.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
		if err != nil {
			t.Errorf("Expected allowlisted dial to %s to succeed, got %v", host, err)
			continue
		}
		conn.Close()
	}
}

func TestClientAllowsLoopbackWhenOptedIn(t *testing.T) {
	previous := config.AllowLoopbackWebhooks
	config.AllowLoopbackWebhooks = true
	t.Cleanup(func() { config.AllowLoopbackWebhooks = previous })

	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()

	d := NewDispatcher(config.NewManagerFromConfig(&config.Config{}), core.NoopDebugNotifier{})
	transport, ok := d.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Unexpected transport type %T", d.client.Transport)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := transport.DialContext(ctx, "tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatalf("Expected loopback dial with -allow-local-webhooks to succeed, got %v", err)
	}
	conn.Close()
}

type recordingDebugger struct {
	hasSubs bool
	mu      sync.Mutex
	events  []string
}

func (r *recordingDebugger) Notify(appID, eventType, socketID, channel, event, data string) {
	r.mu.Lock()
	r.events = append(r.events, eventType)
	r.mu.Unlock()
}

func (r *recordingDebugger) HasSubscribers(appID string) bool {
	return r.hasSubs
}

func TestDispatcherOrderedDeliveryAndSignature(t *testing.T) {
	var mu sync.Mutex
	var received []string
	var signatures []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var payload WebhookPayload
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Errorf("Invalid webhook JSON: %v", err)
		}
		mu.Lock()
		for _, ev := range payload.Events {
			received = append(received, ev.Channel)
		}
		signatures = append(signatures, r.Header.Get("X-Pusher-Signature"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := &config.Config{
		Apps: []config.AppConfig{{
			AppID:     "app1",
			AppKey:    "key1",
			AppSecret: "secret1",
			Webhooks:  []string{srv.URL},
		}},
	}
	dbg := &recordingDebugger{hasSubs: true}
	d := NewDispatcher(config.NewManagerFromConfig(cfg), dbg)
	d.client = srv.Client()
	d.retryBaseDelay = time.Millisecond

	for _, ch := range []string{"ch-1", "ch-2", "ch-3"} {
		d.Dispatch("app1", []core.WebhookEvent{{Name: "channel_occupied", Channel: ch}})
	}
	d.inFlight.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 3 || received[0] != "ch-1" || received[1] != "ch-2" || received[2] != "ch-3" {
		t.Fatalf("Expected ordered delivery [ch-1 ch-2 ch-3], got %v", received)
	}
	for _, sig := range signatures {
		if sig == "" {
			t.Fatal("Expected non-empty X-Pusher-Signature")
		}
	}
	if len(dbg.events) != 3 {
		t.Fatalf("Expected 3 debug notifications, got %d", len(dbg.events))
	}
}

func TestDispatcherRetriesOnServerErrorAndSkipsRetryOnClientError(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n < 3 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := &config.Config{
		Apps: []config.AppConfig{{
			AppID:     "app1",
			AppKey:    "key1",
			AppSecret: "secret1",
			Webhooks:  []string{srv.URL},
		}},
	}
	d := NewDispatcher(config.NewManagerFromConfig(cfg), core.NoopDebugNotifier{})
	d.client = srv.Client()
	d.retryBaseDelay = time.Millisecond

	d.Dispatch("app1", []core.WebhookEvent{{Name: "channel_occupied", Channel: "ch-retry"}})
	d.inFlight.Wait()

	if got := attempts.Load(); got != 3 {
		t.Fatalf("Expected 3 attempts on 500 responses, got %d", got)
	}

	var clientErrAttempts atomic.Int32
	srv400 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientErrAttempts.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv400.Close()

	cfg2 := &config.Config{
		Apps: []config.AppConfig{{
			AppID:     "app2",
			AppKey:    "key2",
			AppSecret: "secret2",
			Webhooks:  []string{srv400.URL},
		}},
	}
	d2 := NewDispatcher(config.NewManagerFromConfig(cfg2), core.NoopDebugNotifier{})
	d2.client = srv400.Client()
	d2.retryBaseDelay = time.Millisecond

	d2.Dispatch("app2", []core.WebhookEvent{{Name: "channel_occupied", Channel: "ch-400"}})
	d2.inFlight.Wait()

	if got := clientErrAttempts.Load(); got != 1 {
		t.Fatalf("Expected 1 attempt on 400 response, got %d", got)
	}
}
