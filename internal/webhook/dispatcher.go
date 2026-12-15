package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"kast/internal/config"
	"kast/internal/core"
)

var _ core.WebhookDispatcher = (*Dispatcher)(nil)

type WebhookPayload struct {
	TimeMs int64               `json:"time_ms"`
	Events []core.WebhookEvent `json:"events"`
}

const (
	maxWebhookQueue = 256
	maxWebhookTries = 3
)

type webhookTask struct {
	url      string
	appKey   string
	appID    string
	appDone  <-chan struct{}
	delivery *webhookDelivery
}

// A dispatch can fan out to several workers. Encode and sign it once, in the
// worker, so a channel mutation never does JSON or HMAC work under its lock.
type webhookDelivery struct {
	payload   WebhookPayload
	secret    string
	once      sync.Once
	body      []byte
	signature string
	err       error
}

func (d *webhookDelivery) encode() error {
	d.once.Do(func() {
		d.body, d.err = json.Marshal(d.payload)
		if d.err == nil {
			d.signature = core.SignHMACSHA256Hex(d.secret, d.body)
		}
	})
	return d.err
}

type queueKey struct {
	appID   string
	url     string
	appDone <-chan struct{}
}

type appQueue struct {
	tasks   []webhookTask
	running bool
}

type Dispatcher struct {
	configManager  *config.Manager
	client         *http.Client
	Debugger       core.DebugNotifier
	retryBaseDelay time.Duration

	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	closed   bool
	queues   map[queueKey]*appQueue
	inFlight sync.WaitGroup
}

func NewDispatcher(manager *config.Manager, debugger core.DebugNotifier) *Dispatcher {
	if debugger == nil {
		debugger = core.NoopDebugNotifier{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Dispatcher{
		configManager:  manager,
		client:         newSafeClientForManager(manager),
		Debugger:       debugger,
		retryBaseDelay: 200 * time.Millisecond,
		ctx:            ctx,
		cancel:         cancel,
		queues:         make(map[queueKey]*appQueue),
	}
}

// newSafeClient builds a client with the default webhook policy. It is kept
// for callers that only need the built-in blocked ranges.
func newSafeClient() *http.Client {
	return newSafeClientForManager(nil)
}

// newSafeClientForManager builds an HTTP client that cannot be used for blind
// SSRF: redirects are not followed, and every dial re-resolves the destination
// and applies the configured webhook policy. Only addresses that are public or
// explicitly allowed by webhook_allowlist/-allow-local-webhooks are dialed.
// Resolving again at dial time (instead of trusting config validation) also
// defeats DNS rebinding.
func newSafeClientForManager(manager *config.Manager) *http.Client {
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			policy, err := config.NewWebhookPolicy(nil, config.AllowLoopbackWebhooks)
			if manager != nil {
				policy, err = manager.WebhookPolicy()
			}
			if err != nil {
				return nil, fmt.Errorf("invalid webhook_allowlist: %w", err)
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, err
			}
			if len(ips) == 0 {
				return nil, fmt.Errorf("no addresses for %q", host)
			}
			for _, ip := range ips {
				if policy.IsBlocked(host, ip.IP) {
					return nil, fmt.Errorf("webhook destination %q resolves to a disallowed address; add it to webhook_allowlist to permit it", host)
				}
			}
			// Dialing a resolved IP keeps the original hostname for TLS SNI
			// (http.Transport derives ServerName from the request URL). Try
			// each address in turn so one unreachable record does not fail
			// delivery when another would work.
			var lastErr error
			for _, ip := range ips {
				conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.IP.String(), port))
				if err == nil {
					return conn, nil
				}
				lastErr = err
			}
			return nil, lastErr
		},
		TLSHandshakeTimeout: 5 * time.Second,
		IdleConnTimeout:     30 * time.Second,
	}
	return &http.Client{
		Timeout: 5 * time.Second,
		// A trusted URL must not be able to redirect us to an internal host.
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Transport: transport,
	}
}

func (d *Dispatcher) Dispatch(appID string, events []core.WebhookEvent) {
	appCfg := d.configManager.GetAppByID(appID)
	if appCfg == nil || len(appCfg.Webhooks) == 0 {
		return
	}

	if len(events) == 0 {
		return
	}

	delivery := &webhookDelivery{
		payload: WebhookPayload{
			TimeMs: time.Now().UnixMilli(),
			Events: slices.Clone(events),
		},
		secret: appCfg.AppSecret,
	}

	seen := make(map[string]struct{}, len(appCfg.Webhooks))
	for _, webhookURL := range appCfg.Webhooks {
		if _, exists := seen[webhookURL]; exists {
			continue
		}
		seen[webhookURL] = struct{}{}
		d.enqueue(webhookTask{
			url:      webhookURL,
			appKey:   appCfg.AppKey,
			appID:    appID,
			appDone:  appCfg.Done(),
			delivery: delivery,
		})
	}
}

func (d *Dispatcher) enqueue(task webhookTask) {
	key := queueKey{appID: task.appID, url: task.url, appDone: task.appDone}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	q := d.queues[key]
	if q == nil {
		q = &appQueue{}
		d.queues[key] = q
	}
	if len(q.tasks) >= maxWebhookQueue {
		d.mu.Unlock()
		slog.Warn("Webhook queue full, dropping event", "app_id", task.appID, "url", task.url)
		if d.Debugger.HasSubscribers(task.appID) {
			d.Debugger.Notify(task.appID, "webhook_error", "", "", "Webhook queue full", fmt.Sprintf("URL: %s", task.url))
		}
		return
	}
	q.tasks = append(q.tasks, task)
	if !q.running {
		q.running = true
		d.inFlight.Add(1)
		go d.runQueue(key)
	}
	d.mu.Unlock()
}

func (d *Dispatcher) runQueue(key queueKey) {
	defer d.inFlight.Done()
	for {
		if d.ctx.Err() != nil {
			d.mu.Lock()
			if q := d.queues[key]; q != nil {
				q.running = false
			}
			delete(d.queues, key)
			d.mu.Unlock()
			return
		}
		d.mu.Lock()
		q := d.queues[key]
		if q == nil || len(q.tasks) == 0 {
			if q != nil {
				q.running = false
			}
			delete(d.queues, key)
			d.mu.Unlock()
			return
		}
		task := q.tasks[0]
		q.tasks[0] = webhookTask{}
		q.tasks = q.tasks[1:]
		if len(q.tasks) == 0 {
			q.tasks = nil
		}
		d.mu.Unlock()

		d.sendWebhookWithRetry(task)
	}
}

func (d *Dispatcher) Shutdown(ctx context.Context) {
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()
	defer d.cancel()

	done := make(chan struct{})
	go func() {
		d.inFlight.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		d.cancel()
		d.inFlight.Wait()
	}
}

func (d *Dispatcher) sendWebhookWithRetry(task webhookTask) {
	delay := d.retryBaseDelay
	for attempt := 1; attempt <= maxWebhookTries; attempt++ {
		if d.ctx.Err() != nil {
			return
		}
		if !d.webhookConfigured(task) {
			return
		}
		if err := task.delivery.encode(); err != nil {
			slog.Error("Failed to marshal webhook payload", "error", err, "app_id", task.appID)
			return
		}
		retry, ok := d.sendWebhookAttempt(task, attempt == maxWebhookTries)
		if ok || !retry || attempt == maxWebhookTries {
			return
		}
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-d.ctx.Done():
				timer.Stop()
				return
			}
			delay *= 2
		}
	}
}

func (d *Dispatcher) webhookConfigured(task webhookTask) bool {
	app := d.configManager.GetAppByID(task.appID)
	return app != nil && app.Done() == task.appDone && slices.Contains(app.Webhooks, task.url)
}

func (d *Dispatcher) sendWebhookAttempt(task webhookTask, finalAttempt bool) (retry bool, ok bool) {
	req, err := http.NewRequestWithContext(d.ctx, http.MethodPost, task.url, bytes.NewReader(task.delivery.body))
	if err != nil {
		slog.Error("Failed to create webhook request", "error", err, "url", task.url, "app_id", task.appID)
		if d.Debugger.HasSubscribers(task.appID) && d.webhookConfigured(task) {
			d.Debugger.Notify(task.appID, "webhook_error", "", "", "Failed to create webhook request", fmt.Sprintf("URL: %s, Error: %s", task.url, err.Error()))
		}
		return false, false
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Pusher-Key", task.appKey)
	req.Header.Set("X-Pusher-Signature", task.delivery.signature)

	resp, err := d.client.Do(req)
	if err != nil {
		if finalAttempt {
			slog.Error("Failed to send webhook", "error", err, "url", task.url, "app_id", task.appID)
			if d.Debugger.HasSubscribers(task.appID) && d.webhookConfigured(task) {
				d.Debugger.Notify(task.appID, "webhook_error", "", "", "Failed to send webhook", fmt.Sprintf("URL: %s, Error: %s", task.url, err.Error()))
			}
		}
		return true, false
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
	}()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if d.Debugger.HasSubscribers(task.appID) && d.webhookConfigured(task) {
			d.Debugger.Notify(task.appID, "webhook_success", "", "", "Webhook sent successfully", fmt.Sprintf("URL: %s, Status: %d", task.url, resp.StatusCode))
		}
		return false, true
	}

	shouldRetry := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests
	if finalAttempt || !shouldRetry {
		slog.Error("Webhook failed with non-2xx status", "status", resp.StatusCode, "url", task.url, "app_id", task.appID)
		if d.Debugger.HasSubscribers(task.appID) && d.webhookConfigured(task) {
			d.Debugger.Notify(task.appID, "webhook_error", "", "", "Webhook failed with non-2xx status", fmt.Sprintf("URL: %s, Status: %d", task.url, resp.StatusCode))
		}
	}
	return shouldRetry, false
}
