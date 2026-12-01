package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"pusher-clone/config"
	"pusher-clone/core"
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
	url       string
	body      []byte
	appKey    string
	signature string
	appID     string
}

type queueKey struct {
	appID string
	url   string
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
		client:         newSafeClient(),
		Debugger:       debugger,
		retryBaseDelay: 200 * time.Millisecond,
		ctx:            ctx,
		cancel:         cancel,
		queues:         make(map[queueKey]*appQueue),
	}
}

// newSafeClient builds an HTTP client that cannot be used for blind SSRF:
// redirects are not followed, and every dial re-resolves the destination and
// refuses addresses in loopback/private/link-local ranges. Resolving again at
// dial time (instead of trusting config validation) also defeats DNS rebinding.
func newSafeClient() *http.Client {
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, err
			}
			if len(ips) == 0 {
				return nil, fmt.Errorf("no addresses for %q", host)
			}
			for _, ip := range ips {
				if config.IsBlockedIP(ip.IP) {
					return nil, fmt.Errorf("webhook destination %q resolves to a disallowed address", host)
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

	payload := WebhookPayload{
		TimeMs: time.Now().UnixMilli(),
		Events: events,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		slog.Error("Failed to marshal webhook payload", "error", err, "app_id", appID)
		if d.Debugger.HasSubscribers(appID) {
			d.Debugger.Notify(appID, "webhook_error", "", "", "Failed to marshal webhook payload", err.Error())
		}
		return
	}

	signature := generateSignature(appCfg.AppSecret, body)

	for _, webhookURL := range appCfg.Webhooks {
		d.enqueue(webhookTask{
			url:       webhookURL,
			body:      body,
			appKey:    appCfg.AppKey,
			signature: signature,
			appID:     appID,
		})
	}
}

func (d *Dispatcher) enqueue(task webhookTask) {
	key := queueKey{appID: task.appID, url: task.url}
	d.mu.Lock()
	if d.ctx.Err() != nil {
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

func (d *Dispatcher) Wait() {
	d.inFlight.Wait()
}

func (d *Dispatcher) Shutdown(ctx context.Context) {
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

func (d *Dispatcher) sendWebhookAttempt(task webhookTask, finalAttempt bool) (retry bool, ok bool) {
	req, err := http.NewRequestWithContext(d.ctx, http.MethodPost, task.url, bytes.NewReader(task.body))
	if err != nil {
		slog.Error("Failed to create webhook request", "error", err, "url", task.url, "app_id", task.appID)
		if d.Debugger.HasSubscribers(task.appID) {
			d.Debugger.Notify(task.appID, "webhook_error", "", "", "Failed to create webhook request", fmt.Sprintf("URL: %s, Error: %s", task.url, err.Error()))
		}
		return false, false
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Pusher-Key", task.appKey)
	req.Header.Set("X-Pusher-Signature", task.signature)

	resp, err := d.client.Do(req)
	if err != nil {
		if finalAttempt {
			slog.Error("Failed to send webhook", "error", err, "url", task.url, "app_id", task.appID)
			if d.Debugger.HasSubscribers(task.appID) {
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
		if d.Debugger.HasSubscribers(task.appID) {
			d.Debugger.Notify(task.appID, "webhook_success", "", "", "Webhook sent successfully", fmt.Sprintf("URL: %s, Status: %d", task.url, resp.StatusCode))
		}
		return false, true
	}

	shouldRetry := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests
	if finalAttempt || !shouldRetry {
		slog.Error("Webhook failed with non-2xx status", "status", resp.StatusCode, "url", task.url, "app_id", task.appID)
		if d.Debugger.HasSubscribers(task.appID) {
			d.Debugger.Notify(task.appID, "webhook_error", "", "", "Webhook failed with non-2xx status", fmt.Sprintf("URL: %s, Status: %d", task.url, resp.StatusCode))
		}
	}
	return shouldRetry, false
}

func generateSignature(secret string, data []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(data)
	return hex.EncodeToString(mac.Sum(nil))
}
