package dashboard

import (
	"sync"
	"sync/atomic"
	"time"
)

// DebugEvent represents an event occurring within the Pusher server
// to be displayed on the admin dashboard.
type DebugEvent struct {
	AppID    string    `json:"app_id"`
	Type     string    `json:"type"`      // e.g., "connection", "disconnection", "subscription", "api_message", "client_event"
	SocketID string    `json:"socket_id"` // Optional
	Channel  string    `json:"channel"`   // Optional
	Event    string    `json:"event"`     // Optional, for api_message or client_event
	Data     string    `json:"data"`      // Optional, payload data
	Dropped  uint64    `json:"dropped,omitempty"`
	Time     time.Time `json:"time"`
}

// Observer manages per-app channels where debug events are broadcast. Keeping
// subscribers separate per tenant means a busy app cannot evict the events of
// the app a dashboard is actually watching.
type Observer struct {
	mu          sync.RWMutex
	subscribers map[string]map[chan DebugEvent]*atomic.Uint64
}

// NewObserver creates a new Observer.
func NewObserver() *Observer {
	return &Observer{
		subscribers: make(map[string]map[chan DebugEvent]*atomic.Uint64),
	}
}

// Notify broadcasts a DebugEvent to subscribers watching that app.
func (o *Observer) Notify(event DebugEvent) {
	if event.Time.IsZero() {
		event.Time = time.Now()
	}

	o.mu.RLock()
	defer o.mu.RUnlock()
	for ch, dropped := range o.subscribers[event.AppID] {
		if count := dropped.Swap(0); count > 0 {
			select {
			case ch <- DebugEvent{AppID: event.AppID, Type: "stream_gap", Dropped: count, Time: event.Time}:
			default:
				dropped.Add(count + 1)
				continue
			}
		}
		select {
		case ch <- event:
		default:
			dropped.Add(1)
		}
	}
}

// Subscribe returns a channel that receives debug events for appID.
func (o *Observer) Subscribe(appID string) chan DebugEvent {
	ch := make(chan DebugEvent, 100) // Buffer to handle bursts
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.subscribers[appID] == nil {
		o.subscribers[appID] = make(map[chan DebugEvent]*atomic.Uint64)
	}
	o.subscribers[appID][ch] = new(atomic.Uint64)
	return ch
}

// HasSubscribers reports whether the observer has any subscribers for appID.
func (o *Observer) HasSubscribers(appID string) bool {
	o.mu.RLock()
	defer o.mu.RUnlock()
	_, ok := o.subscribers[appID]
	return ok
}

// Unsubscribe removes a previously subscribed channel.
func (o *Observer) Unsubscribe(appID string, ch chan DebugEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	subscribers := o.subscribers[appID]
	if _, ok := subscribers[ch]; ok {
		delete(subscribers, ch)
		close(ch)
		if len(subscribers) == 0 {
			delete(o.subscribers, appID)
		}
	}
}
