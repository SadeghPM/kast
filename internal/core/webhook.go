package core

type WebhookEvent struct {
	Name    string `json:"name"`
	Channel string `json:"channel"`
	UserID  string `json:"user_id,omitempty"` // For member_added, member_removed and presence client_event
	// Event, Data and SocketID are set for client_event webhooks. Data is a
	// string in the official webhook payload, even when the client sent a
	// JSON object.
	Event    string `json:"event,omitempty"`
	Data     string `json:"data,omitempty"`
	SocketID string `json:"socket_id,omitempty"`
	// SubscriptionCount is set for subscription_count webhooks. A pointer is
	// used so a count of zero is still serialized.
	SubscriptionCount *int `json:"subscription_count,omitempty"`
}

type WebhookDispatcher interface {
	Dispatch(appID string, events []WebhookEvent)
}

// NoopWebhookDispatcher is a dummy dispatcher used for testing or when webhooks are disabled.
type NoopWebhookDispatcher struct{}

func (d *NoopWebhookDispatcher) Dispatch(appID string, events []WebhookEvent) {}

// Compile-time interface check.
var _ WebhookDispatcher = (*NoopWebhookDispatcher)(nil)
