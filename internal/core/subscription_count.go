package core

import "time"

const (
	subscriptionCountImmediateLimit = 100
	subscriptionCountInterval       = 5 * time.Second
)

func (h *AppHub) subscriptionCountChangedLocked(channel string) {
	timer := h.countTimers[channel]
	enabled := h.subscriptionCountEnabled()
	if !enabled || len(h.channels[channel]) <= subscriptionCountImmediateLimit {
		if timer != nil {
			timer.Stop()
			delete(h.countTimers, channel)
		}
		if enabled {
			h.sendSubscriptionCountLocked(channel)
		}
		return
	}
	if timer != nil {
		return
	}

	timer = time.AfterFunc(subscriptionCountInterval, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.countTimers[channel] != timer {
			return
		}
		delete(h.countTimers, channel)
		if h.subscriptionCountEnabled() {
			h.sendSubscriptionCountLocked(channel)
		}
	})
	h.countTimers[channel] = timer
}

func (h *AppHub) subscriptionCountEnabled() bool {
	if h.appSettings == nil {
		return false
	}
	enabled, _ := h.appSettings()
	return enabled
}

func (h *AppHub) sendSubscriptionCountLocked(channel string) {
	count := len(h.channels[channel])
	if count > 0 {
		frame := MarshalEvent("pusher_internal:subscription_count", channel,
			EncodeDataString(map[string]int{"subscription_count": count}), "")
		h.broadcastToChannelLocked(channel, frame, "")
	}
	h.DispatchWebhook([]WebhookEvent{{
		Name:              "subscription_count",
		Channel:           channel,
		SubscriptionCount: &count,
	}})
}
