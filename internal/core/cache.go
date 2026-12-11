package core

import (
	"container/list"
	"time"
)

const (
	maxCachedChannels = 1024
	maxCacheMisses    = 4096
)

// cacheEntries are ordered by expiry. Each collection uses a fixed TTL, so
// updating an entry moves it to the back and eviction only examines the front.
type cacheEntries[T any] struct {
	byChannel map[string]*list.Element
	order     list.List
	limit     int
}

type cacheEntry[T any] struct {
	channel   string
	value     T
	expiresAt time.Time
}

func (c *cacheEntries[T]) get(channel string, now time.Time) (value T, ok bool) {
	elem := c.byChannel[channel]
	if elem == nil {
		return value, false
	}
	entry := elem.Value.(cacheEntry[T])
	if !now.Before(entry.expiresAt) {
		return value, false
	}
	return entry.value, true
}

func (c *cacheEntries[T]) set(channel string, value T, expiresAt time.Time) {
	entry := cacheEntry[T]{channel: channel, value: value, expiresAt: expiresAt}
	if elem := c.byChannel[channel]; elem != nil {
		elem.Value = entry
		c.order.MoveToBack(elem)
		return
	}
	if len(c.byChannel) >= c.limit {
		c.remove(c.order.Front())
	}
	c.byChannel[channel] = c.order.PushBack(entry)
}

func (c *cacheEntries[T]) remove(elem *list.Element) {
	delete(c.byChannel, elem.Value.(cacheEntry[T]).channel)
	c.order.Remove(elem)
}

// expire removes expired entries and returns the next expiration time.
func (c *cacheEntries[T]) expire(now time.Time) time.Time {
	for elem := c.order.Front(); elem != nil; elem = c.order.Front() {
		expiry := elem.Value.(cacheEntry[T]).expiresAt
		if now.Before(expiry) {
			return expiry
		}
		c.remove(elem)
	}
	return time.Time{}
}

func newCacheEntries[T any](limit int) cacheEntries[T] {
	return cacheEntries[T]{byChannel: make(map[string]*list.Element), limit: limit}
}

func (h *AppHub) scheduleCacheExpiryLocked(now time.Time) {
	eventExpiry := h.channelCache.expire(now)
	missExpiry := h.cacheMisses.expire(now)
	next := eventExpiry
	if next.IsZero() || (!missExpiry.IsZero() && missExpiry.Before(next)) {
		next = missExpiry
	}
	if next.IsZero() || (h.cacheTimer != nil && !next.Before(h.cacheTimerDeadline)) {
		return
	}
	if h.cacheTimer != nil {
		h.cacheTimer.Stop()
	}

	h.cacheTimerDeadline = next
	var timer *time.Timer
	timer = time.AfterFunc(time.Until(next), func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.cacheTimer != timer {
			return
		}
		h.cacheTimer = nil
		h.scheduleCacheExpiryLocked(time.Now())
	})
	h.cacheTimer = timer
}

func (h *AppHub) allowCacheMissWebhookLocked(channel string, now time.Time) bool {
	if _, ok := h.cacheMisses.get(channel, now); ok {
		return false
	}
	h.cacheMisses.set(channel, struct{}{}, now.Add(CacheMissWebhookWindow))
	h.scheduleCacheExpiryLocked(now)
	return true
}
