package core

import (
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"kast/internal/metrics"
)

// RegisterClient failures. Callers should report quota exhaustion to the
// client through the WebSocket close code instead of using the generic
// shutdown path.
var (
	ErrHubClosing              = errors.New("app hub is closing")
	ErrConnectionQuotaExceeded = errors.New("app connection quota exceeded")
)

// ChannelMember holds data about a user subscribed to a presence channel.
type ChannelMember struct {
	UserID   string
	UserInfo json.RawMessage
}

// AppHub tracks the state for a single tenant (application).
type AppHub struct {
	mu       sync.RWMutex
	appID    string
	clients  map[string]*Client
	channels map[string]map[*Client]*ChannelMember
	// presenceUsers counts connections per user ID for each presence
	// channel. It is guarded by mu, so distinct-user checks and member_added
	// /member_removed detection are O(1) instead of scanning every member.
	presenceUsers map[string]map[string]int
	// users maps an authenticated user ID to every connection signed in as
	// that user. A user is online while this map has at least one connection.
	users map[string]map[*Client]struct{}
	// channelCache stores the last event for cache channels.
	channelCache map[string]*CachedEvent
	// cacheMissAt de-duplicates cache_miss webhooks per channel.
	cacheMissAt map[string]time.Time
	dispatcher  WebhookDispatcher
	appSettings func() (subscriptionCount bool, maxConnections int)

	registerMu sync.Mutex
	closing    bool
	clientsWG  sync.WaitGroup
	closeOnce  sync.Once
}

func NewAppHub(appID string, dispatcher WebhookDispatcher) *AppHub {
	if dispatcher == nil {
		dispatcher = &NoopWebhookDispatcher{}
	}
	return &AppHub{
		appID:         appID,
		clients:       make(map[string]*Client),
		channels:      make(map[string]map[*Client]*ChannelMember),
		presenceUsers: make(map[string]map[string]int),
		users:         make(map[string]map[*Client]struct{}),
		channelCache:  make(map[string]*CachedEvent),
		cacheMissAt:   make(map[string]time.Time),
		dispatcher:    dispatcher,
	}
}

// Close disconnects every client and shuts down the work queue. Connections
// are closed first so each read pump unregisters while the queue is still
// open; otherwise the resulting member_removed/channel_vacated webhooks would
// be dropped at shutdown. It is safe to call more than once.
func (h *AppHub) Close() {
	h.closeOnce.Do(func() {
		h.registerMu.Lock()
		h.closing = true
		h.registerMu.Unlock()

		h.mu.RLock()
		clients := make([]*Client, 0, len(h.clients))
		for _, client := range h.clients {
			clients = append(clients, client)
		}
		h.mu.RUnlock()

		// Close the underlying connections rather than Send channels: the read
		// pump may still be handling a message and writing to Send.
		for _, client := range clients {
			if client.Conn != nil {
				client.Conn.Close()
			} else {
				// Clients without a connection are only used in tests; unregister
				// them directly so shutdown does not wait for a read pump.
				h.UnregisterClient(client)
			}
		}

		// Give the read pumps a bounded amount of time to unregister and
		// enqueue their cleanup work.
		done := make(chan struct{})
		go func() {
			h.clientsWG.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			slog.Warn("Timed out waiting for clients to unregister during hub shutdown",
				"app_id", h.appID,
				"clients", len(clients),
			)
		}
	})
}

func (h *AppHub) AppID() string {
	return h.appID
}

func (h *AppHub) DispatchWebhook(events []WebhookEvent) {
	if len(events) == 0 {
		return
	}
	h.dispatcher.Dispatch(h.appID, events)
}

// RegisterClient adds client to the hub. It closes the connection when the
// hub is shutting down or the socket ID is already registered. When the app's
// connection quota is exhausted it returns ErrConnectionQuotaExceeded without
// closing the connection, so the caller can send the protocol close code.
func (h *AppHub) RegisterClient(client *Client) error {
	h.registerMu.Lock()
	if h.closing {
		h.registerMu.Unlock()
		client.CloseSend()
		if client.Conn != nil {
			client.Conn.Close()
		}
		return ErrHubClosing
	}

	h.mu.Lock()
	if _, exists := h.clients[client.SocketID]; exists {
		h.mu.Unlock()
		h.registerMu.Unlock()
		client.CloseSend()
		if client.Conn != nil {
			client.Conn.Close()
		}
		return errors.New("client already registered")
	}
	if h.appSettings != nil {
		if _, limit := h.appSettings(); limit > 0 && len(h.clients) >= limit {
			h.mu.Unlock()
			h.registerMu.Unlock()
			return ErrConnectionQuotaExceeded
		}
	}
	h.clients[client.SocketID] = client
	metrics.ActiveConnections.WithLabelValues(h.appID).Inc()
	h.clientsWG.Add(1)
	h.mu.Unlock()
	h.registerMu.Unlock()
	return nil
}

func (h *AppHub) UnregisterClient(client *Client) {
	h.mu.Lock()

	existing, ok := h.clients[client.SocketID]
	if !ok || existing != client {
		h.mu.Unlock()
		return
	}
	delete(h.clients, client.SocketID)
	metrics.ActiveConnections.WithLabelValues(h.appID).Dec()

	// Remove only this client's channels. The hub lock stays held so the
	// cleanup broadcasts and webhooks are enqueued before clientsWG is
	// released. A per-client set keeps this O(channels for client) instead of
	// scanning every channel in the app.
	channelsToRemove := make([]string, 0, len(client.channels))
	for channelName := range client.channels {
		channelsToRemove = append(channelsToRemove, channelName)
	}

	for _, channelName := range channelsToRemove {
		h.removeClientFromChannel(client, channelName)
	}
	h.removeUserClientLocked(client)
	h.mu.Unlock()

	client.CloseSend()
	h.clientsWG.Done()
}

func (h *AppHub) Unsubscribe(client *Client, channel string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.removeClientFromChannel(client, channel)
}

// removeClientFromChannel removes a client from a specific channel.
// It must be called with h.mu.Lock() held.
func (h *AppHub) removeClientFromChannel(client *Client, channel string) {
	subscribers, ok := h.channels[channel]
	if !ok {
		delete(client.channels, channel)
		return
	}

	member, ok := subscribers[client]
	if !ok {
		delete(client.channels, channel)
		return
	}

	delete(subscribers, client)
	delete(client.channels, channel)

	// If this is a presence channel, only the last connection for a user
	// produces member_removed. The per-user connection count makes that an
	// O(1) lookup instead of a scan over every remaining member.
	if member != nil && h.removePresenceUserLocked(channel, member.UserID) {
		h.broadcastMemberRemovedLocked(channel, member.UserID, "")
	}

	if member == nil {
		h.dispatchSubscriptionCountLocked(channel)
	}

	if len(subscribers) == 0 {
		delete(h.channels, channel)
		metrics.ChannelsActive.WithLabelValues(h.appID).Dec()
		h.DispatchWebhook([]WebhookEvent{
			{
				Name:    "channel_vacated",
				Channel: channel,
			},
		})
	}
}

// removePresenceUserLocked decrements the connection count for userID and
// reports whether the user has no connections left on the channel. It must be
// called with h.mu.Lock() held.
func (h *AppHub) removePresenceUserLocked(channel, userID string) bool {
	counts := h.presenceUsers[channel]
	if counts == nil {
		return true
	}
	if n := counts[userID]; n > 1 {
		counts[userID] = n - 1
		return false
	}
	delete(counts, userID)
	if len(counts) == 0 {
		delete(h.presenceUsers, channel)
	}
	return true
}

// broadcastMemberRemovedLocked enqueues the presence event and webhook for a
// user that has just left the channel. It must be called with h.mu held.
func (h *AppHub) broadcastMemberRemovedLocked(channel, userID, excludeSocketID string) {
	payload := MarshalEvent(
		"pusher_internal:member_removed",
		channel,
		EncodeDataString(map[string]string{"user_id": userID}),
		"",
	)
	h.broadcastToChannelLocked(channel, payload, excludeSocketID)

	h.DispatchWebhook([]WebhookEvent{
		{
			Name:    "member_removed",
			Channel: channel,
			UserID:  userID,
		},
	})
}

// Subscribe adds a client to a channel. It is a convenience wrapper around
// TrySubscribe; callers that need to know whether a presence subscription was
// accepted must call TrySubscribe directly.
func (h *AppHub) Subscribe(client *Client, channel string, member *ChannelMember) (isNewUser, accepted bool) {
	return h.TrySubscribe(client, channel, member)
}

// TrySubscribe adds a client to a channel under the hub lock. Presence
// channels refuse new users once MaxPresenceMembersPerChannel distinct users
// are present, so concurrent subscriptions cannot race past the cap. Existing
// users (including another tab for the same user) are always allowed.
// It returns whether this is a new presence user and whether the subscription
// was accepted.
func (h *AppHub) TrySubscribe(client *Client, channel string, member *ChannelMember) (isNewUser, accepted bool) {
	return h.trySubscribe(client, channel, member, nil)
}

// SubscribeResult is the state needed to acknowledge a subscription. Cache is
// only set for cache channels that currently hold a live cached event.
type SubscribeResult struct {
	Members           map[string]json.RawMessage
	SubscriptionCount int
	Cache             *CachedEvent
}

// TrySubscribeWithAck behaves like TrySubscribe but invokes ack while the hub
// lock is still held, immediately after the client is added. That guarantees
// the subscription_succeeded frame is queued before any broadcast to the
// channel can see the new subscriber.
func (h *AppHub) TrySubscribeWithAck(client *Client, channel string, member *ChannelMember, ack func(SubscribeResult)) (isNewUser, accepted bool) {
	return h.trySubscribe(client, channel, member, ack)
}

func (h *AppHub) trySubscribe(client *Client, channel string, member *ChannelMember, ack func(SubscribeResult)) (isNewUser, accepted bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	subscribers := h.channels[channel]
	existing, alreadySubscribed := subscribers[client]

	if member != nil {
		counts := h.presenceUsers[channel]
		userExists := counts[member.UserID] > 0
		if alreadySubscribed && existing != nil && existing.UserID == member.UserID {
			isNewUser = false
		} else {
			effectiveUsers := len(counts)
			if alreadySubscribed && existing != nil && counts[existing.UserID] == 1 {
				effectiveUsers--
			}
			if !userExists && effectiveUsers >= MaxPresenceMembersPerChannel {
				return false, false
			}
			isNewUser = !userExists
		}
	}

	if member != nil && alreadySubscribed && existing != nil && existing.UserID != member.UserID {
		if h.removePresenceUserLocked(channel, existing.UserID) {
			h.broadcastMemberRemovedLocked(channel, existing.UserID, client.SocketID)
		}
	}

	if subscribers == nil {
		h.channels[channel] = make(map[*Client]*ChannelMember)
		metrics.ChannelsActive.WithLabelValues(h.appID).Inc()
		h.DispatchWebhook([]WebhookEvent{
			{
				Name:    "channel_occupied",
				Channel: channel,
			},
		})
	}

	if !alreadySubscribed {
		if client.channels == nil {
			client.channels = make(map[string]struct{})
		}
		client.channels[channel] = struct{}{}
	}
	h.channels[channel][client] = member

	if member != nil && (!alreadySubscribed || existing == nil || existing.UserID != member.UserID) {
		if h.presenceUsers[channel] == nil {
			h.presenceUsers[channel] = make(map[string]int)
		}
		h.presenceUsers[channel][member.UserID]++
	}

	result := SubscribeResult{
		Members:           h.presenceMembersLocked(channel),
		SubscriptionCount: len(h.channels[channel]),
	}
	if IsCacheChannel(channel) {
		now := time.Now()
		result.Cache = h.liveCacheLocked(channel, now)
		if result.Cache == nil && h.allowCacheMissWebhookLocked(channel, now) {
			h.DispatchWebhook([]WebhookEvent{
				{Name: "cache_miss", Channel: channel},
			})
		}
	}
	if member == nil && !alreadySubscribed {
		h.dispatchSubscriptionCountLocked(channel)
	}
	if ack != nil {
		ack(result)
	}
	if member != nil && isNewUser {
		userInfo := member.UserInfo
		if len(userInfo) == 0 {
			userInfo = json.RawMessage(`{}`)
		}
		memberAddedPayload := MarshalEvent(
			"pusher_internal:member_added",
			channel,
			EncodeDataString(map[string]any{
				"user_id":   member.UserID,
				"user_info": userInfo,
			}),
			"",
		)
		h.broadcastToChannelLocked(channel, memberAddedPayload, client.SocketID)
		h.DispatchWebhook([]WebhookEvent{
			{
				Name:    "member_added",
				Channel: channel,
				UserID:  member.UserID,
			},
		})
	}
	return isNewUser, true
}

func (h *AppHub) IsSubscribed(client *Client, channel string) (*ChannelMember, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if subscribers, ok := h.channels[channel]; ok {
		if member, ok := subscribers[client]; ok {
			return member, true
		}
	}
	return nil, false
}

// SubscriptionInfo returns how many channels a client is subscribed to and
// whether it is already subscribed to channel. The count is read from the
// client's per-client set, so this is O(1) rather than a scan of every
// channel.
func (h *AppHub) SubscriptionInfo(client *Client, channel string) (count int, subscribed bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	subscribers := h.channels[channel]
	_, subscribed = subscribers[client]
	count = len(client.channels)
	return count, subscribed
}

func (h *AppHub) GetPresenceMembers(channel string) map[string]json.RawMessage {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return h.presenceMembersLocked(channel)
}

// presenceMembersLocked returns a snapshot of the presence members on a
// channel. It must be called with h.mu held.
func (h *AppHub) presenceMembersLocked(channel string) map[string]json.RawMessage {
	members := make(map[string]json.RawMessage)
	if subscribers, ok := h.channels[channel]; ok {
		for _, member := range subscribers {
			if member != nil {
				members[member.UserID] = member.UserInfo
			}
		}
	}
	return members
}

func (h *AppHub) broadcastToChannelLocked(channel string, message []byte, excludeSocketID string) {
	subscribers, ok := h.channels[channel]
	if !ok {
		return
	}
	sent := false
	for client := range subscribers {
		if client.SocketID != excludeSocketID {
			client.TrySend(message)
			sent = true
		}
	}
	if sent {
		metrics.MessagesPublishedTotal.WithLabelValues(h.appID).Inc()
	}
}

func (h *AppHub) BroadcastToChannel(channel string, message []byte, excludeSocketID string) {
	h.mu.RLock()
	subscribers := h.channels[channel]
	var targets []*Client
	if len(subscribers) > 0 {
		targets = make([]*Client, 0, len(subscribers))
		for client := range subscribers {
			if client.SocketID != excludeSocketID {
				targets = append(targets, client)
			}
		}
	}
	h.mu.RUnlock()

	if len(targets) == 0 {
		return
	}
	metrics.MessagesPublishedTotal.WithLabelValues(h.appID).Inc()
	for _, client := range targets {
		client.TrySend(message)
	}
}

// PublishToChannel broadcasts a server-originated event. When the destination
// is a cache channel the event also becomes the channel's cached event, with
// the last published event replacing any previous one.
func (h *AppHub) PublishToChannel(channel, eventName string, wireData json.RawMessage, dataString, excludeSocketID string) {
	if IsCacheChannel(channel) {
		h.mu.Lock()
		now := time.Now()
		h.channelCache[channel] = &CachedEvent{
			EventName:  eventName,
			DataString: dataString,
			WireData:   append(json.RawMessage(nil), wireData...),
			ExpiresAt:  now.Add(CacheTTL),
		}
		delete(h.cacheMissAt, channel)
		h.cleanupExpiredCacheLocked(now)
		h.mu.Unlock()
	}

	h.BroadcastToChannel(channel, MarshalEvent(eventName, channel, wireData, ""), excludeSocketID)
}

// ChannelInfo is a point-in-time snapshot used by the HTTP channel API.
type ChannelInfo struct {
	Occupied          bool
	UserCount         int
	SubscriptionCount int
	Cache             *CachedEvent
}

// ChannelInfo returns the current state of a channel.
func (h *AppHub) ChannelInfo(channel string) ChannelInfo {
	h.mu.Lock()
	defer h.mu.Unlock()

	info := ChannelInfo{
		UserCount:         len(h.presenceUsers[channel]),
		SubscriptionCount: len(h.channels[channel]),
		Cache:             h.liveCacheLocked(channel, time.Now()),
	}
	info.Occupied = info.SubscriptionCount > 0
	return info
}

// ChannelNames returns the names of occupied channels matching prefix,
// sorted for deterministic API responses.
func (h *AppHub) ChannelNames(prefix string) []string {
	h.mu.RLock()
	names := make([]string, 0, len(h.channels))
	for name, subscribers := range h.channels {
		if len(subscribers) > 0 && strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}
	h.mu.RUnlock()

	sort.Strings(names)
	return names
}

// PresenceUserIDs returns the distinct user IDs subscribed to a presence
// channel, sorted for deterministic API responses.
func (h *AppHub) PresenceUserIDs(channel string) []string {
	h.mu.RLock()
	ids := make([]string, 0, len(h.presenceUsers[channel]))
	for id := range h.presenceUsers[channel] {
		ids = append(ids, id)
	}
	h.mu.RUnlock()

	sort.Strings(ids)
	return ids
}

// WatchlistStatus lists the watched users that are currently online and
// offline. It is returned when a user signs in so the client starts with an
// accurate view of its watchlist.
type WatchlistStatus struct {
	Online  []string
	Offline []string
}

// SignIn associates a connection with an authenticated user. It returns false
// when the connection is already associated with a different user. The first
// connection for a user marks that user online and notifies their watchers.
func (h *AppHub) SignIn(client *Client, userID string, userData json.RawMessage, watchlist []string) (WatchlistStatus, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if existing, ok := h.clients[client.SocketID]; !ok || existing != client {
		return WatchlistStatus{}, false
	}
	if client.UserID != "" && client.UserID != userID {
		return WatchlistStatus{}, false
	}

	becameOnline := false
	if client.UserID == "" {
		client.UserID = userID
		clients := h.users[userID]
		if clients == nil {
			clients = make(map[*Client]struct{})
			h.users[userID] = clients
		}
		becameOnline = len(clients) == 0
		clients[client] = struct{}{}
	}

	client.UserData = append(json.RawMessage(nil), userData...)
	client.watchlist = make(map[string]struct{}, len(watchlist))
	for _, id := range watchlist {
		client.watchlist[id] = struct{}{}
	}

	status := WatchlistStatus{}
	for id := range client.watchlist {
		if len(h.users[id]) > 0 {
			status.Online = append(status.Online, id)
		} else {
			status.Offline = append(status.Offline, id)
		}
	}
	sort.Strings(status.Online)
	sort.Strings(status.Offline)

	if becameOnline {
		h.notifyWatchersLocked(userID, true, client)
	}
	return status, true
}

// SignedInUser returns the authenticated user ID and a copy of the raw
// user_data for client. Both are empty when the connection is not signed in.
func (h *AppHub) SignedInUser(client *Client) (string, json.RawMessage) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return client.UserID, append(json.RawMessage(nil), client.UserData...)
}

// removeUserClientLocked removes a connection from its user's registry and
// reports the user offline when it was their last connection. It must be
// called with h.mu.Lock() held.
func (h *AppHub) removeUserClientLocked(client *Client) {
	userID := client.UserID
	if userID == "" {
		return
	}

	clients := h.users[userID]
	if clients != nil {
		delete(clients, client)
		if len(clients) == 0 {
			delete(h.users, userID)
			h.notifyWatchersLocked(userID, false, nil)
		}
	}

	client.UserID = ""
	client.UserData = nil
	client.watchlist = nil
}

// notifyWatchersLocked sends a watchlist online/offline transition to every
// signed-in connection watching userID. It must be called with h.mu held.
func (h *AppHub) notifyWatchersLocked(userID string, online bool, exclude *Client) {
	name := "offline"
	if online {
		name = "online"
	}
	payload := MarshalEvent(
		"pusher_internal:watchlist_events",
		"",
		EncodeDataString(map[string]any{
			"events": []map[string]any{
				{"name": name, "user_ids": []string{userID}},
			},
		}),
		"",
	)

	for _, client := range h.clients {
		if client == exclude || client.watchlist == nil {
			continue
		}
		if _, watched := client.watchlist[userID]; watched {
			client.TrySend(payload)
		}
	}
}

// TerminateUserConnections closes every connection signed in as userID. It
// returns the number of connections that were targeted.
func (h *AppHub) TerminateUserConnections(userID string) int {
	h.mu.RLock()
	clients := make([]*Client, 0, len(h.users[userID]))
	for client := range h.users[userID] {
		clients = append(clients, client)
	}
	h.mu.RUnlock()

	for _, client := range clients {
		if client.Conn != nil {
			client.CloseWithCode(4009, "Connection is unauthorized.")
		} else {
			// Clients without a connection are only used in tests.
			h.UnregisterClient(client)
		}
	}
	return len(clients)
}

// liveCacheLocked returns the cached event for a channel if it has not
// expired, deleting stale entries as a side effect. It must be called with
// h.mu held.
func (h *AppHub) liveCacheLocked(channel string, now time.Time) *CachedEvent {
	cached, ok := h.channelCache[channel]
	if !ok {
		return nil
	}
	if !now.Before(cached.ExpiresAt) {
		delete(h.channelCache, channel)
		return nil
	}
	copy := *cached
	return &copy
}

// allowCacheMissWebhookLocked de-duplicates cache_miss webhooks for clients
// subscribing to the same empty cache channel at nearly the same time.
func (h *AppHub) allowCacheMissWebhookLocked(channel string, now time.Time) bool {
	if last, ok := h.cacheMissAt[channel]; ok && now.Sub(last) < CacheMissWebhookWindow {
		return false
	}
	h.cacheMissAt[channel] = now
	return true
}

// dispatchSubscriptionCountLocked emits the subscription_count webhook when
// the app has the feature enabled. Presence channels are excluded, matching
// the official webhook behaviour. It must be called with h.mu held.
func (h *AppHub) dispatchSubscriptionCountLocked(channel string) {
	if h.appSettings == nil {
		return
	}
	if enabled, _ := h.appSettings(); !enabled {
		return
	}
	count := len(h.channels[channel])
	h.DispatchWebhook([]WebhookEvent{
		{
			Name:              "subscription_count",
			Channel:           channel,
			SubscriptionCount: &count,
		},
	})
}

// cleanupExpiredCacheLocked removes expired cache entries. It must be called
// with h.mu held.
func (h *AppHub) cleanupExpiredCacheLocked(now time.Time) {
	for channel, cached := range h.channelCache {
		if !now.Before(cached.ExpiresAt) {
			delete(h.channelCache, channel)
		}
	}
}

// GlobalHub manages all AppHubs across the server.
type GlobalHub struct {
	mu          sync.RWMutex
	appHubs     map[string]*AppHub // map AppID to AppHub
	dispatcher  WebhookDispatcher
	Debugger    DebugNotifier
	appSettings func(appID string) (subscriptionCount bool, maxConnections int)
}

func NewGlobalHub(dispatcher WebhookDispatcher, debugger DebugNotifier) *GlobalHub {
	if dispatcher == nil {
		dispatcher = &NoopWebhookDispatcher{}
	}
	if debugger == nil {
		debugger = NoopDebugNotifier{}
	}
	return &GlobalHub{
		appHubs:    make(map[string]*AppHub),
		dispatcher: dispatcher,
		Debugger:   debugger,
	}
}

func (gh *GlobalHub) SetAppSettingsProvider(provider func(appID string) (subscriptionCount bool, maxConnections int)) {
	gh.mu.Lock()
	defer gh.mu.Unlock()

	gh.appSettings = provider
}

func (gh *GlobalHub) GetOrCreateAppHub(appID string) *AppHub {
	gh.mu.Lock()
	defer gh.mu.Unlock()

	if hub, ok := gh.appHubs[appID]; ok {
		return hub
	}

	newHub := NewAppHub(appID, gh.dispatcher)
	if provider := gh.appSettings; provider != nil {
		id := appID
		newHub.appSettings = func() (bool, int) { return provider(id) }
	}
	gh.appHubs[appID] = newHub
	return newHub
}

func (gh *GlobalHub) GetAppHub(appID string) *AppHub {
	gh.mu.RLock()
	defer gh.mu.RUnlock()
	return gh.appHubs[appID]
}

// HasAppHub reports whether an AppHub exists for appID.
func (gh *GlobalHub) HasAppHub(appID string) bool {
	return gh.GetAppHub(appID) != nil
}

// RemoveAppHub disconnects all clients and removes the hub for an app. It is
// used when a tenant is deleted so a recreated app cannot inherit stale
// connections or goroutines.
func (gh *GlobalHub) RemoveAppHub(appID string) {
	gh.mu.Lock()
	hub := gh.appHubs[appID]
	delete(gh.appHubs, appID)
	gh.mu.Unlock()

	if hub != nil {
		hub.Close()
	}
}

// Close shuts down all AppHubs. Call on graceful shutdown.
func (gh *GlobalHub) Close() {
	gh.mu.RLock()
	hubs := make([]*AppHub, 0, len(gh.appHubs))
	for _, hub := range gh.appHubs {
		hubs = append(hubs, hub)
	}
	gh.mu.RUnlock()

	for _, hub := range hubs {
		hub.Close()
	}
}
