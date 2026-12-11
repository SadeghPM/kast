package core

import (
	"context"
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

type presenceUser struct {
	connections int
	info        json.RawMessage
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
	presenceUsers map[string]map[string]presenceUser
	// users maps an authenticated user ID to every connection signed in as
	// that user. A user is online while this map has at least one connection.
	users              map[string]map[*Client]struct{}
	watchers           map[string]map[*Client]struct{}
	channelCache       cacheEntries[*CachedEvent]
	cacheMisses        cacheEntries[struct{}]
	cacheTimer         *time.Timer
	cacheTimerDeadline time.Time
	countTimers        map[string]*time.Timer
	dispatcher         WebhookDispatcher
	appSettings        func() (subscriptionCount bool, maxConnections int)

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
		presenceUsers: make(map[string]map[string]presenceUser),
		users:         make(map[string]map[*Client]struct{}),
		watchers:      make(map[string]map[*Client]struct{}),
		channelCache:  newCacheEntries[*CachedEvent](maxCachedChannels),
		cacheMisses:   newCacheEntries[struct{}](maxCacheMisses),
		countTimers:   make(map[string]*time.Timer),
		dispatcher:    dispatcher,
	}
}

// Close disconnects every client and shuts down the work queue. Connections
// are closed first so each read pump unregisters while the queue is still
// open; otherwise the resulting member_removed/channel_vacated webhooks would
// be dropped at shutdown. It is safe to call more than once.
func (h *AppHub) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h.close(ctx)
}

func (h *AppHub) close(ctx context.Context) {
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
		case <-ctx.Done():
			slog.Warn("Timed out waiting for clients to unregister during hub shutdown",
				"app_id", h.appID,
				"clients", len(clients),
			)
		}

		h.mu.Lock()
		if h.cacheTimer != nil {
			h.cacheTimer.Stop()
			h.cacheTimer = nil
		}
		for channel, timer := range h.countTimers {
			timer.Stop()
			delete(h.countTimers, channel)
		}
		h.mu.Unlock()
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
	for channelName := range client.channels {
		h.removeClientFromChannel(client, channelName)
	}
	h.removeUserClientLocked(client)
	h.mu.Unlock()

	client.CloseSend()
	h.clientsWG.Done()
}

func (h *AppHub) Unsubscribe(client *Client, channel string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.removeClientFromChannel(client, channel)
}

// removeClientFromChannel removes a client from a specific channel.
// It must be called with h.mu.Lock() held.
func (h *AppHub) removeClientFromChannel(client *Client, channel string) bool {
	subscribers, ok := h.channels[channel]
	if !ok {
		delete(client.channels, channel)
		return false
	}

	member, ok := subscribers[client]
	if !ok {
		delete(client.channels, channel)
		return false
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
		h.subscriptionCountChangedLocked(channel)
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
	return true
}

// removePresenceUserLocked decrements the connection count for userID and
// reports whether the user has no connections left on the channel. It must be
// called with h.mu.Lock() held.
func (h *AppHub) removePresenceUserLocked(channel, userID string) bool {
	counts := h.presenceUsers[channel]
	if counts == nil {
		return true
	}
	if user := counts[userID]; user.connections > 1 {
		user.connections--
		counts[userID] = user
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

// SubscribeResult is the state needed to acknowledge a subscription. Cache is
// only set for cache channels that currently hold a live cached event.
type SubscribeResult struct {
	Members map[string]json.RawMessage
	Cache   *CachedEvent
}

// TrySubscribeWithAck adds the subscriber and queues the acknowledgement
// while holding the hub lock, before any broadcast can see the subscriber.
// The result reports whether a presence user joined and whether the
// subscription was accepted.
func (h *AppHub) TrySubscribeWithAck(client *Client, channel string, member *ChannelMember, ack func(SubscribeResult)) (isNewUser, accepted bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	subscribers := h.channels[channel]
	existing, alreadySubscribed := subscribers[client]

	if member != nil {
		counts := h.presenceUsers[channel]
		userExists := counts[member.UserID].connections > 0
		if alreadySubscribed && existing != nil && existing.UserID == member.UserID {
			isNewUser = false
		} else {
			effectiveUsers := len(counts)
			if alreadySubscribed && existing != nil && counts[existing.UserID].connections == 1 {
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
			h.presenceUsers[channel] = make(map[string]presenceUser)
		}
		users := h.presenceUsers[channel]
		user := users[member.UserID]
		if user.connections == 0 {
			user.info = member.UserInfo
		}
		user.connections++
		users[member.UserID] = user
	}

	result := SubscribeResult{}
	if member != nil && ack != nil {
		result.Members = h.presenceMembersLocked(channel)
	}
	if IsCacheChannel(channel) {
		now := time.Now()
		result.Cache, _ = h.channelCache.get(channel, now)
		if result.Cache == nil && h.allowCacheMissWebhookLocked(channel, now) {
			h.DispatchWebhook([]WebhookEvent{
				{Name: "cache_miss", Channel: channel},
			})
		}
	}
	if ack != nil {
		ack(result)
	}
	if member == nil && !alreadySubscribed {
		h.subscriptionCountChangedLocked(channel)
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

// presenceMembersLocked returns a snapshot of the presence members on a
// channel. It must be called with h.mu held.
func (h *AppHub) presenceMembersLocked(channel string) map[string]json.RawMessage {
	users := h.presenceUsers[channel]
	members := make(map[string]json.RawMessage, len(users))
	for id, user := range users {
		members[id] = user.info
	}
	return members
}

func (h *AppHub) broadcastToChannelLocked(channel string, message []byte, excludeSocketID string) {
	subscribers, ok := h.channels[channel]
	if !ok {
		return
	}
	delivered := 0
	for client := range subscribers {
		if client.SocketID != excludeSocketID && client.TrySend(message) {
			delivered++
		}
	}
	if delivered > 0 {
		metrics.MessagesEnqueuedTotal.WithLabelValues(h.appID).Add(float64(delivered))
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

	delivered := 0
	for _, client := range targets {
		if client.TrySend(message) {
			delivered++
		}
	}
	if delivered > 0 {
		metrics.MessagesEnqueuedTotal.WithLabelValues(h.appID).Add(float64(delivered))
	}
}

// PublishToChannel broadcasts a server-originated event. When the destination
// is a cache channel the event also becomes the channel's cached event, with
// the last published event replacing any previous one.
func (h *AppHub) PublishToChannel(channel, eventName string, wireData json.RawMessage, dataString, excludeSocketID string) {
	metrics.MessagesPublishedTotal.WithLabelValues(h.appID).Inc()
	payload := MarshalEvent(eventName, channel, wireData, "")
	if !IsCacheChannel(channel) {
		h.BroadcastToChannel(channel, payload, excludeSocketID)
		return
	}

	// Cache replay and live delivery share the subscription lock so a new
	// subscriber sees each publish either as a replay or as a live update.
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	expiry := now.Add(CacheTTL)
	h.channelCache.set(channel, &CachedEvent{
		EventName:  eventName,
		DataString: dataString,
		WireData:   append(json.RawMessage(nil), wireData...),
		ExpiresAt:  expiry,
	}, expiry)
	if miss := h.cacheMisses.byChannel[channel]; miss != nil {
		h.cacheMisses.remove(miss)
	}
	h.scheduleCacheExpiryLocked(now)
	h.broadcastToChannelLocked(channel, payload, excludeSocketID)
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
	h.mu.RLock()
	defer h.mu.RUnlock()

	cached, _ := h.channelCache.get(channel, time.Now())
	info := ChannelInfo{
		UserCount:         len(h.presenceUsers[channel]),
		SubscriptionCount: len(h.channels[channel]),
		Cache:             cached,
	}
	info.Occupied = info.SubscriptionCount > 0
	return info
}

// OccupiedChannels snapshots the user counts of matching occupied channels.
func (h *AppHub) OccupiedChannels(prefix string) map[string]int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	counts := make(map[string]int)
	for name, subscribers := range h.channels {
		if len(subscribers) > 0 && strings.HasPrefix(name, prefix) {
			counts[name] = len(h.presenceUsers[name])
		}
	}
	return counts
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
func (h *AppHub) SignIn(client *Client, userID string, userData json.RawMessage, watchlist []string, ack func(WatchlistStatus)) (WatchlistStatus, bool) {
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
	h.removeWatchlistLocked(client)
	client.watchlist = make(map[string]struct{}, len(watchlist))
	for _, id := range watchlist {
		client.watchlist[id] = struct{}{}
		if h.watchers[id] == nil {
			h.watchers[id] = make(map[*Client]struct{})
		}
		h.watchers[id][client] = struct{}{}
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

	if ack != nil {
		ack(status)
	}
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

	h.removeWatchlistLocked(client)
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
}

func (h *AppHub) removeWatchlistLocked(client *Client) {
	for id := range client.watchlist {
		delete(h.watchers[id], client)
		if len(h.watchers[id]) == 0 {
			delete(h.watchers, id)
		}
	}
	client.watchlist = nil
}

// notifyWatchersLocked sends a watchlist online/offline transition to every
// signed-in connection watching userID. It must be called with h.mu held.
func (h *AppHub) notifyWatchersLocked(userID string, online bool, exclude *Client) {
	watchers := h.watchers[userID]
	if len(watchers) == 0 {
		return
	}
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

	for client := range watchers {
		if client != exclude {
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
	metrics.RemoveApp(appID)
}

// Close shuts down all AppHubs within the server's shutdown deadline.
func (gh *GlobalHub) Close(ctx context.Context) {
	gh.mu.RLock()
	hubs := make([]*AppHub, 0, len(gh.appHubs))
	for _, hub := range gh.appHubs {
		hubs = append(hubs, hub)
	}
	gh.mu.RUnlock()

	var closing sync.WaitGroup
	for _, hub := range hubs {
		closing.Add(1)
		go func() {
			defer closing.Done()
			hub.close(ctx)
		}()
	}
	closing.Wait()
}
