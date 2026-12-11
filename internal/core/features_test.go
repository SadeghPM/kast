package core

import (
	"encoding/json"
	"testing"
	"time"
)

func testClient(socketID string, buffer int) *Client {
	return &Client{SocketID: socketID, Send: make(chan []byte, buffer)}
}

func nextEvent(t *testing.T, client *Client) Event {
	t.Helper()

	select {
	case message := <-client.Send:
		var event Event
		if err := json.Unmarshal(message, &event); err != nil {
			t.Fatalf("Failed to unmarshal client event: %v", err)
		}
		return event
	case <-time.After(time.Second):
		t.Fatal("Timed out waiting for client event")
		return Event{}
	}
}

func TestSignInWatchlistOnlineOffline(t *testing.T) {
	hub := NewAppHub("test-app", nil)
	defer hub.Close()

	alice := testClient("1.1", 8)
	hub.RegisterClient(alice)

	status, ok := hub.SignIn(alice, "alice", json.RawMessage(`{"id":"alice"}`), []string{"bob", "carol"}, nil)
	if !ok {
		t.Fatal("Expected signin to succeed")
	}
	if len(status.Online) != 0 || len(status.Offline) != 2 {
		t.Fatalf("Initial watchlist status = %+v, want bob and carol offline", status)
	}

	bob := testClient("2.2", 8)
	hub.RegisterClient(bob)
	if _, ok := hub.SignIn(bob, "bob", json.RawMessage(`{"id":"bob"}`), nil, nil); !ok {
		t.Fatal("Expected bob signin to succeed")
	}

	online := nextEvent(t, alice)
	if online.Event != "pusher_internal:watchlist_events" {
		t.Fatalf("Event = %q, want watchlist_events", online.Event)
	}
	var onlineData struct {
		Events []struct {
			Name    string   `json:"name"`
			UserIDs []string `json:"user_ids"`
		} `json:"events"`
	}
	if err := json.Unmarshal(online.Data, &onlineData); err != nil {
		// Watchlist data is double-encoded like a normal channel event.
		var raw string
		if stringErr := json.Unmarshal(online.Data, &raw); stringErr != nil {
			t.Fatalf("Failed to unmarshal watchlist data: %v", err)
		}
		if err := json.Unmarshal([]byte(raw), &onlineData); err != nil {
			t.Fatalf("Failed to unmarshal double-encoded watchlist data: %v", err)
		}
	}
	if len(onlineData.Events) != 1 || onlineData.Events[0].Name != "online" ||
		len(onlineData.Events[0].UserIDs) != 1 || onlineData.Events[0].UserIDs[0] != "bob" {
		t.Fatalf("Online event = %+v, want bob online", onlineData)
	}

	// A second connection for the same user must not produce another online
	// notification.
	bobSecond := testClient("2.3", 8)
	hub.RegisterClient(bobSecond)
	if _, ok := hub.SignIn(bobSecond, "bob", json.RawMessage(`{"id":"bob"}`), nil, nil); !ok {
		t.Fatal("Expected second bob signin to succeed")
	}

	select {
	case message := <-alice.Send:
		t.Fatalf("Unexpected duplicate watchlist event: %s", message)
	case <-time.After(20 * time.Millisecond):
	}

	hub.UnregisterClient(bob)
	select {
	case message := <-alice.Send:
		t.Fatalf("Unexpected offline event while another connection is online: %s", message)
	case <-time.After(20 * time.Millisecond):
	}

	hub.UnregisterClient(bobSecond)
	offline := nextEvent(t, alice)
	if offline.Event != "pusher_internal:watchlist_events" {
		t.Fatalf("Event = %q, want watchlist_events", offline.Event)
	}
	var offlineData struct {
		Events []struct {
			Name    string   `json:"name"`
			UserIDs []string `json:"user_ids"`
		} `json:"events"`
	}
	var raw string
	if err := json.Unmarshal(offline.Data, &raw); err != nil {
		t.Fatalf("Watchlist data is not a string: %v", err)
	}
	if err := json.Unmarshal([]byte(raw), &offlineData); err != nil {
		t.Fatalf("Failed to unmarshal watchlist data: %v", err)
	}
	if len(offlineData.Events) != 1 || offlineData.Events[0].Name != "offline" ||
		len(offlineData.Events[0].UserIDs) != 1 || offlineData.Events[0].UserIDs[0] != "bob" {
		t.Fatalf("Offline event = %+v, want bob offline", offlineData)
	}
}

func TestSignInRejectsDifferentUserOnSameConnection(t *testing.T) {
	hub := NewAppHub("test-app", nil)
	client := testClient("1.1", 1)
	hub.RegisterClient(client)

	if _, ok := hub.SignIn(client, "alice", json.RawMessage(`{"id":"alice"}`), nil, nil); !ok {
		t.Fatal("Expected first signin to succeed")
	}
	if _, ok := hub.SignIn(client, "bob", json.RawMessage(`{"id":"bob"}`), nil, nil); ok {
		t.Fatal("Expected signin as a different user to fail")
	}
}

func TestTerminateUserConnections(t *testing.T) {
	hub := NewAppHub("test-app", nil)
	first := testClient("1.1", 1)
	second := testClient("1.2", 1)
	firstUser := testClient("2.2", 1)

	for _, client := range []*Client{first, second, firstUser} {
		hub.RegisterClient(client)
	}
	if _, ok := hub.SignIn(first, "alice", json.RawMessage(`{"id":"alice"}`), nil, nil); !ok {
		t.Fatal("Expected first signin to succeed")
	}
	if _, ok := hub.SignIn(second, "alice", json.RawMessage(`{"id":"alice"}`), nil, nil); !ok {
		t.Fatal("Expected second signin to succeed")
	}
	if _, ok := hub.SignIn(firstUser, "bob", json.RawMessage(`{"id":"bob"}`), nil, nil); !ok {
		t.Fatal("Expected bob signin to succeed")
	}

	if terminated := hub.TerminateUserConnections("alice"); terminated != 2 {
		t.Fatalf("Terminated connections = %d, want 2", terminated)
	}
	if terminated := hub.TerminateUserConnections("alice"); terminated != 0 {
		t.Fatalf("Second termination = %d, want 0", terminated)
	}
	if id, _ := hub.SignedInUser(firstUser); id != "bob" {
		t.Fatalf("bob was unexpectedly terminated: %q", id)
	}
}

func TestCacheChannelStoresLastEvent(t *testing.T) {
	hub := NewAppHub("test-app", nil)
	defer hub.Close()

	wire := EncodeDataString(map[string]string{"state": "ready"})
	hub.PublishToChannel("cache-state", "state", wire, `{"state":"ready"}`, "")

	client := testClient("1.1", 4)
	hub.RegisterClient(client)

	var cache *CachedEvent
	_, accepted := hub.TrySubscribeWithAck(client, "cache-state", nil, func(result SubscribeResult) {
		cache = result.Cache
	})
	if !accepted {
		t.Fatal("Expected cache subscription to be accepted")
	}
	if cache == nil || cache.EventName != "state" || cache.DataString != `{"state":"ready"}` {
		t.Fatalf("Cached event = %+v, want the published event", cache)
	}

	info := hub.ChannelInfo("cache-state")
	if info.Cache == nil || info.SubscriptionCount != 1 || !info.Occupied {
		t.Fatalf("Channel info = %+v, want occupied with cache", info)
	}

	// Client events (BroadcastToChannel) must not replace the cached event.
	hub.BroadcastToChannel("cache-state", []byte(`{"event":"client-ignored"}`), "")
	if info := hub.ChannelInfo("cache-state"); info.Cache == nil || info.Cache.EventName != "state" {
		t.Fatalf("Cache was overwritten by a client event: %+v", info.Cache)
	}
}

func TestCacheMissWebhookIsDeduplicated(t *testing.T) {
	dispatcher := &recordingDispatcher{}
	hub := NewAppHub("test-app", dispatcher)
	defer hub.Close()

	first := testClient("1.1", 2)
	second := testClient("1.2", 2)
	hub.RegisterClient(first)
	hub.RegisterClient(second)

	var firstCache, secondCache *CachedEvent
	hub.TrySubscribeWithAck(first, "cache-empty", nil, func(result SubscribeResult) {
		firstCache = result.Cache
	})
	hub.TrySubscribeWithAck(second, "cache-empty", nil, func(result SubscribeResult) {
		secondCache = result.Cache
	})

	if firstCache != nil || secondCache != nil {
		t.Fatal("Expected no cached event for an empty cache channel")
	}

	cacheMisses := 0
	for _, event := range dispatcher.eventNames() {
		if event == "cache_miss" {
			cacheMisses++
		}
	}
	if cacheMisses != 1 {
		t.Fatalf("cache_miss webhooks = %d, want 1", cacheMisses)
	}
}

func TestExpiredCacheIsNotReturned(t *testing.T) {
	hub := NewAppHub("test-app", nil)
	wire := EncodeDataString(map[string]string{"old": "value"})
	hub.PublishToChannel("cache-expired", "old", wire, `{"old":"value"}`, "")

	defer hub.Close()
	hub.mu.Lock()
	expiredAt := time.Now().Add(-time.Second)
	hub.channelCache.set("cache-expired", &CachedEvent{ExpiresAt: expiredAt}, expiredAt)
	hub.mu.Unlock()

	if cache := hub.ChannelInfo("cache-expired").Cache; cache != nil {
		t.Fatalf("Expected expired cache to be cleared, got %+v", cache)
	}
}

func TestSubscriptionCountWebhook(t *testing.T) {
	dispatcher := &recordingDispatcher{}
	hub := NewAppHub("test-app", dispatcher)
	defer hub.Close()
	hub.appSettings = func() (bool, int) { return true, 0 }

	client := testClient("1.1", 2)
	hub.RegisterClient(client)
	hub.TrySubscribeWithAck(client, "public-count", nil, nil)
	hub.Unsubscribe(client, "public-count")

	var counts []int
	for _, event := range dispatcher.events {
		if event.Name == "subscription_count" && event.Channel == "public-count" {
			if event.SubscriptionCount == nil {
				t.Fatal("subscription_count webhook is missing the count")
			}
			counts = append(counts, *event.SubscriptionCount)
		}
	}
	if len(counts) != 2 || counts[0] != 1 || counts[1] != 0 {
		t.Fatalf("subscription_count webhooks = %v, want [1 0]", counts)
	}

	// Presence channels are excluded from subscription_count webhooks.
	presence := testClient("2.2", 2)
	hub.RegisterClient(presence)
	hub.TrySubscribeWithAck(presence, "presence-count", &ChannelMember{UserID: "u1"}, nil)
	for _, event := range dispatcher.events {
		if event.Name == "subscription_count" && event.Channel == "presence-count" {
			t.Fatal("Unexpected subscription_count webhook for a presence channel")
		}
	}
}

func TestSubscriptionCountUpdatesExistingSubscribers(t *testing.T) {
	hub := NewAppHub("count-app", nil)
	t.Cleanup(hub.Close)
	hub.appSettings = func() (bool, int) { return true, 0 }

	first := testClient("1.1", 8)
	second := testClient("2.1", 8)
	for _, client := range []*Client{first, second} {
		if err := hub.RegisterClient(client); err != nil {
			t.Fatal(err)
		}
	}

	assertCount := func(client *Client, want string) {
		t.Helper()
		event := nextEvent(t, client)
		var data string
		if err := json.Unmarshal(event.Data, &data); err != nil {
			t.Fatal(err)
		}
		if event.Event != "pusher_internal:subscription_count" || data != want {
			t.Fatalf("got %s %s, want subscription count %s", event.Event, data, want)
		}
	}
	hub.TrySubscribeWithAck(first, "news", nil, func(SubscribeResult) {
		first.TrySend(MarshalEvent("ack", "news", nil, ""))
	})
	if event := nextEvent(t, first); event.Event != "ack" {
		t.Fatalf("first event = %q, want ack", event.Event)
	}
	assertCount(first, `{"subscription_count":1}`)

	hub.TrySubscribeWithAck(second, "news", nil, nil)
	assertCount(first, `{"subscription_count":2}`)
	assertCount(second, `{"subscription_count":2}`)

	hub.Unsubscribe(second, "news")
	assertCount(first, `{"subscription_count":1}`)
}

func TestCacheEntriesExpireAndEvictOldest(t *testing.T) {
	now := time.Now()
	cache := newCacheEntries[string](2)
	cache.set("old", "old", now.Add(time.Second))
	cache.set("updated", "first", now.Add(2*time.Second))
	cache.set("updated", "latest", now.Add(3*time.Second))
	cache.set("new", "new", now.Add(4*time.Second))
	if _, ok := cache.get("old", now); ok {
		t.Fatal("oldest entry was retained after reaching the cache limit")
	}
	if got, ok := cache.get("updated", now); !ok || got != "latest" {
		t.Fatalf("updated cache value = %q, found = %t", got, ok)
	}
	if next := cache.expire(now.Add(3 * time.Second)); !next.Equal(now.Add(4 * time.Second)) {
		t.Fatalf("next expiry = %s", next)
	}
	if len(cache.byChannel) != 1 {
		t.Fatalf("cache still contains expired values: %d entries", len(cache.byChannel))
	}
}
