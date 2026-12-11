package api

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"kast/internal/config"
	"kast/internal/core"
)

const (
	testAppID     = "app-1"
	testAppKey    = "test-key"
	testAppSecret = "test-secret"
)

func newAPITestEnv(t *testing.T) (*API, *core.AppHub) {
	t.Helper()

	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{{
			AppID:             testAppID,
			AppKey:            testAppKey,
			AppSecret:         testAppSecret,
			SubscriptionCount: true,
		}},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	return NewAPI(globalHub, config.NewManagerFromConfig(cfg)), globalHub.GetOrCreateAppHub(testAppID)
}

func signedRequest(t *testing.T, method, path string, query url.Values, body []byte) *http.Request {
	t.Helper()

	if query == nil {
		query = url.Values{}
	}
	if len(body) > 0 {
		hasher := md5.New()
		hasher.Write(body)
		query.Set("body_md5", hex.EncodeToString(hasher.Sum(nil)))
	}
	query.Set("auth_key", testAppKey)
	query.Set("auth_timestamp", strconv.FormatInt(time.Now().Unix(), 10))
	query.Set("auth_version", "1.0")

	canonical, err := canonicalQueryString(query)
	if err != nil {
		t.Fatalf("Failed to canonicalize query: %v", err)
	}
	signature := core.SignHMACSHA256Hex(testAppSecret, []byte(method+"\n"+path+"\n"+canonical))
	query.Set("auth_signature", signature)

	return httptest.NewRequest(method, path+"?"+query.Encode(), bytes.NewReader(body))
}

func decodeResponse(t *testing.T, recorder *httptest.ResponseRecorder, dst any) {
	t.Helper()

	if err := json.Unmarshal(recorder.Body.Bytes(), dst); err != nil {
		t.Fatalf("Failed to decode response %s: %v", recorder.Body.String(), err)
	}
}

func addSubscriber(t *testing.T, hub *core.AppHub, socketID, channel string, member *core.ChannelMember) *core.Client {
	t.Helper()

	client := &core.Client{SocketID: socketID, Send: make(chan []byte, 8)}
	hub.RegisterClient(client)
	if _, accepted := hub.TrySubscribeWithAck(client, channel, member, nil); !accepted {
		t.Fatalf("Failed to subscribe %s to %s", socketID, channel)
	}
	return client
}

func TestEventsInfoReturnsRequestedCounts(t *testing.T) {
	api, hub := newAPITestEnv(t)
	defer hub.Close()

	addSubscriber(t, hub, "1.1", "public-events-info", nil)
	addSubscriber(t, hub, "2.1", "presence-events-info", &core.ChannelMember{UserID: "u1"})
	addSubscriber(t, hub, "2.2", "presence-events-info", &core.ChannelMember{UserID: "u2"})

	body := []byte(`{"name":"update","channel":"public-events-info","data":"{}","info":"subscription_count"}`)
	req := signedRequest(t, http.MethodPost, "/apps/app-1/events", nil, body)
	rr := httptest.NewRecorder()
	api.HandleEvents(rr, req, testAppID)
	if rr.Code != http.StatusOK {
		t.Fatalf("POST /events status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var response struct {
		Channels map[string]map[string]int `json:"channels"`
	}
	decodeResponse(t, rr, &response)
	if response.Channels["public-events-info"]["subscription_count"] != 1 {
		t.Fatalf("subscription_count = %v, want 1", response.Channels)
	}

	body = []byte(`{"name":"update","channel":"presence-events-info","data":"{}","info":"user_count"}`)
	req = signedRequest(t, http.MethodPost, "/apps/app-1/events", nil, body)
	rr = httptest.NewRecorder()
	api.HandleEvents(rr, req, testAppID)
	if rr.Code != http.StatusOK {
		t.Fatalf("POST /events status = %d, body = %s", rr.Code, rr.Body.String())
	}
	response.Channels = nil
	decodeResponse(t, rr, &response)
	if response.Channels["presence-events-info"]["user_count"] != 2 {
		t.Fatalf("user_count = %v, want 2", response.Channels)
	}
}

func TestSubscriptionCountInfoRequiresOptIn(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{{
			AppID:     testAppID,
			AppKey:    testAppKey,
			AppSecret: testAppSecret,
		}},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))
	hub := globalHub.GetOrCreateAppHub(testAppID)
	defer hub.Close()

	addSubscriber(t, hub, "1.1", "public-disabled-count", nil)

	t.Run("events", func(t *testing.T) {
		body := []byte(`{"name":"update","channel":"public-disabled-count","data":"{}","info":"subscription_count"}`)
		req := signedRequest(t, http.MethodPost, "/apps/app-1/events", nil, body)
		rr := httptest.NewRecorder()
		api.HandleEvents(rr, req, testAppID)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("POST /events status = %d, want 400", rr.Code)
		}
	})

	t.Run("batch events", func(t *testing.T) {
		body := []byte(`{"batch":[{"name":"update","channel":"public-disabled-count","data":"{}","info":"subscription_count"}]}`)
		req := signedRequest(t, http.MethodPost, "/apps/app-1/batch_events", nil, body)
		rr := httptest.NewRecorder()
		api.HandleBatchEvents(rr, req, testAppID)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("POST /batch_events status = %d, want 400", rr.Code)
		}
	})

	t.Run("channel info", func(t *testing.T) {
		query := url.Values{"info": {"subscription_count"}}
		req := signedRequest(t, http.MethodGet, "/apps/app-1/channels/public-disabled-count", query, nil)
		rr := httptest.NewRecorder()
		api.HandleChannel(rr, req, testAppID, "public-disabled-count")
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("GET /channels status = %d, want 400", rr.Code)
		}
	})
}

func TestBatchEventsInfo(t *testing.T) {
	api, hub := newAPITestEnv(t)
	defer hub.Close()

	addSubscriber(t, hub, "1.1", "batch-public", nil)
	addSubscriber(t, hub, "2.1", "presence-batch", &core.ChannelMember{UserID: "u1"})

	body := []byte(`{"batch":[
		{"name":"first","channel":"batch-public","data":"{}","info":"subscription_count"},
		{"name":"second","channel":"presence-batch","data":"{}","info":"user_count"},
		{"name":"third","channel":"batch-public","data":"{}"}
	]}`)
	req := signedRequest(t, http.MethodPost, "/apps/app-1/batch_events", nil, body)
	rr := httptest.NewRecorder()
	api.HandleBatchEvents(rr, req, testAppID)
	if rr.Code != http.StatusOK {
		t.Fatalf("POST /batch_events status = %d, body = %s", rr.Code, rr.Body.String())
	}

	var response struct {
		Batch []map[string]int `json:"batch"`
	}
	decodeResponse(t, rr, &response)
	if len(response.Batch) != 3 {
		t.Fatalf("Batch response = %+v, want 3 entries", response.Batch)
	}
	if response.Batch[0]["subscription_count"] != 1 {
		t.Fatalf("Batch[0] = %v, want subscription_count 1", response.Batch[0])
	}
	if response.Batch[1]["user_count"] != 1 {
		t.Fatalf("Batch[1] = %v, want user_count 1", response.Batch[1])
	}
	if len(response.Batch[2]) != 0 {
		t.Fatalf("Batch[2] = %v, want no attributes", response.Batch[2])
	}
}

func TestChannelsEndpoints(t *testing.T) {
	api, hub := newAPITestEnv(t)
	defer hub.Close()

	addSubscriber(t, hub, "1.1", "public-one", nil)
	addSubscriber(t, hub, "2.1", "presence-room", &core.ChannelMember{UserID: "u1"})
	addSubscriber(t, hub, "2.2", "presence-room", &core.ChannelMember{UserID: "u1"})
	addSubscriber(t, hub, "2.3", "presence-room", &core.ChannelMember{UserID: "u2"})

	t.Run("list channels filtered by presence prefix", func(t *testing.T) {
		query := url.Values{"filter_by_prefix": {"presence-"}, "info": {"user_count"}}
		req := signedRequest(t, http.MethodGet, "/apps/app-1/channels", query, nil)
		rr := httptest.NewRecorder()
		api.HandleChannels(rr, req, testAppID)
		if rr.Code != http.StatusOK {
			t.Fatalf("GET /channels status = %d, body = %s", rr.Code, rr.Body.String())
		}

		var response struct {
			Channels map[string]map[string]int `json:"channels"`
		}
		decodeResponse(t, rr, &response)
		if _, ok := response.Channels["public-one"]; ok {
			t.Fatalf("Prefix filter leaked a public channel: %v", response.Channels)
		}
		if response.Channels["presence-room"]["user_count"] != 2 {
			t.Fatalf("user_count = %v, want 2 distinct users", response.Channels)
		}
	})

	t.Run("user_count requires a presence prefix", func(t *testing.T) {
		query := url.Values{"info": {"user_count"}}
		req := signedRequest(t, http.MethodGet, "/apps/app-1/channels", query, nil)
		rr := httptest.NewRecorder()
		api.HandleChannels(rr, req, testAppID)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("GET /channels status = %d, want 400", rr.Code)
		}
	})

	t.Run("single public channel subscription count", func(t *testing.T) {
		query := url.Values{"info": {"subscription_count"}}
		req := signedRequest(t, http.MethodGet, "/apps/app-1/channels/public-one", query, nil)
		rr := httptest.NewRecorder()
		api.HandleChannel(rr, req, testAppID, "public-one")
		if rr.Code != http.StatusOK {
			t.Fatalf("GET /channels/public-one status = %d, body = %s", rr.Code, rr.Body.String())
		}

		var response struct {
			Occupied          bool `json:"occupied"`
			SubscriptionCount int  `json:"subscription_count"`
		}
		decodeResponse(t, rr, &response)
		if !response.Occupied || response.SubscriptionCount != 1 {
			t.Fatalf("Public channel info = %+v", response)
		}
	})

	t.Run("invalid info attribute for channel type", func(t *testing.T) {
		query := url.Values{"info": {"user_count"}}
		req := signedRequest(t, http.MethodGet, "/apps/app-1/channels/public-one", query, nil)
		rr := httptest.NewRecorder()
		api.HandleChannel(rr, req, testAppID, "public-one")
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("GET /channels/public-one?info=user_count status = %d, want 400", rr.Code)
		}

		query = url.Values{"info": {"subscription_count"}}
		req = signedRequest(t, http.MethodGet, "/apps/app-1/channels/presence-room", query, nil)
		rr = httptest.NewRecorder()
		api.HandleChannel(rr, req, testAppID, "presence-room")
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("subscription_count on presence channel status = %d, want 400", rr.Code)
		}
	})

	t.Run("presence users are sorted", func(t *testing.T) {
		req := signedRequest(t, http.MethodGet, "/apps/app-1/channels/presence-room/users", nil, nil)
		rr := httptest.NewRecorder()
		api.HandleChannelUsers(rr, req, testAppID, "presence-room")
		if rr.Code != http.StatusOK {
			t.Fatalf("GET users status = %d, body = %s", rr.Code, rr.Body.String())
		}

		var response struct {
			Users []struct {
				ID string `json:"id"`
			} `json:"users"`
		}
		decodeResponse(t, rr, &response)
		if len(response.Users) != 2 || response.Users[0].ID != "u1" || response.Users[1].ID != "u2" {
			t.Fatalf("Users = %+v, want u1 and u2", response.Users)
		}
	})

	t.Run("users endpoint rejects non-presence channels", func(t *testing.T) {
		req := signedRequest(t, http.MethodGet, "/apps/app-1/channels/public-one/users", nil, nil)
		rr := httptest.NewRecorder()
		api.HandleChannelUsers(rr, req, testAppID, "public-one")
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("GET users for public channel status = %d, want 400", rr.Code)
		}
	})
}

func TestChannelCacheInfo(t *testing.T) {
	api, hub := newAPITestEnv(t)
	defer hub.Close()

	hub.PublishToChannel(
		"cache-state",
		"sync",
		core.EncodeDataString(map[string]string{"value": "cached"}),
		`{"value":"cached"}`,
		"",
	)

	query := url.Values{"info": {"cache"}}
	req := signedRequest(t, http.MethodGet, "/apps/app-1/channels/cache-state", query, nil)
	rr := httptest.NewRecorder()
	api.HandleChannel(rr, req, testAppID, "cache-state")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET cache channel status = %d, body = %s", rr.Code, rr.Body.String())
	}

	var response struct {
		Occupied bool `json:"occupied"`
		Cache    *struct {
			Data string `json:"data"`
			TTL  int    `json:"ttl"`
		} `json:"cache"`
	}
	decodeResponse(t, rr, &response)
	if response.Occupied {
		t.Fatal("Cache-only channel should not be occupied")
	}
	if response.Cache == nil || response.Cache.Data != `{"value":"cached"}` {
		t.Fatalf("Cache = %+v, want cached data", response.Cache)
	}
	if response.Cache.TTL <= 0 || response.Cache.TTL > int(core.CacheTTL/time.Second) {
		t.Fatalf("Cache TTL = %d, want within (0, %d]", response.Cache.TTL, int(core.CacheTTL/time.Second))
	}

	query = url.Values{"info": {"cache"}}
	req = signedRequest(t, http.MethodGet, "/apps/app-1/channels/public-one", query, nil)
	rr = httptest.NewRecorder()
	api.HandleChannel(rr, req, testAppID, "public-one")
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("cache on non-cache channel status = %d, want 400", rr.Code)
	}
}

func TestTerminateUserConnectionsEndpoint(t *testing.T) {
	api, hub := newAPITestEnv(t)
	defer hub.Close()

	client := &core.Client{SocketID: "1.1", Send: make(chan []byte, 4)}
	hub.RegisterClient(client)
	if _, ok := hub.SignIn(client, "alice", json.RawMessage(`{"id":"alice"}`), nil, nil); !ok {
		t.Fatal("Failed to sign in alice")
	}

	body := []byte(`{}`)
	req := signedRequest(t, http.MethodPost, "/apps/app-1/users/alice/terminate_connections", nil, body)
	rr := httptest.NewRecorder()
	api.HandleTerminateUserConnections(rr, req, testAppID, "alice")
	if rr.Code != http.StatusOK {
		t.Fatalf("POST terminate_connections status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if id, _ := hub.SignedInUser(client); id != "" {
		t.Fatalf("User is still signed in after termination: %q", id)
	}
}

func TestChannelsEndpointRequiresAuth(t *testing.T) {
	api, hub := newAPITestEnv(t)
	defer hub.Close()

	req := httptest.NewRequest(http.MethodGet, "/apps/app-1/channels", nil)
	rr := httptest.NewRecorder()
	api.HandleChannels(rr, req, testAppID)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("GET /channels without auth status = %d, want 401", rr.Code)
	}
}
