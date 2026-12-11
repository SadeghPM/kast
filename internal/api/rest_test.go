package api

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"kast/internal/config"
	"kast/internal/core"
)

func TestHandleEventsBadAppID(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	body := []byte(`{"name":"my-event","channel":"my-channel","data":"{\"message\":\"hello\"}"}`)

	req := httptest.NewRequest("POST", "/apps/wrong-id/events", bytes.NewBuffer(body))
	rr := httptest.NewRecorder()

	api.HandleEvents(rr, req, "wrong-id")

	if status := rr.Code; status != http.StatusNotFound {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusNotFound)
	}
}

func TestHandleEventsAuth(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	body := []byte(`{"name":"my-event","channel":"my-channel","data":"{\"message\":\"hello\"}"}`)

	// Create MD5
	hasher := md5.New()
	hasher.Write(body)
	bodyMD5 := hex.EncodeToString(hasher.Sum(nil))

	authKey := "test-key"
	authTimestamp := fmt.Sprintf("%d", time.Now().Unix())
	authVersion := "1.0"

	// Create Signature
	queryParams := fmt.Sprintf("auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s", authKey, authTimestamp, authVersion, bodyMD5)
	stringToSign := fmt.Sprintf("POST\n/apps/123/events\n%s", queryParams)

	mac := hmac.New(sha256.New, []byte("test-secret"))
	mac.Write([]byte(stringToSign))
	authSignature := hex.EncodeToString(mac.Sum(nil))

	url := fmt.Sprintf("/apps/123/events?auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s&auth_signature=%s",
		authKey, authTimestamp, authVersion, bodyMD5, authSignature)

	req := httptest.NewRequest("POST", url, bytes.NewBuffer(body))
	rr := httptest.NewRecorder()

	api.HandleEvents(rr, req, "123")

	if status := rr.Code; status != http.StatusOK {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusOK)
	}
}

func TestHandleEventsAuthFailure_BadKey(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	body := []byte(`{"name":"my-event","channel":"my-channel","data":"{\"message\":\"hello\"}"}`)

	// Create MD5
	hasher := md5.New()
	hasher.Write(body)
	bodyMD5 := hex.EncodeToString(hasher.Sum(nil))

	authKey := "wrong-key"
	authTimestamp := fmt.Sprintf("%d", time.Now().Unix())
	authVersion := "1.0"

	// Create Signature
	queryParams := fmt.Sprintf("auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s", authKey, authTimestamp, authVersion, bodyMD5)
	stringToSign := fmt.Sprintf("POST\n/apps/123/events\n%s", queryParams)

	mac := hmac.New(sha256.New, []byte("test-secret"))
	mac.Write([]byte(stringToSign))
	authSignature := hex.EncodeToString(mac.Sum(nil))

	url := fmt.Sprintf("/apps/123/events?auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s&auth_signature=%s",
		authKey, authTimestamp, authVersion, bodyMD5, authSignature)

	req := httptest.NewRequest("POST", url, bytes.NewBuffer(body))
	rr := httptest.NewRecorder()

	api.HandleEvents(rr, req, "123")

	if status := rr.Code; status != http.StatusUnauthorized {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusUnauthorized)
	}
}

func TestHandleEventsAuthFailure_BadMD5(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	body := []byte(`{"name":"my-event","channel":"my-channel","data":"{\"message\":\"hello\"}"}`)

	// Incorrect MD5
	bodyMD5 := "00000000000000000000000000000000"

	authKey := "test-key"
	authTimestamp := fmt.Sprintf("%d", time.Now().Unix())
	authVersion := "1.0"

	// Create Signature
	queryParams := fmt.Sprintf("auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s", authKey, authTimestamp, authVersion, bodyMD5)
	stringToSign := fmt.Sprintf("POST\n/apps/123/events\n%s", queryParams)

	mac := hmac.New(sha256.New, []byte("test-secret"))
	mac.Write([]byte(stringToSign))
	authSignature := hex.EncodeToString(mac.Sum(nil))

	url := fmt.Sprintf("/apps/123/events?auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s&auth_signature=%s",
		authKey, authTimestamp, authVersion, bodyMD5, authSignature)

	req := httptest.NewRequest("POST", url, bytes.NewBuffer(body))
	rr := httptest.NewRecorder()

	api.HandleEvents(rr, req, "123")

	if status := rr.Code; status != http.StatusUnauthorized {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusUnauthorized)
	}
}

func TestHandleEventsAuthFailure_BadSignature(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	body := []byte(`{"name":"my-event","channel":"my-channel","data":"{\"message\":\"hello\"}"}`)

	// Create MD5
	hasher := md5.New()
	hasher.Write(body)
	bodyMD5 := hex.EncodeToString(hasher.Sum(nil))

	authKey := "test-key"
	authTimestamp := fmt.Sprintf("%d", time.Now().Unix())
	authVersion := "1.0"

	authSignature := "0000000000000000000000000000000000000000000000000000000000000000"

	url := fmt.Sprintf("/apps/123/events?auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s&auth_signature=%s",
		authKey, authTimestamp, authVersion, bodyMD5, authSignature)

	req := httptest.NewRequest("POST", url, bytes.NewBuffer(body))
	rr := httptest.NewRecorder()

	api.HandleEvents(rr, req, "123")

	if status := rr.Code; status != http.StatusUnauthorized {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusUnauthorized)
	}
}

func TestHandleEventsInvalidJSON(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	body := []byte(`{invalid json`)

	// Create MD5
	hasher := md5.New()
	hasher.Write(body)
	bodyMD5 := hex.EncodeToString(hasher.Sum(nil))

	authKey := "test-key"
	authTimestamp := fmt.Sprintf("%d", time.Now().Unix())
	authVersion := "1.0"

	// Create Signature
	queryParams := fmt.Sprintf("auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s", authKey, authTimestamp, authVersion, bodyMD5)
	stringToSign := fmt.Sprintf("POST\n/apps/123/events\n%s", queryParams)

	mac := hmac.New(sha256.New, []byte("test-secret"))
	mac.Write([]byte(stringToSign))
	authSignature := hex.EncodeToString(mac.Sum(nil))

	url := fmt.Sprintf("/apps/123/events?auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s&auth_signature=%s",
		authKey, authTimestamp, authVersion, bodyMD5, authSignature)

	req := httptest.NewRequest("POST", url, bytes.NewBuffer(body))
	rr := httptest.NewRecorder()

	api.HandleEvents(rr, req, "123")

	if status := rr.Code; status != http.StatusBadRequest {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusBadRequest)
	}
}

func TestHandleEventsPayloadTooLarge(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	// Create a body larger than 1MB
	largeBody := bytes.Repeat([]byte("a"), 1048576+1)

	url := "/apps/123/events"
	req := httptest.NewRequest("POST", url, bytes.NewBuffer(largeBody))
	rr := httptest.NewRecorder()

	api.HandleEvents(rr, req, "123")

	if status := rr.Code; status != http.StatusRequestEntityTooLarge {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusRequestEntityTooLarge)
	}
}

func TestHandleEventsMethodNotAllowed(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	url := "/apps/123/events"
	req := httptest.NewRequest("GET", url, nil)
	rr := httptest.NewRecorder()

	api.HandleEvents(rr, req, "123")

	if status := rr.Code; status != http.StatusMethodNotAllowed {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusMethodNotAllowed)
	}
}

func TestHandleEventsAppNotFound(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	url := "/apps/999/events"
	req := httptest.NewRequest("POST", url, bytes.NewBuffer([]byte(`{}`)))
	rr := httptest.NewRecorder()

	api.HandleEvents(rr, req, "999")

	if status := rr.Code; status != http.StatusNotFound {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusNotFound)
	}
}

func TestHandleEventsValidation(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	tooManyChannels := make([]string, 101)
	for i := range tooManyChannels {
		tooManyChannels[i] = "channel-" + fmt.Sprint(i)
	}
	emptyObject := "{}"
	tooManyBody, err := json.Marshal(TriggerPayload{
		Name:     "my-event",
		Channels: tooManyChannels,
		Data:     &emptyObject,
	})
	if err != nil {
		t.Fatalf("Failed to marshal payload: %v", err)
	}

	tests := []struct {
		name string
		body []byte
	}{
		{"missing event name", []byte(`{"channel":"my-channel","data":"{}"}`)},
		{"missing channels", []byte(`{"name":"my-event","data":"{}"}`)},
		{"missing data", []byte(`{"name":"my-event","channel":"my-channel"}`)},
		{"too many channels", tooManyBody},
		{"empty channel", []byte(`{"name":"my-event","channel":"","data":"{}"}`)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := signedEventsRequest(tc.body, "test-key", "test-secret")
			rr := httptest.NewRecorder()
			api.HandleEvents(rr, req, "123")

			if rr.Code != http.StatusBadRequest {
				t.Errorf("Expected status %d, got %d: %s", http.StatusBadRequest, rr.Code, rr.Body.String())
			}
		})
	}
}

func signedEventsRequest(body []byte, appKey, appSecret string) *http.Request {
	hasher := md5.New()
	hasher.Write(body)
	bodyMD5 := hex.EncodeToString(hasher.Sum(nil))

	authTimestamp := fmt.Sprintf("%d", time.Now().Unix())
	authVersion := "1.0"
	queryParams := fmt.Sprintf("auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s", appKey, authTimestamp, authVersion, bodyMD5)
	stringToSign := fmt.Sprintf("POST\n/apps/123/events\n%s", queryParams)

	mac := hmac.New(sha256.New, []byte(appSecret))
	mac.Write([]byte(stringToSign))
	authSignature := hex.EncodeToString(mac.Sum(nil))

	url := fmt.Sprintf("/apps/123/events?auth_key=%s&auth_timestamp=%s&auth_version=%s&body_md5=%s&auth_signature=%s",
		appKey, authTimestamp, authVersion, bodyMD5, authSignature)

	return httptest.NewRequest("POST", url, bytes.NewBuffer(body))
}

type errReader int

func (errReader) Read(p []byte) (n int, err error) {
	return 0, errors.New("test error")
}

func TestHandleEventsBadBody(t *testing.T) {
	cfg := &config.Config{
		Port: "6001",
		Apps: []config.AppConfig{
			{
				AppID:     "123",
				AppKey:    "test-key",
				AppSecret: "test-secret",
			},
		},
	}
	globalHub := core.NewGlobalHub(nil, nil)
	api := NewAPI(globalHub, config.NewManagerFromConfig(cfg))

	url := "/apps/123/events"
	req := httptest.NewRequest("POST", url, errReader(0))
	rr := httptest.NewRecorder()

	api.HandleEvents(rr, req, "123")

	if status := rr.Code; status != http.StatusBadRequest {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusBadRequest)
	}
}
