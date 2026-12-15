package dashboard

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"kast/internal/config"
	"kast/internal/core"
)

func decodeJSONBody[T any](w http.ResponseWriter, r *http.Request, maxBytes int64) (T, bool) {
	var dst T
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	defer r.Body.Close()

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Bad request", http.StatusBadRequest)
		return dst, false
	}
	if err := json.Unmarshal(body, &dst); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return dst, false
	}
	return dst, true
}

func appErrorStatus(err error) int {
	switch {
	case errors.Is(err, config.ErrAppExists), errors.Is(err, config.ErrConfigChanged), errors.Is(err, config.ErrAppChanged):
		return http.StatusConflict
	case errors.Is(err, config.ErrAppInvalid):
		return http.StatusBadRequest
	case errors.Is(err, config.ErrAppNotFound):
		return http.StatusNotFound
	default:
		return http.StatusInternalServerError
	}
}

func (s *Server) handleAppsRouter(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.handleApps(w, r)
	case http.MethodPost:
		s.handleCreateApp(w, r)
	case http.MethodPut:
		s.handleUpdateApp(w, r)
	case http.MethodDelete:
		s.handleDeleteApp(w, r)
	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

func appResponse(app config.AppConfig) map[string]any {
	return map[string]any{
		"app_id":             app.AppID,
		"app_key":            app.AppKey,
		"app_secret":         app.AppSecret,
		"allowed_origins":    app.AllowedOrigins,
		"webhooks":           app.Webhooks,
		"subscription_count": app.SubscriptionCount,
		"max_connections":    app.MaxConnections,
		"revision":           app.Revision(),
	}
}

// writeJSON mirrors api.writeJSON but encodes fully before writing the status
// so a marshal failure still returns a clean 500 response.
func writeJSON(w http.ResponseWriter, status int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		slog.Error("Failed to marshal JSON response", "error", err)
		http.Error(w, "Internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func (s *Server) handleApps(w http.ResponseWriter, r *http.Request) {
	cfg := s.configManager.GetConfig()
	apps := make([]map[string]any, 0, len(cfg.Apps))

	for _, app := range cfg.Apps {
		apps = append(apps, appResponse(app))
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"host": cfg.Host,
		"apps": apps,
	})
}

type CreateAppRequest struct {
	AppID             string `json:"app_id"`
	SubscriptionCount bool   `json:"subscription_count"`
	MaxConnections    int    `json:"max_connections"`
}

func (s *Server) handleCreateApp(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSONBody[CreateAppRequest](w, r, 64*1024)
	if !ok {
		return
	}
	if req.AppID == "" {
		http.Error(w, "app_id is required", http.StatusBadRequest)
		return
	}

	if err := s.configManager.AddApp(config.AppConfig{
		AppID:             req.AppID,
		SubscriptionCount: req.SubscriptionCount,
		MaxConnections:    req.MaxConnections,
	}); err != nil {
		http.Error(w, err.Error(), appErrorStatus(err))
		return
	}

	s.respondWithApp(w, http.StatusCreated, req.AppID, "created")
}

// respondWithApp reads the app back after a mutation and writes its response.
func (s *Server) respondWithApp(w http.ResponseWriter, status int, appID, action string) {
	app := s.configManager.GetAppByID(appID)
	if app == nil {
		http.Error(w, "Internal error: app was "+action+" but could not be read back", http.StatusInternalServerError)
		return
	}
	writeJSON(w, status, appResponse(*app))
}

type UpdateAppRequest struct {
	ExpectedRevision  string   `json:"expected_revision"`
	AppID             string   `json:"app_id"`
	AllowedOrigins    []string `json:"allowed_origins"`
	Webhooks          []string `json:"webhooks"`
	SubscriptionCount bool     `json:"subscription_count"`
	MaxConnections    int      `json:"max_connections"`
}

func (s *Server) handleUpdateApp(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSONBody[UpdateAppRequest](w, r, 64*1024)
	if !ok {
		return
	}
	if req.AppID == "" {
		http.Error(w, "app_id is required", http.StatusBadRequest)
		return
	}

	if err := s.configManager.UpdateApp(req.AppID, config.AppUpdate{
		ExpectedRevision:  req.ExpectedRevision,
		AllowedOrigins:    req.AllowedOrigins,
		Webhooks:          req.Webhooks,
		SubscriptionCount: req.SubscriptionCount,
		MaxConnections:    req.MaxConnections,
	}); err != nil {
		http.Error(w, err.Error(), appErrorStatus(err))
		return
	}

	s.respondWithApp(w, http.StatusOK, req.AppID, "updated")
}

func (s *Server) handleDeleteApp(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeJSONBody[struct {
		AppID string `json:"app_id"`
	}](w, r, 64*1024)
	if !ok {
		return
	}
	if req.AppID == "" {
		http.Error(w, "app_id is required", http.StatusBadRequest)
		return
	}

	if err := s.configManager.DeleteAppWithHook(req.AppID, func(_, _ []config.AppConfig) {
		s.globalHub.RemoveAppHub(req.AppID)
	}); err != nil {
		http.Error(w, err.Error(), appErrorStatus(err))
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted", "app_id": req.AppID})
}

type TriggerRequest struct {
	AppID   string          `json:"app_id"`
	Channel string          `json:"channel"`
	Event   string          `json:"event"`
	Data    json.RawMessage `json:"data"`
}

func (s *Server) handleTrigger(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	req, ok := decodeJSONBody[TriggerRequest](w, r, 1*1024*1024)
	if !ok {
		return
	}
	if req.AppID == "" {
		http.Error(w, "app_id is required", http.StatusBadRequest)
		return
	}
	if req.Channel == "" || req.Event == "" {
		http.Error(w, "channel and event are required", http.StatusBadRequest)
		return
	}
	if !core.IsValidPublishChannelName(req.Channel) || !core.IsValidPublishEventName(req.Event) {
		http.Error(w, "Invalid channel or event name", http.StatusBadRequest)
		return
	}

	app := s.configManager.GetAppByID(req.AppID)
	if app == nil {
		http.Error(w, "App not found", http.StatusNotFound)
		return
	}

	var dataStr string
	if len(req.Data) > 0 && !bytes.Equal(req.Data, []byte("null")) {
		if req.Data[0] == '"' {
			_ = json.Unmarshal(req.Data, &dataStr)
		} else {
			var compact bytes.Buffer
			if err := json.Compact(&compact, req.Data); err != nil {
				http.Error(w, "Invalid data", http.StatusBadRequest)
				return
			}
			dataStr = compact.String()
		}
		if len(dataStr) > core.MaxEventDataBytes {
			http.Error(w, "Event message over 10k", http.StatusRequestEntityTooLarge)
			return
		}
	}

	escapedData, err := json.Marshal(dataStr)
	if err != nil {
		http.Error(w, "Invalid data", http.StatusBadRequest)
		return
	}
	release, ok := s.configManager.AcquireApp(app)
	if !ok {
		http.Error(w, "App configuration changed", http.StatusConflict)
		return
	}
	defer release()
	s.globalHub.GetOrCreateAppHub(req.AppID).PublishToChannel(req.Channel, req.Event, escapedData, dataStr, "")
	s.globalHub.Debugger.Notify(req.AppID, "api_message", "", req.Channel, req.Event, dataStr)

	w.WriteHeader(http.StatusOK)
}
