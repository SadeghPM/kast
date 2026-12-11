package dashboard

import (
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"kast/internal/core"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		if origin == "" {
			return true
		}
		parsed, err := url.Parse(origin)
		if err != nil {
			return false
		}
		return strings.EqualFold(parsed.Host, r.Host)
	},
}

type NotifierAdapter struct {
	observer *Observer
}

func NewNotifierAdapter(observer *Observer) *NotifierAdapter {
	return &NotifierAdapter{observer: observer}
}

func (n *NotifierAdapter) Notify(appID, eventType, socketID, channel, event, data string) {
	n.observer.Notify(DebugEvent{
		AppID:    appID,
		Type:     eventType,
		SocketID: socketID,
		Channel:  channel,
		Event:    event,
		Data:     data,
	})
}

func (n *NotifierAdapter) HasSubscribers(appID string) bool {
	return n.observer.HasSubscribers(appID)
}

var _ core.DebugNotifier = (*NotifierAdapter)(nil)

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	appID := r.URL.Query().Get("app_id")
	if appID == "" {
		http.Error(w, "app_id is required", http.StatusBadRequest)
		return
	}
	app := s.configManager.GetAppByID(appID)
	if app == nil {
		http.Error(w, "App not found", http.StatusNotFound)
		return
	}

	cfg := s.configManager.GetConfig()
	if writeAuthError(w, s.authorizeWebSocket(r, cfg)) {
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		slog.Error("Failed to upgrade dashboard websocket", "error", err)
		return
	}
	defer conn.Close()

	ch := s.observer.Subscribe(appID)
	defer s.observer.Unsubscribe(appID, ch)

	done := make(chan struct{})
	go func() {
		defer close(done)
		conn.SetReadLimit(1024)
		conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		conn.SetPongHandler(func(string) error {
			conn.SetReadDeadline(time.Now().Add(60 * time.Second))
			return nil
		})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-app.Done():
			return
		case <-cfg.AdminTokenDone():
			return
		case <-r.Context().Done():
			return
		case event, ok := <-ch:
			if !ok {
				return
			}
			select {
			case <-app.Done():
				return
			case <-cfg.AdminTokenDone():
				return
			default:
			}
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteJSON(event); err != nil {
				return
			}
		case <-ticker.C:
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		case <-done:
			return
		}
	}
}
