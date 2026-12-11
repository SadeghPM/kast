package dashboard

import (
	"encoding/json"
	"io/fs"
	"net/http"
	"strings"
	"sync"

	"kast/internal/config"
	"kast/internal/core"
)

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", strings.Join([]string{
			"default-src 'self'",
			"script-src 'self' 'unsafe-inline'",
			"style-src 'self' 'unsafe-inline'",
			"img-src 'self' data:",
			"font-src 'self' data:",
			"connect-src 'self' ws: wss:",
			"object-src 'none'",
			"base-uri 'none'",
			"form-action 'self'",
			"frame-ancestors 'none'",
		}, "; "))
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=()")
		h.Set("Cross-Origin-Opener-Policy", "same-origin")
		h.Set("Cross-Origin-Resource-Policy", "same-origin")
		next.ServeHTTP(w, r)
	})
}

type Server struct {
	observer      *Observer
	configManager *config.Manager
	globalHub     *core.GlobalHub

	ticketsMu sync.Mutex
	tickets   map[string]wsTicket

	authGuard *authThrottle
}

func NewServer(observer *Observer, manager *config.Manager, hub *core.GlobalHub) *Server {
	return &Server{
		observer:      observer,
		configManager: manager,
		globalHub:     hub,
		tickets:       make(map[string]wsTicket),
		authGuard:     newAuthThrottle(),
	}
}

func (s *Server) Handler() (http.Handler, error) {
	mux := http.NewServeMux()

	mux.HandleFunc("/api/apps", s.authMiddleware(s.handleAppsRouter))
	mux.HandleFunc("/ws", s.handleWebSocket)
	mux.HandleFunc("/api/trigger", s.authMiddleware(s.handleTrigger))
	mux.HandleFunc("/api/ticket", s.handleTicket)
	mux.HandleFunc("/api/health", s.handleHealth)
	uiContent, err := fs.Sub(uiFS, "ui")
	if err != nil {
		return nil, err
	}

	mux.HandleFunc("/admin", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, uiContent, "admin.html")
	})
	mux.HandleFunc("/admin/", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/admin", http.StatusFound)
	})

	fileServer := http.FileServer(http.FS(uiContent))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.ServeFileFS(w, r, uiContent, "admin.html")
			return
		}
		fileServer.ServeHTTP(w, r)
	})

	return securityHeaders(mux), nil
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	cfg := s.configManager.GetConfig()
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":     "online",
		"apps_count": len(cfg.Apps),
	})
}
