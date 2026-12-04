package dashboard

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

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
	tickets   map[string]time.Time

	authGuard *authThrottle
}

func NewServer(observer *Observer, manager *config.Manager, hub *core.GlobalHub) *Server {
	return &Server{
		observer:      observer,
		configManager: manager,
		globalHub:     hub,
		tickets:       make(map[string]time.Time),
		authGuard:     newAuthThrottle(),
	}
}

func (s *Server) handler() (http.Handler, error) {
	mux := http.NewServeMux()

	mux.HandleFunc("/api/apps", s.authMiddleware(s.handleAppsRouter))
	mux.HandleFunc("/ws", s.handleWebSocket)
	mux.HandleFunc("/api/trigger", s.authMiddleware(s.handleTrigger))
	mux.HandleFunc("/api/ticket", s.authMiddleware(s.handleTicket))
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

func (s *Server) Start(ctx context.Context) {
	cfg := s.configManager.GetConfig()
	port := cfg.DashboardPort
	if port == "" {
		port = "5174"
	}

	handler, err := s.handler()
	if err != nil {
		slog.Error("Failed to load dashboard UI assets", "error", err)
		return
	}

	addr := fmt.Sprintf(":%s", port)
	slog.Info("Starting Dashboard server", "addr", addr)

	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("Dashboard server failed", "error", err)
		}
	}()

	<-ctx.Done()
	slog.Info("Shutting down Dashboard server...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("Dashboard server shutdown error", "error", err)
	}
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
