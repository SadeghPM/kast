package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"kast/internal/api"
	"kast/internal/config"
	"kast/internal/core"
	"kast/internal/dashboard"
	"kast/internal/webhook"
	"kast/internal/ws"

	"github.com/fsnotify/fsnotify"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// newRootMux builds the routing table for the main server. It is a separate
// function so the routes (including /health) can be tested directly.
func newRootMux(wsServer *ws.Server, restAPI *api.API, manager *config.Manager) *http.ServeMux {
	mux := http.NewServeMux()

	// Liveness endpoint for load balancers, uptime monitors and the systemd
	// service. It always returns 200 while the process is up — the listener
	// serving it already proves the server works — and reports how many
	// tenants are loaded so monitoring can alert on a degenerate config.
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"status":     "ok",
			"apps_count": len(manager.GetConfig().Apps),
		})
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path

		// WebSocket endpoint for clients
		// URL example: /app/app-key?protocol=7&client=js&version=7.0.3&flash=false
		if strings.HasPrefix(path, "/app/") {
			// Extract appKey
			appKey := strings.TrimPrefix(path, "/app/")
			wsServer.HandleWebSocket(w, r, appKey)
			return
		}

		// REST API endpoints for backends (Laravel, official Pusher server
		// libraries, etc.). URLs are of the form /apps/{app_id}/...
		if strings.HasPrefix(path, "/apps/") {
			parts := strings.Split(strings.TrimPrefix(path, "/apps/"), "/")
			if len(parts) >= 2 {
				appID := parts[0]
				switch {
				case len(parts) == 2 && parts[1] == "events":
					restAPI.HandleEvents(w, r, appID)
					return
				case len(parts) == 2 && parts[1] == "batch_events":
					restAPI.HandleBatchEvents(w, r, appID)
					return
				case len(parts) == 2 && parts[1] == "channels":
					restAPI.HandleChannels(w, r, appID)
					return
				case len(parts) == 3 && parts[1] == "channels":
					restAPI.HandleChannel(w, r, appID, parts[2])
					return
				case len(parts) == 4 && parts[1] == "channels" && parts[3] == "users":
					restAPI.HandleChannelUsers(w, r, appID, parts[2])
					return
				case len(parts) == 4 && parts[1] == "users" && parts[3] == "terminate_connections":
					restAPI.HandleTerminateUserConnections(w, r, appID, parts[2])
					return
				}
			}
		}

		http.NotFound(w, r)
	})

	return mux
}

// reconcileAppHubs disconnects tenants that disappeared or whose credentials
// changed during a config reload. Editing origins or webhooks keeps existing
// connections alive.
func reconcileAppHubs(globalHub *core.GlobalHub, previous, current []config.AppConfig) {
	currentByID := make(map[string]config.AppConfig, len(current))
	for _, app := range current {
		currentByID[app.AppID] = app
	}

	for _, oldApp := range previous {
		newApp, ok := currentByID[oldApp.AppID]
		if !ok || oldApp.AppKey != newApp.AppKey || oldApp.AppSecret != newApp.AppSecret {
			globalHub.RemoveAppHub(oldApp.AppID)
		}
	}
}

func watchConfig(ctx context.Context, configPath string, manager *config.Manager, globalHub *core.GlobalHub, logLevel *slog.LevelVar) {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		slog.Error("Failed to create file watcher for hot-reload", "error", err)
		return
	}
	defer watcher.Close()

	configDir := filepath.Dir(configPath)
	configBase := filepath.Base(configPath)

	if err := watcher.Add(configDir); err != nil {
		slog.Error("Failed to watch configuration directory", "dir", configDir, "error", err)
		return
	}

	applyLogLevel := func(cfg *config.Config) {
		if cfg.Debug {
			logLevel.Set(slog.LevelDebug)
		} else {
			logLevel.Set(slog.LevelInfo)
		}
	}

	var reloadTimer *time.Timer
	var reloadC <-chan time.Time
	defer func() {
		if reloadTimer != nil {
			reloadTimer.Stop()
		}
	}()
	scheduleReload := func() {
		if reloadTimer == nil {
			reloadTimer = time.NewTimer(200 * time.Millisecond)
			reloadC = reloadTimer.C
			return
		}
		if !reloadTimer.Stop() {
			select {
			case <-reloadTimer.C:
			default:
			}
		}
		reloadTimer.Reset(200 * time.Millisecond)
		reloadC = reloadTimer.C
	}

	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-watcher.Events:
			if !ok {
				return
			}
			if filepath.Base(event.Name) != configBase {
				continue
			}
			if event.Has(fsnotify.Write) || event.Has(fsnotify.Create) || event.Has(fsnotify.Rename) {
				scheduleReload()
			}
		case <-reloadC:
			reloadC = nil
			slog.Info("Detected config change, auto-reloading configuration", "filename", configPath)
			if err := manager.ReloadWithHook(func(previous, next []config.AppConfig) {
				reconcileAppHubs(globalHub, previous, next)
			}); err != nil {
				slog.Error("Failed to auto-reload configuration", "error", err)
				continue
			}
			applyLogLevel(manager.GetConfig())
		case err, ok := <-watcher.Errors:
			if !ok {
				return
			}
			slog.Error("File watcher error", "error", err)
		}
	}
}

func main() {
	configPath := flag.String("config", "config.yaml", "path to the YAML configuration file")
	allowLocalWebhooks := flag.Bool("allow-local-webhooks", false, "allow webhook delivery to loopback addresses")
	flag.Parse()
	config.AllowLoopbackWebhooks = *allowLocalWebhooks

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	manager, err := config.NewManager(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load configuration: %v\n", err)
		os.Exit(1)
	}

	cfg := manager.GetConfig()

	logLevel := new(slog.LevelVar)
	if cfg.Debug {
		logLevel.Set(slog.LevelDebug)
	} else {
		logLevel.Set(slog.LevelInfo)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel}))
	slog.SetDefault(logger)

	debugObserver := dashboard.NewObserver()
	notifier := dashboard.NewNotifierAdapter(debugObserver)
	webhookDispatcher := webhook.NewDispatcher(manager, notifier)
	globalHub := core.NewGlobalHub(webhookDispatcher, notifier)
	globalHub.SetAppSettingsProvider(func(appID string) (bool, int) {
		app := manager.GetAppByID(appID)
		if app == nil {
			return false, 0
		}
		return app.SubscriptionCount, app.MaxConnections
	})

	go watchConfig(ctx, *configPath, manager, globalHub, logLevel)

	dashServer := dashboard.NewServer(debugObserver, manager, globalHub)
	var dashWG sync.WaitGroup
	dashWG.Add(1)
	go func() {
		defer dashWG.Done()
		dashServer.Start(ctx)
	}()

	wsServer := ws.NewServer(globalHub, manager)
	restAPI := api.NewAPI(globalHub, manager)

	mux := newRootMux(wsServer, restAPI, manager)

	// Start Prometheus metrics server on a separate port
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	metricsAddr := fmt.Sprintf(":%s", cfg.MetricsPort)
	slog.Info("Starting Prometheus metrics server", "addr", metricsAddr)

	metricsSrv := &http.Server{
		Addr:              metricsAddr,
		Handler:           metricsMux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
	}
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("Metrics ListenAndServe failed", "error", err)
			stop()
		}
	}()

	addr := fmt.Sprintf(":%s", cfg.Port)
	slog.Info("Starting Multi-Tenant Pusher clone server", "addr", addr)

	mainSrv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		if err := mainSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("ListenAndServe failed", "error", err)
			stop()
		}
	}()

	// Block until shutdown signal
	<-ctx.Done()
	slog.Info("Shutting down servers...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := mainSrv.Shutdown(shutdownCtx); err != nil {
		slog.Error("Main server shutdown error", "error", err)
	}
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
		slog.Error("Metrics server shutdown error", "error", err)
	}

	globalHub.Close()
	webhookDispatcher.Shutdown(shutdownCtx)
	dashWG.Wait()

	slog.Info("All servers stopped gracefully")
}
