package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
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
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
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
	allowLocalWebhooks := flag.Bool("allow-local-webhooks", false, "allow webhook delivery to loopback destinations, including localhost")
	dashboardBind := flag.String("dashboard-bind", "127.0.0.1", "address to bind the dashboard listener")
	metricsBind := flag.String("metrics-bind", "127.0.0.1", "address to bind the metrics listener")
	checkConfig := flag.Bool("check-config", false, "validate the configuration and print the three listener ports")
	flag.Parse()
	config.AllowLoopbackWebhooks = *allowLocalWebhooks
	if *checkConfig {
		manager, err := config.NewManager(*configPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		cfg := manager.GetConfig()
		fmt.Println(cfg.Port, cfg.MetricsPort, cfg.DashboardPort)
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *configPath, *dashboardBind, *metricsBind); err != nil {
		slog.Error("Kast stopped", "error", err)
		os.Exit(1)
	}
}

func run(parent context.Context, configPath, dashboardBind, metricsBind string) error {
	ctx, stop := context.WithCancel(parent)
	defer stop()
	manager, err := config.NewManager(configPath)
	if err != nil {
		return err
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

	dashboardHandler, err := dashboard.NewServer(debugObserver, manager, globalHub).Handler()
	if err != nil {
		return fmt.Errorf("load dashboard assets: %w", err)
	}
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	mainMux := newRootMux(ws.NewServer(globalHub, manager), api.NewAPI(globalHub, manager), manager)

	endpoints := []struct {
		name    string
		addr    string
		handler http.Handler
	}{
		{"Pusher", net.JoinHostPort("", cfg.Port), mainMux},
		{"metrics", net.JoinHostPort(metricsBind, cfg.MetricsPort), metricsMux},
		{"dashboard", net.JoinHostPort(dashboardBind, cfg.DashboardPort), dashboardHandler},
	}

	listeners := make([]net.Listener, 0, len(endpoints))
	for _, endpoint := range endpoints {
		listener, err := net.Listen("tcp", endpoint.addr)
		if err != nil {
			return fmt.Errorf("listen for %s on %s: %w", endpoint.name, endpoint.addr, err)
		}
		defer listener.Close()
		listeners = append(listeners, listener)
	}

	servers := make([]*http.Server, 0, len(endpoints))
	serverErrors := make(chan error, len(endpoints))
	for i, endpoint := range endpoints {
		server := &http.Server{
			Handler:           endpoint.handler,
			BaseContext:       func(net.Listener) context.Context { return ctx },
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		servers = append(servers, server)
		listener := listeners[i]
		slog.Info("Server listening", "service", endpoint.name, "addr", listener.Addr())
		go func() {
			if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				serverErrors <- fmt.Errorf("%s server: %w", endpoint.name, err)
			}
		}()
	}
	go watchConfig(ctx, configPath, manager, globalHub, logLevel)

	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-serverErrors:
	}
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var shutdown sync.WaitGroup
	for i, server := range servers {
		shutdown.Add(1)
		go func() {
			defer shutdown.Done()
			if err := server.Shutdown(shutdownCtx); err != nil {
				slog.Error("Server shutdown failed", "service", endpoints[i].name, "error", err)
			}
		}()
	}
	shutdown.Wait()
	globalHub.Close(shutdownCtx)
	webhookDispatcher.Shutdown(shutdownCtx)
	return serveErr
}
