package config

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestNewManager_WithPort(t *testing.T) {
	// Create a temporary directory
	tempDir, err := os.MkdirTemp("", "config_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create a temporary config file
	tempFile := filepath.Join(tempDir, "config.yaml")
	configData := []byte(`
port: "9090"
apps:
  - app_id: "test-app-id"
    app_key: "test_app_key"
    app_secret: "test_app_secret"
`)
	if err := os.WriteFile(tempFile, configData, 0644); err != nil {
		t.Fatalf("Failed to write temp config file: %v", err)
	}

	// Load config
	manager, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to create manager: %v", err)
	}
	cfg := manager.GetConfig()

	// Verify port
	if cfg.Port != "9090" {
		t.Errorf("Expected port '9090', got '%s'", cfg.Port)
	}

	// Verify apps
	if len(cfg.Apps) != 1 {
		t.Fatalf("Expected 1 app, got %d", len(cfg.Apps))
	}

	app := manager.GetAppByID("test-app-id")
	if app == nil {
		t.Fatalf("Expected app with ID 'test-app-id', got nil")
	}
	if app.AppID != "test-app-id" {
		t.Errorf("Expected app_id 'test-app-id', got '%s'", app.AppID)
	}
	if app.AppKey != "test_app_key" {
		t.Errorf("Expected app_key 'test_app_key', got '%s'", app.AppKey)
	}
	if app.AppSecret != "test_app_secret" {
		t.Errorf("Expected app_secret 'test_app_secret', got '%s'", app.AppSecret)
	}
}

func TestNewManager_DefaultPort(t *testing.T) {
	// Create a temporary directory
	tempDir, err := os.MkdirTemp("", "config_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create a temporary config file without port
	tempFile := filepath.Join(tempDir, "config.yaml")
	configData := []byte(`
apps:
  - app_id: "test-app-id2"
    app_key: "test_app_key2"
    app_secret: "test_app_secret2"
`)
	if err := os.WriteFile(tempFile, configData, 0644); err != nil {
		t.Fatalf("Failed to write temp config file: %v", err)
	}

	// Load config
	manager, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to create manager: %v", err)
	}
	cfg := manager.GetConfig()

	// Verify default port
	if cfg.Port != "6001" {
		t.Errorf("Expected default port '6001', got '%s'", cfg.Port)
	}

	// Verify default metrics port
	if cfg.MetricsPort != "9601" {
		t.Errorf("Expected default metrics port '9601', got '%s'", cfg.MetricsPort)
	}

	// Verify apps
	if len(cfg.Apps) != 1 {
		t.Fatalf("Expected 1 app, got %d", len(cfg.Apps))
	}

	app := manager.GetAppByKey("test_app_key2")
	if app == nil {
		t.Fatalf("Expected app with key 'test_app_key2', got nil")
	}
	if app.AppID != "test-app-id2" {
		t.Errorf("Expected app_id 'test-app-id2', got '%s'", app.AppID)
	}
}

func TestNewManager_HostDefaultsToLocalhost(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "config.yaml")
	configData := []byte(`
port: "7001"
apps: []
`)
	if err := os.WriteFile(tempFile, configData, 0644); err != nil {
		t.Fatalf("Failed to write temp config file: %v", err)
	}

	manager, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to create manager: %v", err)
	}

	if host := manager.GetConfig().Host; host != "http://localhost:7001" {
		t.Errorf("Expected default host 'http://localhost:7001', got '%s'", host)
	}
}

func TestNewManager_CustomHostNormalized(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "config.yaml")
	configData := []byte(`
port: "6001"
host: " HTTPS://push.example.com:8443/ "
apps: []
`)
	if err := os.WriteFile(tempFile, configData, 0644); err != nil {
		t.Fatalf("Failed to write temp config file: %v", err)
	}

	manager, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to create manager: %v", err)
	}

	if host := manager.GetConfig().Host; host != "https://push.example.com:8443" {
		t.Errorf("Expected normalized host 'https://push.example.com:8443', got '%s'", host)
	}
}

func TestNewManager_InvalidHost(t *testing.T) {
	tests := []struct {
		name string
		host string
	}{
		{"missing scheme", "push.example.com"},
		{"unsupported scheme", "ftp://push.example.com"},
		{"missing host", "https://"},
		{"path", "https://push.example.com/realtime"},
		{"query string", "https://push.example.com/?cluster=mt1"},
		{"fragment", "https://push.example.com/#realtime"},
		{"user credentials", "https://user:pass@push.example.com"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tempFile := filepath.Join(t.TempDir(), "config.yaml")
			configData := []byte("host: \"" + tc.host + "\"\napps: []\n")
			if err := os.WriteFile(tempFile, configData, 0644); err != nil {
				t.Fatalf("Failed to write temp config file: %v", err)
			}

			if _, err := NewManager(tempFile); err == nil {
				t.Errorf("Expected error for host %q, got nil", tc.host)
			}
		})
	}
}

func TestManager_Reload(t *testing.T) {
	// Create a temporary directory
	tempDir, err := os.MkdirTemp("", "config_test_reload")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create a temporary config file
	tempFile := filepath.Join(tempDir, "config.yaml")
	initialConfigData := []byte(`
port: "6001"
apps:
  - app_id: "app1"
    app_key: "key1"
    app_secret: "secret1"
`)
	if err := os.WriteFile(tempFile, initialConfigData, 0644); err != nil {
		t.Fatalf("Failed to write initial temp config file: %v", err)
	}

	// Load config
	manager, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to create manager: %v", err)
	}

	app1 := manager.GetAppByID("app1")
	if app1 == nil || app1.AppKey != "key1" {
		t.Fatalf("Expected app1 to have key1")
	}

	// Modify the config file
	updatedConfigData := []byte(`
port: "6001"
apps:
  - app_id: "app1"
    app_key: "key1_updated"
    app_secret: "secret1"
  - app_id: "app2"
    app_key: "key2"
    app_secret: "secret2"
`)
	if err := os.WriteFile(tempFile, updatedConfigData, 0644); err != nil {
		t.Fatalf("Failed to write updated temp config file: %v", err)
	}

	// Trigger Reload
	if err := manager.Reload(); err != nil {
		t.Fatalf("Failed to reload manager: %v", err)
	}

	// Verify updates
	app1Updated := manager.GetAppByID("app1")
	if app1Updated == nil || app1Updated.AppKey != "key1_updated" {
		t.Fatalf("Expected app1 to be updated to key1_updated, got %v", app1Updated)
	}

	app2 := manager.GetAppByID("app2")
	if app2 == nil || app2.AppKey != "key2" {
		t.Fatalf("Expected app2 to be loaded, got %v", app2)
	}
}

func TestManager_ReloadWithHookRunsBeforePublishing(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "config.yaml")
	initialConfigData := []byte(`
port: "6001"
apps:
  - app_id: "app1"
    app_key: "key1"
    app_secret: "secret1"
`)
	if err := os.WriteFile(tempFile, initialConfigData, 0644); err != nil {
		t.Fatalf("Failed to write initial temp config file: %v", err)
	}

	manager, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to create manager: %v", err)
	}

	updatedConfigData := []byte(`
port: "6001"
apps:
  - app_id: "app1"
    app_key: "key2"
    app_secret: "secret2"
`)
	if err := os.WriteFile(tempFile, updatedConfigData, 0644); err != nil {
		t.Fatalf("Failed to write updated temp config file: %v", err)
	}

	called := false
	err = manager.ReloadWithHook(func(previous, next []AppConfig) {
		called = true
		if len(previous) != 1 || previous[0].AppKey != "key1" {
			t.Errorf("Previous apps = %+v, want app1 with key1", previous)
		}
		if len(next) != 1 || next[0].AppKey != "key2" {
			t.Errorf("Next apps = %+v, want app1 with key2", next)
		}
		if current := manager.GetAppByID("app1"); current == nil || current.AppKey != "key1" {
			t.Errorf("New config was published before the hook ran: %+v", current)
		}
	})
	if err != nil {
		t.Fatalf("Failed to reload manager: %v", err)
	}
	if !called {
		t.Fatal("Expected the reload hook to be called")
	}

	if current := manager.GetAppByID("app1"); current == nil || current.AppKey != "key2" {
		t.Fatalf("Expected the new config to be published after the hook, got %+v", current)
	}
}

func TestManager_AddApp(t *testing.T) {
	// Create a temporary directory
	tempDir, err := os.MkdirTemp("", "config_test_addapp")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create a temporary config file
	tempFile := filepath.Join(tempDir, "config.yaml")
	configData := []byte(`
port: "6001"
apps:
  - app_id: "existing-app"
    app_key: "existing-key"
    app_secret: "existing-secret"
`)
	if err := os.WriteFile(tempFile, configData, 0644); err != nil {
		t.Fatalf("Failed to write temp config file: %v", err)
	}

	manager, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to create manager: %v", err)
	}

	// Test: Add a new app successfully
	newApp := AppConfig{
		AppID:          "new-app",
		AppKey:         "new-key",
		AppSecret:      "new-secret",
		AllowedOrigins: []string{"*"},
		Webhooks:       []string{"https://example.com/webhook"},
	}
	if err := manager.AddApp(newApp); err != nil {
		t.Fatalf("Expected AddApp to succeed, got error: %v", err)
	}

	// Verify in-memory lookup
	app := manager.GetAppByID("new-app")
	if app == nil {
		t.Fatal("Expected to find new-app by ID, got nil")
	}
	if app.AppKey != "new-key" {
		t.Errorf("Expected app_key 'new-key', got '%s'", app.AppKey)
	}
	if app.AppSecret != "new-secret" {
		t.Errorf("Expected app_secret 'new-secret', got '%s'", app.AppSecret)
	}

	appByKey := manager.GetAppByKey("new-key")
	if appByKey == nil || appByKey.AppID != "new-app" {
		t.Fatalf("Expected to find new-app by key, got %v", appByKey)
	}

	// Verify the config was persisted to disk
	manager2, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to reload config from disk: %v", err)
	}
	cfg := manager2.GetConfig()
	if len(cfg.Apps) != 2 {
		t.Fatalf("Expected 2 apps on disk, got %d", len(cfg.Apps))
	}
	diskApp := manager2.GetAppByID("new-app")
	if diskApp == nil || diskApp.AppKey != "new-key" {
		t.Fatalf("Expected new-app to be persisted on disk, got %v", diskApp)
	}
}

func TestManager_AddApp_DuplicateID(t *testing.T) {
	manager := NewManagerFromConfig(&Config{
		Apps: []AppConfig{
			{AppID: "app1", AppKey: "key1", AppSecret: "secret1"},
		},
	})

	err := manager.AddApp(AppConfig{
		AppID: "app1", AppKey: "different-key", AppSecret: "secret",
	})
	if err == nil {
		t.Fatal("Expected error for duplicate app_id, got nil")
	}
	if !errors.Is(err, ErrAppExists) {
		t.Errorf("Expected ErrAppExists, got: %v", err)
	}
}

func TestManager_AddApp_TypedValidationErrors(t *testing.T) {
	manager := NewManagerFromConfig(&Config{})

	err := manager.AddApp(AppConfig{AppID: ""})
	if !errors.Is(err, ErrAppInvalid) {
		t.Errorf("Expected ErrAppInvalid for empty app_id, got: %v", err)
	}

	err = manager.AddApp(AppConfig{AppID: "Not a slug"})
	if !errors.Is(err, ErrAppInvalid) {
		t.Errorf("Expected ErrAppInvalid for invalid slug, got: %v", err)
	}

	err = manager.AddApp(AppConfig{AppID: "negative-limit", MaxConnections: -1})
	if !errors.Is(err, ErrAppInvalid) {
		t.Errorf("Expected ErrAppInvalid for a negative max_connections, got: %v", err)
	}
}

func TestManager_DeleteApp_TypedError(t *testing.T) {
	manager := NewManagerFromConfig(&Config{})

	err := manager.DeleteApp("missing-app")
	if !errors.Is(err, ErrAppNotFound) {
		t.Errorf("Expected ErrAppNotFound, got: %v", err)
	}
}

func TestManager_UpdateApp_TypedError(t *testing.T) {
	manager := NewManagerFromConfig(&Config{})

	err := manager.UpdateApp("missing-app", AppUpdate{})
	if !errors.Is(err, ErrAppNotFound) {
		t.Errorf("Expected ErrAppNotFound, got: %v", err)
	}
}

func TestManager_AddApp_DuplicateKey(t *testing.T) {
	manager := NewManagerFromConfig(&Config{
		Apps: []AppConfig{
			{AppID: "app1", AppKey: "key1", AppSecret: "secret1"},
		},
	})

	err := manager.AddApp(AppConfig{
		AppID: "app2", AppKey: "key1", AppSecret: "secret",
	})
	if err == nil {
		t.Fatal("Expected error for duplicate app_key, got nil")
	}
}

func TestManager_AddApp_AutoGenerate(t *testing.T) {
	manager := NewManagerFromConfig(&Config{})
	newApp := AppConfig{
		AppID: "slug-id",
	}
	if err := manager.AddApp(newApp); err != nil {
		t.Fatalf("Expected AddApp to succeed with only AppID, got error: %v", err)
	}

	app := manager.GetAppByID("slug-id")
	if app == nil {
		t.Fatal("Expected to find new app")
	}
	if len(app.AppKey) != 32 { // 16 bytes random hex
		t.Errorf("Expected 32-character key, got %q", app.AppKey)
	}
	if len(app.AppSecret) != 48 { // 24 bytes random hex
		t.Errorf("Expected 48-character secret, got %q", app.AppSecret)
	}
}

func TestManager_AddApp_InvalidID(t *testing.T) {
	manager := NewManagerFromConfig(&Config{})

	tests := []struct {
		name  string
		appID string
	}{
		{"empty app_id", ""},
		{"too short", "a"},
		{"too long", "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz"},
		{"starts with hyphen", "-abc"},
		{"ends with hyphen", "abc-"},
		{"uppercase letters", "App-Id"},
		{"invalid characters", "app/id"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := manager.AddApp(AppConfig{AppID: tc.appID})
			if err == nil {
				t.Errorf("Expected error for app_id %q, got nil", tc.appID)
			}
		})
	}
}

func TestManager_DeleteApp(t *testing.T) {
	// Create a temporary directory
	tempDir, err := os.MkdirTemp("", "config_test_deleteapp")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create a temporary config file with two apps
	tempFile := filepath.Join(tempDir, "config.yaml")
	configData := []byte(`
port: "6001"
apps:
  - app_id: "app1"
    app_key: "key1"
    app_secret: "secret1"
  - app_id: "app2"
    app_key: "key2"
    app_secret: "secret2"
`)
	if err := os.WriteFile(tempFile, configData, 0644); err != nil {
		t.Fatalf("Failed to write temp config file: %v", err)
	}

	manager, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to create manager: %v", err)
	}

	// Verify both apps exist
	if manager.GetAppByID("app1") == nil {
		t.Fatal("Expected app1 to exist")
	}
	if manager.GetAppByID("app2") == nil {
		t.Fatal("Expected app2 to exist")
	}

	// Delete app1
	if err := manager.DeleteApp("app1"); err != nil {
		t.Fatalf("Expected DeleteApp to succeed, got: %v", err)
	}

	// Verify app1 is gone from memory
	if manager.GetAppByID("app1") != nil {
		t.Fatal("Expected app1 to be deleted from memory")
	}
	if manager.GetAppByKey("key1") != nil {
		t.Fatal("Expected key1 lookup to return nil")
	}

	// Verify app2 still exists
	if manager.GetAppByID("app2") == nil {
		t.Fatal("Expected app2 to still exist")
	}

	apps := manager.GetConfig().Apps
	if len(apps) != 1 {
		t.Fatalf("Expected 1 app remaining, got %d", len(apps))
	}

	manager2, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to reload config from disk: %v", err)
	}
	if len(manager2.GetConfig().Apps) != 1 {
		t.Fatalf("Expected 1 app on disk, got %d", len(manager2.GetConfig().Apps))
	}
	if manager2.GetAppByID("app1") != nil {
		t.Fatal("Expected app1 to be deleted from disk")
	}
	if manager2.GetAppByID("app2") == nil {
		t.Fatal("Expected app2 to persist on disk")
	}
}

func TestManager_DeleteApp_NotFound(t *testing.T) {
	manager := NewManagerFromConfig(&Config{
		Apps: []AppConfig{
			{AppID: "app1", AppKey: "key1", AppSecret: "secret1"},
		},
	})

	err := manager.DeleteApp("non-existent")
	if err == nil {
		t.Fatal("Expected error for deleting non-existent app, got nil")
	}
}

func TestManager_DeleteApp_EmptyID(t *testing.T) {
	manager := NewManagerFromConfig(&Config{})

	err := manager.DeleteApp("")
	if err == nil {
		t.Fatal("Expected error for empty app_id, got nil")
	}
}

func TestManager_UpdateApp(t *testing.T) {
	// Create a temporary directory
	tempDir, err := os.MkdirTemp("", "config_test_updateapp")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	// Create a temporary config file
	tempFile := filepath.Join(tempDir, "config.yaml")
	configData := []byte(`
port: "6001"
apps:
  - app_id: "test-app"
    app_key: "key1"
    app_secret: "secret1"
    allowed_origins: ["*"]
    webhooks: ["https://example.com/w1"]
`)
	if err := os.WriteFile(tempFile, configData, 0644); err != nil {
		t.Fatalf("Failed to write temp config file: %v", err)
	}

	manager, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to create manager: %v", err)
	}

	// Update app
	origins := []string{"http://localhost:3000", "https://app.com"}
	webhooks := []string{"https://example.com/w2"}
	if err := manager.UpdateApp("test-app", AppUpdate{
		AllowedOrigins:    origins,
		Webhooks:          webhooks,
		SubscriptionCount: true,
		MaxConnections:    250,
	}); err != nil {
		t.Fatalf("Expected UpdateApp to succeed, got error: %v", err)
	}

	// Verify memory lookup
	app := manager.GetAppByID("test-app")
	if app == nil {
		t.Fatal("Expected to find app")
	}
	if len(app.AllowedOrigins) != 2 || app.AllowedOrigins[0] != "http://localhost:3000" {
		t.Errorf("Unexpected allowed origins: %v", app.AllowedOrigins)
	}
	if len(app.Webhooks) != 1 || app.Webhooks[0] != "https://example.com/w2" {
		t.Errorf("Unexpected webhooks: %v", app.Webhooks)
	}
	if !app.SubscriptionCount {
		t.Error("Expected subscription_count to be enabled")
	}
	if app.MaxConnections != 250 {
		t.Errorf("MaxConnections = %d, want 250", app.MaxConnections)
	}

	// Verify disk persistence
	manager2, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("Failed to reload config from disk: %v", err)
	}
	diskApp := manager2.GetAppByID("test-app")
	if diskApp == nil {
		t.Fatal("Expected to find app on disk")
	}
	if len(diskApp.AllowedOrigins) != 2 || diskApp.AllowedOrigins[1] != "https://app.com" {
		t.Errorf("Unexpected allowed origins on disk: %v", diskApp.AllowedOrigins)
	}
	if !diskApp.SubscriptionCount {
		t.Error("Expected subscription_count to be persisted")
	}
	if diskApp.MaxConnections != 250 {
		t.Errorf("Expected max_connections 250 on disk, got %d", diskApp.MaxConnections)
	}
}

func TestManager_ReloadRejectsInvalidApps(t *testing.T) {
	tests := []struct {
		name string
		apps string
	}{
		{
			name: "duplicate app_id",
			apps: `
  - app_id: "app1"
    app_key: "key1"
    app_secret: "secret1"
  - app_id: "app1"
    app_key: "key2"
    app_secret: "secret2"`,
		},
		{
			name: "duplicate app_key",
			apps: `
  - app_id: "app1"
    app_key: "key1"
    app_secret: "secret1"
  - app_id: "app2"
    app_key: "key1"
    app_secret: "secret2"`,
		},
		{
			name: "missing app_key",
			apps: `
  - app_id: "app1"
    app_secret: "secret1"`,
		},
		{
			name: "missing app_secret",
			apps: `
  - app_id: "app1"
    app_key: "key1"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tempFile := filepath.Join(t.TempDir(), "config.yaml")
			configData := []byte("port: \"6001\"\napps:" + tc.apps + "\n")
			if err := os.WriteFile(tempFile, configData, 0644); err != nil {
				t.Fatalf("Failed to write temp config file: %v", err)
			}

			if _, err := NewManager(tempFile); err == nil {
				t.Fatal("Expected NewManager to reject the invalid config")
			}
		})
	}
}

func TestManager_UpdateAppCopiesInputSlices(t *testing.T) {
	manager := NewManagerFromConfig(&Config{
		Apps: []AppConfig{
			{AppID: "app1", AppKey: "key1", AppSecret: "secret1"},
		},
	})

	origins := []string{"https://one.example.com"}
	webhooks := []string{"https://hooks.example.com"}
	if err := manager.UpdateApp("app1", AppUpdate{AllowedOrigins: origins, Webhooks: webhooks}); err != nil {
		t.Fatalf("Expected UpdateApp to succeed, got error: %v", err)
	}

	origins[0] = "https://mutated.example.com"
	webhooks[0] = "https://mutated.example.com"

	app := manager.GetAppByID("app1")
	if app.AllowedOrigins[0] != "https://one.example.com" {
		t.Errorf("AllowedOrigins was mutated through the input slice: %v", app.AllowedOrigins)
	}
	if app.Webhooks[0] != "https://hooks.example.com" {
		t.Errorf("Webhooks was mutated through the input slice: %v", app.Webhooks)
	}
}

func TestManager_UpdateApp_NotFound(t *testing.T) {
	manager := NewManagerFromConfig(&Config{})

	err := manager.UpdateApp("non-existent", AppUpdate{AllowedOrigins: []string{"*"}})
	if err == nil {
		t.Fatal("Expected error for updating non-existent app, got nil")
	}
}

func TestIsValidSlug_AllowsUnderscores(t *testing.T) {
	if !IsValidSlug("sib_support_nova") {
		t.Fatal("Expected sib_support_nova to be valid")
	}
	if IsValidSlug("_leading") || IsValidSlug("trailing_") {
		t.Fatal("Expected leading/trailing underscores to be invalid")
	}
}

func TestManager_ReloadWithHook(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "config.yaml")
	initial := []byte("port: \"6001\"\napps:\n  - app_id: \"app1\"\n    app_key: \"key1\"\n    app_secret: \"secret1\"\n")
	if err := os.WriteFile(tempFile, initial, 0600); err != nil {
		t.Fatalf("Failed to write config: %v", err)
	}

	manager, err := NewManager(tempFile)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}

	updated := []byte("port: \"6001\"\napps:\n  - app_id: \"app2\"\n    app_key: \"key2\"\n    app_secret: \"secret2\"\n")
	if err := os.WriteFile(tempFile, updated, 0600); err != nil {
		t.Fatalf("Failed to update config: %v", err)
	}

	var prevCount, nextCount int
	if err := manager.ReloadWithHook(func(previous, next []AppConfig) {
		prevCount = len(previous)
		nextCount = len(next)
	}); err != nil {
		t.Fatalf("ReloadWithHook failed: %v", err)
	}

	if prevCount != 1 || nextCount != 1 {
		t.Fatalf("Expected hook counts 1 -> 1, got %d -> %d", prevCount, nextCount)
	}
	if manager.GetAppByID("app1") != nil {
		t.Fatal("Expected app1 to be removed after reload")
	}
	if manager.GetAppByID("app2") == nil {
		t.Fatal("Expected app2 to be present after reload")
	}

	if err := os.WriteFile(tempFile, []byte("invalid: [yaml"), 0600); err != nil {
		t.Fatalf("Failed to write invalid config: %v", err)
	}
	if err := manager.Reload(); err == nil {
		t.Fatal("Expected error on invalid YAML reload")
	}
	if manager.GetAppByID("app2") == nil {
		t.Fatal("Expected previous config to remain intact on failed reload")
	}
}

func TestAppGenerationSurvivesSettingsEditsAndEndsOnDeletion(t *testing.T) {
	manager := NewManagerFromConfig(&Config{Apps: []AppConfig{{
		AppID: "app1", AppKey: "key1", AppSecret: "secret1",
	}}})
	original := manager.GetAppByID("app1")
	if err := manager.UpdateApp("app1", AppUpdate{MaxConnections: 2}); err != nil {
		t.Fatal(err)
	}
	release, ok := manager.AcquireApp(original)
	if !ok {
		t.Fatal("a settings change retired the app generation")
	}
	release()

	if err := manager.DeleteApp("app1"); err != nil {
		t.Fatal(err)
	}
	if err := manager.AddApp(AppConfig{AppID: "app1", AppKey: "key1", AppSecret: "secret1"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-original.Done():
	default:
		t.Fatal("deleted app generation remained active")
	}
	if release, ok := manager.AcquireApp(original); ok {
		release()
		t.Fatal("recreated app inherited the old generation")
	}
}

func TestDashboardConfigWritesPreserveOperatorFields(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.yaml")
	initial := []byte("# deployment settings\nfuture_setting: keep\napps:\n  - app_id: app1\n    app_key: key1\n    app_secret: secret1\n    future_app_setting: keep\n")
	if err := os.WriteFile(file, initial, 0600); err != nil {
		t.Fatal(err)
	}
	manager, err := NewManager(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.UpdateApp("app1", AppUpdate{MaxConnections: 8}); err != nil {
		t.Fatal(err)
	}
	saved, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"# deployment settings", "future_setting: keep", "future_app_setting: keep", "max_connections: 8"} {
		if !strings.Contains(string(saved), want) {
			t.Errorf("saved config is missing %q", want)
		}
	}
}

func TestDeleteDoesNotRetireAppWhenConfigHasChangedOnDisk(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.yaml")
	initial := "apps:\n  - app_id: app1\n    app_key: key1\n    app_secret: secret1\n"
	if err := os.WriteFile(file, []byte(initial), 0600); err != nil {
		t.Fatal(err)
	}
	manager, err := NewManager(file)
	if err != nil {
		t.Fatal(err)
	}
	edited := initial + "debug: true\n"
	if err := os.WriteFile(file, []byte(edited), 0600); err != nil {
		t.Fatal(err)
	}
	err = manager.DeleteAppWithHook("app1", func(_, _ []AppConfig) {
		t.Error("teardown hook ran even though the mutation could not be saved")
	})
	if !errors.Is(err, ErrConfigChanged) {
		t.Fatalf("delete error = %v, want config conflict", err)
	}
	if manager.GetAppByID("app1") == nil {
		t.Fatal("the app was removed from memory")
	}
	onDisk, err := os.ReadFile(file)
	if err != nil || string(onDisk) != edited {
		t.Fatalf("external edit was not preserved: %v", err)
	}
}

func TestManagerPersistsWebhookAllowlist(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.yaml")
	data := `
webhook_allowlist: ["10.0.0.0/8"]
apps:
  - app_id: "test-app"
    app_key: "key1"
    app_secret: "secret1"
`
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}

	manager, err := NewManager(file)
	if err != nil {
		t.Fatalf("Failed to create manager: %v", err)
	}
	if err := manager.UpdateApp("test-app", AppUpdate{
		Webhooks: []string{"http://10.1.2.3/hook"},
	}); err != nil {
		t.Fatalf("Expected an allowlisted webhook to be saved, got %v", err)
	}

	reloaded, err := NewManager(file)
	if err != nil {
		t.Fatalf("Failed to reload config: %v", err)
	}
	if got, want := reloaded.GetConfig().WebhookAllowlist, []string{"10.0.0.0/8"}; !slices.Equal(got, want) {
		t.Fatalf("WebhookAllowlist = %v, want %v", got, want)
	}
	app := reloaded.GetAppByID("test-app")
	if app == nil || len(app.Webhooks) != 1 || app.Webhooks[0] != "http://10.1.2.3/hook" {
		t.Fatalf("Unexpected reloaded app: %+v", app)
	}
}
