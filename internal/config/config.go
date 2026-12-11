package config

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

// Sentinel errors so callers (such as the dashboard API) can map failures to
// HTTP status codes without matching on error strings.
var (
	// ErrAppInvalid indicates a malformed or missing app field.
	ErrAppInvalid = errors.New("invalid app")
	// ErrAppExists indicates an app_id or app_key collision.
	ErrAppExists = errors.New("app already exists")
	// ErrAppNotFound indicates no app with the requested ID.
	ErrAppNotFound = errors.New("app not found")
)

var slugRegex = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}[a-z0-9]$`)

func IsValidSlug(s string) bool {
	if len(s) < 2 || len(s) > 64 {
		return false
	}
	return slugRegex.MatchString(s)
}

// generateRandomHex returns a hex-encoded random string of the given byte length.
func generateRandomHex(byteLen int) (string, error) {
	b := make([]byte, byteLen)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// normalizeHost validates and normalizes the public base URL. It requires an
// absolute http(s) URL with no path (other than an optional trailing slash),
// query or fragment, and strips a trailing slash.
func normalizeHost(raw, port string) (string, error) {
	host := strings.TrimSpace(raw)
	if host == "" {
		host = "http://localhost:" + strings.TrimPrefix(port, ":")
	}

	parsed, err := url.Parse(host)
	if err != nil {
		return "", fmt.Errorf("invalid URL %q: %w", raw, err)
	}

	parsed.Scheme = strings.ToLower(parsed.Scheme)
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("URL %q must start with http:// or https://", raw)
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("URL %q must include a host", raw)
	}
	if parsed.User != nil {
		return "", fmt.Errorf("URL %q must not include user credentials", raw)
	}
	if parsed.Path != "" && parsed.Path != "/" {
		return "", fmt.Errorf("URL %q must not include a path", raw)
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("URL %q must not include a query string or fragment", raw)
	}

	return parsed.Scheme + "://" + parsed.Host, nil
}

type AppConfig struct {
	AppID          string   `yaml:"app_id"`
	AppKey         string   `yaml:"app_key"`
	AppSecret      string   `yaml:"app_secret"`
	AllowedOrigins []string `yaml:"allowed_origins"`
	Webhooks       []string `yaml:"webhooks"`
	// SubscriptionCount enables the opt-in pusher_internal:subscription_count
	// event and subscription_count info attribute for this app, mirroring the
	// "Enable subscription count" dashboard setting on Pusher.
	SubscriptionCount bool `yaml:"subscription_count"`
	// MaxConnections caps concurrent WebSocket connections for this app.
	// Zero or omitted means unlimited. Connections over the cap are closed
	// with protocol code 4004 (application over connection quota).
	MaxConnections int `yaml:"max_connections"`
}

// AppUpdate carries the mutable settings of an app.
type AppUpdate struct {
	AllowedOrigins    []string
	Webhooks          []string
	SubscriptionCount bool
	MaxConnections    int
}

type Config struct {
	Port          string `yaml:"port"`
	MetricsPort   string `yaml:"metrics_port"`
	DashboardPort string `yaml:"dashboard_port"`
	// Host is the public base URL of the Pusher server (for example
	// https://pusher.example.com). It is shown to third-party app developers
	// as the Pusher URL. When empty it defaults to http://localhost:<port>.
	Host       string `yaml:"host"`
	AdminToken string `yaml:"admin_token"`
	// TrustedProxies lists IPs or CIDRs whose X-Forwarded-For header may be
	// trusted when determining the client address for auth rate limiting.
	TrustedProxies []string    `yaml:"trusted_proxies"`
	Debug          bool        `yaml:"debug"`
	Apps           []AppConfig `yaml:"apps"`

	// trustedProxyNets is the compiled form of TrustedProxies. It is populated
	// when the config is loaded or validated and is never serialized.
	trustedProxyNets []*net.IPNet
}

// IsTrustedProxy reports whether ip belongs to a configured trusted proxy.
func (c *Config) IsTrustedProxy(ip net.IP) bool {
	if c == nil || ip == nil {
		return false
	}
	for _, network := range c.trustedProxyNets {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

type Manager struct {
	writeMu         sync.Mutex
	mu              sync.RWMutex
	filename        string
	config          *Config
	appsByID        map[string]*AppConfig
	appsByKey       map[string]*AppConfig
	lastWrittenHash [32]byte
	hasWrittenHash  bool
}

func NewManager(filename string) (*Manager, error) {
	m := &Manager{filename: filename}
	if err := m.Reload(); err != nil {
		return nil, err
	}
	return m, nil
}

func NewManagerFromConfig(cfg *Config) *Manager {
	if cfg == nil {
		cfg = &Config{}
	}
	m := &Manager{config: cloneConfig(cfg)}
	if m.config.Port == "" {
		m.config.Port = "6001"
	}
	if m.config.MetricsPort == "" {
		m.config.MetricsPort = "9601"
	}
	if m.config.DashboardPort == "" {
		m.config.DashboardPort = "5174"
	}
	if host, err := normalizeHost(m.config.Host, m.config.Port); err == nil {
		m.config.Host = host
	}
	// Callers of this constructor are expected to provide an already-validated
	// config, but normalize the fields that affect authentication so behavior
	// matches configs loaded from disk.
	m.config.AdminToken = strings.TrimSpace(m.config.AdminToken)
	m.config.TrustedProxies = normalizeStrings(m.config.TrustedProxies)
	if trustedProxies, err := parseTrustedProxies(m.config.TrustedProxies); err == nil {
		m.config.trustedProxyNets = trustedProxies
	}
	m.buildMaps()
	return m
}

func cloneStrings(values []string) []string {
	if values == nil {
		return nil
	}
	cloned := make([]string, len(values))
	copy(cloned, values)
	return cloned
}

// normalizeStrings trims surrounding whitespace and returns a new slice so a
// stored value always matches the value that was validated.
func normalizeStrings(values []string) []string {
	if values == nil {
		return nil
	}
	normalized := make([]string, len(values))
	for i, value := range values {
		normalized[i] = strings.TrimSpace(value)
	}
	return normalized
}

func cloneApps(apps []AppConfig) []AppConfig {
	cloned := make([]AppConfig, len(apps))
	for i, app := range apps {
		cloned[i] = app
		cloned[i].AllowedOrigins = cloneStrings(app.AllowedOrigins)
		cloned[i].Webhooks = cloneStrings(app.Webhooks)
	}
	return cloned
}

func cloneConfig(cfg *Config) *Config {
	if cfg == nil {
		return nil
	}
	cloned := *cfg
	cloned.TrustedProxies = cloneStrings(cfg.TrustedProxies)
	cloned.Apps = cloneApps(cfg.Apps)
	return &cloned
}

func normalizeNonEmptyStrings(values []string) []string {
	if values == nil {
		return nil
	}
	normalized := make([]string, 0, len(values))
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed != "" {
			normalized = append(normalized, trimmed)
		}
	}
	return normalized
}

// validateConfig rejects configurations that would make tenant lookups
// ambiguous or let a connection authenticate against an empty key.
func validateConfig(cfg *Config) error {
	// Trim credentials and URLs before validating so the stored values match
	// exactly what was checked (the dashboard and HTTP client never see the
	// surrounding whitespace).
	rawToken := cfg.AdminToken
	cfg.AdminToken = strings.TrimSpace(rawToken)
	// An empty token leaves the dashboard disabled (its handlers return 503),
	// but a token that was present and only whitespace is a configuration
	// error rather than a request to disable the dashboard.
	if cfg.AdminToken == "" {
		if rawToken != "" {
			return fmt.Errorf("admin_token must not be only whitespace")
		}
	} else if err := ValidateAdminToken(cfg.AdminToken); err != nil {
		return err
	}

	cfg.TrustedProxies = normalizeStrings(cfg.TrustedProxies)
	trustedProxies, err := parseTrustedProxies(cfg.TrustedProxies)
	if err != nil {
		return err
	}
	cfg.trustedProxyNets = trustedProxies

	seenIDs := make(map[string]struct{}, len(cfg.Apps))
	seenKeys := make(map[string]struct{}, len(cfg.Apps))

	for i := range cfg.Apps {
		app := &cfg.Apps[i]
		app.Webhooks = normalizeStrings(app.Webhooks)

		if app.AppID == "" {
			return fmt.Errorf("apps[%d]: app_id is required", i)
		}
		// app_id becomes part of the REST route (/apps/<id>/events) and the
		// dashboard API, so enforce the same slug rule AddApp uses.
		if !IsValidSlug(app.AppID) {
			return fmt.Errorf("apps[%d]: app_id %q must be a valid slug (lowercase letters, digits, hyphens, underscores, 2-64 chars)", i, app.AppID)
		}
		if err := ValidateWebhookURLs(app.Webhooks); err != nil {
			return fmt.Errorf("app %q: %w", app.AppID, err)
		}
		if strings.TrimSpace(app.AppKey) == "" {
			return fmt.Errorf("app %q: app_key is required", app.AppID)
		}
		if strings.TrimSpace(app.AppSecret) == "" {
			return fmt.Errorf("app %q: app_secret is required", app.AppID)
		}
		if app.MaxConnections < 0 {
			return fmt.Errorf("app %q: max_connections must not be negative", app.AppID)
		}
		if _, exists := seenIDs[app.AppID]; exists {
			return fmt.Errorf("duplicate app_id %q", app.AppID)
		}
		if _, exists := seenKeys[app.AppKey]; exists {
			return fmt.Errorf("duplicate app_key for app %q", app.AppID)
		}
		seenIDs[app.AppID] = struct{}{}
		seenKeys[app.AppKey] = struct{}{}
	}

	return nil
}

func (m *Manager) buildMaps() {
	appsByID := make(map[string]*AppConfig)
	appsByKey := make(map[string]*AppConfig)
	if m.config != nil {
		for i := range m.config.Apps {
			appsByID[m.config.Apps[i].AppID] = &m.config.Apps[i]
			appsByKey[m.config.Apps[i].AppKey] = &m.config.Apps[i]
		}
	}
	m.appsByID = appsByID
	m.appsByKey = appsByKey
}

func (m *Manager) loadConfigBytes(data []byte) (*Config, error) {
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config file %q: %w", m.filename, err)
	}

	if cfg.Port == "" {
		cfg.Port = "6001"
	}
	if cfg.MetricsPort == "" {
		cfg.MetricsPort = "9601"
	}
	if cfg.DashboardPort == "" {
		cfg.DashboardPort = "5174"
	}

	host, err := normalizeHost(cfg.Host, cfg.Port)
	if err != nil {
		return nil, fmt.Errorf("invalid host in config file %q: %w", m.filename, err)
	}
	cfg.Host = host

	if err := validateConfig(&cfg); err != nil {
		return nil, fmt.Errorf("invalid config file %q: %w", m.filename, err)
	}

	return &cfg, nil
}

func (m *Manager) Reload() error {
	return m.ReloadWithHook(nil)
}

// ReloadWithHook reloads the configuration. When non-nil, beforeApply runs
// after the new file has been validated but before it replaces the current
// configuration. It receives cloned app lists so callers can tear down
// removed or rotated tenants while the old config is still visible to the
// webhook dispatcher.
func (m *Manager) ReloadWithHook(beforeApply func(previous, next []AppConfig)) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	data, err := os.ReadFile(m.filename)
	if err != nil {
		return fmt.Errorf("failed to read config file %q: %w", m.filename, err)
	}
	if m.hasWrittenHash && sha256.Sum256(data) == m.lastWrittenHash {
		return nil
	}
	m.hasWrittenHash = false

	cfg, err := m.loadConfigBytes(data)
	if err != nil {
		return err
	}

	if beforeApply != nil {
		m.mu.RLock()
		var previous []AppConfig
		if m.config != nil {
			previous = cloneApps(m.config.Apps)
		}
		m.mu.RUnlock()
		beforeApply(previous, cloneApps(cfg.Apps))
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.config != nil && reflect.DeepEqual(m.config, cfg) {
		return nil
	}

	m.config = cfg
	m.buildMaps()

	slog.Info("Configuration reloaded successfully", "filename", m.filename)
	return nil
}

func (m *Manager) GetConfig() *Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.config
}

func (m *Manager) GetAppByID(appID string) *AppConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.appsByID[appID]
}

func (m *Manager) GetAppByKey(appKey string) *AppConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.appsByKey[appKey]
}

func (m *Manager) mutateConfig(requireExisting bool, fn func(next *Config) error) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	m.mu.RLock()
	if requireExisting && m.config == nil {
		m.mu.RUnlock()
		return ErrAppNotFound
	}
	base := m.config
	if base == nil {
		base = &Config{}
	}
	next := cloneConfig(base)
	m.mu.RUnlock()

	if err := fn(next); err != nil {
		return err
	}
	return m.commitConfig(next)
}

func (m *Manager) AddApp(app AppConfig) error {
	if app.AppID == "" {
		return fmt.Errorf("%w: app_id is required", ErrAppInvalid)
	}

	if !IsValidSlug(app.AppID) {
		return fmt.Errorf("%w: app_id must be a valid slug (lowercase letters, digits, hyphens, underscores, 2-64 chars)", ErrAppInvalid)
	}

	if app.MaxConnections < 0 {
		return fmt.Errorf("%w: max_connections must not be negative", ErrAppInvalid)
	}

	if strings.TrimSpace(app.AppKey) == "" {
		key, err := generateRandomHex(16)
		if err != nil {
			return fmt.Errorf("failed to generate app_key: %w", err)
		}
		app.AppKey = key
	}

	if strings.TrimSpace(app.AppSecret) == "" {
		secret, err := generateRandomHex(24)
		if err != nil {
			return fmt.Errorf("failed to generate app_secret: %w", err)
		}
		app.AppSecret = secret
	}

	app.Webhooks = normalizeStrings(app.Webhooks)

	if err := ValidateWebhookURLs(app.Webhooks); err != nil {
		return fmt.Errorf("%w: invalid webhooks: %v", ErrAppInvalid, err)
	}

	err := m.mutateConfig(false, func(next *Config) error {
		for _, existing := range next.Apps {
			if existing.AppID == app.AppID {
				return fmt.Errorf("%w: app with id %q already exists", ErrAppExists, app.AppID)
			}
			if existing.AppKey == app.AppKey {
				return fmt.Errorf("%w: app with key %q already exists", ErrAppExists, app.AppKey)
			}
		}

		app.AllowedOrigins = normalizeNonEmptyStrings(app.AllowedOrigins)
		app.Webhooks = cloneStrings(app.Webhooks)
		next.Apps = append(next.Apps, app)
		return nil
	})
	if err != nil {
		return err
	}

	slog.Info("New app added", "app_id", app.AppID, "app_key", app.AppKey)
	return nil
}

func (m *Manager) UpdateApp(appID string, update AppUpdate) error {
	if appID == "" {
		return fmt.Errorf("%w: app_id is required", ErrAppInvalid)
	}

	if update.MaxConnections < 0 {
		return fmt.Errorf("%w: max_connections must not be negative", ErrAppInvalid)
	}

	allowedOrigins := normalizeNonEmptyStrings(update.AllowedOrigins)
	webhooks := normalizeStrings(update.Webhooks)
	if err := ValidateWebhookURLs(webhooks); err != nil {
		return fmt.Errorf("%w: invalid webhooks: %v", ErrAppInvalid, err)
	}

	err := m.mutateConfig(true, func(next *Config) error {
		for i := range next.Apps {
			if next.Apps[i].AppID == appID {
				next.Apps[i].AllowedOrigins = cloneStrings(allowedOrigins)
				next.Apps[i].Webhooks = cloneStrings(webhooks)
				next.Apps[i].SubscriptionCount = update.SubscriptionCount
				next.Apps[i].MaxConnections = update.MaxConnections
				return nil
			}
		}
		return fmt.Errorf("%w: app with id %q not found", ErrAppNotFound, appID)
	})
	if err != nil {
		if errors.Is(err, ErrAppNotFound) {
			return fmt.Errorf("%w: app with id %q not found", ErrAppNotFound, appID)
		}
		return err
	}

	slog.Info("App updated", "app_id", appID)
	return nil
}

func (m *Manager) DeleteApp(appID string) error {
	if appID == "" {
		return fmt.Errorf("%w: app_id is required", ErrAppInvalid)
	}

	err := m.mutateConfig(true, func(next *Config) error {
		kept := next.Apps[:0]
		found := false
		for _, app := range next.Apps {
			if app.AppID == appID {
				found = true
				continue
			}
			kept = append(kept, app)
		}
		if !found {
			return fmt.Errorf("%w: app with id %q not found", ErrAppNotFound, appID)
		}
		next.Apps = kept
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrAppNotFound) {
			return fmt.Errorf("%w: app with id %q not found", ErrAppNotFound, appID)
		}
		return err
	}

	slog.Info("App deleted", "app_id", appID)
	return nil
}

func (m *Manager) commitConfig(next *Config) error {
	if m.filename != "" {
		if err := m.saveConfigLocked(next); err != nil {
			return fmt.Errorf("failed to save config: %w", err)
		}
	}
	m.mu.Lock()
	m.config = next
	m.buildMaps()
	m.mu.Unlock()
	return nil
}

func (m *Manager) saveConfigLocked(cfg *Config) error {
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("failed to marshal config: %w", err)
	}

	dir := filepath.Dir(m.filename)
	tmp, err := os.CreateTemp(dir, ".config-*.yaml")
	if err != nil {
		// A single-file Docker bind mount can make the directory read-only.
		// Writing the mounted file in place still works and keeps dashboard
		// app management usable.
		if writeErr := writeConfigFile(m.filename, data); writeErr != nil {
			return fmt.Errorf("failed to create temporary config file: %v (in-place write also failed: %w)", err, writeErr)
		}
		slog.Warn("Could not create a temporary config file; wrote config in place",
			"filename", m.filename, "error", err)
		m.lastWrittenHash = sha256.Sum256(data)
		m.hasWrittenHash = true
		return nil
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if err := tmp.Chmod(0600); err != nil {
		tmp.Close()
		return fmt.Errorf("failed to set config permissions: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("failed to write config file %q: %w", m.filename, err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("failed to sync config file %q: %w", m.filename, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("failed to close config file %q: %w", m.filename, err)
	}
	if err := os.Rename(tmpName, m.filename); err != nil {
		// Renaming over a single-file bind mount fails with EBUSY, which
		// breaks app create/update/delete in Docker. Fall back to rewriting
		// the existing inode in place instead of failing the operation.
		if writeErr := writeConfigFile(m.filename, data); writeErr != nil {
			return fmt.Errorf("failed to replace config file %q: %v (in-place write also failed: %w)", m.filename, err, writeErr)
		}
		slog.Warn("Config file could not be replaced atomically; wrote it in place",
			"filename", m.filename, "error", err)
	}
	m.lastWrittenHash = sha256.Sum256(data)
	m.hasWrittenHash = true
	return nil
}

// writeConfigFile writes data directly to filename, truncating it in place.
// It is the fallback for filesystems where replacing the file with rename(2)
// is not possible, such as a single-file Docker bind mount.
func writeConfigFile(filename string, data []byte) error {
	f, err := os.OpenFile(filename, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
