package config

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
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
	ErrAppNotFound   = errors.New("app not found")
	ErrConfigChanged = errors.New("config file changed on disk; reload before saving")
	ErrAppChanged    = errors.New("app settings changed; reload before saving")
)

var slugRegex = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}[a-z0-9]$`)
var appKeyRegex = regexp.MustCompile(`^[A-Za-z0-9_.~-]+$`)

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
	done           chan struct{}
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
	ExpectedRevision  string
	AllowedOrigins    []string
	Webhooks          []string
	SubscriptionCount bool
	MaxConnections    int
}

// Revision identifies the app settings used as the basis for an edit.
func (a AppConfig) Revision() string {
	data, _ := json.Marshal(a)
	return fmt.Sprintf("%x", sha256.Sum256(data))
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
	TrustedProxies []string `yaml:"trusted_proxies"`
	// WebhookAllowlist permits webhook delivery to destinations that the
	// default SSRF policy blocks. Entries are exact hostnames or IP/CIDR
	// ranges.
	WebhookAllowlist []string    `yaml:"webhook_allowlist"`
	Debug            bool        `yaml:"debug"`
	Apps             []AppConfig `yaml:"apps"`

	// trustedProxyNets is the compiled form of TrustedProxies. It is populated
	// when the config is loaded or validated and is never serialized.
	trustedProxyNets []*net.IPNet
	adminTokenDone   chan struct{}
	defaultHost      bool
}

// Done closes when an app is deleted or its credentials are rotated.
func (a *AppConfig) Done() <-chan struct{} { return a.done }

// AdminTokenDone closes when this configuration's admin token is replaced.
func (c *Config) AdminTokenDone() <-chan struct{} { return c.adminTokenDone }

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
	writeMu   sync.Mutex
	appUseMu  sync.RWMutex
	mu        sync.RWMutex
	filename  string
	config    *Config
	appsByID  map[string]*AppConfig
	appsByKey map[string]*AppConfig
	diskHash  [32]byte
}

func NewManager(filename string) (*Manager, error) {
	m := &Manager{filename: filename}
	if err := m.Reload(); err != nil {
		return nil, err
	}
	return m, nil
}

func (c *Config) applyPortDefaults() {
	if c.Port == "" {
		c.Port = "6001"
	}
	if c.MetricsPort == "" {
		c.MetricsPort = "9601"
	}
	if c.DashboardPort == "" {
		c.DashboardPort = "5174"
	}
}

func NewManagerFromConfig(cfg *Config) *Manager {
	if cfg == nil {
		cfg = &Config{}
	}
	m := &Manager{config: cloneConfig(cfg)}
	m.config.adminTokenDone = make(chan struct{})
	m.config.applyPortDefaults()
	if host, err := normalizeHost(m.config.Host, m.config.Port); err == nil {
		m.config.Host = host
	}
	// Callers of this constructor are expected to provide an already-validated
	// config, but normalize the fields that affect authentication so behavior
	// matches configs loaded from disk. Validation errors are ignored here.
	_ = m.config.normalizeAdminToken()
	_ = m.config.normalizeTrustedProxies()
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
	cloned.WebhookAllowlist = cloneStrings(cfg.WebhookAllowlist)
	cloned.Apps = cloneApps(cfg.Apps)
	return &cloned
}

// validateConfig rejects configurations that would make tenant lookups
// ambiguous or let a connection authenticate against an empty key.
func validateConfig(cfg *Config) error {
	listeners := []struct {
		name string
		port *string
	}{
		{"port", &cfg.Port},
		{"metrics_port", &cfg.MetricsPort},
		{"dashboard_port", &cfg.DashboardPort},
	}
	usedPorts := make(map[int]string, len(listeners))
	for _, listener := range listeners {
		port, err := strconv.Atoi(*listener.port)
		if err != nil || port < 1 || port > 65535 {
			return fmt.Errorf("%s must be an integer between 1 and 65535", listener.name)
		}
		if other, ok := usedPorts[port]; ok {
			return fmt.Errorf("%s and %s both use port %d", other, listener.name, port)
		}
		usedPorts[port] = listener.name
		*listener.port = strconv.Itoa(port)
	}

	// Trim credentials and URLs before validating so the stored values match
	// exactly what was checked (the dashboard and HTTP client never see the
	// surrounding whitespace).
	if err := cfg.normalizeAdminToken(); err != nil {
		return err
	}
	if err := cfg.normalizeTrustedProxies(); err != nil {
		return err
	}

	webhookAllowlist, err := NormalizeWebhookAllowlist(cfg.WebhookAllowlist)
	if err != nil {
		return err
	}
	cfg.WebhookAllowlist = webhookAllowlist
	webhookPolicy, err := NewWebhookPolicy(webhookAllowlist, AllowLoopbackWebhooks)
	if err != nil {
		return err
	}

	seenIDs := make(map[string]struct{}, len(cfg.Apps))
	seenKeys := make(map[string]struct{}, len(cfg.Apps))

	for i := range cfg.Apps {
		app := &cfg.Apps[i]
		allowedOrigins, err := NormalizeAllowedOrigins(app.AllowedOrigins)
		if err != nil {
			return fmt.Errorf("apps[%d]: %w", i, err)
		}
		app.AllowedOrigins = allowedOrigins
		app.Webhooks = normalizeStrings(app.Webhooks)

		if app.AppID == "" {
			return fmt.Errorf("apps[%d]: app_id is required", i)
		}
		// app_id becomes part of the REST route (/apps/<id>/events) and the
		// dashboard API, so enforce the same slug rule AddApp uses.
		if !IsValidSlug(app.AppID) {
			return fmt.Errorf("apps[%d]: app_id %q must be a valid slug (lowercase letters, digits, hyphens, underscores, 2-64 chars)", i, app.AppID)
		}
		if err := ValidateWebhookURLsWithPolicy(app.Webhooks, webhookPolicy); err != nil {
			return fmt.Errorf("app %q: %w", app.AppID, err)
		}
		if !appKeyRegex.MatchString(app.AppKey) || isExampleCredential(app.AppKey) {
			return fmt.Errorf("app %q: app_key must be a non-placeholder URL-safe key", app.AppID)
		}
		if strings.TrimSpace(app.AppSecret) == "" || isExampleCredential(app.AppSecret) {
			return fmt.Errorf("app %q: app_secret must be a non-placeholder value", app.AppID)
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

// normalizeAdminToken trims and validates the admin token. An empty token
// leaves the dashboard disabled (its handlers return 503), but a token that
// was present and only whitespace is a configuration error rather than a
// request to disable the dashboard.
func (c *Config) normalizeAdminToken() error {
	rawToken := c.AdminToken
	c.AdminToken = strings.TrimSpace(rawToken)
	if c.AdminToken == "" {
		if rawToken != "" {
			return fmt.Errorf("admin_token must not be only whitespace")
		}
		return nil
	}
	return ValidateAdminToken(c.AdminToken)
}

// normalizeTrustedProxies trims the configured entries and compiles them into
// networks used for proxy checks.
func (c *Config) normalizeTrustedProxies() error {
	c.TrustedProxies = normalizeStrings(c.TrustedProxies)
	trustedProxies, err := parseTrustedProxies(c.TrustedProxies)
	if err != nil {
		return err
	}
	c.trustedProxyNets = trustedProxies
	return nil
}

func isExampleCredential(value string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(value)), "replace_with_")
}

func (m *Manager) buildMaps() {
	appsByID := make(map[string]*AppConfig)
	appsByKey := make(map[string]*AppConfig)
	if m.config != nil {
		for i := range m.config.Apps {
			app := &m.config.Apps[i]
			previous := m.appsByID[app.AppID]
			if previous != nil && previous.AppKey == app.AppKey && previous.AppSecret == app.AppSecret {
				app.done = previous.done
			} else {
				app.done = make(chan struct{})
			}
			appsByID[app.AppID] = app
			appsByKey[app.AppKey] = app
		}
	}
	for id, previous := range m.appsByID {
		if next := appsByID[id]; next == nil || next.done != previous.done {
			close(previous.done)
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

	cfg.applyPortDefaults()

	host, err := normalizeHost(cfg.Host, cfg.Port)
	if err != nil {
		return nil, fmt.Errorf("invalid host in config file %q: %w", m.filename, err)
	}
	cfg.defaultHost = strings.TrimSpace(cfg.Host) == ""
	cfg.Host = host

	if err := validateConfig(&cfg); err != nil {
		return nil, fmt.Errorf("invalid config file %q: %w", m.filename, err)
	}
	if cfg.defaultHost {
		cfg.Host = "http://localhost:" + cfg.Port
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
	hash := sha256.Sum256(data)
	if hash == m.diskHash {
		return nil
	}

	cfg, err := m.loadConfigBytes(data)
	if err != nil {
		return err
	}
	if current := m.config; current != nil &&
		(cfg.Port != current.Port || cfg.MetricsPort != current.MetricsPort || cfg.DashboardPort != current.DashboardPort) {
		slog.Warn("Listener port changes require a restart", "filename", m.filename)
		cfg.Port = current.Port
		cfg.MetricsPort = current.MetricsPort
		cfg.DashboardPort = current.DashboardPort
		if cfg.defaultHost {
			cfg.Host = "http://localhost:" + cfg.Port
		}
	}

	m.applyConfig(cfg, beforeApply)
	m.diskHash = hash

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

// WebhookPolicy returns the destination policy for the current configuration.
// The webhook dispatcher calls this at dial time so a reload immediately
// updates the allowlist for new deliveries.
func (m *Manager) WebhookPolicy() (WebhookPolicy, error) {
	m.mu.RLock()
	var allowlist []string
	if m.config != nil {
		allowlist = cloneStrings(m.config.WebhookAllowlist)
	}
	m.mu.RUnlock()
	return NewWebhookPolicy(allowlist, AllowLoopbackWebhooks)
}

// AcquireApp keeps the authenticated app generation active until release.
// Callers should finish reading request bodies before acquiring it.
func (m *Manager) AcquireApp(snapshot *AppConfig) (release func(), ok bool) {
	m.appUseMu.RLock()
	current := m.GetAppByID(snapshot.AppID)
	if current == nil || current.done != snapshot.done {
		m.appUseMu.RUnlock()
		return nil, false
	}
	return m.appUseMu.RUnlock, true
}

func (m *Manager) mutateConfig(requireExisting bool, fn func(next *Config) error, beforeApply func(previous, next []AppConfig)) error {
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
	if m.filename != "" {
		if err := m.saveConfigLocked(next); err != nil {
			return fmt.Errorf("failed to save config: %w", err)
		}
	}
	m.applyConfig(next, beforeApply)
	return nil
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
	if !appKeyRegex.MatchString(app.AppKey) || isExampleCredential(app.AppKey) {
		return fmt.Errorf("%w: app_key must be a non-placeholder URL-safe key", ErrAppInvalid)
	}
	if isExampleCredential(app.AppSecret) {
		return fmt.Errorf("%w: app_secret must be a non-placeholder value", ErrAppInvalid)
	}

	app.Webhooks = normalizeStrings(app.Webhooks)

	webhookPolicy, err := m.WebhookPolicy()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAppInvalid, err)
	}
	if err := ValidateWebhookURLsWithPolicy(app.Webhooks, webhookPolicy); err != nil {
		return fmt.Errorf("%w: invalid webhooks: %v", ErrAppInvalid, err)
	}

	allowedOrigins, err := NormalizeAllowedOrigins(app.AllowedOrigins)
	if err != nil {
		return fmt.Errorf("%w: invalid allowed_origins: %v", ErrAppInvalid, err)
	}

	err = m.mutateConfig(false, func(next *Config) error {
		for _, existing := range next.Apps {
			if existing.AppID == app.AppID {
				return fmt.Errorf("%w: app with id %q already exists", ErrAppExists, app.AppID)
			}
			if existing.AppKey == app.AppKey {
				return fmt.Errorf("%w: app with key %q already exists", ErrAppExists, app.AppKey)
			}
		}

		app.AllowedOrigins = cloneStrings(allowedOrigins)
		app.Webhooks = cloneStrings(app.Webhooks)
		next.Apps = append(next.Apps, app)
		return nil
	}, nil)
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

	allowedOrigins, err := NormalizeAllowedOrigins(update.AllowedOrigins)
	if err != nil {
		return fmt.Errorf("%w: invalid allowed_origins: %v", ErrAppInvalid, err)
	}
	webhooks := normalizeStrings(update.Webhooks)
	webhookPolicy, err := m.WebhookPolicy()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAppInvalid, err)
	}
	if err := ValidateWebhookURLsWithPolicy(webhooks, webhookPolicy); err != nil {
		return fmt.Errorf("%w: invalid webhooks: %v", ErrAppInvalid, err)
	}

	err = m.mutateConfig(true, func(next *Config) error {
		for i := range next.Apps {
			if next.Apps[i].AppID == appID {
				if update.ExpectedRevision != "" && next.Apps[i].Revision() != update.ExpectedRevision {
					return ErrAppChanged
				}
				next.Apps[i].AllowedOrigins = cloneStrings(allowedOrigins)
				next.Apps[i].Webhooks = cloneStrings(webhooks)
				next.Apps[i].SubscriptionCount = update.SubscriptionCount
				next.Apps[i].MaxConnections = update.MaxConnections
				return nil
			}
		}
		return fmt.Errorf("%w: app with id %q not found", ErrAppNotFound, appID)
	}, nil)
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
	return m.DeleteAppWithHook(appID, nil)
}

// DeleteAppWithHook runs beforeApply after the deletion is saved and while
// the app's old configuration is still available for disconnect webhooks.
func (m *Manager) DeleteAppWithHook(appID string, beforeApply func(previous, next []AppConfig)) error {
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
	}, beforeApply)
	if err != nil {
		if errors.Is(err, ErrAppNotFound) {
			return fmt.Errorf("%w: app with id %q not found", ErrAppNotFound, appID)
		}
		return err
	}

	slog.Info("App deleted", "app_id", appID)
	return nil
}

// applyConfig runs with writeMu held. The app gate prevents requests from
// crossing the transition while teardown still has access to the old config.
func (m *Manager) applyConfig(next *Config, beforeApply func(previous, next []AppConfig)) {
	m.appUseMu.Lock()
	defer m.appUseMu.Unlock()

	if beforeApply != nil {
		var previous []AppConfig
		if m.config != nil {
			previous = cloneApps(m.config.Apps)
		}
		beforeApply(previous, cloneApps(next.Apps))
	}

	m.mu.Lock()
	if m.config != nil && m.config.AdminToken == next.AdminToken {
		next.adminTokenDone = m.config.adminTokenDone
	} else {
		if m.config != nil {
			close(m.config.adminTokenDone)
		}
		next.adminTokenDone = make(chan struct{})
	}
	m.config = next
	m.buildMaps()
	m.mu.Unlock()
}

func (m *Manager) saveConfigLocked(cfg *Config) error {
	current, err := os.ReadFile(m.filename)
	if err != nil {
		return fmt.Errorf("failed to read config file %q: %w", m.filename, err)
	}
	if sha256.Sum256(current) != m.diskHash {
		return ErrConfigChanged
	}
	data, err := encodeApps(current, m.config.Apps, cfg.Apps)
	if err != nil {
		return fmt.Errorf("failed to marshal config: %w", err)
	}
	var persisted Config
	if err := yaml.Unmarshal(data, &persisted); err != nil {
		return fmt.Errorf("failed to verify updated config: %w", err)
	}

	dir := filepath.Dir(m.filename)
	tmp, err := os.CreateTemp(dir, ".config-*.yaml")
	if err != nil {
		return fmt.Errorf("failed to create temporary config file: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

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
	current, err = os.ReadFile(m.filename)
	if err != nil {
		return fmt.Errorf("failed to check config file %q: %w", m.filename, err)
	}
	if sha256.Sum256(current) != m.diskHash {
		return ErrConfigChanged
	}
	if err := os.Rename(tmpName, m.filename); err != nil {
		return fmt.Errorf("failed to replace config file %q: %w", m.filename, err)
	}
	m.diskHash = sha256.Sum256(data)
	return nil
}
