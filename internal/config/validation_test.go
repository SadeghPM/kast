package config

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestValidateWebhookURL(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		wantErr bool
	}{
		{"public https", "https://1.1.1.1/hook", false},
		{"public http with port", "http://1.1.1.1:8080/hook", false},
		{"no scheme", "example.com/hook", true},
		{"file scheme", "file:///etc/passwd", true},
		{"loopback ip", "http://127.0.0.1/hook", true},
		{"localhost", "http://localhost/hook", true},
		{"private ip", "http://10.1.2.3/hook", true},
		{"metadata service", "http://169.254.169.254/latest/meta-data", true},
		{"ipv6 loopback", "http://[::1]/hook", true},
		{"embedded credentials", "http://user:pass@1.1.1.1/hook", true},
		{"missing host", "http:///hook", true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateWebhookURL(tc.url)
			if tc.wantErr && err == nil {
				t.Errorf("Expected %q to be rejected", tc.url)
			}
			if !tc.wantErr && err != nil {
				t.Errorf("Expected %q to be accepted, got %v", tc.url, err)
			}
		})
	}
}

func TestValidateWebhookURLLoopbackOptIn(t *testing.T) {
	previous := AllowLoopbackWebhooks
	AllowLoopbackWebhooks = true
	t.Cleanup(func() { AllowLoopbackWebhooks = previous })

	if err := ValidateWebhookURL("http://localhost/hook"); err != nil {
		t.Fatalf("Expected localhost to be accepted with the loopback opt-in, got %v", err)
	}
	if err := ValidateWebhookURL("http://127.0.0.1/hook"); err != nil {
		t.Fatalf("Expected a loopback IP to be accepted with the loopback opt-in, got %v", err)
	}
	if err := ValidateWebhookURL("http://foo.internal/hook"); err == nil {
		t.Fatal("Expected the loopback opt-in not to allow .internal hostnames")
	}
}

func TestNormalizeWebhookAllowlist(t *testing.T) {
	tests := []struct {
		name    string
		entries []string
		want    []string
		wantErr bool
	}{
		{"nil", nil, nil, false},
		{"hostname", []string{" Laravel. "}, []string{"laravel"}, false},
		{"ipv4", []string{"10.0.0.1"}, []string{"10.0.0.1"}, false},
		{"cidr", []string{"10.1.2.3/8"}, []string{"10.0.0.0/8"}, false},
		{"ipv6", []string{"[::1]"}, []string{"::1"}, false},
		{"ipv6 cidr", []string{"2001:db8::/32"}, []string{"2001:db8::/32"}, false},
		{"duplicates", []string{"laravel", "Laravel."}, []string{"laravel"}, false},
		{"empty", []string{""}, nil, true},
		{"url", []string{"https://example.com"}, nil, true},
		{"wildcard", []string{"*.example.com"}, nil, true},
		{"port", []string{"laravel:8000"}, nil, true},
		{"path", []string{"example.com/hook"}, nil, true},
		{"invalid cidr", []string{"10.0.0.0/33"}, nil, true},
		{"every ipv4 address", []string{"0.0.0.0/0"}, nil, true},
		{"every ipv6 address", []string{"::/0"}, nil, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeWebhookAllowlist(tc.entries)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Expected %v to be rejected, got %v", tc.entries, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("NormalizeWebhookAllowlist(%v) failed: %v", tc.entries, err)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("NormalizeWebhookAllowlist(%v) = %v, want %v", tc.entries, got, tc.want)
			}
		})
	}
}

func TestWebhookPolicy(t *testing.T) {
	t.Run("default blocks internal destinations", func(t *testing.T) {
		policy, err := NewWebhookPolicy(nil, false)
		if err != nil {
			t.Fatalf("NewWebhookPolicy failed: %v", err)
		}

		for _, raw := range []string{
			"http://127.0.0.1/hook",
			"http://localhost/hook",
			"http://10.1.2.3/hook",
			"http://[::1]/hook",
			"http://metadata.internal/hook",
		} {
			if err := policy.ValidateURL(raw); err == nil {
				t.Errorf("Expected %q to be rejected by the default policy", raw)
			}
		}
		for _, raw := range []string{"https://1.1.1.1/hook", "http://example.com/hook"} {
			if err := policy.ValidateURL(raw); err != nil {
				t.Errorf("Expected %q to be accepted, got %v", raw, err)
			}
		}
	})

	t.Run("allowlist permits hosts and ranges", func(t *testing.T) {
		policy, err := NewWebhookPolicy(
			[]string{"10.0.0.0/8", "laravel", "hooks.internal", "127.0.0.1"},
			false,
		)
		if err != nil {
			t.Fatalf("NewWebhookPolicy failed: %v", err)
		}

		for _, raw := range []string{
			"http://10.1.2.3/hook",
			"http://laravel:8000/hook",
			"http://hooks.internal/hook",
			"http://127.0.0.1/hook",
		} {
			if err := policy.ValidateURL(raw); err != nil {
				t.Errorf("Expected %q to be allowlisted, got %v", raw, err)
			}
		}
		for _, raw := range []string{
			"http://192.168.1.1/hook",
			"http://localhost/hook",
			"http://other.internal/hook",
			"http://[::1]/hook",
		} {
			if err := policy.ValidateURL(raw); err == nil {
				t.Errorf("Expected %q to remain blocked", raw)
			}
		}
	})

	t.Run("loopback opt-in includes localhost names", func(t *testing.T) {
		policy, err := NewWebhookPolicy(nil, true)
		if err != nil {
			t.Fatalf("NewWebhookPolicy failed: %v", err)
		}

		for _, raw := range []string{
			"http://127.0.0.1/hook",
			"http://localhost/hook",
			"http://foo.localhost/hook",
			"http://[::1]/hook",
		} {
			if err := policy.ValidateURL(raw); err != nil {
				t.Errorf("Expected loopback URL %q to be accepted, got %v", raw, err)
			}
		}
		for _, raw := range []string{"http://10.1.2.3/hook", "http://foo.internal/hook", "http://foo.local/hook"} {
			if err := policy.ValidateURL(raw); err == nil {
				t.Errorf("Expected non-loopback URL %q to remain blocked", raw)
			}
		}
	})

	t.Run("dial-time checks apply host and network allowlists", func(t *testing.T) {
		policy, err := NewWebhookPolicy([]string{"laravel", "10.0.0.0/8"}, false)
		if err != nil {
			t.Fatalf("NewWebhookPolicy failed: %v", err)
		}

		if policy.IsBlocked("laravel", net.ParseIP("10.1.2.3")) {
			t.Error("Expected an allowlisted hostname to be allowed at dial time")
		}
		if policy.IsBlocked("other", net.ParseIP("10.1.2.3")) {
			t.Error("Expected an allowlisted CIDR to be allowed at dial time")
		}
		if !policy.IsBlocked("other", net.ParseIP("192.168.1.1")) {
			t.Error("Expected a private address outside the allowlist to be blocked")
		}
		if !policy.IsBlocked("other", net.ParseIP("127.0.0.1")) {
			t.Error("Expected loopback to remain blocked without the loopback opt-in")
		}
	})
}

func TestWebhookValidationDoesNotResolveDNS(t *testing.T) {
	policy, err := NewWebhookPolicy(nil, false)
	if err != nil {
		t.Fatalf("NewWebhookPolicy failed: %v", err)
	}

	// .invalid is guaranteed not to resolve. Validation must accept the URL
	// and leave the address decision to the dial-time check, so a transient
	// DNS answer cannot invalidate the entire configuration.
	if err := policy.ValidateURL("http://webhook.invalid/hook"); err != nil {
		t.Fatalf("Expected a DNS hostname to be accepted without resolution, got %v", err)
	}
}

func TestValidateAdminToken(t *testing.T) {
	if err := ValidateAdminToken("a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"); err != nil {
		t.Errorf("Expected a random token to be accepted, got %v", err)
	}
	for _, token := range []string{
		"",
		"short",
		"my-super-secret-admin-token",
		"your-super-secret-admin-token",
		"REPLACE_WITH_A_LONG_RANDOM_TOKEN",
		"changeme",
	} {
		if err := ValidateAdminToken(token); err == nil {
			t.Errorf("Expected placeholder/short token %q to be rejected", token)
		}
	}
}

func TestNormalizeAllowedOrigins(t *testing.T) {
	tests := []struct {
		name    string
		origins []string
		want    []string
		wantErr bool
	}{
		{"nil", nil, nil, false},
		{"wildcard", []string{"*"}, []string{"*"}, false},
		{"opaque origin", []string{"null"}, []string{"null"}, false},
		{"trailing slash and case", []string{" HTTPS://Example.COM:443/ "}, []string{"https://example.com"}, false},
		{"default http port", []string{"http://localhost:80"}, []string{"http://localhost"}, false},
		{"explicit port", []string{"http://localhost:3000"}, []string{"http://localhost:3000"}, false},
		{"ipv6", []string{"http://[::1]:3000/"}, []string{"http://[::1]:3000"}, false},
		{"duplicates", []string{"https://example.com", "https://EXAMPLE.com/"}, []string{"https://example.com"}, false},
		{"empty entry", []string{""}, nil, true},
		{"unsupported scheme", []string{"ftp://example.com"}, nil, true},
		{"path", []string{"https://example.com/app"}, nil, true},
		{"query", []string{"https://example.com?x=1"}, nil, true},
		{"fragment", []string{"https://example.com#top"}, nil, true},
		{"credentials", []string{"https://user:pass@example.com"}, nil, true},
		{"missing host", []string{"https:///app"}, nil, true},
		{"wildcard host", []string{"https://*.example.com"}, nil, true},
		{"invalid port", []string{"https://example.com:70000"}, nil, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeAllowedOrigins(tc.origins)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Expected %v to be rejected, got %v", tc.origins, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("NormalizeAllowedOrigins(%v) failed: %v", tc.origins, err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("NormalizeAllowedOrigins(%v) = %v, want %v", tc.origins, got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("NormalizeAllowedOrigins(%v) = %v, want %v", tc.origins, got, tc.want)
				}
			}
		})
	}
}

func TestNewManagerRejectsUnsafeConfig(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{
			name: "app id with slash",
			data: "apps:\n  - app_id: \"bad/id\"\n    app_key: k\n    app_secret: s\n",
		},
		{
			name: "local webhook",
			data: "apps:\n  - app_id: good-app\n    app_key: k\n    app_secret: s\n    webhooks: [\"http://127.0.0.1/hook\"]\n",
		},
		{
			name: "placeholder admin token",
			data: "admin_token: my-super-secret-admin-token\napps: []\n",
		},
		{
			name: "whitespace admin token",
			data: "admin_token: \"   \"\napps: []\n",
		},
		{
			name: "invalid trusted proxy",
			data: "trusted_proxies: [\"not-an-ip\"]\napps: []\n",
		},
		{
			name: "negative max connections",
			data: "apps:\n  - app_id: good-app\n    app_key: k\n    app_secret: s\n    max_connections: -1\n",
		},
		{
			name: "invalid allowed origin",
			data: "apps:\n  - app_id: good-app\n    app_key: k\n    app_secret: s\n    allowed_origins: [\"https://example.com/path\"]\n",
		},
		{
			name: "invalid webhook allowlist CIDR",
			data: "webhook_allowlist: [\"10.0.0.0/33\"]\napps: []\n",
		},
		{
			name: "webhook allowlist URL",
			data: "webhook_allowlist: [\"https://example.com\"]\napps: []\n",
		},
		{
			name: "webhook allowlist wildcard",
			data: "webhook_allowlist: [\"*.example.com\"]\napps: []\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatalf("Failed to write config: %v", err)
			}
			if _, err := NewManager(path); err == nil {
				t.Error("Expected NewManager to reject the config")
			}
		})
	}
}

func TestConfigNormalizesStoredValues(t *testing.T) {
	data := `
admin_token: "  a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6  "
trusted_proxies: [" 127.0.0.1 ", " 192.0.2.0/24 "]
webhook_allowlist: [" 10.0.0.0/8 ", " Laravel. "]
apps:
  - app_id: good-app
    app_key: k
    app_secret: s
    webhooks: [" https://1.1.1.1/hook "]
    allowed_origins: [" HTTPS://Example.COM:443/ "]
`
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatalf("Failed to write config: %v", err)
	}
	manager, err := NewManager(path)
	if err != nil {
		t.Fatalf("Expected the config to load, got %v", err)
	}

	cfg := manager.GetConfig()
	if cfg.AdminToken != "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6" {
		t.Errorf("admin token was not trimmed: %q", cfg.AdminToken)
	}
	if got := cfg.Apps[0].Webhooks[0]; got != "https://1.1.1.1/hook" {
		t.Errorf("webhook was not trimmed: %q", got)
	}
	if want := []string{"10.0.0.0/8", "laravel"}; !slices.Equal(cfg.WebhookAllowlist, want) {
		t.Errorf("webhook allowlist was not normalized: got %v, want %v", cfg.WebhookAllowlist, want)
	}
	if got := cfg.TrustedProxies[0]; got != "127.0.0.1" {
		t.Errorf("trusted proxy was not trimmed: %q", got)
	}
	if got := cfg.Apps[0].AllowedOrigins[0]; got != "https://example.com" {
		t.Errorf("allowed origin was not normalized: %q", got)
	}
	if !cfg.IsTrustedProxy(net.ParseIP("192.0.2.7")) {
		t.Error("Expected 192.0.2.7 to be recognized as a trusted proxy")
	}
	if cfg.IsTrustedProxy(net.ParseIP("198.51.100.7")) {
		t.Error("Expected an unlisted address not to be trusted")
	}
}

func TestManagerRejectsUnsafeWebhooks(t *testing.T) {
	manager := NewManagerFromConfig(&Config{})
	err := manager.AddApp(AppConfig{
		AppID:    "good-app",
		Webhooks: []string{"http://127.0.0.1/hook"},
	})
	if !errors.Is(err, ErrAppInvalid) {
		t.Errorf("Expected AddApp to reject an unsafe webhook, got %v", err)
	}

	manager = NewManagerFromConfig(&Config{
		Apps: []AppConfig{{AppID: "good-app", AppKey: "k", AppSecret: "s"}},
	})
	err = manager.UpdateApp("good-app", AppUpdate{Webhooks: []string{"http://localhost/hook"}})
	if !errors.Is(err, ErrAppInvalid) {
		t.Errorf("Expected UpdateApp to reject an unsafe webhook, got %v", err)
	}
}

func TestConfigWebhookAllowlist(t *testing.T) {
	data := `
webhook_allowlist: [" 10.0.0.0/8 ", "Laravel.", "hooks.internal", "[::1]"]
apps:
  - app_id: good-app
    app_key: k
    app_secret: s
    webhooks:
      - "http://10.1.2.3/hook"
      - "http://laravel:8000/hook"
      - "http://hooks.internal/hook"
      - "http://[::1]/hook"
`
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatalf("Failed to write config: %v", err)
	}

	manager, err := NewManager(path)
	if err != nil {
		t.Fatalf("Expected allowlisted webhooks to load, got %v", err)
	}

	want := []string{"10.0.0.0/8", "laravel", "hooks.internal", "::1"}
	if got := manager.GetConfig().WebhookAllowlist; !slices.Equal(got, want) {
		t.Fatalf("WebhookAllowlist = %v, want %v", got, want)
	}
}

func TestManagerAllowsConfiguredWebhookDestinations(t *testing.T) {
	manager := NewManagerFromConfig(&Config{WebhookAllowlist: []string{"127.0.0.1"}})
	if err := manager.AddApp(AppConfig{
		AppID:    "good-app",
		Webhooks: []string{"http://127.0.0.1/hook"},
	}); err != nil {
		t.Fatalf("Expected AddApp to accept an allowlisted webhook, got %v", err)
	}

	manager = NewManagerFromConfig(&Config{
		WebhookAllowlist: []string{"laravel"},
		Apps:             []AppConfig{{AppID: "good-app", AppKey: "k", AppSecret: "s"}},
	})
	if err := manager.UpdateApp("good-app", AppUpdate{
		Webhooks: []string{"http://laravel:8000/hook"},
	}); err != nil {
		t.Fatalf("Expected UpdateApp to accept an allowlisted webhook, got %v", err)
	}

	manager = NewManagerFromConfig(&Config{WebhookAllowlist: []string{"*.example.com"}})
	if err := manager.AddApp(AppConfig{AppID: "bad-app"}); !errors.Is(err, ErrAppInvalid) {
		t.Errorf("Expected an invalid webhook_allowlist to reject AddApp, got %v", err)
	}
}
