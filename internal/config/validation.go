package config

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// blockedNetworks lists IP ranges that webhook destinations must not use
// unless an operator explicitly opts them in through webhook_allowlist or the
// loopback flag. Besides RFC1918 space it covers loopback, link-local, CGNAT,
// multicast, documentation and otherwise reserved ranges so a webhook cannot
// be used to reach the server itself, the host metadata service, or internal
// services by default.
var blockedNetworks = mustParseCIDRs([]string{
	// IPv4
	"0.0.0.0/8",
	"10.0.0.0/8",
	"100.64.0.0/10",
	"127.0.0.0/8",
	"169.254.0.0/16",
	"172.16.0.0/12",
	"192.0.0.0/24",
	"192.0.2.0/24",
	"192.88.99.0/24",
	"192.168.0.0/16",
	"198.18.0.0/15",
	"198.51.100.0/24",
	"203.0.113.0/24",
	"224.0.0.0/4",
	"240.0.0.0/4",
	"255.255.255.255/32",
	// IPv6
	"::/96",
	"::1/128",
	// IPv4-mapped addresses are normalized with To4() and matched against
	// the IPv4 ranges above; listing ::ffff:0:0/96 here would match every
	// IPv4 address (IPNet.Contains converts v4 addresses to v6).
	"64:ff9b::/96",
	"64:ff9b:1::/48",
	"100::/64",
	"2001:db8::/32",
	"2002::/16",
	"fc00::/7",
	"fe80::/10",
	"fec0::/10",
	"ff00::/8",
})

func mustParseCIDRs(entries []string) []*net.IPNet {
	networks := make([]*net.IPNet, 0, len(entries))
	for _, entry := range entries {
		_, network, err := net.ParseCIDR(entry)
		if err != nil {
			panic("invalid built-in CIDR " + entry)
		}
		networks = append(networks, network)
	}
	return networks
}

// AllowLoopbackWebhooks is a process-wide opt-in for webhook delivery to
// loopback destinations. It is set from the -allow-local-webhooks flag.
var AllowLoopbackWebhooks bool

// WebhookPolicy decides which webhook destinations are allowed. The zero
// value blocks every private/special IP; build one with NewWebhookPolicy.
type WebhookPolicy struct {
	allowLoopback bool
	hosts         map[string]struct{}
	networks      []*net.IPNet
}

// NormalizeWebhookAllowlist canonicalizes opt-in webhook destinations.
// Entries are exact hostnames (for example "laravel" or "hooks.internal") or
// IP addresses/CIDRs (for example "10.0.0.0/8"). Duplicates are removed.
//
// Hostname entries trust every address the name resolves to; prefer CIDR
// entries when the destination address range is known.
func NormalizeWebhookAllowlist(entries []string) ([]string, error) {
	if entries == nil {
		return nil, nil
	}

	normalized := make([]string, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for i, raw := range entries {
		value, err := normalizeWebhookAllowEntry(strings.TrimSpace(raw))
		if err != nil {
			return nil, fmt.Errorf("webhook_allowlist[%d]: %w", i, err)
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		normalized = append(normalized, value)
	}
	return normalized, nil
}

func normalizeWebhookAllowEntry(entry string) (string, error) {
	if entry == "" {
		return "", fmt.Errorf("entry must not be empty")
	}
	if strings.Contains(entry, "://") {
		return "", fmt.Errorf("entry %q must be a hostname or IP/CIDR, not a URL", entry)
	}

	// Accept bracketed IPv6 literals for convenience; CIDR entries are
	// written without brackets.
	candidate := entry
	if strings.HasPrefix(candidate, "[") && strings.HasSuffix(candidate, "]") {
		candidate = candidate[1 : len(candidate)-1]
	}

	if strings.Contains(candidate, "/") {
		_, network, err := net.ParseCIDR(candidate)
		if err != nil {
			return "", fmt.Errorf("invalid CIDR %q", entry)
		}
		ones, _ := network.Mask.Size()
		if ones == 0 {
			return "", fmt.Errorf("CIDR %q would allow every address", entry)
		}
		return network.String(), nil
	}

	if ip := net.ParseIP(candidate); ip != nil {
		return ip.String(), nil
	}

	host := strings.ToLower(strings.TrimSuffix(entry, "."))
	if !isValidWebhookAllowHost(host) {
		return "", fmt.Errorf("invalid hostname %q; use an exact hostname or an IP/CIDR", entry)
	}
	return host, nil
}

func isValidWebhookAllowHost(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if label == "" || len(label) > 63 {
			return false
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
				continue
			}
			return false
		}
	}
	return true
}

// NewWebhookPolicy builds the destination policy for a configuration.
// allowLoopback is the process-wide -allow-local-webhooks opt-in.
func NewWebhookPolicy(allowlist []string, allowLoopback bool) (WebhookPolicy, error) {
	normalized, err := NormalizeWebhookAllowlist(allowlist)
	if err != nil {
		return WebhookPolicy{}, err
	}

	policy := WebhookPolicy{
		allowLoopback: allowLoopback,
		hosts:         make(map[string]struct{}),
	}
	for _, entry := range normalized {
		if strings.Contains(entry, "/") {
			_, network, err := net.ParseCIDR(entry)
			if err != nil {
				return WebhookPolicy{}, fmt.Errorf("invalid CIDR %q", entry)
			}
			policy.networks = append(policy.networks, network)
			continue
		}
		if ip := net.ParseIP(entry); ip != nil {
			policy.networks = append(policy.networks, ipHostNetwork(ip))
			continue
		}
		policy.hosts[entry] = struct{}{}
	}
	return policy, nil
}

func ipHostNetwork(ip net.IP) *net.IPNet {
	if v4 := ip.To4(); v4 != nil {
		mask := net.CIDRMask(32, 32)
		return &net.IPNet{IP: v4.Mask(mask), Mask: mask}
	}
	mask := net.CIDRMask(128, 128)
	return &net.IPNet{IP: ip.Mask(mask), Mask: mask}
}

// IsBlocked reports whether host/ip is a destination the policy refuses.
// host may be empty when only an IP literal is available. The allowlist and
// loopback opt-in are checked before the built-in blocked ranges so an
// operator can explicitly permit an internal destination.
func (p WebhookPolicy) IsBlocked(host string, ip net.IP) bool {
	if ip == nil {
		return true
	}

	if _, ok := p.hosts[normalizeWebhookHost(host)]; ok {
		return false
	}

	if v4 := ip.To4(); v4 != nil {
		ip = v4
	}
	for _, network := range p.networks {
		if network.Contains(ip) {
			return false
		}
	}
	if p.allowLoopback && ip.IsLoopback() {
		return false
	}
	for _, network := range blockedNetworks {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

// IsBlockedIP reports whether ip is blocked by the default webhook policy
// (no allowlist, process-wide loopback opt-in).
func IsBlockedIP(ip net.IP) bool {
	return WebhookPolicy{allowLoopback: AllowLoopbackWebhooks}.IsBlocked("", ip)
}

func normalizeWebhookHost(host string) string {
	return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
}

func isLocalhostHostname(host string) bool {
	return host == "localhost" || strings.HasSuffix(host, ".localhost")
}

func isLocalWebhookHostname(host string) bool {
	return isLocalhostHostname(host) ||
		strings.HasSuffix(host, ".local") ||
		strings.HasSuffix(host, ".internal")
}

// ValidateURL rejects webhook URLs that cannot safely be used. It performs
// only static checks: DNS names are not resolved here because a transient or
// private DNS answer must not invalidate the whole configuration. The
// dispatcher applies IsBlocked to every resolved address at dial time, which
// also defeats DNS rebinding between the two checks.
func (p WebhookPolicy) ValidateURL(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fmt.Errorf("webhook URL must not be empty")
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid webhook URL %q: %w", raw, err)
	}

	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("webhook URL %q must use http or https", raw)
	}
	if parsed.User != nil {
		return fmt.Errorf("webhook URL %q must not contain credentials", raw)
	}

	host := parsed.Hostname()
	if host == "" {
		return fmt.Errorf("webhook URL %q must include a host", raw)
	}

	lowerHost := normalizeWebhookHost(host)
	if ip := net.ParseIP(host); ip != nil {
		if p.IsBlocked(lowerHost, ip) {
			return fmt.Errorf("webhook URL %q targets a disallowed IP address; add it to webhook_allowlist to permit it", raw)
		}
		return nil
	}

	if _, ok := p.hosts[lowerHost]; ok {
		return nil
	}
	if p.allowLoopback && isLocalhostHostname(lowerHost) {
		return nil
	}
	if isLocalWebhookHostname(lowerHost) {
		return fmt.Errorf("webhook URL %q uses a local hostname; add it to webhook_allowlist to permit it", raw)
	}

	// DNS names are checked again, and authoritatively, at dial time.
	return nil
}

// ValidateWebhookURL validates a URL using the default policy and the
// process-wide loopback opt-in.
func ValidateWebhookURL(raw string) error {
	policy, err := NewWebhookPolicy(nil, AllowLoopbackWebhooks)
	if err != nil {
		return err
	}
	return policy.ValidateURL(raw)
}

// ValidateWebhookURLs validates every configured webhook URL using the
// default policy. Use ValidateWebhookURLsWithPolicy when a webhook_allowlist
// is configured.
func ValidateWebhookURLs(webhooks []string) error {
	policy, err := NewWebhookPolicy(nil, AllowLoopbackWebhooks)
	if err != nil {
		return err
	}
	return ValidateWebhookURLsWithPolicy(webhooks, policy)
}

// ValidateWebhookURLsWithPolicy validates every configured webhook URL with
// the supplied destination policy.
func ValidateWebhookURLsWithPolicy(webhooks []string, policy WebhookPolicy) error {
	for i, webhook := range webhooks {
		if err := policy.ValidateURL(webhook); err != nil {
			return fmt.Errorf("webhooks[%d]: %w", i, err)
		}
	}
	return nil
}

// NormalizeAllowedOrigins canonicalizes per-app allowed_origins entries.
// Browsers serialize an Origin as scheme://host[:port], so accepting paths,
// credentials, queries or fragments only creates values that can never match
// a real handshake. Validating here makes such mistakes fail at startup
// instead of silently blocking every browser connection. "*" is preserved.
func NormalizeAllowedOrigins(origins []string) ([]string, error) {
	if origins == nil {
		return nil, nil
	}

	normalized := make([]string, 0, len(origins))
	seen := make(map[string]struct{}, len(origins))
	for i, raw := range origins {
		value := strings.TrimSpace(raw)
		if value == "" {
			return nil, fmt.Errorf("allowed_origins[%d] must not be empty", i)
		}

		if value != "*" {
			if strings.EqualFold(value, "null") {
				// Opaque origins are serialized as the literal "null" by
				// browsers (sandboxed iframes, file:// documents).
				value = "null"
			} else {
				origin, err := normalizeOrigin(value)
				if err != nil {
					return nil, fmt.Errorf("allowed_origins[%d]: %w", i, err)
				}
				value = origin
			}
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		normalized = append(normalized, value)
	}
	return normalized, nil
}

func normalizeOrigin(raw string) (string, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid origin %q: %w", raw, err)
	}
	if parsed.Opaque != "" {
		return "", fmt.Errorf("invalid origin %q", raw)
	}

	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("origin %q must use http or https", raw)
	}
	if parsed.User != nil {
		return "", fmt.Errorf("origin %q must not contain credentials", raw)
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" || parsed.ForceQuery {
		return "", fmt.Errorf("origin %q must not contain a query or fragment", raw)
	}
	if parsed.Path != "" && parsed.Path != "/" {
		return "", fmt.Errorf("origin %q must not contain a path", raw)
	}

	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return "", fmt.Errorf("origin %q must include a host", raw)
	}
	if strings.Contains(host, "*") {
		return "", fmt.Errorf("origin %q must not contain a wildcard host", raw)
	}

	port := parsed.Port()
	if port != "" {
		number, err := strconv.Atoi(port)
		if err != nil || number < 1 || number > 65535 {
			return "", fmt.Errorf("origin %q has an invalid port", raw)
		}
		if (scheme == "http" && number == 80) || (scheme == "https" && number == 443) {
			port = ""
		}
	}

	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port != "" {
		return scheme + "://" + host + ":" + port, nil
	}
	return scheme + "://" + host, nil
}

// parseTrustedProxies parses trusted_proxies entries. Each entry may be a
// CIDR or a single IP address; bare addresses become host routes.
func parseTrustedProxies(entries []string) ([]*net.IPNet, error) {
	if len(entries) == 0 {
		return nil, nil
	}

	networks := make([]*net.IPNet, 0, len(entries))
	for i, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			return nil, fmt.Errorf("trusted_proxies[%d] must not be empty", i)
		}

		if strings.Contains(entry, "/") {
			_, network, err := net.ParseCIDR(entry)
			if err != nil {
				return nil, fmt.Errorf("trusted_proxies[%d]: invalid CIDR %q", i, entry)
			}
			networks = append(networks, network)
			continue
		}

		ip := net.ParseIP(entry)
		if ip == nil {
			return nil, fmt.Errorf("trusted_proxies[%d]: invalid IP address %q", i, entry)
		}
		bits := 32
		if ip.To4() == nil {
			bits = 128
		}
		mask := net.CIDRMask(bits, bits)
		networks = append(networks, &net.IPNet{IP: ip.Mask(mask), Mask: mask})
	}
	return networks, nil
}

// placeholderAdminTokens are example/default values that must never be
// accepted as a real admin credential.
var placeholderAdminTokens = map[string]bool{
	"admin":                         true,
	"admin-token":                   true,
	"changeme":                      true,
	"change-me":                     true,
	"my-super-secret-admin-token":   true,
	"your-super-secret-admin-token": true,
	"your-admin-token":              true,
	"password":                      true,
	"secret":                        true,
	"test":                          true,
	"token":                         true,
}

// ValidateAdminToken rejects short, empty and well-known placeholder tokens.
func ValidateAdminToken(token string) error {
	token = strings.TrimSpace(token)
	if token == "" {
		return fmt.Errorf("admin_token is required")
	}
	if len(token) < 16 {
		return fmt.Errorf("admin_token must be at least 16 characters")
	}
	lower := strings.ToLower(token)
	if placeholderAdminTokens[lower] || strings.HasPrefix(lower, "replace_") {
		return fmt.Errorf("admin_token is a placeholder; choose a long random value")
	}
	return nil
}
