package dashboard

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"kast/internal/config"
)

const (
	wsTicketTTL       = 30 * time.Second
	maxWSTickets      = 1000
	authMaxFailures   = 5
	authFailureWindow = 5 * time.Minute
	authLockout       = 5 * time.Minute
	authMaxStates     = 10000
	authPruneInterval = time.Minute
)

type authDecision int

const (
	authAllowed authDecision = iota
	authRejected
	authLockedOut
	authUnavailable
)

type wsTicket struct {
	expiresAt time.Time
	tokenDone <-chan struct{}
}

type authState struct {
	failures    int
	first       time.Time
	lockedUntil time.Time
}

type authThrottle struct {
	mu        sync.Mutex
	states    map[string]*authState
	lastPrune time.Time
}

func newAuthThrottle() *authThrottle {
	return &authThrottle{states: make(map[string]*authState)}
}

func (a *authThrottle) isLockedLocked(ip string, now time.Time) bool {
	state := a.states[ip]
	return state != nil && !state.lockedUntil.IsZero() && now.Before(state.lockedUntil)
}

func (a *authThrottle) recordFailureLocked(ip string, now time.Time) {
	state := a.states[ip]
	if state == nil {
		state = &authState{}
		a.states[ip] = state
	}
	if now.Sub(state.first) >= authFailureWindow || state.first.IsZero() {
		state.first = now
		state.failures = 0
		state.lockedUntil = time.Time{}
	}
	state.failures++
	if state.failures >= authMaxFailures {
		state.lockedUntil = now.Add(authLockout)
	}

	a.pruneLocked(now)
}

func (a *authThrottle) authorize(ip, provided, expected string) authDecision {
	a.mu.Lock()
	defer a.mu.Unlock()

	now := time.Now()
	a.pruneLocked(now)
	if a.isLockedLocked(ip, now) {
		return authLockedOut
	}
	if subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) == 1 {
		delete(a.states, ip)
		return authAllowed
	}
	a.recordFailureLocked(ip, now)
	return authRejected
}

func (a *authThrottle) pruneLocked(now time.Time) {
	if now.Sub(a.lastPrune) >= authPruneInterval {
		a.lastPrune = now
		for key, candidate := range a.states {
			if !candidate.lockedUntil.IsZero() {
				if !now.Before(candidate.lockedUntil) {
					delete(a.states, key)
				}
				continue
			}
			if !candidate.first.IsZero() && now.Sub(candidate.first) >= authFailureWindow {
				delete(a.states, key)
			}
		}
	}

	for len(a.states) > authMaxStates {
		for key := range a.states {
			delete(a.states, key)
			break
		}
	}
}

func peerIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (s *Server) clientIP(r *http.Request) string {
	peer := peerIP(r)
	cfg := s.configManager.GetConfig()
	peerAddr := net.ParseIP(peer)
	if cfg == nil || peerAddr == nil || !cfg.IsTrustedProxy(peerAddr) {
		return peer
	}

	xff := strings.Join(r.Header.Values("X-Forwarded-For"), ",")
	if xff == "" {
		return peer
	}
	parts := strings.Split(xff, ",")
	for i := len(parts) - 1; i >= 0; i-- {
		candidate := strings.TrimSpace(parts[i])
		if candidate == "" {
			continue
		}
		ip := net.ParseIP(candidate)
		if ip == nil {
			return peer
		}
		if !cfg.IsTrustedProxy(ip) {
			return ip.String()
		}
	}
	return peer
}

func (s *Server) authorizeBearer(r *http.Request, token string) authDecision {
	if token == "" {
		return authUnavailable
	}

	authHeader := r.Header.Get("Authorization")
	providedToken, hasBearer := strings.CutPrefix(authHeader, "Bearer ")
	if !hasBearer {
		providedToken = ""
	}
	return s.authGuard.authorize(s.clientIP(r), providedToken, token)
}

func writeAuthError(w http.ResponseWriter, decision authDecision) bool {
	switch decision {
	case authAllowed:
		return false
	case authUnavailable:
		http.Error(w, "Admin token is not configured", http.StatusServiceUnavailable)
	case authLockedOut:
		http.Error(w, "Too many failed attempts. Try again later.", http.StatusTooManyRequests)
	default:
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
	}
	return true
}

func (s *Server) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if writeAuthError(w, s.authorizeBearer(r, s.configManager.GetConfig().AdminToken)) {
			return
		}
		next(w, r)
	}
}

func (s *Server) handleTicket(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	cfg := s.configManager.GetConfig()
	if writeAuthError(w, s.authorizeBearer(r, cfg.AdminToken)) {
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		slog.Error("Failed to generate WebSocket ticket", "error", err)
		http.Error(w, "Internal error", http.StatusInternalServerError)
		return
	}
	ticket := hex.EncodeToString(buf)

	s.ticketsMu.Lock()
	now := time.Now()
	s.purgeExpiredTicketsLocked(now)
	if len(s.tickets) >= maxWSTickets {
		s.ticketsMu.Unlock()
		http.Error(w, "Too many pending WebSocket tickets", http.StatusTooManyRequests)
		return
	}
	s.tickets[ticket] = wsTicket{expiresAt: now.Add(wsTicketTTL), tokenDone: cfg.AdminTokenDone()}
	s.ticketsMu.Unlock()

	writeJSON(w, http.StatusCreated, map[string]any{"ticket": ticket})
}

func (s *Server) purgeExpiredTicketsLocked(now time.Time) {
	for ticket, pending := range s.tickets {
		if !now.Before(pending.expiresAt) {
			delete(s.tickets, ticket)
		}
	}
}

func (s *Server) authorizeWebSocket(r *http.Request, cfg *config.Config) authDecision {
	if cfg.AdminToken == "" {
		return authUnavailable
	}

	if ticket := r.URL.Query().Get("ticket"); ticket != "" {
		s.ticketsMu.Lock()
		pending, ok := s.tickets[ticket]
		if ok {
			delete(s.tickets, ticket)
		}
		s.ticketsMu.Unlock()
		if ok && pending.tokenDone == cfg.AdminTokenDone() && time.Now().Before(pending.expiresAt) {
			return authAllowed
		}
		return authRejected
	}

	if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		return authRejected
	}
	return s.authorizeBearer(r, cfg.AdminToken)
}
