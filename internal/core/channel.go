package core

import (
	"encoding/json"
	"regexp"
	"strings"
	"time"
)

const (
	// MaxEventDataBytes is the publish API's event data limit.
	MaxEventDataBytes = 10000

	// MaxChannelNameLength matches the official Pusher limit.
	MaxChannelNameLength = 164

	// MaxPresenceMembersPerChannel bounds the size of a presence member list.
	MaxPresenceMembersPerChannel = 100
	// MaxPresenceUserInfoBytes bounds the user_info blob accepted on subscribe.
	MaxPresenceUserInfoBytes = 1024
	// MaxPresenceChannelDataBytes bounds the whole channel_data JSON object.
	MaxPresenceChannelDataBytes = 8192
	// MaxPresenceUserIDLength bounds a presence user_id.
	MaxPresenceUserIDLength = 128

	// MaxUserIDLength bounds a user ID used for user authentication and
	// server-to-user channels. It keeps the derived internal channel name
	// within MaxChannelNameLength.
	MaxUserIDLength = 128

	// MaxWatchlistSize is the maximum number of user IDs accepted in a
	// sign-in watchlist. Official Pusher accepts the first 100 IDs and then
	// reports error code 4302.
	MaxWatchlistSize = 100

	// MaxChannelsPerConnection prevents a single connection from creating an
	// unbounded number of channels.
	MaxChannelsPerConnection = 100

	// ClientEventLimit / ClientEventWindow implement a fixed-window rate limit
	// for client-originated events on a single connection.
	ClientEventLimit  = 10
	ClientEventWindow = time.Second

	// CacheTTL is how long the last event of a cache channel is retained.
	// Official Pusher documents a TTL of up to 30 minutes.
	CacheTTL = 30 * time.Minute

	// CacheMissWebhookWindow de-duplicates cache_miss webhooks when several
	// clients subscribe to the same empty cache channel in quick succession.
	CacheMissWebhookWindow = time.Second
)

// ServerToUserChannelPrefix is the reserved channel prefix used by Pusher for
// server-to-user messages. Clients may only subscribe to their own channel
// after signing in.
const ServerToUserChannelPrefix = "#server-to-user-"

// channelNameRegex permits the characters allowed by the Pusher protocol:
// letters, digits and _ - = @ , . ; (with the private-/presence- prefixes
// expressed through the same set).
var channelNameRegex = regexp.MustCompile(`^[A-Za-z0-9_\-=@,\.;]+$`)

// IsValidChannelName reports whether name is a syntactically valid, bounded
// Pusher channel name. Enforcing this on every subscribe/unsubscribe/event
// path stops clients from filling the hub with arbitrary channel keys.
func IsValidChannelName(name string) bool {
	if len(name) == 0 || len(name) > MaxChannelNameLength {
		return false
	}
	return channelNameRegex.MatchString(name)
}

// IsValidUserID reports whether id can be used as a user identifier. Official
// Pusher restricts user IDs to the same character set as channel names.
func IsValidUserID(id string) bool {
	if len(id) == 0 || len(id) > MaxUserIDLength {
		return false
	}
	return channelNameRegex.MatchString(id)
}

func IsValidServerToUserChannel(name string) bool {
	if !strings.HasPrefix(name, ServerToUserChannelPrefix) {
		return false
	}
	return IsValidUserID(strings.TrimPrefix(name, ServerToUserChannelPrefix))
}

// IsValidPublishChannelName reports whether a channel may be published to by
// the server. This includes the reserved server-to-user channels, which are
// not addressable by clients directly.
func IsValidPublishChannelName(name string) bool {
	return IsValidChannelName(name) || IsValidServerToUserChannel(name)
}

// IsCacheChannel reports whether name uses one of the documented cache
// channel prefixes.
func IsCacheChannel(name string) bool {
	return strings.HasPrefix(name, "cache-") ||
		strings.HasPrefix(name, "private-cache-") ||
		strings.HasPrefix(name, "private-encrypted-cache-") ||
		strings.HasPrefix(name, "presence-cache-")
}

// CachedEvent is the last event published to a cache channel. DataString is
// the payload as supplied to the HTTP API; WireData is the JSON-encoded string
// form used on the WebSocket wire.
type CachedEvent struct {
	EventName  string
	DataString string
	WireData   json.RawMessage
	ExpiresAt  time.Time
}
