package core

import "strings"

// MaxEventNameLength is the maximum event name length accepted by the
// official Pusher SDKs. The limit is measured in UTF-16 code units, matching
// JavaScript's String#length.
const MaxEventNameLength = 200

// reservedEventPrefixes are namespaces used by protocol-generated events.
// Applications must not publish events into them or they could spoof
// connection, subscription, and presence events.
var reservedEventPrefixes = [...]string{"pusher:", "pusher_internal:"}

// EventNameLength returns the length of an event name in UTF-16 code units,
// which is how the official server SDKs enforce the 200 character limit.
func EventNameLength(name string) int {
	length := 0
	for _, r := range name {
		if r > 0xFFFF {
			length += 2 // astral characters use a surrogate pair in UTF-16
			continue
		}
		length++
	}
	return length
}

// IsReservedEventName reports whether name belongs to a protocol-generated
// event namespace.
func IsReservedEventName(name string) bool {
	for _, prefix := range reservedEventPrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// IsValidPublishEventName reports whether an application may publish an event
// with this name through the HTTP or dashboard APIs.
func IsValidPublishEventName(name string) bool {
	return name != "" &&
		EventNameLength(name) <= MaxEventNameLength &&
		!IsReservedEventName(name)
}

// IsValidClientEventName reports whether a client may trigger an event with
// this name. Client events must use the client- namespace and obey the same
// length limit as server-published events.
func IsValidClientEventName(name string) bool {
	return strings.HasPrefix(name, "client-") &&
		EventNameLength(name) <= MaxEventNameLength
}
