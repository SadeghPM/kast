package core

import (
	"strings"
	"testing"
)

func TestEventNameLengthUsesUTF16Units(t *testing.T) {
	tests := []struct {
		name string
		want int
	}{
		{"", 0},
		{"update", 6},
		{"😀", 2},   // one astral code point, two UTF-16 code units
		{"a😀b", 4}, // BMP + astral + BMP
	}
	for _, tc := range tests {
		if got := EventNameLength(tc.name); got != tc.want {
			t.Errorf("EventNameLength(%q) = %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestIsValidPublishEventName(t *testing.T) {
	tests := []struct {
		name  string
		event string
		want  bool
	}{
		{"normal name", "new-message", true},
		{"empty name", "", false},
		{"200 ASCII characters", strings.Repeat("a", 200), true},
		{"201 ASCII characters", strings.Repeat("a", 201), false},
		{"100 astral characters", strings.Repeat("😀", 100), true},
		{"101 astral characters", strings.Repeat("😀", 101), false},
		{"reserved pusher prefix", "pusher:connection_established", false},
		{"reserved pusher_internal prefix", "pusher_internal:subscription_succeeded", false},
		{"reserved prefix in the middle", "app:pusher:event", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsValidPublishEventName(tc.event); got != tc.want {
				t.Errorf("IsValidPublishEventName(%q) = %v, want %v", tc.event, got, tc.want)
			}
		})
	}
}

func TestIsValidClientEventName(t *testing.T) {
	tests := []struct {
		name  string
		event string
		want  bool
	}{
		{"client prefix", "client-typing", true},
		{"missing client prefix", "typing", false},
		{"reserved prefix", "pusher:connection_established", false},
		{"at the limit", "client-" + strings.Repeat("a", 193), true},
		{"over the limit", "client-" + strings.Repeat("a", 194), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsValidClientEventName(tc.event); got != tc.want {
				t.Errorf("IsValidClientEventName(%q) = %v, want %v", tc.event, got, tc.want)
			}
		})
	}
}
