package shard_startup

import (
	"strings"

	gojson "github.com/goccy/go-json"
	"github.com/google/uuid"
)

// dashFormatMAC strips separators and lowercases the input, then
// reformats as 6 dash-separated nibble pairs. This is the exact
// format the CGW connection + topology consumers expect on inbound
// payloads.
//
// "AA:BB:CC:DD:EE:FF" → "aa-bb-cc-dd-ee-ff"
// "aabbccddeeff"      → "aa-bb-cc-dd-ee-ff"
//
// Returns the input unchanged when it isn't 12 hex chars after
// stripping (defensive — degrade rather than panic).
func dashFormatMAC(s string) string {
	if s == "" {
		return s
	}
	clean := strings.NewReplacer(":", "", "-", "", ".", "").Replace(strings.ToLower(s))
	if len(clean) != 12 {
		return s
	}
	var b strings.Builder
	b.Grow(17)
	for i := 0; i < 12; i += 2 {
		if i > 0 {
			b.WriteByte('-')
		}
		b.WriteByte(clean[i])
		b.WriteByte(clean[i+1])
	}
	return b.String()
}

// encodeJSON marshals v to bytes; nil on error.
func encodeJSON(v any) ([]byte, error) {
	return gojson.Marshal(v)
}

// newUUID returns a new uuid4 string.
func newUUID() string {
	return uuid.NewString()
}
