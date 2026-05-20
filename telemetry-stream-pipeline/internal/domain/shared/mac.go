// Package shared holds primitive types reused across multiple domain
// packages. Importing it keeps domain packages free of cross-feature
// circular dependencies.
package shared

import (
	"errors"
	"fmt"
	"strings"
)

// MAC is a 48-bit MAC address normalized to 12 lowercase hex chars
// without separators. Construct via ParseMAC; never assemble directly.
//
// MACs are stored as LOWERCASE without separators in DB and Redis;
// the OUI vendor lookup uppercases at the boundary. Both forms are
// produced by helpers on this type.
type MAC struct {
	v string // 12-char lowercase hex
}

// ParseMAC normalizes the input to canonical form. Accepts any of:
//
//	"aa:bb:cc:dd:ee:ff"
//	"AA-BB-CC-DD-EE-FF"
//	"aa.bb.cc.dd.ee.ff"
//	"aabbccddeeff"
//	"AABBCCDDEEFF"
//
// Returns an error when the resulting string is not 12 hex characters.
func ParseMAC(s string) (MAC, error) {
	if s == "" {
		return MAC{}, errors.New("mac: empty")
	}
	// Strip separators and lowercase in one pass.
	b := make([]byte, 0, 12)
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case ':', '-', '.':
			continue
		case ' ':
			continue
		}
		// Lowercase A-F.
		if c >= 'A' && c <= 'Z' {
			c += 32
		}
		// Validate hex.
		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'f':
		default:
			return MAC{}, fmt.Errorf("mac: invalid character %q in %q", c, s)
		}
		b = append(b, c)
		if len(b) > 12 {
			return MAC{}, fmt.Errorf("mac: too long after stripping separators: %q", s)
		}
	}
	if len(b) != 12 {
		return MAC{}, fmt.Errorf("mac: expected 12 hex digits, got %d (%q)", len(b), s)
	}
	return MAC{v: string(b)}, nil
}

// MustParseMAC is for tests and constants only — panics on bad input.
func MustParseMAC(s string) MAC {
	m, err := ParseMAC(s)
	if err != nil {
		panic(err)
	}
	return m
}

// String returns the canonical lowercase form.
func (m MAC) String() string { return m.v }

// IsZero reports whether the MAC was never parsed from a real value.
func (m MAC) IsZero() bool { return m.v == "" }

// Equal compares MACs without a separator-aware string compare.
func (m MAC) Equal(other MAC) bool { return m.v == other.v }

// OUIPrefix returns the first 6 hex chars uppercase — the form OUI
// vendor tables use. Returns "" for zero values.
func (m MAC) OUIPrefix() string {
	if len(m.v) < 6 {
		return ""
	}
	return strings.ToUpper(m.v[:6])
}

// ColonForm returns "aa:bb:cc:dd:ee:ff". Used by the client-event
// builder when constructing the userdevice_events.mac column for
// banned/unbanned events.
//
// Returns "" for zero MACs so callers can pass through without a
// nil check.
func (m MAC) ColonForm() string {
	if len(m.v) != 12 {
		return ""
	}
	var b strings.Builder
	b.Grow(17)
	for i := 0; i < 12; i += 2 {
		if i > 0 {
			b.WriteByte(':')
		}
		b.WriteByte(m.v[i])
		b.WriteByte(m.v[i+1])
	}
	return b.String()
}

// DashForm returns "aa-bb-cc-dd-ee-ff" — the format the stale
// dispatcher emits to outbound Kafka payloads. The CGW upstream
// consumer parses this exact shape; MAC normalization is per-path.
func (m MAC) DashForm() string {
	if len(m.v) != 12 {
		return ""
	}
	var b strings.Builder
	b.Grow(17)
	for i := 0; i < 12; i += 2 {
		if i > 0 {
			b.WriteByte('-')
		}
		b.WriteByte(m.v[i])
		b.WriteByte(m.v[i+1])
	}
	return b.String()
}
