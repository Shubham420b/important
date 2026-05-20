// Package vendor resolves a MAC address to its IEEE-registered vendor
// using the OUI database embedded at build time.
package vendor

import (
	_ "embed"
	"strings"
	"sync"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

//go:embed oui.txt
var ouiSource string

// Lookup is the public interface domain code uses. The default
// instance is package-scoped and lazily loads on first call.
type Lookup struct {
	once  sync.Once
	table map[string]string // 6-char uppercase prefix -> vendor name
}

var defaultLookup = &Lookup{}

// Default returns the package-wide lookup. Tests can construct their
// own with New() to inject a different OUI source via SetSource.
func Default() *Lookup { return defaultLookup }

// New returns a fresh Lookup, useful in tests.
func New() *Lookup { return &Lookup{} }

// LookupByMAC resolves the MAC's vendor; returns "" when unknown.
func (l *Lookup) LookupByMAC(m shared.MAC) string {
	if m.IsZero() {
		return ""
	}
	l.once.Do(l.load)
	return l.table[m.OUIPrefix()]
}

// LookupByPrefix accepts a raw 6-character uppercase OUI prefix.
// Mostly useful for tests; production code should go through MAC.
func (l *Lookup) LookupByPrefix(prefix string) string {
	l.once.Do(l.load)
	return l.table[strings.ToUpper(prefix)]
}

// Size returns the number of vendor entries loaded. Useful for
// confirming the embed worked at startup.
func (l *Lookup) Size() int {
	l.once.Do(l.load)
	return len(l.table)
}

func (l *Lookup) load() {
	l.table = parseOUI(ouiSource)
}

// parseOUI extracts "(base 16)" lines from the IEEE OUI dump format.
// Example matched line:
//
//	002272     (base 16)		American Micro-Fuel Device Corp.
//
// We tokenize on the substring "(base 16)" since whitespace varies.
// Returns a map keyed by uppercase 6-char prefix.
func parseOUI(src string) map[string]string {
	out := make(map[string]string, 50_000)
	for {
		idx := strings.Index(src, "(base 16)")
		if idx < 0 {
			break
		}
		// Walk back to start-of-line to get the prefix.
		lineStart := strings.LastIndexByte(src[:idx], '\n') + 1
		prefix := strings.TrimSpace(src[lineStart:idx])
		// After "(base 16)" comes the vendor (until newline).
		rest := src[idx+len("(base 16)"):]
		nl := strings.IndexByte(rest, '\n')
		var vendor string
		if nl < 0 {
			vendor = strings.TrimSpace(rest)
			src = ""
		} else {
			vendor = strings.TrimSpace(rest[:nl])
			src = rest[nl+1:]
		}
		if len(prefix) == 6 && vendor != "" {
			out[strings.ToUpper(prefix)] = vendor
		}
	}
	return out
}
