package shared

import (
	"errors"
	"fmt"
	"strconv"
	"time"
)

// Heuristic boundaries for choosing the timestamp unit when the
// payload is just a number. CGW emits microsecond epochs; legacy
// Controller emits seconds. Picking the wrong scale silently produces
// timestamps centuries in the past or future.
const (
	thresholdMicros = int64(1_000_000_000_000_000) // ~31700 AD if seconds; fine for microseconds for centuries
	thresholdMillis = int64(1_000_000_000_000)     // ~33658 AD if seconds; >2001 AD for millis
	thresholdSecs   = int64(20_000_000_000)        // ~2603 AD for seconds; reasonable upper bound
)

// ParseEpoch accepts any of:
//
//	int / int64 / float64 / json.Number / string-of-the-above
//	a numeric string ("1700000000")
//
// Auto-detects the unit from magnitude:
//
//	>= 1e15 → microseconds
//	>= 1e12 → milliseconds
//	>= 0    → seconds
//
// Returns an error for negative numbers, non-numeric strings, or
// otherwise unintelligible values.
func ParseEpoch(v any) (time.Time, error) {
	switch x := v.(type) {
	case nil:
		return time.Time{}, errors.New("epoch: nil")
	case time.Time:
		return x, nil
	case int:
		return epochFromInt(int64(x))
	case int32:
		return epochFromInt(int64(x))
	case int64:
		return epochFromInt(x)
	case float64:
		return epochFromInt(int64(x))
	case string:
		s := x
		if s == "" {
			return time.Time{}, errors.New("epoch: empty string")
		}
		// Try integer first; fall back to float.
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return epochFromInt(n)
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return epochFromInt(int64(f))
		}
		return time.Time{}, fmt.Errorf("epoch: not numeric: %q", s)
	default:
		return time.Time{}, fmt.Errorf("epoch: unsupported type %T", v)
	}
}

func epochFromInt(n int64) (time.Time, error) {
	if n < 0 {
		return time.Time{}, fmt.Errorf("epoch: negative %d", n)
	}
	switch {
	case n >= thresholdMicros:
		// Treat as microseconds.
		return time.Unix(n/1_000_000, (n%1_000_000)*1_000).UTC(), nil
	case n >= thresholdMillis:
		return time.UnixMilli(n).UTC(), nil
	case n >= 0 && n < thresholdSecs:
		return time.Unix(n, 0).UTC(), nil
	default:
		return time.Time{}, fmt.Errorf("epoch: out of range %d", n)
	}
}
