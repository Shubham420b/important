package logging

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"
)

// rawJSONHandler wraps an inner slog.Handler (tint, in our case) and
// intercepts records that carry one or more json.RawMessage attrs.
// Tint's logfmt encoder always quotes-and-escapes string values that
// contain whitespace or quotes — that's the spec — so a JSON payload
// rendered through it comes out as `payload="{\"k\":\"v\"}"`. Useful
// for log shippers, painful for humans.
//
// This wrapper takes over rendering for records that contain a raw
// JSON attr: it writes the standard tint-style `<time> <LEVEL> <msg>`
// prefix, then emits remaining attrs as logfmt key=value, but emits
// the json.RawMessage attr as `key=<raw bytes>` with NO quoting and
// NO escaping. The line stays a single line (one log event = one
// line, log shippers happy), but `jq` can pull `payload.X` out
// directly with a one-liner like:
//
//	awk -F'payload=' '{print $2}' | jq .
//
// All other records pass through untouched to the inner tint handler.
type rawJSONHandler struct {
	inner    slog.Handler
	w        io.Writer
	mu       *sync.Mutex
	level    slog.Level
	preAttrs []slog.Attr
	groups   []string
}

func newRawJSONHandler(inner slog.Handler, w io.Writer, level slog.Level) slog.Handler {
	return &rawJSONHandler{
		inner: inner,
		w:     w,
		mu:    &sync.Mutex{},
		level: level,
	}
}

func (h *rawJSONHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level
}

// Handle inspects the record for any json.RawMessage attrs. If none,
// it delegates to the inner (tint) handler. Otherwise it renders the
// record itself.
func (h *rawJSONHandler) Handle(ctx context.Context, r slog.Record) error {
	if !recordHasRawJSON(r, h.preAttrs) {
		return h.inner.Handle(ctx, r)
	}
	return h.handleRaw(r)
}

func (h *rawJSONHandler) handleRaw(r slog.Record) error {
	var b strings.Builder
	b.Grow(256)

	// Time — match tint's TimeFormat exactly so the column lines up
	// with surrounding lines.
	b.WriteString(r.Time.UTC().Format("2006-01-02T15:04:05.000Z07:00"))
	b.WriteByte(' ')

	// Level — same 5-char padding tint uses.
	b.WriteString(levelWord(r.Level))
	b.WriteByte(' ')

	// Message.
	b.WriteString(r.Message)

	// Attrs: inherited (from WithAttrs) + per-record. For each, we
	// emit `key=value`. Strings that contain whitespace or quotes get
	// strconv.Quote'd; json.RawMessage values are written raw.
	for _, a := range h.preAttrs {
		appendAttr(&b, a)
	}
	r.Attrs(func(a slog.Attr) bool {
		appendAttr(&b, a)
		return true
	})
	b.WriteByte('\n')

	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := io.WriteString(h.w, b.String())
	return err
}

func (h *rawJSONHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	merged := make([]slog.Attr, 0, len(h.preAttrs)+len(attrs))
	merged = append(merged, h.preAttrs...)
	merged = append(merged, attrs...)
	return &rawJSONHandler{
		inner:    h.inner.WithAttrs(attrs),
		w:        h.w,
		mu:       h.mu,
		level:    h.level,
		preAttrs: merged,
		groups:   h.groups,
	}
}

func (h *rawJSONHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return &rawJSONHandler{
		inner:    h.inner.WithGroup(name),
		w:        h.w,
		mu:       h.mu,
		level:    h.level,
		preAttrs: h.preAttrs,
		groups:   append(append([]string{}, h.groups...), name),
	}
}

// recordHasRawJSON reports whether the record carries at least one
// json.RawMessage attr (either inherited from WithAttrs or set on
// the record itself). Cheap pre-flight so the common case stays on
// the tint fast path.
func recordHasRawJSON(r slog.Record, pre []slog.Attr) bool {
	for _, a := range pre {
		if _, ok := a.Value.Any().(json.RawMessage); ok {
			return true
		}
	}
	hit := false
	r.Attrs(func(a slog.Attr) bool {
		if _, ok := a.Value.Any().(json.RawMessage); ok {
			hit = true
			return false
		}
		return true
	})
	return hit
}

// appendAttr renders one attr as ` key=value` to b. json.RawMessage
// values are written raw; all other values go through logfmt-style
// quoting via appendLogfmtValue.
func appendAttr(b *strings.Builder, a slog.Attr) {
	if a.Key == "" {
		return
	}
	b.WriteByte(' ')
	b.WriteString(a.Key)
	b.WriteByte('=')
	if raw, ok := a.Value.Any().(json.RawMessage); ok {
		// Raw JSON written verbatim — this is the whole point of the
		// wrapper. Compact JSON is one line, no escapes.
		b.Write(raw)
		return
	}
	appendLogfmtValue(b, a.Value)
}

// appendLogfmtValue writes v as a logfmt-style value: bare for
// safe scalars, strconv.Quote'd for strings with whitespace/quotes.
// Mirrors what tint does for its own attrs.
func appendLogfmtValue(b *strings.Builder, v slog.Value) {
	switch v.Kind() {
	case slog.KindString:
		s := v.String()
		if needsQuoting(s) {
			b.WriteString(strconv.Quote(s))
		} else {
			b.WriteString(s)
		}
	case slog.KindInt64:
		b.WriteString(strconv.FormatInt(v.Int64(), 10))
	case slog.KindUint64:
		b.WriteString(strconv.FormatUint(v.Uint64(), 10))
	case slog.KindFloat64:
		b.WriteString(strconv.FormatFloat(v.Float64(), 'g', -1, 64))
	case slog.KindBool:
		b.WriteString(strconv.FormatBool(v.Bool()))
	case slog.KindDuration:
		b.WriteString(v.Duration().String())
	case slog.KindTime:
		b.WriteString(v.Time().UTC().Format(time.RFC3339Nano))
	default:
		s := fmt.Sprintf("%+v", v.Any())
		if needsQuoting(s) {
			b.WriteString(strconv.Quote(s))
		} else {
			b.WriteString(s)
		}
	}
}

// needsQuoting reports whether s contains characters that require
// logfmt quoting (whitespace, '=', '"', control chars).
func needsQuoting(s string) bool {
	if s == "" {
		return true
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '=' || c == '"' || c == '\\' {
			return true
		}
	}
	return false
}
