// Package logging provides a structured logger built on log/slog with
// context-bound fields. Every other package retrieves a logger via
// FromContext(ctx); the pipeline middleware (internal/pipeline) is
// responsible for binding flow-scoped fields (correlation_id, topic,
// partition, offset, mac) onto the context so they appear in every
// downstream log line automatically.
//
// Output goes to stderr. Format is JSON (production default) or text
// (lmittmann/tint, colorized k=v output for ttys). Levels: debug |
// info | warn | error. JSON time is RFC3339Nano in UTC; text time is
// HH:MM:SS.mmm so a developer scanning a stream sees only the part
// that changes.
package logging

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lmittmann/tint"
)

// Format selects the slog handler. Mirrors the LOG_FORMAT config field.
type Format string

const (
	FormatJSON Format = "json"
	FormatText Format = "text"
)

// ctxKey is unexported so callers must use With/FromContext.
type ctxKey struct{}

var (
	defaultLogger atomic.Pointer[slog.Logger]
)

func init() {
	// Until Init is called, log to stderr at info level in JSON.
	defaultLogger.Store(newLogger(os.Stderr, slog.LevelInfo, FormatJSON))
}

// Init configures the package-wide default logger. Call once at
// startup after config is loaded. The format argument switches between
// JSON (production / log aggregators) and text (interactive dev).
// Returns the new logger so callers may pass it explicitly to
// dependencies that prefer constructor injection.
func Init(level, format string, writer io.Writer) *slog.Logger {
	if writer == nil {
		writer = os.Stderr
	}
	l := newLogger(writer, parseLevel(level), parseFormat(format))
	defaultLogger.Store(l)
	slog.SetDefault(l)
	return l
}

// Default returns the package-wide logger. Tests can override via Init.
func Default() *slog.Logger {
	return defaultLogger.Load()
}

// FromContext returns the logger bound to ctx, or the package default
// if none is bound. The returned logger never panics on a nil context.
func FromContext(ctx context.Context) *slog.Logger {
	if ctx == nil {
		return Default()
	}
	if l, ok := ctx.Value(ctxKey{}).(*slog.Logger); ok && l != nil {
		return l
	}
	return Default()
}

// WithLogger binds a logger to ctx so subsequent FromContext calls
// return it. Used internally by With(); external callers normally use
// With instead.
func WithLogger(ctx context.Context, l *slog.Logger) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxKey{}, l)
}

// With returns a new context whose logger has the given key/value pairs
// appended. Pairs follow slog conventions: alternating key (string) and
// value (any). Odd-length pairs trigger a slog warning at runtime.
//
// Typical usage in middleware:
//
//	ctx = logging.With(ctx, "topic", msg.Topic, "partition", msg.Partition)
//
// Subsequent FromContext(ctx).Info("...") emits the bound fields.
func With(ctx context.Context, args ...any) context.Context {
	base := FromContext(ctx)
	return WithLogger(ctx, base.With(args...))
}

// parseLevel maps the string config to slog levels. Unknown values
// default to info; the config validator already rejects bad inputs, so
// this is a safety net for direct construction.
func parseLevel(s string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// parseFormat maps the string config to a Format. Unknown values
// default to JSON; the config validator already rejects bad inputs.
func parseFormat(s string) Format {
	switch Format(strings.ToLower(strings.TrimSpace(s))) {
	case FormatText:
		return FormatText
	default:
		return FormatJSON
	}
}

// newLogger constructs the handler matching format.
//
//	json: slog's NewJSONHandler with RFC3339Nano UTC timestamps so
//	      log aggregators sort lexicographically.
//	text: lmittmann/tint, a slog handler tuned for human-readable
//	      tty output. Levels are emitted as full words (DEBUG / INFO /
//	      WARN / ERROR) and colorized when the writer is a terminal.
func newLogger(w io.Writer, level slog.Level, format Format) *slog.Logger {
	if format == FormatText {
		// Inner: tint, used for every record EXCEPT those carrying a
		// json.RawMessage attr (the raw kafka payload line). Tint's
		// logfmt encoder always quote-and-escapes string values, which
		// turns a JSON payload into `payload="{\"k\":\"v\"}"` — fine
		// for log shippers, painful for humans.
		inner := tint.NewHandler(w, &tint.Options{
			Level:      level,
			TimeFormat: "2006-01-02T15:04:05.000Z07:00",
			ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
				switch a.Key {
				case slog.TimeKey:
					if t, ok := a.Value.Any().(time.Time); ok {
						a.Value = slog.TimeValue(t.UTC())
					}
				case slog.LevelKey:
					if lvl, ok := a.Value.Any().(slog.Level); ok {
						a.Value = slog.StringValue(levelWord(lvl))
					}
				}
				return a
			},
		})
		// Outer: rawJSONHandler. Forwards to tint for normal records;
		// renders payload-bearing records itself so json.RawMessage
		// values appear inline as raw, unescaped JSON.
		return slog.New(newRawJSONHandler(inner, w, level))
	}
	opts := &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				if t, ok := a.Value.Any().(time.Time); ok {
					a.Value = slog.StringValue(t.UTC().Format(time.RFC3339Nano))
				}
			}
			return a
		},
	}
	return slog.New(slog.NewJSONHandler(w, opts))
}

// levelWord renders an slog.Level as a fixed 5-char word. tint passes
// the rendered string through its level colorizer, so labels still
// pick up the green/yellow/red tty colors.
func levelWord(l slog.Level) string {
	switch {
	case l >= slog.LevelError:
		return "ERROR"
	case l >= slog.LevelWarn:
		return "WARN "
	case l >= slog.LevelInfo:
		return "INFO "
	default:
		return "DEBUG"
	}
}
