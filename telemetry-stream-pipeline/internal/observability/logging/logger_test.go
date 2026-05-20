package logging

import (
	"bytes"
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/goccy/go-json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ansiEscape matches CSI sequences (color codes) that tint emits
// when its writer looks like a tty. Tests strip these before doing
// substring assertions so the assertions stay readable.
var ansiEscape = regexp.MustCompile(`\x1b\[[0-9;]*m`)

func stripANSI(s string) string { return ansiEscape.ReplaceAllString(s, "") }

// captureLogs initializes the logger to write into a buffer and returns
// it. Callers parse JSON-per-line from the buffer to assert on output.
func captureLogs(t *testing.T, level string) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	Init(level, "json", buf)
	return buf
}

// readEntries parses one JSON object per line.
func readEntries(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range bytes.Split(buf.Bytes(), []byte{'\n'}) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var m map[string]any
		require.NoError(t, json.Unmarshal(line, &m), "line: %s", line)
		out = append(out, m)
	}
	return out
}

func TestInit_LevelFiltering(t *testing.T) {
	buf := captureLogs(t, "warn")
	l := Default()

	l.Debug("debug-line")
	l.Info("info-line")
	l.Warn("warn-line")
	l.Error("error-line")

	entries := readEntries(t, buf)
	require.Len(t, entries, 2)
	assert.Equal(t, "warn-line", entries[0]["msg"])
	assert.Equal(t, "error-line", entries[1]["msg"])
}

func TestInit_TimeIsRFC3339Nano(t *testing.T) {
	buf := captureLogs(t, "info")
	Default().Info("hello")
	entries := readEntries(t, buf)
	require.Len(t, entries, 1)
	ts, ok := entries[0]["time"].(string)
	require.True(t, ok)
	// RFC3339Nano UTC ends with Z.
	assert.True(t, strings.HasSuffix(ts, "Z"), "expected UTC suffix Z, got %q", ts)
}

func TestFromContext_DefaultWhenUnset(t *testing.T) {
	buf := captureLogs(t, "info")
	FromContext(context.Background()).Info("via-default")
	entries := readEntries(t, buf)
	require.Len(t, entries, 1)
	assert.Equal(t, "via-default", entries[0]["msg"])
}

func TestFromContext_NilSafe(t *testing.T) {
	buf := captureLogs(t, "info")
	//nolint:staticcheck // explicit nil context to assert robustness
	FromContext(nil).Info("nil-ctx")
	entries := readEntries(t, buf)
	require.Len(t, entries, 1)
}

func TestWith_AppendsFields(t *testing.T) {
	buf := captureLogs(t, "info")
	ctx := With(context.Background(), "topic", "connection", "partition", 7)
	FromContext(ctx).Info("event")

	entries := readEntries(t, buf)
	require.Len(t, entries, 1)
	assert.Equal(t, "connection", entries[0]["topic"])
	assert.Equal(t, float64(7), entries[0]["partition"])
}

func TestWith_LayersFieldsInOrder(t *testing.T) {
	buf := captureLogs(t, "info")
	ctx := With(context.Background(), "outer", "a")
	ctx = With(ctx, "inner", "b")
	FromContext(ctx).Info("layered")

	entries := readEntries(t, buf)
	require.Len(t, entries, 1)
	assert.Equal(t, "a", entries[0]["outer"])
	assert.Equal(t, "b", entries[0]["inner"])
}

func TestWithCorrelationID_GeneratesAndBinds(t *testing.T) {
	buf := captureLogs(t, "info")
	ctx := WithCorrelationID(context.Background())

	id := CorrelationIDFromContext(ctx)
	require.NotEmpty(t, id)
	assert.Len(t, id, 16) // 8-byte hex-encoded

	FromContext(ctx).Info("with-corr")
	entries := readEntries(t, buf)
	require.Len(t, entries, 1)
	assert.Equal(t, id, entries[0][KeyCorrelationID])
}

func TestWithCorrelationID_PreservesExisting(t *testing.T) {
	ctx := WithExistingCorrelationID(context.Background(), "fixed-id-123")
	// Calling WithCorrelationID again must NOT replace it.
	ctx = WithCorrelationID(ctx)
	assert.Equal(t, "fixed-id-123", CorrelationIDFromContext(ctx))
}

func TestWithExistingCorrelationID_EmptyFallsBack(t *testing.T) {
	ctx := WithExistingCorrelationID(context.Background(), "")
	id := CorrelationIDFromContext(ctx)
	assert.NotEmpty(t, id)
	assert.Len(t, id, 16)
}

func TestCorrelationIDFromContext_NilSafe(t *testing.T) {
	//nolint:staticcheck // explicit nil context
	assert.Equal(t, "", CorrelationIDFromContext(nil))
}

func TestParseLevel_Aliases(t *testing.T) {
	cases := map[string]string{
		"debug": "debug-msg",
		"info":  "info-msg",
		"warn":  "warn-msg",
		"warning": "warn-msg",
		"error": "error-msg",
		"":      "info-msg",
		"BOGUS": "info-msg",
	}
	for level, msg := range cases {
		buf := captureLogs(t, level)
		Default().Info(msg)
		Default().Warn(msg)
		Default().Error(msg)
		_ = readEntries(t, buf) // assertion is only that no panic
	}
}

func TestInit_TextFormat(t *testing.T) {
	buf := &bytes.Buffer{}
	Init("info", "text", buf)
	Default().Info("hello world", "flow", "connection")

	// tint may inject ANSI color escapes when the writer looks like a
	// tty; strip them before asserting on shape.
	out := stripANSI(buf.String())
	// tint format: "<HH:MM:SS.mmm> INFO  hello world flow=connection"
	assert.Contains(t, out, "INFO")
	assert.Contains(t, out, "hello world")
	assert.Contains(t, out, "flow=connection")
	assert.NotContains(t, out, `"msg"`, "must not be JSON")
}

func TestInit_FormatFallsBackToJSON(t *testing.T) {
	buf := &bytes.Buffer{}
	// Unknown format should fall back to JSON.
	Init("info", "yaml", buf)
	Default().Info("hello")

	entries := readEntries(t, buf)
	require.Len(t, entries, 1)
	assert.Equal(t, "hello", entries[0]["msg"])
}
