package logging

import (
	"fmt"
	"io"
	"os"
	"strings"
)

// Banner writes the multi-line startup banner emitted at boot. Goes
// directly to stderr (not through slog) so the box-drawing rows
// render without timestamp + level prefixes pasted onto every line.
//
// Operators rely on this as the visual marker for "service started";
// keep the layout stable.
func Banner(mode, env, version string) {
	bannerWriter(os.Stderr, mode, env, version)
}

// bannerWriter is the testable variant.
func bannerWriter(w io.Writer, mode, env, version string) {
	const width = 90
	bar := strings.Repeat("=", width)
	dash := strings.Repeat("-", width)

	lines := []string{
		"",
		bar,
		center("SHASTA CLOUD  |  TELEMETRY PIPELINE", width),
		dash,
		field("Mode", mode, width),
		field("Env", env, width),
		field("Release", version, width),
		bar,
		"",
	}
	for _, l := range lines {
		fmt.Fprintln(w, l)
	}
}

// center pads text to width with leading whitespace so it appears
// roughly centered.
func center(s string, width int) string {
	if len(s) >= width {
		return s
	}
	pad := (width - len(s)) / 2
	return strings.Repeat(" ", pad) + s + strings.Repeat(" ", width-pad-len(s))
}

// field renders one "Mode      : CGW" row indented for the banner
// layout.
func field(label, value string, width int) string {
	const indent = 24
	prefix := strings.Repeat(" ", indent) + fmt.Sprintf("%-10s: %s", label, value)
	if len(prefix) >= width {
		return prefix
	}
	return prefix + strings.Repeat(" ", width-len(prefix))
}
