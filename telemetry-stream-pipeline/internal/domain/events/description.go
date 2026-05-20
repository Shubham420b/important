package events

import (
	"fmt"
	"strings"
)

// RenderDescription picks `description1` for venue events (when
// metadata.venue_event is true), `description` otherwise. Then
// substitutes `<placeholder>` tokens with values from metadata.
//
// Special cases:
//   - For wired.carrier-up / wired.carrier-down, metadata["name"]
//     is sliced from byte 8 before substitution. The 8-byte prefix
//     is "Ethernet"; the slice drops it for display.
//   - When the description references " (<speed> Mbps/<duplex>)" but
//     metadata lacks speed or duplex, that fragment is stripped
//     wholesale.
func RenderDescription(eventType string, meta EventMeta, metadata map[string]any) string {
	venueEvent := false
	if v, ok := metadata["venue_event"]; ok {
		if b, ok := v.(bool); ok {
			venueEvent = b
		}
	}

	template := meta.Description
	if venueEvent {
		template = meta.Description1
	}

	// wired.carrier-{up,down} display name slicing.
	if eventType == "wired.carrier-up" || eventType == "wired.carrier-down" {
		if name, ok := metadata["name"].(string); ok && len(name) >= 8 {
			metadata["name"] = name[8:]
		}
	}

	// wifi.radar-detected channels array formatting.
	if eventType == "wifi.radar-detected" {
		if channels, ok := metadata["channels"]; ok {
			// Format array as comma-separated string (e.g., "100, 102, 104")
			switch v := channels.(type) {
			case []interface{}:
				var parts []string
				for _, ch := range v {
					parts = append(parts, fmt.Sprintf("%v", ch))
				}
				metadata["channels"] = strings.Join(parts, ", ")
			case []int:
				var parts []string
				for _, ch := range v {
					parts = append(parts, fmt.Sprintf("%d", ch))
				}
				metadata["channels"] = strings.Join(parts, ", ")
			}
		}
	}

	for k, v := range metadata {
		placeholder := "<" + k + ">"
		template = strings.ReplaceAll(template, placeholder, fmt.Sprintf("%v", v))
	}

	// Strip the speed/duplex fragment when either is missing.
	_, hasSpeed := metadata["speed"]
	_, hasDuplex := metadata["duplex"]
	if !hasSpeed || !hasDuplex {
		template = strings.ReplaceAll(template, " (<speed> Mbps/<duplex>)", "")
	}

	return template
}
