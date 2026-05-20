package state

import (
	"context"
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Cache is the contract for the state-flow Redis interactions. The
// infrastructure cache contract covers the {mac} hash; this one
// covers the bits unique to the state path:
//
//   - {mac}_stats: extended fields (uptime, memory, load, cpu_load,
//     radios, ipv4) updated on every state message.
//   - {mac}_port_statistics: per-port previous counters used to
//     compute deltas at parse time.
//
// Implementation lives in infra/redis/cache/state.go.
type Cache interface {
	// GetStatsExtras returns the cached uptime + reboot_reason that
	// the orchestrator inspects for reboot detection. Missing keys
	// produce zero values without an error.
	GetStatsExtras(ctx context.Context, mac shared.MAC) (StatsExtras, error)

	// SetStatsExtras writes the per-message extras. Existing fields
	// not in v are left untouched (HSET semantics).
	SetStatsExtras(ctx context.Context, mac shared.MAC, v StatsExtras) error

	// GetPortStatistics returns the per-port counter snapshots.
	// Returns an empty map (not nil) on cache miss so callers can
	// just iterate.
	GetPortStatistics(ctx context.Context, mac shared.MAC) (map[string]PortCounters, error)

	// SetPortStatistics writes the per-port snapshots in one HSET.
	SetPortStatistics(ctx context.Context, mac shared.MAC, ports map[string]PortCounters) error

	// GetRebootReason reads the {mac}_stats reboot_reason field.
	// Returns "" (no error) when the key/field is missing.
	GetRebootReason(ctx context.Context, mac shared.MAC) (string, error)

	// SetRebootReason writes the field. Used by the reboot-event
	// path to back-fill the cache after a DB lookup.
	SetRebootReason(ctx context.Context, mac shared.MAC, reason string) error

	// GetFirmwareUpgradePending checks if a firmware upgrade is pending
	// for the device. Returns (eventType, rebootConsumed, exists, error).
	// eventType is "success" or "failure", rebootConsumed indicates if
	// the first reboot has been processed.
	GetFirmwareUpgradePending(ctx context.Context, mac shared.MAC) (eventType string, rebootConsumed bool, exists bool, err error)

	// SetFirmwareUpgradePending creates or updates the firmware upgrade
	// pending marker with a 10-minute TTL. If rebootConsumed is true,
	// marks the first reboot as already processed. The eventTimestamp
	// should be the timestamp from the firmware update success/failure event.
	SetFirmwareUpgradePending(ctx context.Context, mac shared.MAC, eventType string, rebootConsumed bool, eventTimestamp time.Time) error

	// MarkFirmwareRebootConsumed sets the reboot_consumed flag to true
	// for an existing firmware upgrade pending key. Returns error if
	// key doesn't exist.
	MarkFirmwareRebootConsumed(ctx context.Context, mac shared.MAC) error
}

// StatsExtras are the {mac}_stats fields the state flow owns. The
// connection flow already writes infra_status / dhcp_vsi / public_ip
// / reboot_reason via its own Stats path; this struct extends with
// the state-specific fields.
type StatsExtras struct {
	Uptime  int64
	Memory  string // JSON
	Load    string // JSON array
	CPULoad string // JSON array
	Radios  string // JSON
	IPv4    string
}

// PortCounters captures the per-port snapshot the switch port path
// uses to compute delta_tx / delta_rx between messages. JSON-encoded
// for stable on-the-wire/on-disk shape.
type PortCounters struct {
	ModifiedTX int64 `json:"modified_tx"`
	ModifiedRX int64 `json:"modified_rx"`
	TXPackets  int64 `json:"tx_packets"`
	RXPackets  int64 `json:"rx_packets"`
}
