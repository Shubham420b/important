// Package alerts owns the alarm catalog, the per-alert evaluation
// rules, and the alarm-history state machine that the state flow
// invokes after a successful DB commit.
//
// Side effects:
//   - alerts table: INSERT on raise, UPDATE on acknowledge
//   - closed_alerts table: history row inserted on acknowledge
//   - Redis sets: per-alert membership ({CPU,Memory,Speed,...}_alarms)
//   - Webhook + push notification side channels (delegated)
package alerts

import (
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Code identifies an alert rule.
type Code string

const (
	CodeCPU              Code = "alr_2"
	CodeMemory           Code = "alr_3"
	CodeSpeed            Code = "alr_4"
	CodeAAANoResponse    Code = "alr_6"
	CodeAAASlowResponse  Code = "alr_7"
	CodeDNSUnreachable   Code = "alr_8"
	CodeTempThrottling   Code = "alr_12"
	CodeTempDanger       Code = "alr_13"
	CodeTimestampDrift   Code = "alr_16"
)

// Severity categorizes an alert's user-facing impact.
type Severity int

const (
	SeverityMinor    Severity = 0
	SeverityMajor    Severity = 1
	SeverityCritical Severity = 2
)

func (s Severity) String() string {
	switch s {
	case SeverityCritical:
		return "critical"
	case SeverityMajor:
		return "major"
	default:
		return "minor"
	}
}

// Alert is one evaluated rule outcome. Action describes whether the
// state machine just transitioned active→inactive (Ack) or
// inactive→active (Raise), or stayed put (Noop).
type Alert struct {
	Code        Code
	Severity    Severity
	Action      Action
	OrgID       shared.OrgID
	VenueID     shared.VenueID
	InfraID     shared.InfraID
	// AlertID is the row PK from the alerts/closed_alerts table —
	// emitted as `alarm_id` in the webhook payload. Distinct from
	// InfraID; populated by the service after Raise / Ack returns.
	AlertID     int64
	Timestamp   time.Time
	DisplayName string
	Description string
	Metadata    map[string]any
}

// Action is the state-machine transition emitted by Evaluate.
type Action int

const (
	ActionNoop Action = iota
	ActionRaise
	ActionAck
)

// StateInputs is the bundle of state-message-derived signals the
// alerts service evaluates. Wraps the bits state.Service extracts
// from the parsed Event so the alerts package needs no knowledge of
// the state model itself.
type StateInputs struct {
	InfraCtx    infrastructure.Context
	Timestamp   time.Time
	CPULoad     []float64
	Temperature []float64
	MemTotal    int64
	MemFree     int64
	Speed       int64 // Mbps; 0 means "unknown"
	AAA         []AAAStat
	DNSFails    []string
}

// AAAStat is the alerts-package-local view of state.AAAStat, kept
// independent so neither domain depends on the other.
type AAAStat struct {
	Server     string
	Port       int
	NoResponse int64
	RTTAvg     int64
}
