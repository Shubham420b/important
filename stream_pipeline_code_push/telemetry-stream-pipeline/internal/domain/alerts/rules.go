package alerts

// Thresholds for the simple alerts. Lifted to package-level constants
// so tuning is trivial later (promote to a config field if/when needed).
const (
	CPUUtilizationPercent    = 75.0
	MemoryUtilizationPercent = 75.0
	SpeedMinMbps             = int64(1000)
	AAARTTSlowMs             = int64(250)

	// Timestamp-drift hysteresis band. Raise when drift exceeds the
	// upper bound and no prior alarm; ack when drift falls below the
	// lower bound and a prior alarm exists. Values in days, matching
	// the Python predecessor (state_service.py:1295-1315).
	TimestampDriftRaiseDays = 3.0
	TimestampDriftAckDays   = 2.0
)

// Signal is the in-flight evaluation a rule emits. It carries the
// fields the alerts service needs to maintain alarm-history sets and
// build the DB/webhook payloads. The service combines Signal with
// prior membership state to decide whether to Raise, Ack, or Noop.
//
// DisplayName / Description are optional per-emit overrides used by
// rules that vary the user-facing strings based on the specific
// condition (e.g. high vs low temperature, throttle vs danger).
// When empty, the catalog defaults apply.
type Signal struct {
	Code        Code
	Active      bool   // true when the underlying threshold/condition is met now
	Subkey      string // disambiguator for per-instance alerts (e.g. "1.2.3.4" for DNS)
	Metadata    map[string]any
	DisplayName string
	Description string
}

// EvaluateSimple emits the cpu/memory/speed signals. Returns one
// Signal per code regardless of state so the service can perform an
// active-vs-prior-membership diff.
//
// Display strings mirror Python state_service.py (lines 1186, 1203,
// 1224): "High CPU usage by <AP|Switch>", "High Memory usage by
// <AP|Switch>", "Uplink negotiated less than 1 Gbps". The
// infra_category_name token uses Python's title-cased form
// ("AP"|"Switch"), not the lowercase form used in the webhook
// payload.
func EvaluateSimple(in StateInputs) []Signal {
	out := make([]Signal, 0, 3)
	catName := categoryName(in.InfraCtx.Infra.InfraCategory)
	commonMeta := func() map[string]any {
		return map[string]any{
			"infra_category_name": catName,
			"infra_name":          in.InfraCtx.Infra.InfraName,
			"infra_id":            in.InfraCtx.Infra.InfraID.Int64(),
		}
	}

	// CPU: cpu_load[0] is the 1-minute load (0..100; values can come
	// as float). Treat absent as inactive.
	cpu := 0.0
	if len(in.CPULoad) > 0 {
		cpu = in.CPULoad[0]
	}
	out = append(out, Signal{
		Code:        CodeCPU,
		Active:      cpu > CPUUtilizationPercent,
		DisplayName: "High CPU usage by " + catName,
		Metadata:    commonMeta(),
	})

	memPct := 0.0
	if in.MemTotal > 0 {
		memPct = float64(in.MemTotal-in.MemFree) / float64(in.MemTotal) * 100.0
	}
	out = append(out, Signal{
		Code:        CodeMemory,
		Active:      memPct > MemoryUtilizationPercent,
		DisplayName: "High Memory usage by " + catName,
		Metadata:    commonMeta(),
	})

	// alr_4 carries the negotiated port speed in metadata so the
	// webhook description template can render "<port_speed> Mbps"
	// (alert_code_json alr_4 description). Python state_service.py:1223.
	speedMeta := commonMeta()
	speedMeta["port_speed"] = in.Speed
	out = append(out, Signal{
		Code:        CodeSpeed,
		Active:      in.Speed > 0 && in.Speed < SpeedMinMbps,
		DisplayName: "Uplink negotiated less than 1 Gbps",
		Metadata:    speedMeta,
	})

	return out
}

// categoryName mirrors Python's `infra_category_name` ("AP"|"Switch").
// Distinct from infraTypeName (lowercase "switch"|"AP").
func categoryName(c int) string {
	if c == 2 {
		return "Switch"
	}
	return "AP"
}

// EvaluateAAA emits one Signal per (server, port) pair for both the
// no-response and slow-response codes. The Subkey is "<server>_<port>"
// matching the Redis hash field naming.
//
// Display strings mirror Python state_service.py:1264, 1282.
func EvaluateAAA(in StateInputs) []Signal {
	out := make([]Signal, 0, len(in.AAA)*2)
	for _, a := range in.AAA {
		key := serverPortKey(a.Server, a.Port)
		meta := map[string]any{"aaa_server": a.Server, "aaa_port": a.Port}
		// alr_7 carries the observed RTT for display. Excluded from the
		// ack-filter blob (encodeAckMetadata) so per-message variance
		// doesn't break auto-clear matching.
		slowMeta := map[string]any{"aaa_server": a.Server, "aaa_port": a.Port, "aaa_rtt_avg": a.RTTAvg}
		out = append(out,
			Signal{
				Code: CodeAAANoResponse, Active: a.NoResponse > 0, Subkey: key, Metadata: meta,
				DisplayName: "AAA server not responding",
			},
			Signal{
				Code: CodeAAASlowResponse, Active: a.RTTAvg > AAARTTSlowMs, Subkey: key, Metadata: slowMeta,
				DisplayName: "AAA server slow response",
			},
		)
	}
	return out
}

// EvaluateDNS emits one signal per failing DNS IP. Inactive entries
// are not emitted; the service compares the cached set against this
// "currently-failing" list to ack recovered IPs.
//
// Display string mirrors Python state_service.py:1031.
func EvaluateDNS(in StateInputs) []Signal {
	out := make([]Signal, 0, len(in.DNSFails))
	for _, ip := range in.DNSFails {
		out = append(out, Signal{
			Code:        CodeDNSUnreachable,
			Active:      true,
			Subkey:      ip,
			Metadata:    map[string]any{"ip_address": ip},
			DisplayName: "DNS server is unreachable",
		})
	}
	return out
}

// TemperatureSignals returns the throttling/danger pair derived from
// the supplied thresholds. Callers fetch the thresholds from the
// per-infra-type Redis hash before invoking this; the rules package
// stays free of Redis I/O.
type TemperatureThresholds struct {
	Minimum    float64
	Throttling float64
	Danger     float64
}

// TemperatureCondition is the boolean output of evaluating the
// thresholds against the current sample. The service combines this
// with prior alarm-history membership to apply the 5-case raise/ack
// rules.
type TemperatureCondition struct {
	Current        float64
	IsDanger       bool
	IsThrottling   bool
	DangerHigh     bool   // true when danger was triggered by exceeding danger_threshold
	DangerLow      bool   // true when danger was triggered by falling below minimum_threshold
	DisplayName    string // varies by case (high/low/throttle)
	Description    string // included in alr_13 metadata + used as the alert description
	HasMinimum     bool
	HasThrottling  bool
	HasDanger      bool
	MinThreshold   float64
	ThrottThresh   float64
	DangerThresh   float64
}

// EvaluateTemperatureCondition decides whether the current sample is
// in the throttling band or the danger band. Returns zero value when
// no thresholds are configured or the device sent no temperature.
//
// The danger_threshold comparison uses strict `>`, NOT `>=`, so a
// sample sitting AT the danger threshold is classed as throttling,
// not danger.
func EvaluateTemperatureCondition(in StateInputs, t TemperatureThresholds) TemperatureCondition {
	if len(in.Temperature) == 0 {
		return TemperatureCondition{}
	}
	cur := in.Temperature[0]
	c := TemperatureCondition{
		Current:       cur,
		HasMinimum:    t.Minimum > 0,
		HasThrottling: t.Throttling > 0,
		HasDanger:     t.Danger > 0,
		MinThreshold:  t.Minimum,
		ThrottThresh:  t.Throttling,
		DangerThresh:  t.Danger,
	}
	// Case order: high-danger checked first, then low-danger, then
	// throttling.
	if c.HasDanger && cur > t.Danger {
		c.IsDanger = true
		c.DangerHigh = true
	} else if c.HasMinimum && cur < t.Minimum {
		c.IsDanger = true
		c.DangerLow = true
	}
	if c.HasThrottling && cur > t.Throttling {
		// Throttling is independent of low-danger (low-danger does
		// not guard throttling from also triggering), but when the
		// high-danger path is active, throttling is suppressed.
		if !c.HasDanger || cur <= t.Danger {
			c.IsThrottling = true
		}
	}
	return c
}

// serverPortKey builds the "<server>_<port>" subkey used in the
// {mac}_stats AAA hash fields.
func serverPortKey(server string, port int) string {
	if port == 0 {
		return server
	}
	return server + "_" + itoa(port)
}

// itoa avoids a strconv import in this hot path.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [10]byte
	i := len(buf)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
