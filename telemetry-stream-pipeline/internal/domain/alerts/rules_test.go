package alerts

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestEvaluateSimple_CPU(t *testing.T) {
	cases := []struct {
		cpu  float64
		want bool
	}{
		{0, false},
		{50, false},
		{75, false}, // threshold is strict >
		{75.1, true},
		{99, true},
	}
	for _, tc := range cases {
		out := EvaluateSimple(StateInputs{CPULoad: []float64{tc.cpu}})
		var got bool
		for _, s := range out {
			if s.Code == CodeCPU {
				got = s.Active
			}
		}
		assert.Equal(t, tc.want, got, "cpu=%v", tc.cpu)
	}
}

func TestEvaluateSimple_Memory(t *testing.T) {
	// 75% utilization is exactly the threshold; > triggers.
	out := EvaluateSimple(StateInputs{MemTotal: 100, MemFree: 25})
	for _, s := range out {
		if s.Code == CodeMemory {
			assert.False(t, s.Active, "75% utilization should not trip strict >")
		}
	}
	out = EvaluateSimple(StateInputs{MemTotal: 100, MemFree: 24})
	for _, s := range out {
		if s.Code == CodeMemory {
			assert.True(t, s.Active, "76% utilization should trip")
		}
	}
}

func TestEvaluateSimple_SpeedZeroIsInactive(t *testing.T) {
	// Speed=0 is "unknown"; we don't fire on unknown.
	out := EvaluateSimple(StateInputs{Speed: 0})
	for _, s := range out {
		if s.Code == CodeSpeed {
			assert.False(t, s.Active)
		}
	}
}

func TestEvaluateSimple_SpeedBelowThreshold(t *testing.T) {
	out := EvaluateSimple(StateInputs{Speed: 100})
	for _, s := range out {
		if s.Code == CodeSpeed {
			assert.True(t, s.Active)
		}
	}
}

func TestEvaluateAAA(t *testing.T) {
	out := EvaluateAAA(StateInputs{AAA: []AAAStat{
		{Server: "10.0.0.5", Port: 1812, NoResponse: 1, RTTAvg: 0},
		{Server: "10.0.0.6", Port: 1812, NoResponse: 0, RTTAvg: 300},
	}})
	require := func(code Code, subkey string, want bool) {
		for _, s := range out {
			if s.Code == code && s.Subkey == subkey {
				assert.Equal(t, want, s.Active, "code=%s subkey=%s", code, subkey)
				return
			}
		}
		t.Fatalf("signal not found: %s/%s", code, subkey)
	}
	require(CodeAAANoResponse, "10.0.0.5_1812", true)
	require(CodeAAASlowResponse, "10.0.0.5_1812", false)
	require(CodeAAANoResponse, "10.0.0.6_1812", false)
	require(CodeAAASlowResponse, "10.0.0.6_1812", true)
}

func TestEvaluateDNS(t *testing.T) {
	out := EvaluateDNS(StateInputs{DNSFails: []string{"1.1.1.1", "8.8.8.8"}})
	require := func(ip string) {
		for _, s := range out {
			if s.Subkey == ip {
				assert.True(t, s.Active)
				assert.Equal(t, CodeDNSUnreachable, s.Code)
				assert.Equal(t, ip, s.Metadata["ip_address"])
				return
			}
		}
		t.Fatalf("missing dns signal for %s", ip)
	}
	require("1.1.1.1")
	require("8.8.8.8")
}

func TestEvaluateTemperatureCondition_Bands(t *testing.T) {
	t1 := TemperatureThresholds{Minimum: 0, Throttling: 80, Danger: 90}

	// Strict-> comparison:
	//   danger:     temp > danger_threshold
	//   throttling: temp > throttling_threshold AND (no danger OR temp <= danger)
	// So temp == threshold is NOT in either band.
	cases := []struct {
		temp           float64
		wantThrottling bool
		wantDanger     bool
	}{
		{60, false, false}, // normal
		{80, false, false}, // boundary: temp == throttling → NOT throttling (strict >)
		{85, true, false},  // throttling band
		{90, true, false},  // boundary: temp == danger → throttling, not danger
		{95, false, true},  // danger band
	}
	for _, tc := range cases {
		c := EvaluateTemperatureCondition(StateInputs{Temperature: []float64{tc.temp}}, t1)
		assert.Equal(t, tc.wantThrottling, c.IsThrottling, "temp=%v throttling", tc.temp)
		assert.Equal(t, tc.wantDanger, c.IsDanger, "temp=%v danger", tc.temp)
	}
}

func TestEvaluateTemperatureCondition_LowDanger(t *testing.T) {
	// Below minimum threshold → danger (low side).
	c := EvaluateTemperatureCondition(
		StateInputs{Temperature: []float64{-10}},
		TemperatureThresholds{Minimum: 5, Throttling: 80, Danger: 90},
	)
	assert.True(t, c.IsDanger)
	assert.True(t, c.DangerLow)
	assert.False(t, c.DangerHigh)
}

func TestEvaluateTemperatureCondition_NoTempReturnsZero(t *testing.T) {
	c := EvaluateTemperatureCondition(StateInputs{}, TemperatureThresholds{Throttling: 80, Danger: 90})
	assert.False(t, c.IsThrottling)
	assert.False(t, c.IsDanger)
}

func TestCatalog_LookupKnown(t *testing.T) {
	for _, code := range []Code{CodeCPU, CodeMemory, CodeSpeed, CodeAAANoResponse, CodeAAASlowResponse, CodeDNSUnreachable, CodeTempThrottling, CodeTempDanger} {
		entry := Lookup(code)
		assert.NotEmpty(t, entry.DisplayName, "code %s missing display name", code)
		assert.NotEmpty(t, entry.DescriptionTmpl, "code %s missing description template", code)
	}
}

func TestSeverityString(t *testing.T) {
	assert.Equal(t, "minor", SeverityMinor.String())
	assert.Equal(t, "major", SeverityMajor.String())
	assert.Equal(t, "critical", SeverityCritical.String())
}
