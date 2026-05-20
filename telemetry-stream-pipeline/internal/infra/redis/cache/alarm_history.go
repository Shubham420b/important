package cache

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/alerts"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	infraredis "github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/redis"
)

// AlarmHistoryCache implements alerts.AlarmHistory. Three different
// Redis structures, depending on the alert family:
//
//	CPU/Memory/Speed/Temp* → SET keyed "<Code>_alarms" with member
//	                          "<infra_id>". State machine consults
//	                          membership to choose Raise vs Ack.
//	AAA no-response/slow   → HASH "<mac>_stats" field
//	                          "<server>_<port>_aaa-no-response" or
//	                          "<server>_<port>_aaa-rtt-avg" with value "1".
//	DNS unreachable        → SET "<mac>_dns_unreachable" with members
//	                          equal to the failing host strings.
type AlarmHistoryCache struct {
	client *infraredis.Client
}

// NewAlarmHistoryCache constructs the cache.
func NewAlarmHistoryCache(client *infraredis.Client) *AlarmHistoryCache {
	return &AlarmHistoryCache{client: client}
}

// simpleAlarmSetKey returns the Redis SET key for the simple
// (non-subkeyed) alarm families. Empty string when the code falls
// outside that group.
func simpleAlarmSetKey(code alerts.Code) string {
	switch code {
	case alerts.CodeCPU:
		return "CPU_alarms"
	case alerts.CodeMemory:
		return "Memory_alarms"
	case alerts.CodeSpeed:
		return "Speed_alarms"
	case alerts.CodeTempThrottling:
		return "Temperature_throttling_alarms"
	case alerts.CodeTempDanger:
		return "Temperature_danger_alarms"
	case alerts.CodeTimestampDrift:
		return "Timestamp_drift_alarms"
	}
	return ""
}

// AAA hash field suffixes used inside <mac>_stats.
const (
	aaaNoResponseSuffix = "_aaa-no-response"
	aaaRTTAvgSuffix     = "_aaa-rtt-avg"
)

// dnsSetKey returns the per-device DNS set key:
// "<device_serial>_dns_unreachable".
func dnsSetKey(mac shared.MAC) string {
	return mac.String() + "_dns_unreachable"
}

// aaaHashField builds the field name used inside <mac>_stats. The
// caller passes Subkey = "<server>_<port>" — see rules.go's
// EvaluateAAA where the subkey is constructed.
func aaaHashField(code alerts.Code, subkey string) string {
	switch code {
	case alerts.CodeAAANoResponse:
		return subkey + aaaNoResponseSuffix
	case alerts.CodeAAASlowResponse:
		return subkey + aaaRTTAvgSuffix
	}
	return ""
}

// Member checks whether the alarm is currently active.
func (c *AlarmHistoryCache) Member(ctx context.Context, code alerts.Code, infraID shared.InfraID, mac shared.MAC, subkey string) (bool, error) {
	if c == nil || c.client == nil {
		return false, nil
	}
	if key := simpleAlarmSetKey(code); key != "" {
		got, err := c.client.Client.SIsMember(ctx, key, strconv.FormatInt(infraID.Int64(), 10)).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				return false, nil
			}
			return false, err
		}
		return got, nil
	}
	switch code {
	case alerts.CodeAAANoResponse, alerts.CodeAAASlowResponse:
		field := aaaHashField(code, subkey)
		if field == "" {
			return false, nil
		}
		v, ok, err := c.client.HGetField(ctx, infraredis.InfraStatsKey(mac.String()), field)
		if err != nil {
			return false, err
		}
		// Absence of the field is "not active"; any non-empty value
		// (we write "1") is "active".
		return ok && v != "", nil
	case alerts.CodeDNSUnreachable:
		got, err := c.client.Client.SIsMember(ctx, dnsSetKey(mac), subkey).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				return false, nil
			}
			return false, err
		}
		return got, nil
	}
	return false, nil
}

// Add records the alarm as active.
func (c *AlarmHistoryCache) Add(ctx context.Context, code alerts.Code, infraID shared.InfraID, mac shared.MAC, subkey string) error {
	if c == nil || c.client == nil {
		return nil
	}
	if key := simpleAlarmSetKey(code); key != "" {
		return c.client.Client.SAdd(ctx, key, strconv.FormatInt(infraID.Int64(), 10)).Err()
	}
	switch code {
	case alerts.CodeAAANoResponse, alerts.CodeAAASlowResponse:
		field := aaaHashField(code, subkey)
		if field == "" {
			return nil
		}
		return c.client.HSetMap(ctx, infraredis.InfraStatsKey(mac.String()), map[string]string{field: "1"})
	case alerts.CodeDNSUnreachable:
		return c.client.Client.SAdd(ctx, dnsSetKey(mac), subkey).Err()
	}
	return nil
}

// Remove drops the alarm-active marker.
func (c *AlarmHistoryCache) Remove(ctx context.Context, code alerts.Code, infraID shared.InfraID, mac shared.MAC, subkey string) error {
	if c == nil || c.client == nil {
		return nil
	}
	if key := simpleAlarmSetKey(code); key != "" {
		return c.client.Client.SRem(ctx, key, strconv.FormatInt(infraID.Int64(), 10)).Err()
	}
	switch code {
	case alerts.CodeAAANoResponse, alerts.CodeAAASlowResponse:
		field := aaaHashField(code, subkey)
		if field == "" {
			return nil
		}
		return c.client.Client.HDel(ctx, infraredis.InfraStatsKey(mac.String()), field).Err()
	case alerts.CodeDNSUnreachable:
		return c.client.Client.SRem(ctx, dnsSetKey(mac), subkey).Err()
	}
	return nil
}

// Members returns every active subkey for (code, mac). Used by the
// DNS recovery sweep at EvaluateState (and would be used by AAA if a
// similar sweep is ever added). For the simple-set codes we return
// nil because the membership is keyed by infra_id, not subkey.
func (c *AlarmHistoryCache) Members(ctx context.Context, code alerts.Code, infraID shared.InfraID, mac shared.MAC) ([]string, error) {
	if c == nil || c.client == nil {
		return nil, nil
	}
	switch code {
	case alerts.CodeDNSUnreachable:
		members, err := c.client.Client.SMembers(ctx, dnsSetKey(mac)).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				return nil, nil
			}
			return nil, err
		}
		return members, nil
	case alerts.CodeAAANoResponse, alerts.CodeAAASlowResponse:
		// Pull every <mac>_stats field, keep ones that end in the
		// suffix for this code, strip the suffix to get "<server>_<port>".
		fields, _, err := c.client.HGetAll(ctx, infraredis.InfraStatsKey(mac.String()))
		if err != nil {
			return nil, err
		}
		suffix := aaaNoResponseSuffix
		if code == alerts.CodeAAASlowResponse {
			suffix = aaaRTTAvgSuffix
		}
		out := make([]string, 0, len(fields))
		for f, v := range fields {
			if v == "" {
				continue
			}
			if strings.HasSuffix(f, suffix) {
				out = append(out, strings.TrimSuffix(f, suffix))
			}
		}
		return out, nil
	}
	return nil, nil
}

// TemperatureThresholds reads the per-infra-type metadata hash. Key
// format: hw:<infra_type_id>:metadata.
func (c *AlarmHistoryCache) TemperatureThresholds(ctx context.Context, infraTypeID shared.InfraTypeID) (alerts.TemperatureThresholds, error) {
	if c == nil || c.client == nil || infraTypeID == 0 {
		return alerts.TemperatureThresholds{}, nil
	}
	key := "hw:" + strconv.FormatInt(int64(infraTypeID), 10) + ":metadata"
	fields, _, err := c.client.HGetAll(ctx, key)
	if err != nil {
		return alerts.TemperatureThresholds{}, nil
	}
	parseF := func(s string) float64 {
		v, _ := strconv.ParseFloat(s, 64)
		return v
	}
	return alerts.TemperatureThresholds{
		Minimum:    parseF(fields["minimumThreshold"]),
		Throttling: parseF(fields["throttlingThreshold"]),
		Danger:     parseF(fields["dangerThreshold"]),
	}, nil
}
