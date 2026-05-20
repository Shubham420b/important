package cache

import (
	"context"
	"errors"
	"strconv"
	"time"

	gojson "github.com/goccy/go-json"
	"github.com/redis/go-redis/v9"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/state"
	infraredis "github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/redis"
)

// StateCache implements state.Cache. Uses the same {mac}_stats hash
// the connection flow writes (additive — the two flows touch
// disjoint fields, so no conflict).
type StateCache struct {
	client *infraredis.Client
}

// NewStateCache constructs the cache.
func NewStateCache(client *infraredis.Client) *StateCache {
	return &StateCache{client: client}
}

// Field names — kept separate from cache/infrastructure.go so a
// rename here doesn't leak to that package.
const (
	stateFieldUptime       = "uptime"
	stateFieldMemory       = "memory"
	stateFieldLoad         = "load"
	stateFieldCPULoad      = "cpu_load"
	stateFieldRadios       = "radios"
	stateFieldIPv4         = "ipv4"
	stateFieldRebootReason = "reboot_reason"
)

// GetStatsExtras reads the state-flow-owned subset of {mac}_stats.
func (c *StateCache) GetStatsExtras(ctx context.Context, mac shared.MAC) (state.StatsExtras, error) {
	if c == nil || c.client == nil {
		return state.StatsExtras{}, nil
	}
	fields, _, err := c.client.HGetAll(ctx, infraredis.InfraStatsKey(mac.String()))
	if err != nil {
		return state.StatsExtras{}, err
	}
	uptime, _ := strconv.ParseInt(fields[stateFieldUptime], 10, 64)
	return state.StatsExtras{
		Uptime:  uptime,
		Memory:  fields[stateFieldMemory],
		Load:    fields[stateFieldLoad],
		CPULoad: fields[stateFieldCPULoad],
		Radios:  fields[stateFieldRadios],
		IPv4:    fields[stateFieldIPv4],
	}, nil
}

// SetStatsExtras writes the per-message extras. uptime is written
// unconditionally — even when the device just rebooted and uptime
// is 0, the cache must reflect that so the NEXT message's reboot
// detection (cached uptime > new uptime) doesn't compare against a
// stale prior value.
func (c *StateCache) SetStatsExtras(ctx context.Context, mac shared.MAC, v state.StatsExtras) error {
	if c == nil || c.client == nil {
		return nil
	}
	fields := map[string]string{
		// Always write uptime — even 0 is meaningful (post-boot
		// devices report 0 for one cycle and skipping the write
		// would let the prior pre-reboot uptime stay cached).
		stateFieldUptime: strconv.FormatInt(v.Uptime, 10),
	}
	if v.Memory != "" {
		fields[stateFieldMemory] = v.Memory
	}
	if v.Load != "" {
		fields[stateFieldLoad] = v.Load
	}
	if v.CPULoad != "" {
		fields[stateFieldCPULoad] = v.CPULoad
	}
	if v.Radios != "" {
		fields[stateFieldRadios] = v.Radios
	}
	if v.IPv4 != "" {
		fields[stateFieldIPv4] = v.IPv4
	}
	return c.client.HSetMap(ctx, infraredis.InfraStatsKey(mac.String()), fields)
}

// GetPortStatistics reads the {mac}_port_statistics hash. Empty maps
// (rather than nil) keep the caller's iteration trivial.
func (c *StateCache) GetPortStatistics(ctx context.Context, mac shared.MAC) (map[string]state.PortCounters, error) {
	if c == nil || c.client == nil {
		return map[string]state.PortCounters{}, nil
	}
	key := portStatisticsKey(mac)
	raw, err := c.client.Client.HGetAll(ctx, key).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return map[string]state.PortCounters{}, nil
		}
		return nil, err
	}
	out := make(map[string]state.PortCounters, len(raw))
	for port, blob := range raw {
		var pc state.PortCounters
		if err := gojson.Unmarshal([]byte(blob), &pc); err == nil {
			out[port] = pc
		}
	}
	return out, nil
}

// SetPortStatistics writes a fresh per-port snapshot in one HSET.
func (c *StateCache) SetPortStatistics(ctx context.Context, mac shared.MAC, ports map[string]state.PortCounters) error {
	if c == nil || c.client == nil || len(ports) == 0 {
		return nil
	}
	key := portStatisticsKey(mac)
	fields := make(map[string]string, len(ports))
	for port, pc := range ports {
		buf, err := gojson.Marshal(pc)
		if err != nil {
			return err
		}
		fields[port] = string(buf)
	}
	return c.client.HSetMap(ctx, key, fields)
}

// portStatisticsKey is local to state cache; the connection flow
// doesn't read this key so it's not shared via redis/keys.go.
func portStatisticsKey(mac shared.MAC) string {
	return mac.String() + "_port_statistics"
}

// GetRebootReason reads only the reboot_reason field from {mac}_stats.
// Returns "" (no error) on miss.
func (c *StateCache) GetRebootReason(ctx context.Context, mac shared.MAC) (string, error) {
	if c == nil || c.client == nil {
		return "", nil
	}
	key := infraredis.InfraStatsKey(mac.String())
	v, ok, err := c.client.HGetField(ctx, key, stateFieldRebootReason)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", nil
	}
	return v, nil
}

// SetRebootReason writes only the reboot_reason field. Used by the
// reboot-event path after a DB lookup back-fills the cache.
func (c *StateCache) SetRebootReason(ctx context.Context, mac shared.MAC, reason string) error {
	if c == nil || c.client == nil || reason == "" {
		return nil
	}
	key := infraredis.InfraStatsKey(mac.String())
	return c.client.HSetMap(ctx, key, map[string]string{stateFieldRebootReason: reason})
}

// GetFirmwareUpgradePending checks if a firmware upgrade is pending for
// the device. Returns (eventType, rebootConsumed, exists, error).
func (c *StateCache) GetFirmwareUpgradePending(ctx context.Context, mac shared.MAC) (string, bool, bool, error) {
	if c == nil || c.client == nil {
		return "", false, false, nil
	}
	key := infraredis.FirmwareUpgradePendingKey(mac.String())

	// Check if key exists using TTL
	ttl, err := c.client.Client.TTL(ctx, key).Result()
	if err != nil {
		return "", false, false, err
	}
	// Key doesn't exist (TTL returns -2 for non-existent keys)
	if ttl < 0 {
		return "", false, false, nil
	}

	// Key exists, get the fields
	fields, err := c.client.Client.HGetAll(ctx, key).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", false, false, nil
		}
		return "", false, false, err
	}

	eventType := fields["event_type"]
	rebootConsumed := fields["reboot_consumed"] == "true"

	return eventType, rebootConsumed, true, nil
}

// SetFirmwareUpgradePending creates or updates the firmware upgrade pending
// marker with a 10-minute TTL. The eventTimestamp should be the timestamp from
// the firmware update success/failure event.
func (c *StateCache) SetFirmwareUpgradePending(ctx context.Context, mac shared.MAC, eventType string, rebootConsumed bool, eventTimestamp time.Time) error {
	if c == nil || c.client == nil {
		return nil
	}
	key := infraredis.FirmwareUpgradePendingKey(mac.String())

	rebootConsumedStr := "false"
	if rebootConsumed {
		rebootConsumedStr = "true"
	}

	fields := map[string]string{
		"timestamp":       strconv.FormatInt(eventTimestamp.Unix(), 10),
		"event_type":      eventType,
		"reboot_consumed": rebootConsumedStr,
	}

	// Use pipeline to set fields and TTL atomically
	pipe := c.client.Client.Pipeline()
	pipe.HSet(ctx, key, fields)
	pipe.Expire(ctx, key, 10*60) // 10 minutes in seconds
	_, err := pipe.Exec(ctx)
	return err
}

// MarkFirmwareRebootConsumed sets the reboot_consumed flag to true.
func (c *StateCache) MarkFirmwareRebootConsumed(ctx context.Context, mac shared.MAC) error {
	if c == nil || c.client == nil {
		return nil
	}
	key := infraredis.FirmwareUpgradePendingKey(mac.String())

	// Check if key exists first
	exists, err := c.client.Client.Exists(ctx, key).Result()
	if err != nil {
		return err
	}
	if exists == 0 {
		return errors.New("firmware upgrade pending key does not exist")
	}

	// Update only the reboot_consumed field
	return c.client.Client.HSet(ctx, key, "reboot_consumed", "true").Err()
}
