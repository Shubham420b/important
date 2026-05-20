// Package cache provides concrete go-redis-backed implementations of
// the per-domain Cache interfaces. Key strings live in
// infra/redis/keys.go; this file owns only the field-name → struct
// mapping.
package cache

import (
	"context"
	"strconv"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	infraredis "github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/redis"
)

// InfrastructureCache implements infrastructure.Cache against
// go-redis. The hash field names below MUST match the production
// schema exactly so external writers and our reads stay compatible.
type InfrastructureCache struct {
	client *infraredis.Client
}

// NewInfrastructureCache constructs the cache.
func NewInfrastructureCache(client *infraredis.Client) *InfrastructureCache {
	return &InfrastructureCache{client: client}
}

// Field names — kept in one block so a schema rename surfaces here
// as a one-place change.
const (
	fOrgID         = "org_id"
	fVenueID       = "venue_id"
	fInfraID       = "infra_id"
	fInfraName     = "infra_name"
	fInfraSerial   = "infra_serial"
	fInfraCategory = "infra_category"
	fInfraTypeID   = "infra_type_id"
	fInfraType     = "infra_type"
	fOrgName       = "org_name"
	fVenueName     = "venue_name"
	fOrgTypeID     = "org_type_id"
	fEnabled       = "enabled"
	fIsStale       = "is_stale"
	fIsRealInfra   = "is_real_infra"
	fParentOrgID   = "parent_org_id"
	fParentVenueID = "parent_venue_id"
	fSiteVenueID   = "site_venue_id"
	fMspID         = "msp_id"
	fDeviceSerial  = "device_serial"
	fVenueState    = "venue_state"

	fStatsInfraStatus  = "infra_status"
	fStatsDhcpVSI      = "dhcp_vsi_object"
	fStatsPublicIP     = "public_ip"
	fStatsRebootReason = "reboot_reason"
	fStatsUEList       = "ue_list"
)

// GetInfra returns the cached metadata for mac, or ok=false when the
// hash is absent or empty.
func (c *InfrastructureCache) GetInfra(ctx context.Context, mac shared.MAC) (infrastructure.Infrastructure, bool, error) {
	if c == nil || c.client == nil {
		return infrastructure.Infrastructure{}, false, nil
	}
	fields, ok, err := c.client.HGetAll(ctx, infraredis.InfraMetadataKey(mac.String()))
	if err != nil || !ok {
		return infrastructure.Infrastructure{}, false, err
	}
	return parseInfraHash(mac, fields), true, nil
}

// IsStaleFieldPresent reports whether the cached infra hash carries
// the `is_stale` field. Used by infrastructure.Service.GetContext to
// detect partial-cache writes (legacy producers that didn't populate
// is_stale) and trigger a DB fallback. Returns false when the hash
// itself is missing.
func (c *InfrastructureCache) IsStaleFieldPresent(ctx context.Context, mac shared.MAC) (bool, error) {
	if c == nil || c.client == nil {
		return false, nil
	}
	_, ok, err := c.client.HGetField(ctx, infraredis.InfraMetadataKey(mac.String()), fIsStale)
	return ok, err
}

// OrgTypeIDFieldPresent reports whether the cached infra hash carries
// the `org_type_id` field (any non-empty value, including the
// sentinel "null" string Python writes to memoize a DB miss). Used to
// distinguish "we already looked this up and found no org_type_id"
// from "we never looked it up", so the DB fallback only runs the
// first time. Returns false when the hash itself is missing.
func (c *InfrastructureCache) OrgTypeIDFieldPresent(ctx context.Context, mac shared.MAC) (bool, error) {
	if c == nil || c.client == nil {
		return false, nil
	}
	_, ok, err := c.client.HGetField(ctx, infraredis.InfraMetadataKey(mac.String()), fOrgTypeID)
	return ok, err
}

// SetOrgTypeID writes just the org_type_id field on the cached infra
// hash. Used by the DB fallback to memoize a successful lookup so
// subsequent reads skip the DB. Value "null" is used as the sentinel
// for "DB looked up, no row found" (matches Python's convention).
func (c *InfrastructureCache) SetOrgTypeID(ctx context.Context, mac shared.MAC, value string) error {
	if c == nil || c.client == nil {
		return nil
	}
	return c.client.HSetMap(ctx, infraredis.InfraMetadataKey(mac.String()), map[string]string{fOrgTypeID: value})
}

// SetInfra writes the full metadata hash. Empty strings/zero IDs are
// not encoded as "null" — we omit those fields instead so a partial
// cache update never overwrites a valid value with an empty one.
func (c *InfrastructureCache) SetInfra(ctx context.Context, mac shared.MAC, v infrastructure.Infrastructure) error {
	if c == nil || c.client == nil {
		return nil
	}
	fields := map[string]string{
		fDeviceSerial: mac.String(),
		fIsStale:      strconv.FormatBool(v.IsStale),
		fEnabled:      strconv.FormatBool(v.Enabled),
		fIsRealInfra:  strconv.FormatBool(v.IsRealInfra),
	}
	if v.OrgID != 0 {
		fields[fOrgID] = strconv.FormatInt(int64(v.OrgID), 10)
	}
	if v.VenueID != 0 {
		fields[fVenueID] = strconv.FormatInt(int64(v.VenueID), 10)
	}
	if v.InfraID != 0 {
		fields[fInfraID] = strconv.FormatInt(int64(v.InfraID), 10)
	}
	if v.InfraName != "" {
		fields[fInfraName] = v.InfraName
	}
	if v.InfraSerial != "" {
		fields[fInfraSerial] = v.InfraSerial
	}
	if v.InfraCategory != 0 {
		fields[fInfraCategory] = strconv.Itoa(v.InfraCategory)
	}
	if v.InfraTypeID != 0 {
		fields[fInfraTypeID] = strconv.FormatInt(int64(v.InfraTypeID), 10)
	}
	if v.InfraType != "" {
		fields[fInfraType] = v.InfraType
	}
	if v.OrgName != "" {
		fields[fOrgName] = v.OrgName
	}
	if v.VenueName != "" {
		fields[fVenueName] = v.VenueName
	}
	if v.OrgTypeID != 0 {
		fields[fOrgTypeID] = strconv.FormatInt(int64(v.OrgTypeID), 10)
	}
	if v.ParentOrgID != 0 {
		fields[fParentOrgID] = strconv.FormatInt(int64(v.ParentOrgID), 10)
	}
	if v.ParentVenueID != 0 {
		fields[fParentVenueID] = strconv.FormatInt(int64(v.ParentVenueID), 10)
	}
	if v.SiteVenueID != 0 {
		fields[fSiteVenueID] = strconv.FormatInt(int64(v.SiteVenueID), 10)
	}
	if v.MspID != 0 {
		fields[fMspID] = strconv.FormatInt(int64(v.MspID), 10)
	}
	if v.VenueState != 0 {
		fields[fVenueState] = strconv.Itoa(v.VenueState)
	}
	return c.client.HSetMap(ctx, infraredis.InfraMetadataKey(mac.String()), fields)
}

// GetStats returns the {mac}_stats hash. Missing fields decay to
// their zero values.
func (c *InfrastructureCache) GetStats(ctx context.Context, mac shared.MAC) (infrastructure.Stats, bool, error) {
	if c == nil || c.client == nil {
		return infrastructure.Stats{}, false, nil
	}
	fields, ok, err := c.client.HGetAll(ctx, infraredis.InfraStatsKey(mac.String()))
	if err != nil || !ok {
		return infrastructure.Stats{}, false, err
	}
	return infrastructure.Stats{
		InfraStatus:  fields[fStatsInfraStatus],
		DhcpVSI:      fields[fStatsDhcpVSI],
		PublicIP:     fields[fStatsPublicIP],
		RebootReason: fields[fStatsRebootReason],
		UEList:       fields[fStatsUEList],
	}, true, nil
}

// SetStats writes any non-empty fields of v. Fields not present
// are left untouched in Redis (HSET semantics).
func (c *InfrastructureCache) SetStats(ctx context.Context, mac shared.MAC, v infrastructure.Stats) error {
	if c == nil || c.client == nil {
		return nil
	}
	fields := map[string]string{}
	if v.InfraStatus != "" {
		fields[fStatsInfraStatus] = v.InfraStatus
	}
	if v.DhcpVSI != "" {
		fields[fStatsDhcpVSI] = v.DhcpVSI
	}
	if v.PublicIP != "" {
		fields[fStatsPublicIP] = v.PublicIP
	}
	if v.RebootReason != "" {
		fields[fStatsRebootReason] = v.RebootReason
	}
	if v.UEList != "" {
		fields[fStatsUEList] = v.UEList
	}
	if len(fields) == 0 {
		return nil
	}
	return c.client.HSetMap(ctx, infraredis.InfraStatsKey(mac.String()), fields)
}

// SetStaleFlag flips the is_stale field. Used after a stale_infra_join
// is processed.
func (c *InfrastructureCache) SetStaleFlag(ctx context.Context, mac shared.MAC, stale bool) error {
	if c == nil || c.client == nil {
		return nil
	}
	return c.client.HSetField(ctx, infraredis.InfraMetadataKey(mac.String()), fIsStale, strconv.FormatBool(stale))
}

// SetEnabledFlag stamps the `enabled` field on the bare-mac hash.
// Used by the events flow's shasta.infra_disable handler. The value
// is written as the lowercased boolean string ("true"/"false") to
// match the Python predecessor's `str(is_enable).lower()` format.
func (c *InfrastructureCache) SetEnabledFlag(ctx context.Context, mac shared.MAC, enabled bool) error {
	if c == nil || c.client == nil {
		return nil
	}
	return c.client.HSetField(ctx, infraredis.InfraMetadataKey(mac.String()), fEnabled, strconv.FormatBool(enabled))
}

// parseInfraHash converts the string→string Redis hash into a typed
// Infrastructure struct. Unknown / unparsable values become zero so
// the orchestrator can still proceed.
func parseInfraHash(mac shared.MAC, h map[string]string) infrastructure.Infrastructure {
	v := infrastructure.Infrastructure{
		DeviceSerial:  mac,
		InfraName:     h[fInfraName],
		InfraSerial:   h[fInfraSerial],
		InfraType:     h[fInfraType],
		OrgName:       h[fOrgName],
		VenueName:     h[fVenueName],
		Enabled:       parseBool(h[fEnabled], true),  // absent `enabled` field defaults to true
		IsStale:       parseBool(h[fIsStale], false),
		IsRealInfra:   parseBool(h[fIsRealInfra], true),
	}
	v.OrgID = shared.OrgID(parseInt64(h[fOrgID]))
	v.VenueID = shared.VenueID(parseInt64(h[fVenueID]))
	v.InfraID = shared.InfraID(parseInt64(h[fInfraID]))
	v.InfraCategory = int(parseInt64(h[fInfraCategory]))
	v.InfraTypeID = shared.InfraTypeID(parseInt64(h[fInfraTypeID]))
	v.OrgTypeID = shared.OrgTypeID(parseInt64(h[fOrgTypeID]))
	v.ParentOrgID = shared.ParentOrgID(parseInt64(h[fParentOrgID]))
	v.ParentVenueID = shared.ParentVenueID(parseInt64(h[fParentVenueID]))
	v.SiteVenueID = shared.SiteVenueID(parseInt64(h[fSiteVenueID]))
	v.MspID = shared.MspID(parseInt64(h[fMspID]))
	v.VenueState = int(parseInt64(h[fVenueState]))
	return v
}

func parseInt64(s string) int64 {
	if s == "" || s == "null" {
		return 0
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func parseBool(s string, fallback bool) bool {
	switch s {
	case "true", "True", "1":
		return true
	case "false", "False", "0":
		return false
	default:
		return fallback
	}
}
