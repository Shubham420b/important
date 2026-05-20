package infrastructure

import (
	"context"
	"errors"
	"strconv"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Cache is implemented by infra/redis/cache. The interface lives here
// so the service depends on the abstraction; the concrete impl in
// infra/redis/cache imports this package and conforms.
type Cache interface {
	GetInfra(ctx context.Context, mac shared.MAC) (Infrastructure, bool, error)
	SetInfra(ctx context.Context, mac shared.MAC, v Infrastructure) error
	GetStats(ctx context.Context, mac shared.MAC) (Stats, bool, error)
	SetStats(ctx context.Context, mac shared.MAC, v Stats) error
	SetStaleFlag(ctx context.Context, mac shared.MAC, stale bool) error

	// IsStaleFieldPresent reports whether the cached infra hash
	// includes the is_stale field. Used by GetContext to detect
	// partial-cache writes (legacy producers that didn't populate
	// is_stale) and trigger the DB fallback.
	IsStaleFieldPresent(ctx context.Context, mac shared.MAC) (bool, error)

	// OrgTypeIDFieldPresent reports whether the cached infra hash has
	// `org_type_id` set (including the "null" sentinel). When false,
	// GetContext runs the DB fallback once and writes the result back
	// so subsequent reads skip the lookup.
	OrgTypeIDFieldPresent(ctx context.Context, mac shared.MAC) (bool, error)

	// SetOrgTypeID writes just the org_type_id field. Used by
	// GetContext to memoize the DB fallback result; "null" is the
	// sentinel for "DB looked up, no row".
	SetOrgTypeID(ctx context.Context, mac shared.MAC, value string) error
}

// Store is implemented by infra/db/store. Loads the canonical
// metadata from Postgres on cache miss.
type Store interface {
	GetInfraByMAC(ctx context.Context, mac shared.MAC) (Infrastructure, bool, error)

	// GetLastRebootReason returns Infrastructure.last_reboot_reason
	// for the active row matching mac. Empty string (no error) on miss.
	GetLastRebootReason(ctx context.Context, mac shared.MAC) (string, error)

	// GetMACByInfraItemID resolves the device_serial MAC for a given
	// infra_item_id. Used by the notification flow's N1 entity_type
	// 2 path where the inbound message references the infra by ID
	// rather than serial. Returns the zero MAC (no error) when no
	// active infra matches.
	GetMACByInfraItemID(ctx context.Context, infraItemID int64) (shared.MAC, bool, error)

	// GetInfraIsStale is the narrow DB fallback for the is_stale
	// field when the cache hash is missing it. Mirrors Python's
	// _get_infra_is_stale_from_database. Returns (false, false, nil)
	// when no active row matches.
	GetInfraIsStale(ctx context.Context, mac shared.MAC) (isStale bool, ok bool, err error)

	// GetOrgTypeID is the narrow DB fallback for the org_type_id
	// field on the Organization row. Mirrors Python's
	// _get_org_type_id_from_database. Returns (0, false, nil) on no
	// matching org.
	GetOrgTypeID(ctx context.Context, orgID shared.OrgID) (orgTypeID int, ok bool, err error)
}

// Service is the cross-flow lookup. Constructed once and reused.
type Service struct {
	cache Cache
	store Store
}

// NewService wires the concrete cache and store. Either may be nil
// for tests; in that case the service returns errors on miss.
func NewService(cache Cache, store Store) *Service {
	return &Service{cache: cache, store: store}
}

// ErrNotFound is returned when neither the cache nor the store has
// a record for the given MAC. Pipelines convert this to Permanent
// (route to DLQ) — an unknown infra means the message is for a
// device we don't know about.
var ErrNotFound = errors.New("infrastructure: mac not found")

// GetContext returns the composite context. Algorithm:
//
//  1. Read {mac} from cache.
//  2. On miss, read from DB and populate cache.
//  3. Read {mac}_stats from cache (no DB fallback — stats are
//     write-only by other flows; absence is normal).
//  4. Apply cloud-header overlay if non-nil.
//
// The function never returns the cache and store errors verbatim —
// they're wrapped to keep call sites simple. The caller's only
// failure mode of interest is ErrNotFound.
func (s *Service) GetContext(ctx context.Context, mac shared.MAC, header *CloudHeader) (Context, error) {
	if mac.IsZero() {
		return Context{}, errors.New("infrastructure: zero mac")
	}
	var ctxResult Context

	infra, hit, err := Infrastructure{}, false, error(nil)
	if s.cache != nil {
		infra, hit, err = s.cache.GetInfra(ctx, mac)
		if err != nil {
			return Context{}, err
		}
	}
	if !hit {
		if s.store == nil {
			return Context{}, ErrNotFound
		}
		var ok bool
		infra, ok, err = s.store.GetInfraByMAC(ctx, mac)
		if err != nil {
			return Context{}, err
		}
		if !ok {
			return Context{}, ErrNotFound
		}
		// Best-effort cache populate; ignore errors.
		if s.cache != nil {
			_ = s.cache.SetInfra(ctx, mac, infra)
		}
	} else if s.cache != nil && s.store != nil {
		// Partial-cache recovery for is_stale (mirrors Python's
		// _get_infra_is_stale_from_database fallback). When the cache
		// hash is present but lacks the is_stale field, the parser
		// defaults IsStale to false — which is the wrong default if
		// the DB actually has it set to true. Detect the absence
		// explicitly and re-query.
		if present, perr := s.cache.IsStaleFieldPresent(ctx, mac); perr == nil && !present {
			if dbStale, found, dberr := s.store.GetInfraIsStale(ctx, mac); dberr == nil && found {
				infra.IsStale = dbStale
				// Best-effort cache write-back so subsequent reads
				// don't re-query the DB.
				_ = s.cache.SetStaleFlag(ctx, mac, dbStale)
			}
		}

		// Partial-cache recovery for org_type_id (mirrors Python's
		// _get_org_type_id_from_database). When the cache hash lacks
		// the field, hit the Organization table once and memoize the
		// result. "null" sentinel marks "DB looked up, no row" so we
		// don't repeat the query on every message.
		if present, perr := s.cache.OrgTypeIDFieldPresent(ctx, mac); perr == nil && !present && infra.OrgID != 0 {
			if dbTypeID, found, dberr := s.store.GetOrgTypeID(ctx, infra.OrgID); dberr == nil {
				if found {
					infra.OrgTypeID = shared.OrgTypeID(dbTypeID)
					_ = s.cache.SetOrgTypeID(ctx, mac, strconv.FormatInt(int64(dbTypeID), 10))
				} else {
					_ = s.cache.SetOrgTypeID(ctx, mac, "null")
				}
			}
		}
	}
	ctxResult.Infra = infra

	if s.cache != nil {
		stats, _, err := s.cache.GetStats(ctx, mac)
		if err != nil {
			return Context{}, err
		}
		ctxResult.Stats = stats
	}

	ctxResult.ApplyCloudHeader(header)
	return ctxResult, nil
}

// SetStats stores updated stats. No-op when cache is nil.
func (s *Service) SetStats(ctx context.Context, mac shared.MAC, v Stats) error {
	if s.cache == nil {
		return nil
	}
	return s.cache.SetStats(ctx, mac, v)
}

// ClearStaleFlag flips the cached is_stale field to false. Used by
// the connection flow when an infra_join arrives on a stale-marked
// device.
func (s *Service) ClearStaleFlag(ctx context.Context, mac shared.MAC) error {
	if s.cache == nil {
		return nil
	}
	return s.cache.SetStaleFlag(ctx, mac, false)
}

// GetLastRebootReason proxies to the store. Returns "" when the
// store is unset (e.g. tests) or no row matches. Used by the state
// flow's reboot-event path as the DB fallback when the Redis
// {mac}_stats.reboot_reason field is empty.
func (s *Service) GetLastRebootReason(ctx context.Context, mac shared.MAC) (string, error) {
	if s.store == nil {
		return "", nil
	}
	return s.store.GetLastRebootReason(ctx, mac)
}

// GetMACByInfraItemID proxies to the store. Used by the
// notification flow's N1 entity_type 2 path. Returns zero MAC (no
// error) when the lookup misses.
func (s *Service) GetMACByInfraItemID(ctx context.Context, infraItemID int64) (shared.MAC, bool, error) {
	if s.store == nil || infraItemID == 0 {
		return shared.MAC{}, false, nil
	}
	return s.store.GetMACByInfraItemID(ctx, infraItemID)
}
