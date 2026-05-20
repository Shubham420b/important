package cache

import (
	"context"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// VenueStoreReader is the small DB-fallback contract the venue lookup
// needs. Implemented by *store.VenueStore via a thin shim in the wire
// layer that converts the store's VenueRow into the cache's Venue.
type VenueStoreReader interface {
	GetVenue(ctx context.Context, venueID int64) (Venue, bool, error)
}

// VenueLookup is the cache-then-DB resolver used by the alerts service
// to gate state evaluation on the live venue state.
//
// On cache miss it falls back to the DB and writes the result back
// into the cache, so subsequent lookups for the same venue are O(1).
//
// Cache errors degrade silently to DB lookups; DB errors propagate so
// the caller can decide whether to suppress evaluation.
type VenueLookup struct {
	cache *VenueCache
	store VenueStoreReader
}

// NewVenueLookup constructs the lookup. Either dep may be nil — a nil
// cache means every call hits the DB; a nil store means cache-only.
// In production both are non-nil.
func NewVenueLookup(cacheC *VenueCache, store VenueStoreReader) *VenueLookup {
	return &VenueLookup{cache: cacheC, store: store}
}

// GetVenueState implements alerts.VenueLookup.
func (l *VenueLookup) GetVenueState(ctx context.Context, venueID shared.VenueID) (int, bool, error) {
	id := venueID.Int64()
	if id == 0 {
		return 0, false, nil
	}

	if l.cache != nil {
		if v, hit, err := l.cache.Get(ctx, id); err == nil && hit {
			return v.State, true, nil
		}
	}

	if l.store == nil {
		return 0, false, nil
	}
	row, ok, err := l.store.GetVenue(ctx, id)
	if err != nil {
		return 0, false, err
	}
	if !ok {
		return 0, false, nil
	}

	// Best-effort write-back; ignore cache errors.
	if l.cache != nil {
		_ = l.cache.Set(ctx, row)
	}
	return row.State, true, nil
}
