package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// VenueStore reads venue rows from public."Venue". Used by the alerts
// service's VenueLookup adapter as the DB fallback when the venue cache
// hash is missing or stale.
type VenueStore struct {
	pool *pgxpool.Pool
}

// NewVenueStore constructs a VenueStore.
func NewVenueStore(pool *pgxpool.Pool) *VenueStore {
	return &VenueStore{pool: pool}
}

// VenueRow mirrors the columns the alerts gating cares about: id,
// name, state. is_active = true is enforced by the WHERE clause.
type VenueRow struct {
	VenueID   int64
	VenueName string
	State     int
}

// GetVenue runs SELECT venue_id, name, state FROM "Venue" WHERE
// venue_id = $1 AND is_active = true. Returns (zero, false, nil) on
// no-match (matches Python's "no venue found" behavior — log + return).
func (s *VenueStore) GetVenue(ctx context.Context, venueID int64) (VenueRow, bool, error) {
	if s == nil || s.pool == nil {
		return VenueRow{}, false, errors.New("venue store: nil pool")
	}
	const q = `
		SELECT venue_id, name, state
		FROM public."Venue"
		WHERE venue_id = $1
		  AND is_active = true
	`
	var row VenueRow
	err := s.pool.QueryRow(ctx, q, venueID).Scan(&row.VenueID, &row.VenueName, &row.State)
	if errors.Is(err, pgx.ErrNoRows) {
		return VenueRow{}, false, nil
	}
	if err != nil {
		return VenueRow{}, false, err
	}
	return row, true, nil
}
