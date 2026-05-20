package store

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/tickets"
)

// TicketsStore implements tickets.Store. Three SQL variants — picked
// at the service layer by which ID was provided.
type TicketsStore struct {
	pool *pgxpool.Pool
}

// NewTicketsStore constructs the store.
func NewTicketsStore(pool *pgxpool.Pool) *TicketsStore {
	return &TicketsStore{pool: pool}
}

// GetInfraMetadata joins Infrastructure → Venue → Organization,
// returning the infra-anchored ticket metadata. ok=false on no rows.
func (s *TicketsStore) GetInfraMetadata(ctx context.Context, infraID shared.InfraID) (tickets.InfraMetadata, bool, error) {
	if s == nil || s.pool == nil {
		return tickets.InfraMetadata{}, false, nil
	}
	const q = `
		SELECT
			infra.infra_item_id,
			infra.mac_address,
			COALESCE(infra.infra_category, 0),
			COALESCE(infra.infra_display_name, ''),
			infra.venue_id,
			COALESCE(venue.name, ''),
			infra.org_id,
			COALESCE(org.display_name, ''),
			COALESCE(infra.infra_type, '')
		FROM "Infrastructure" infra
		JOIN "Venue" venue ON (infra.venue_id = venue.venue_id AND venue.is_active = true)
		JOIN "Organization" org ON (infra.org_id = org.org_id AND org.is_active = true)
		WHERE infra.infra_item_id = $1 AND infra.is_active = true
		LIMIT 1
	`
	var (
		out          tickets.InfraMetadata
		infraItemID  sql.NullInt64
		mac          sql.NullString
		category     int
		displayName  string
		venueID      sql.NullInt64
		venueName    string
		orgID        sql.NullInt64
		orgName      string
		infraType    string
	)
	err := s.pool.QueryRow(ctx, q, infraID.Int64()).Scan(
		&infraItemID, &mac, &category, &displayName, &venueID,
		&venueName, &orgID, &orgName, &infraType,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return tickets.InfraMetadata{}, false, nil
		}
		return tickets.InfraMetadata{}, false, err
	}
	if infraItemID.Valid {
		out.InfraID = shared.InfraID(infraItemID.Int64)
	}
	if mac.Valid {
		out.MAC = mac.String
	}
	out.Category = category
	out.Name = displayName
	if venueID.Valid {
		out.VenueID = shared.VenueID(venueID.Int64)
	}
	out.VenueName = venueName
	if orgID.Valid {
		out.OrgID = shared.OrgID(orgID.Int64)
	}
	out.OrgName = orgName
	out.InfraType = infraType
	return out, true, nil
}

// GetVenueMetadata returns venue + parent-org metadata.
func (s *TicketsStore) GetVenueMetadata(ctx context.Context, venueID shared.VenueID) (tickets.VenueMetadata, bool, error) {
	if s == nil || s.pool == nil {
		return tickets.VenueMetadata{}, false, nil
	}
	const q = `
		SELECT
			venue.venue_id,
			COALESCE(venue.name, ''),
			venue.org_id,
			COALESCE(org.display_name, '')
		FROM "Venue" venue
		JOIN "Organization" org ON (venue.org_id = org.org_id AND org.is_active = true)
		WHERE venue.venue_id = $1 AND venue.is_active = true
		LIMIT 1
	`
	var (
		out      tickets.VenueMetadata
		vid      sql.NullInt64
		venueNm  string
		oid      sql.NullInt64
		orgName  string
	)
	err := s.pool.QueryRow(ctx, q, venueID.Int64()).Scan(&vid, &venueNm, &oid, &orgName)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return tickets.VenueMetadata{}, false, nil
		}
		return tickets.VenueMetadata{}, false, err
	}
	if vid.Valid {
		out.VenueID = shared.VenueID(vid.Int64)
	}
	out.VenueName = venueNm
	if oid.Valid {
		out.OrgID = shared.OrgID(oid.Int64)
	}
	out.OrgName = orgName
	return out, true, nil
}

// GetOrgMetadata returns org metadata.
func (s *TicketsStore) GetOrgMetadata(ctx context.Context, orgID shared.OrgID) (tickets.OrgMetadata, bool, error) {
	if s == nil || s.pool == nil {
		return tickets.OrgMetadata{}, false, nil
	}
	const q = `
		SELECT org_id, COALESCE(display_name, '')
		FROM "Organization"
		WHERE org_id = $1
		LIMIT 1
	`
	var (
		out  tickets.OrgMetadata
		oid  sql.NullInt64
		name string
	)
	err := s.pool.QueryRow(ctx, q, orgID.Int64()).Scan(&oid, &name)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return tickets.OrgMetadata{}, false, nil
		}
		return tickets.OrgMetadata{}, false, err
	}
	if oid.Valid {
		out.OrgID = shared.OrgID(oid.Int64)
	}
	out.OrgName = name
	return out, true, nil
}
