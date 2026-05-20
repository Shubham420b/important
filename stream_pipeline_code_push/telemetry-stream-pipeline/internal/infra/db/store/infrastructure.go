package store

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// InfrastructureStore implements infrastructure.Store. The single
// query joins "Venue" ⨝ "Infrastructure" ⨝ "Organization" on the
// device_serial MAC.
type InfrastructureStore struct {
	pool *pgxpool.Pool
}

// NewInfrastructureStore constructs the store.
func NewInfrastructureStore(pool *pgxpool.Pool) *InfrastructureStore {
	return &InfrastructureStore{pool: pool}
}

// infraSelectQuery uses the production schema's mixed-case identifiers
// and is_active filters so a soft-disabled venue/org doesn't surface
// stale rows.
const infraSelectQuery = `
	SELECT
		infra_table.mac_address,
		infra_table.org_id,
		infra_table.venue_id,
		infra_table.infra_item_id,
		COALESCE(infra_table.infra_category, 0),
		COALESCE(infra_table.infra_display_name, ''),
		COALESCE(infra_table.real_infra, true),
		COALESCE(venue_table.name, '') AS venue_name,
		COALESCE(org_table.display_name, '') AS org_name,
		COALESCE(org_table.org_type_id, 0),
		COALESCE(infra_table.enabled, true),
		COALESCE(infra_table.infra_type_id, 0),
		COALESCE(infra_table.serial_number, ''),
		COALESCE(infra_table.is_stale, false),
		COALESCE(org_table.parent_org_id, 0),
		COALESCE(org_table.msp_id, 0),
		COALESCE(venue_table.parent_venue_id, 0),
		COALESCE(venue_table.site_id, 0),
		COALESCE(venue_table.state, 0) AS venue_state
	FROM "Venue" AS venue_table
	INNER JOIN "Infrastructure" AS infra_table
		ON venue_table.venue_id = infra_table.venue_id
		AND infra_table.is_active = true
		AND infra_table.mac_address = $1
	INNER JOIN "Organization" AS org_table
		ON org_table.org_id = infra_table.org_id
		AND org_table.is_active = true
`

// GetInfraByMAC executes the JOIN. ok=false when no rows; the service
// translates that into ErrNotFound for the pipeline middleware.
func (s *InfrastructureStore) GetInfraByMAC(ctx context.Context, mac shared.MAC) (infrastructure.Infrastructure, bool, error) {
	if s == nil || s.pool == nil {
		return infrastructure.Infrastructure{}, false, errors.New("infrastructure store: nil pool")
	}
	row := s.pool.QueryRow(ctx, infraSelectQuery, mac.String())
	var (
		out          infrastructure.Infrastructure
		macStr       string
		infraItemID  sql.NullInt64
		category     int
		displayName  string
		realInfra    bool
		venueName    string
		orgName      string
		orgTypeID    int64
		enabled      bool
		infraTypeID  int64
		serialNumber string
		isStale      bool
		parentOrg    int64
		mspID        int64
		parentVenue  int64
		siteVenue    int64
		venueState   int
	)
	err := row.Scan(
		&macStr,
		&out.OrgID,
		&out.VenueID,
		&infraItemID,
		&category,
		&displayName,
		&realInfra,
		&venueName,
		&orgName,
		&orgTypeID,
		&enabled,
		&infraTypeID,
		&serialNumber,
		&isStale,
		&parentOrg,
		&mspID,
		&parentVenue,
		&siteVenue,
		&venueState,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return infrastructure.Infrastructure{}, false, nil
		}
		return infrastructure.Infrastructure{}, false, err
	}
	out.DeviceSerial = mac
	if infraItemID.Valid {
		out.InfraID = shared.InfraID(infraItemID.Int64)
	}
	out.InfraCategory = category
	out.InfraName = displayName
	out.IsRealInfra = realInfra
	out.VenueName = venueName
	out.OrgName = orgName
	out.OrgTypeID = shared.OrgTypeID(orgTypeID)
	out.Enabled = enabled
	out.InfraTypeID = shared.InfraTypeID(infraTypeID)
	out.InfraSerial = serialNumber
	out.IsStale = isStale
	out.ParentOrgID = shared.ParentOrgID(parentOrg)
	out.MspID = shared.MspID(mspID)
	out.ParentVenueID = shared.ParentVenueID(parentVenue)
	out.SiteVenueID = shared.SiteVenueID(siteVenue)
	out.VenueState = venueState
	return out, true, nil
}

// GetLastRebootReason runs the reboot-reason DB fallback:
// SELECT last_reboot_reason FROM "Infrastructure" WHERE
// mac_address = $1 AND is_active = true. Returns "" (no error) on
// no rows so the caller can substitute "Unknown".
func (s *InfrastructureStore) GetLastRebootReason(ctx context.Context, mac shared.MAC) (string, error) {
	if s == nil || s.pool == nil {
		return "", nil
	}
	const q = `
		SELECT last_reboot_reason
		FROM "Infrastructure"
		WHERE mac_address = $1
		  AND is_active = true
		LIMIT 1
	`
	var reason sql.NullString
	if err := s.pool.QueryRow(ctx, q, mac.String()).Scan(&reason); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", nil
		}
		return "", err
	}
	if !reason.Valid {
		return "", nil
	}
	return reason.String, nil
}

// GetInfraIsStale runs a narrow lookup of just the is_stale column.
// Used by infrastructure.Service.GetContext as the DB fallback when
// the cache hash is present but the is_stale field is missing — a
// partial-write recovery path mirroring Python's
// _get_infra_is_stale_from_database. Returns (false, false, nil) on
// no-row.
func (s *InfrastructureStore) GetInfraIsStale(ctx context.Context, mac shared.MAC) (bool, bool, error) {
	if s == nil || s.pool == nil {
		return false, false, errors.New("infrastructure store: nil pool")
	}
	const q = `
		SELECT COALESCE(is_stale, false)
		FROM "Infrastructure"
		WHERE mac_address = $1 AND is_active = true
		LIMIT 1
	`
	var isStale bool
	if err := s.pool.QueryRow(ctx, q, mac.String()).Scan(&isStale); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, false, nil
		}
		return false, false, err
	}
	return isStale, true, nil
}

// GetOrgTypeID runs the narrow lookup
//
//	SELECT org_type_id FROM "Organization"
//	WHERE org_id = $1 AND is_active = true
//
// used by infrastructure.Service.GetContext as the DB fallback when
// the cache hash is missing the org_type_id field. Mirrors Python's
// _get_org_type_id_from_database. Returns (0, false, nil) on no row.
func (s *InfrastructureStore) GetOrgTypeID(ctx context.Context, orgID shared.OrgID) (int, bool, error) {
	if s == nil || s.pool == nil || orgID == 0 {
		return 0, false, nil
	}
	const q = `
		SELECT org_type_id
		FROM "Organization"
		WHERE org_id = $1 AND is_active = true
		LIMIT 1
	`
	var orgTypeID sql.NullInt64
	if err := s.pool.QueryRow(ctx, q, orgID.Int64()).Scan(&orgTypeID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, err
	}
	if !orgTypeID.Valid {
		return 0, false, nil
	}
	return int(orgTypeID.Int64), true, nil
}

// GetMACByInfraItemID is used by the N1 alert flow when the inbound
// message references an infra by ID rather than serial.
//
//	SELECT infra.mac_address FROM "Infrastructure" infra
//	WHERE  infra_item_id = $1 AND infra.is_active = true
//
// Returns (zero MAC, false, nil) on no rows.
func (s *InfrastructureStore) GetMACByInfraItemID(ctx context.Context, infraItemID int64) (shared.MAC, bool, error) {
	if s == nil || s.pool == nil || infraItemID == 0 {
		return shared.MAC{}, false, nil
	}
	const q = `
		SELECT mac_address
		FROM "Infrastructure"
		WHERE infra_item_id = $1 AND is_active = true
		LIMIT 1
	`
	var macStr sql.NullString
	if err := s.pool.QueryRow(ctx, q, infraItemID).Scan(&macStr); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return shared.MAC{}, false, nil
		}
		return shared.MAC{}, false, err
	}
	if !macStr.Valid || macStr.String == "" {
		return shared.MAC{}, false, nil
	}
	mac, err := shared.ParseMAC(macStr.String)
	if err != nil {
		return shared.MAC{}, false, nil
	}
	return mac, true, nil
}
