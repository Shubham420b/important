package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shard_startup"
)

// ShardStartupStore implements shard_startup.Store.
type ShardStartupStore struct {
	pool *pgxpool.Pool
}

// NewShardStartupStore constructs the store.
func NewShardStartupStore(pool *pgxpool.Pool) *ShardStartupStore {
	return &ShardStartupStore{pool: pool}
}

// MarkInfrastructureStale flags every connected infra under the
// site as is_stale=true.
func (s *ShardStartupStore) MarkInfrastructureStale(ctx context.Context, infraGroupID int64) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("shard startup store: nil pool")
	}
	const q = `
		UPDATE "Infrastructure" i
		SET is_stale = true
		FROM "Venue" v
		WHERE i.venue_id = v.venue_id
		  AND v.site_id = $1
		  AND i.is_active = true
		  AND i.status = 'connected'
	`
	tag, err := s.pool.Exec(ctx, q, infraGroupID)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// MarkClientsStale flags every connected client under the site as
// is_stale=true.
func (s *ShardStartupStore) MarkClientsStale(ctx context.Context, infraGroupID int64) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("shard startup store: nil pool")
	}
	const q = `
		UPDATE device_realtime_clients_new drc
		SET is_stale = true
		FROM "Venue" v
		WHERE drc.venue_id = v.venue_id
		  AND v.site_id = $1
		  AND drc.userdevice_status = 'connected'
	`
	tag, err := s.pool.Exec(ctx, q, infraGroupID)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// HasStaleRecords runs the two existence-only SELECTs.
func (s *ShardStartupStore) HasStaleRecords(ctx context.Context, infraGroupID int64) (bool, error) {
	if s == nil || s.pool == nil {
		return false, nil
	}
	const infraQ = `
		SELECT 1 FROM "Infrastructure" i
		JOIN "Venue" v ON i.venue_id = v.venue_id
		WHERE v.site_id = $1 AND i.is_stale = true
		LIMIT 1
	`
	var found int
	err := s.pool.QueryRow(ctx, infraQ, infraGroupID).Scan(&found)
	if err == nil {
		return true, nil
	}
	const clientQ = `
		SELECT 1 FROM device_realtime_clients_new drc
		JOIN "Venue" v ON drc.venue_id = v.venue_id
		WHERE v.site_id = $1 AND drc.is_stale = true
		LIMIT 1
	`
	if err := s.pool.QueryRow(ctx, clientQ, infraGroupID).Scan(&found); err == nil {
		return true, nil
	}
	return false, nil
}

// GetStaleInfraRecords returns the rows the stale-infra dispatcher needs.
func (s *ShardStartupStore) GetStaleInfraRecords(ctx context.Context, infraGroupID int64) ([]shard_startup.StaleInfraRecord, error) {
	if s == nil || s.pool == nil {
		return nil, nil
	}
	const q = `
		SELECT
			i.mac_address,
			i.infra_item_id,
			i.org_id,
			i.venue_id,
			COALESCE(i.infra_category, 0),
			COALESCE(v.site_id, 0)
		FROM "Infrastructure" i
		JOIN "Venue" v ON i.venue_id = v.venue_id
		WHERE v.site_id = $1
		  AND i.is_stale = true
	`
	rows, err := s.pool.Query(ctx, q, infraGroupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []shard_startup.StaleInfraRecord
	for rows.Next() {
		var r shard_startup.StaleInfraRecord
		if err := rows.Scan(&r.MACAddress, &r.InfraItemID, &r.OrgID, &r.VenueID, &r.InfraCategory, &r.SiteID); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// GetStaleClientRecords returns the rows the stale-client dispatcher needs.
func (s *ShardStartupStore) GetStaleClientRecords(ctx context.Context, infraGroupID int64) ([]shard_startup.StaleClientRecord, error) {
	if s == nil || s.pool == nil {
		return nil, nil
	}
	const q = `
		SELECT
			drc.mac,
			drc.device_serial,
			COALESCE(drc.client_type, ''),
			drc.org_id,
			drc.venue_id,
			COALESCE(drc.band, ''),
			COALESCE(v.site_id, 0)
		FROM device_realtime_clients_new drc
		JOIN "Venue" v ON drc.venue_id = v.venue_id
		WHERE v.site_id = $1
		  AND drc.is_stale = true
	`
	rows, err := s.pool.Query(ctx, q, infraGroupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []shard_startup.StaleClientRecord
	for rows.Next() {
		var r shard_startup.StaleClientRecord
		if err := rows.Scan(&r.ClientMAC, &r.DeviceSerial, &r.ClientType, &r.OrgID, &r.VenueID, &r.Band, &r.SiteID); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
