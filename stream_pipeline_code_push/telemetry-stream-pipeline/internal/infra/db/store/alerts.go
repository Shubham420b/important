package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/alerts"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// AlertsStore implements alerts.Store. The Raise/Acknowledge methods
// run their own short-lived transactions because they're invoked
// from the post-commit alert-evaluation phase, not inside the state
// flow's own tx.
type AlertsStore struct {
	pool *pgxpool.Pool
}

// NewAlertsStore constructs the store.
func NewAlertsStore(pool *pgxpool.Pool) *AlertsStore {
	return &AlertsStore{pool: pool}
}

// Raise inserts a new alerts row and returns the generated id. Other
// callers (e.g. webhook builder) use the id to correlate downstream
// notifications.
func (s *AlertsStore) Raise(ctx context.Context, p alerts.RaiseParams) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("alerts store: nil pool")
	}
	// affected_entities ($5) and metadata_payload ($9) are JSONB
	// columns. Explicit ::jsonb casts are required so pgx's text
	// encoding lands cleanly (otherwise SQLSTATE 22P02).
	const q = `
		INSERT INTO alerts (
			org_id, venue_id, infra_id, alert_code, alert_type,
			affected_entities, description, alert_impact, display_name,
			metadata_payload, alert_status, is_active,
			created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, 'alarm',
			$5::jsonb, $6, $7, $8,
			$9::jsonb, 'open', true,
			$10, $10
		)
		RETURNING id
	`
	now := time.Now().UTC()
	var id int64
	// JSON/JSONB args coerced to string — see nilIfEmpty in state.go
	// for rationale (pgx encodes []byte as BYTEA otherwise).
	//
	// description is stored as NULL to mirror Python (state_service.py
	// create_alert_params line 1003 passes None). The user-facing
	// description is rendered on the webhook fanout side from
	// metadata_payload, not from this column.
	err := s.pool.QueryRow(ctx, q,
		p.OrgID.Int64(), p.VenueID.Int64(), p.InfraID.Int64(), string(p.Code),
		jsonString(p.AffectedJSON), nil, int(p.Severity), p.DisplayName,
		jsonString(p.MetadataJSON),
		now,
	).Scan(&id)
	return id, err
}

// jsonString converts a JSON byte slice into a Postgres-text-protocol
// string suitable for JSONB columns. Returns nil (untyped) for empty
// input so the column receives NULL.
func jsonString(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return string(b)
}

// Acknowledge does the UPDATE + closed_alerts INSERT + DELETE
// triplet inside a single tx so a partial failure doesn't leave
// stuck rows. Returns the ids of every row that transitioned; empty
// when no matching open alert was found.
//
// UPDATE may match more than one row when the redis-history dedup
// missed (e.g. a stale row from a crashed earlier run, or a race
// where two raises slipped through). Mirrors Python's fetchall +
// per-row INSERT/DELETE loop so closed_alerts and the webhook
// fanout stay 1:1 with the rows that actually transitioned.
func (s *AlertsStore) Acknowledge(ctx context.Context, p alerts.AckParams) ([]int64, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("alerts store: nil pool")
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(ctx)
		}
	}()

	// Three-statement flow:
	//   UPDATE alerts SET ... RETURNING * (all 20 columns, may be N rows)
	//   for each row: INSERT INTO closed_alerts (...) ON CONFLICT (id) DO UPDATE
	//   for each row: DELETE FROM alerts WHERE id = $1
	//
	// The ON CONFLICT clause keeps re-acks of an alert that's already
	// in closed_alerts from tripping a unique-violation.
	updateBase := `
		UPDATE alerts SET
			alert_status = 'acknowledge',
			updated_at   = $1,
			is_active    = false
		WHERE infra_id = $2
		  AND alert_code = $3
		  AND alert_type = 'alarm'
		  AND is_active = true`
	args := []any{time.Now().UTC(), p.InfraID.Int64(), string(p.Code)}
	if len(p.MetadataJSON) > 0 {
		// metadata_payload is JSONB; pgx must send it as text, so we
		// cast the parameter to jsonb in the WHERE clause and pass the
		// raw JSON as a string. We use containment (@>) rather than
		// equality so the identity-only ack filter (e.g. {aaa_server,
		// aaa_port}) still matches stored rows that carry additional
		// per-message display fields (e.g. aaa_rtt_avg on alr_7).
		updateBase += ` AND metadata_payload @> $4::jsonb`
		args = append(args, string(p.MetadataJSON))
	}
	updateBase += `
		RETURNING
			id, ingestion_timestamp, org_id, venue_id, alert_type,
			description, created_at, updated_at, alert_status,
			auth0_id, affected_entities, affected_venues, affected_infras,
			alert_impact, alert_code, infra_id, display_name, is_active,
			metadata_payload`

	type ackRow struct {
		id                 int64
		ingestionTimestamp sql.NullTime
		orgID              int64
		venueID            int64
		alertType          string
		description        sql.NullString
		createdAt          sql.NullTime
		updatedAt          sql.NullTime
		alertStatus        string
		auth0ID            sql.NullString
		affectedEntities   []byte
		affectedVenues     []int64
		affectedInfras     []int64
		alertImpact        sql.NullInt32
		alertCode          string
		returnedInfraID    int64
		displayName        sql.NullString
		isActive           bool
		metadataPayload    []byte
	}

	rows, err := tx.Query(ctx, updateBase, args...)
	if err != nil {
		return nil, err
	}
	var acked []ackRow
	for rows.Next() {
		var r ackRow
		if err := rows.Scan(
			&r.id, &r.ingestionTimestamp, &r.orgID, &r.venueID, &r.alertType,
			&r.description, &r.createdAt, &r.updatedAt, &r.alertStatus,
			&r.auth0ID, &r.affectedEntities, &r.affectedVenues, &r.affectedInfras,
			&r.alertImpact, &r.alertCode, &r.returnedInfraID, &r.displayName, &r.isActive,
			&r.metadataPayload,
		); err != nil {
			rows.Close()
			return nil, err
		}
		acked = append(acked, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	if len(acked) == 0 {
		// No matching open alert; nothing to ack.
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		committed = true
		return nil, nil
	}

	// Same column set used by the alert insert path.
	// affected_entities + metadata_payload are JSONB; affected_venues
	// + affected_infras are BIGINT[] (Postgres array type, NOT JSON).
	const insertHistory = `
		INSERT INTO closed_alerts (
			id, ingestion_timestamp, org_id, venue_id, alert_type,
			description, created_at, updated_at, alert_status, alert_id,
			auth0_id, affected_entities, affected_venues, affected_infras,
			alert_impact, alert_code, infra_id, display_name, is_active,
			metadata_payload
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9, $10,
			$11, $12::jsonb, $13, $14,
			$15, $16, $17, $18, $19,
			$20::jsonb
		)
		ON CONFLICT (id) DO UPDATE SET is_active = EXCLUDED.is_active
	`
	ids := make([]int64, 0, len(acked))
	for _, r := range acked {
		if _, err := tx.Exec(ctx, insertHistory,
			r.id, nullableTime(r.ingestionTimestamp), r.orgID, r.venueID, r.alertType,
			nullableString(r.description), nullableTime(r.createdAt), nullableTime(r.updatedAt), r.alertStatus, r.id,
			nullableString(r.auth0ID), jsonString(r.affectedEntities), r.affectedVenues, r.affectedInfras,
			nullableInt32(r.alertImpact), r.alertCode, r.returnedInfraID, nullableString(r.displayName), r.isActive,
			jsonString(r.metadataPayload),
		); err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM alerts WHERE id = $1`, r.id); err != nil {
			return nil, err
		}
		ids = append(ids, r.id)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	committed = true
	return ids, nil
}

// nullableTime / nullableString / nullableInt32 unwrap sql.Null* values
// for pgx Exec calls. pgx accepts the Null* types directly only for
// Scan; for Exec we hand back nil (untyped) so the column receives
// NULL when the source row had NULL.
func nullableTime(v sql.NullTime) any {
	if !v.Valid {
		return nil
	}
	return v.Time
}

func nullableString(v sql.NullString) any {
	if !v.Valid {
		return nil
	}
	return v.String
}

func nullableInt32(v sql.NullInt32) any {
	if !v.Valid {
		return nil
	}
	return v.Int32
}

// IsAlarmDisabled checks the alarm_config table. Applies only to
// the speed alarm. Both infra_id AND org_id must match — there is
// NO org-level fallback (infra_id IS NULL is not considered
// "applies to all infra").
func (s *AlertsStore) IsAlarmDisabled(ctx context.Context, infraID shared.InfraID, orgID shared.OrgID, code alerts.Code) (bool, error) {
	if s == nil || s.pool == nil {
		return false, nil
	}
	const q = `
		SELECT disabled_alarms
		FROM alarm_config
		WHERE infra_id = $1 AND org_id = $2
		LIMIT 1
	`
	var disabled []string
	err := s.pool.QueryRow(ctx, q, infraID.Int64(), orgID.Int64()).Scan(&disabled)
	if err != nil {
		// No matching row OR missing table → alarm is enabled.
		return false, nil
	}
	for _, c := range disabled {
		if c == string(code) {
			return true, nil
		}
	}
	return false, nil
}
