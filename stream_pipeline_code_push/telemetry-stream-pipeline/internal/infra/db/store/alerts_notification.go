package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/alerts"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// AlertsNotificationStore implements alerts.NotificationStore. It is
// the SQL surface for the notification-flow alerts path (raise +
// ack for N0/N1/N2/N3, plus the move-to-closed transaction). The
// state-flow path lives in alerts.go's AlertsStore — the two share
// the alerts/closed_alerts tables but use different INSERT/UPDATE
// shapes.
type AlertsNotificationStore struct {
	pool *pgxpool.Pool
}

// NewAlertsNotificationStore constructs the store.
func NewAlertsNotificationStore(pool *pgxpool.Pool) *AlertsNotificationStore {
	return &AlertsNotificationStore{pool: pool}
}

// PrevAlertStatus reads the prior alert_status for a given alert.
func (s *AlertsNotificationStore) PrevAlertStatus(ctx context.Context, id int64, alertCode string, isTicket bool) (string, bool, error) {
	if s == nil || s.pool == nil {
		return "", false, nil
	}
	var q string
	if isTicket {
		q = `SELECT alert_status FROM alerts WHERE alert_code = $1 AND alert_id = $2 AND is_active = true LIMIT 1`
	} else {
		q = `SELECT alert_status FROM alerts WHERE alert_code = $1 AND infra_id = $2 AND is_active = true LIMIT 1`
	}
	var status sql.NullString
	if err := s.pool.QueryRow(ctx, q, alertCode, id).Scan(&status); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, err
	}
	if !status.Valid {
		return "", true, nil
	}
	return status.String, true, nil
}

// LookupTicketByAlertID is the N1 dedup query.
func (s *AlertsNotificationStore) LookupTicketByAlertID(ctx context.Context, alertID int64) (bool, error) {
	if s == nil || s.pool == nil {
		return false, nil
	}
	const q = `
		SELECT 1 FROM alerts
		WHERE alert_id = $1 AND alert_status = 'open' AND alert_type = 'ticket' AND is_active = true
		LIMIT 1
	`
	var found int
	err := s.pool.QueryRow(ctx, q, alertID).Scan(&found)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// InsertAlertN0 performs the N0 single-row INSERT.
func (s *AlertsNotificationStore) InsertAlertN0(ctx context.Context, p alerts.AlertN0Row) (alerts.InsertedAlert, error) {
	if s == nil || s.pool == nil {
		return alerts.InsertedAlert{}, errors.New("alerts notification store: nil pool")
	}
	// affected_venues / affected_infras are integer[] in Aurora — bind
	// via coerceArray, NOT ::jsonb (the N1 path already does this).
	const q = `
		INSERT INTO alerts (
			org_id, venue_id, alert_type, description, created_at, updated_at,
			alert_impact, alert_code, affected_entities, affected_venues, affected_infras,
			infra_id, display_name, metadata_payload, alert_status, is_active
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9::jsonb, $10, $11,
			$12, $13, $14::jsonb, $15, true
		)
		RETURNING id, org_id, venue_id, alert_id, alert_code, alert_impact, alert_status, alert_type, infra_id, display_name, created_at, updated_at, ingestion_timestamp, affected_entities, affected_venues, affected_infras, metadata_payload, is_active, description, COALESCE(auth0_id, '')
	`
	row := s.pool.QueryRow(ctx, q,
		p.OrgID.Int64(),
		p.VenueID.Int64(),
		p.AlertType,
		nullableStringValue(p.Description),
		p.CreatedAt,
		p.UpdatedAt,
		p.AlertImpact,
		p.AlertCode,
		jsonString(p.AffectedEntities),
		coerceArray(p.AffectedVenues),
		coerceArray(p.AffectedInfras),
		p.InfraID.Int64(),
		p.DisplayName,
		jsonString(p.MetadataPayload),
		p.AlertStatus,
	)
	out, err := scanExistingAlert(row)
	if err != nil {
		return alerts.InsertedAlert{}, err
	}
	return alerts.InsertedAlert{ExistingAlert: out, Inserted: true}, nil
}

// InsertAlertN1 performs the N1 INSERT.
func (s *AlertsNotificationStore) InsertAlertN1(ctx context.Context, p alerts.AlertN1Row) error {
	if s == nil || s.pool == nil {
		return errors.New("alerts notification store: nil pool")
	}
	const q = `
		INSERT INTO alerts (
			org_id, venue_id, alert_id, alert_type, description,
			created_at, updated_at, alert_impact, alert_code,
			affected_entities, affected_venues, affected_infras,
			infra_id, display_name, metadata_payload, alert_status, is_active
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9,
			$10::jsonb, $11, $12,
			$13, $14, $15::jsonb, $16, true
		)
	`
	_, err := s.pool.Exec(ctx, q,
		p.OrgID.Int64(),
		p.VenueID.Int64(),
		p.AlertID,
		p.AlertType,
		p.Description,
		p.CreatedAt,
		p.UpdatedAt,
		p.AlertImpact,
		p.AlertCode,
		jsonString(p.AffectedEntities),
		coerceArray(p.AffectedVenues),
		coerceArray(p.AffectedInfras),
		nullableInfraID(p.InfraID),
		p.DisplayName,
		jsonString(p.MetadataPayload),
		p.AlertStatus,
	)
	return err
}

// LookupAlertByOrg is the N2 update path: SELECT * FROM alerts
// WHERE alert_id AND org_id.
func (s *AlertsNotificationStore) LookupAlertByOrg(ctx context.Context, alertID int64, orgID shared.OrgID) (alerts.ExistingAlert, bool, error) {
	if s == nil || s.pool == nil {
		return alerts.ExistingAlert{}, false, nil
	}
	const q = `
		SELECT id, org_id, venue_id, alert_id, alert_code, alert_impact, alert_status, alert_type, infra_id, display_name, created_at, updated_at, ingestion_timestamp, affected_entities, affected_venues, affected_infras, metadata_payload, is_active, description, COALESCE(auth0_id, '')
		FROM alerts
		WHERE alert_id = $1 AND org_id = $2 AND is_active = true
		LIMIT 1
	`
	row := s.pool.QueryRow(ctx, q, alertID, orgID.Int64())
	out, err := scanExistingAlert(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return alerts.ExistingAlert{}, false, nil
		}
		return alerts.ExistingAlert{}, false, err
	}
	return out, true, nil
}

// InsertAlertN2 performs the N2 INSERT.
func (s *AlertsNotificationStore) InsertAlertN2(ctx context.Context, p alerts.AlertN2Row) error {
	if s == nil || s.pool == nil {
		return errors.New("alerts notification store: nil pool")
	}
	const q = `
		INSERT INTO alerts (
			org_id, venue_id, alert_id, alert_type, description,
			created_at, updated_at, alert_impact, alert_code,
			affected_entities, affected_venues, affected_infras,
			infra_id, display_name, metadata_payload, alert_status, is_active
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9,
			$10::jsonb, $11, $12,
			$13, $14, $15::jsonb, $16, true
		)
	`
	_, err := s.pool.Exec(ctx, q,
		p.OrgID.Int64(),
		p.VenueID.Int64(),
		p.AlertID,
		p.AlertType,
		nullableStringValue(p.Description),
		p.CreatedAt,
		p.UpdatedAt,
		p.AlertImpact,
		p.AlertCode,
		jsonString(p.AffectedEntities),
		p.AffectedVenues,
		p.AffectedInfras,
		p.InfraID.Int64(),
		p.DisplayName,
		jsonString(p.MetadataPayload),
		p.AlertStatus,
	)
	return err
}

// UpdateAlertN2 updates an existing N2 alert row.
func (s *AlertsNotificationStore) UpdateAlertN2(ctx context.Context, p alerts.AlertN2UpdateParams) error {
	if s == nil || s.pool == nil {
		return errors.New("alerts notification store: nil pool")
	}
	const q = `
		UPDATE alerts SET
			updated_at = $1,
			affected_entities = $2::jsonb,
			affected_venues = $3,
			affected_infras = $4,
			metadata_payload = $5::jsonb
		WHERE alert_type = $6 AND alert_id = $7 AND org_id = $8 AND is_active = true
	`
	_, err := s.pool.Exec(ctx, q,
		p.UpdatedAt,
		jsonString(p.AffectedEntities),
		p.AffectedVenues,
		p.AffectedInfras,
		jsonString(p.MetadataPayload),
		p.AlertType,
		p.AlertID,
		p.OrgID.Int64(),
	)
	return err
}

// AckAlertsExceptOrgs is the N2 ack-others path. Runs UPDATE +
// closed_alerts INSERT + DELETE atomically inside one tx.
func (s *AlertsNotificationStore) AckAlertsExceptOrgs(ctx context.Context, alertID int64, orgIDs []shared.OrgID, ts time.Time) ([]alerts.ExistingAlert, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("alerts notification store: nil pool")
	}
	intIDs := make([]int64, len(orgIDs))
	for i, o := range orgIDs {
		intIDs[i] = o.Int64()
	}
	const q = `
		UPDATE alerts SET
			alert_status = 'acknowledge',
			updated_at = $1,
			is_active = false
		WHERE alert_id = $2 AND org_id <> ALL($3) AND is_active = true
		RETURNING id, org_id, venue_id, alert_id, alert_code, alert_impact, alert_status, alert_type, infra_id, display_name, created_at, updated_at, ingestion_timestamp, affected_entities, affected_venues, affected_infras, metadata_payload, is_active, description, COALESCE(auth0_id, '')
	`
	return s.runAckAndArchive(ctx, q, []any{ts, alertID, intIDs})
}

// AckAlertsAllOrgs is the N2 ack-all path.
func (s *AlertsNotificationStore) AckAlertsAllOrgs(ctx context.Context, alertID int64, ts time.Time) ([]alerts.ExistingAlert, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("alerts notification store: nil pool")
	}
	const q = `
		UPDATE alerts SET
			alert_status = 'acknowledge',
			updated_at = $1,
			is_active = false
		WHERE alert_id = $2 AND is_active = true
		RETURNING id, org_id, venue_id, alert_id, alert_code, alert_impact, alert_status, alert_type, infra_id, display_name, created_at, updated_at, ingestion_timestamp, affected_entities, affected_venues, affected_infras, metadata_payload, is_active, description, COALESCE(auth0_id, '')
	`
	return s.runAckAndArchive(ctx, q, []any{ts, alertID})
}

// AckAlertN2 is the dynamic ack builder. Conditionally adds
// array_remove on affected_venues / affected_infras AND/OR
// transitions to acknowledge.
//
// When MoveToClosed is false (the array_remove-only path), the
// rows are returned without archiving. When true, the entire
// UPDATE → INSERT → DELETE cycle runs in one tx.
func (s *AlertsNotificationStore) AckAlertN2(ctx context.Context, p alerts.AckN2Params) ([]alerts.ExistingAlert, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("alerts notification store: nil pool")
	}

	q := `UPDATE alerts SET updated_at = $1`
	args := []any{p.UpdatedAt}
	argN := 2

	if p.OrgID != 0 {
		if p.VenueID != 0 {
			q += fmt.Sprintf(", affected_venues = array_remove(affected_venues, $%d)", argN)
			args = append(args, p.VenueID.Int64())
			argN++
		}
		if p.InfraID != 0 {
			q += fmt.Sprintf(", affected_infras = array_remove(affected_infras, $%d)", argN)
			args = append(args, p.InfraID.Int64())
			argN++
		}
		if p.VenueID == 0 && p.InfraID == 0 {
			q += ", alert_status = 'acknowledge', is_active = false"
		}
		q += fmt.Sprintf(" WHERE alert_id = $%d AND alert_type = $%d AND is_active = true AND org_id = $%d", argN, argN+1, argN+2)
		args = append(args, p.AlertID, p.AlertType, p.OrgID.Int64())
	} else {
		q += ", alert_status = 'acknowledge', is_active = false"
		q += fmt.Sprintf(" WHERE alert_id = $%d AND alert_type = $%d AND is_active = true", argN, argN+1)
		args = append(args, p.AlertID, p.AlertType)
	}
	q += ` RETURNING id, org_id, venue_id, alert_id, alert_code, alert_impact, alert_status, alert_type, infra_id, display_name, created_at, updated_at, ingestion_timestamp, affected_entities, affected_venues, affected_infras, metadata_payload, is_active, description, COALESCE(auth0_id, '')`

	if p.MoveToClosed {
		return s.runAckAndArchive(ctx, q, args)
	}
	// array_remove-only path: row stays in alerts. Just return the
	// post-UPDATE state for the caller.
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanExistingAlertRows(rows)
}

// AckAlertStandard wraps the UPDATE + closed_alerts move inside one tx.
func (s *AlertsNotificationStore) AckAlertStandard(ctx context.Context, p alerts.AckStandardParams) ([]alerts.ExistingAlert, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("alerts notification store: nil pool")
	}
	var q string
	args := []any{p.AlertStatus, p.UpdatedAt, false}
	argN := 4

	if p.IsN1 {
		q = fmt.Sprintf(`
			UPDATE alerts SET alert_status = $1, updated_at = $2, is_active = $3
			WHERE alert_id = $%d AND alert_type = $%d AND is_active = true
		`, argN, argN+1)
		args = append(args, p.AlertID, p.AlertType)
		argN += 2
	} else {
		q = fmt.Sprintf(`
			UPDATE alerts SET alert_status = $1, updated_at = $2, is_active = $3
			WHERE infra_id = $%d AND alert_type = $%d AND is_active = true
		`, argN, argN+1)
		args = append(args, p.InfraID.Int64(), p.AlertType)
		argN += 2
	}
	if p.AlertCode != "" {
		q += fmt.Sprintf(" AND alert_code = $%d", argN)
		args = append(args, p.AlertCode)
		argN++
	}
	q += ` RETURNING id, org_id, venue_id, alert_id, alert_code, alert_impact, alert_status, alert_type, infra_id, display_name, created_at, updated_at, ingestion_timestamp, affected_entities, affected_venues, affected_infras, metadata_payload, is_active, description, COALESCE(auth0_id, '')`

	return s.runAckAndArchive(ctx, q, args)
}

// runAckAndArchive runs the UPDATE...RETURNING and the
// closed_alerts INSERT + alerts DELETE inside one transaction.
//
// On any failure the transaction rolls back atomically.
func (s *AlertsNotificationStore) runAckAndArchive(ctx context.Context, ackQuery string, ackArgs []any) ([]alerts.ExistingAlert, error) {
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

	rows, err := tx.Query(ctx, ackQuery, ackArgs...)
	if err != nil {
		return nil, err
	}
	scanned, err := scanExistingAlertRows(rows)
	rows.Close()
	if err != nil {
		return nil, err
	}
	if len(scanned) == 0 {
		// Nothing to ack; commit empty tx and return.
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		committed = true
		return scanned, nil
	}

	if err := s.archiveRowsTx(ctx, tx, scanned); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	committed = true
	return scanned, nil
}

// archiveRowsTx inserts each acked row into closed_alerts and
// DELETEs from alerts. Runs inside the supplied tx (caller commits).
func (s *AlertsNotificationStore) archiveRowsTx(ctx context.Context, tx pgx.Tx, rows []alerts.ExistingAlert) error {
	const insertQ = `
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
	for _, r := range rows {
		if _, err := tx.Exec(ctx, insertQ,
			r.ID,
			r.IngestionTimestamp,
			r.OrgID.Int64(),
			r.VenueID.Int64(),
			r.AlertType,
			nullableStringValue(r.Description),
			r.CreatedAt,
			r.UpdatedAt,
			r.AlertStatus,
			r.AlertID,
			nullableStringValue(r.Auth0ID),
			jsonString(r.AffectedEntities),
			r.AffectedVenues,
			r.AffectedInfras,
			r.AlertImpact,
			r.AlertCode,
			r.InfraID.Int64(),
			r.DisplayName,
			r.IsActive,
			jsonString(r.MetadataPayload),
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM alerts WHERE id = $1`, r.ID); err != nil {
			return err
		}
	}
	return nil
}

// MoveAcksToClosed is a no-op now that AckAlert* run their own
// atomic UPDATE → INSERT → DELETE transaction. The service-layer
// callers still invoke this for API symmetry, but the rows are
// already in closed_alerts by the time we get here.
//
// The method is kept so the interface stays stable — switching to a
// "did the caller need to archive?" pattern would force every
// caller to thread a boolean through, with no behavioral upside.
func (s *AlertsNotificationStore) MoveAcksToClosed(ctx context.Context, rows []alerts.ExistingAlert) error {
	return nil
}

// LookupInfraDisplayName returns infra_display_name for the active
// row matching infra_item_id.
func (s *AlertsNotificationStore) LookupInfraDisplayName(ctx context.Context, infraItemID int64) (string, bool, error) {
	if s == nil || s.pool == nil {
		return "", false, nil
	}
	const q = `SELECT infra_display_name FROM "Infrastructure" WHERE infra_item_id = $1 AND is_active = true LIMIT 1`
	var name sql.NullString
	if err := s.pool.QueryRow(ctx, q, infraItemID).Scan(&name); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, err
	}
	if !name.Valid {
		return "", true, nil
	}
	return name.String, true, nil
}

// scanExistingAlert decodes one row of the standard 20-field
// SELECT/RETURNING. Column order MUST match the SELECT lists above.
func scanExistingAlert(row pgx.Row) (alerts.ExistingAlert, error) {
	var (
		id, orgID, venueID, alertID, infraID sql.NullInt64
		alertCode, alertStatus, alertType    sql.NullString
		alertImpact                          sql.NullInt32
		displayName, description, auth0ID    sql.NullString
		createdAt, updatedAt, ingestionTS    sql.NullTime
		affectedEntities, metadataPayload    []byte
		affectedVenues, affectedInfras       []int64
		isActive                             sql.NullBool
	)
	if err := row.Scan(
		&id, &orgID, &venueID, &alertID, &alertCode,
		&alertImpact, &alertStatus, &alertType, &infraID, &displayName,
		&createdAt, &updatedAt, &ingestionTS, &affectedEntities,
		&affectedVenues, &affectedInfras, &metadataPayload, &isActive,
		&description, &auth0ID,
	); err != nil {
		return alerts.ExistingAlert{}, err
	}
	out := alerts.ExistingAlert{
		ID:               id.Int64,
		OrgID:            shared.OrgID(orgID.Int64),
		VenueID:          shared.VenueID(venueID.Int64),
		AlertID:          alertID.Int64,
		AlertCode:        nullStr(alertCode),
		AlertStatus:      nullStr(alertStatus),
		AlertType:        nullStr(alertType),
		InfraID:          shared.InfraID(infraID.Int64),
		DisplayName:      nullStr(displayName),
		AffectedEntities: affectedEntities,
		AffectedVenues:   affectedVenues,
		AffectedInfras:   affectedInfras,
		MetadataPayload:  metadataPayload,
		Description:      nullStr(description),
		Auth0ID:          nullStr(auth0ID),
	}
	if alertImpact.Valid {
		out.AlertImpact = int(alertImpact.Int32)
	}
	if createdAt.Valid {
		out.CreatedAt = createdAt.Time
	}
	if updatedAt.Valid {
		out.UpdatedAt = updatedAt.Time
	}
	if ingestionTS.Valid {
		out.IngestionTimestamp = ingestionTS.Time
	}
	if isActive.Valid {
		out.IsActive = isActive.Bool
	}
	return out, nil
}

// scanExistingAlertRows decodes a multi-row result set.
func scanExistingAlertRows(rows pgx.Rows) ([]alerts.ExistingAlert, error) {
	var out []alerts.ExistingAlert
	for rows.Next() {
		ev, err := scanExistingAlert(pgxRowFromRows{rows})
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// coerceArray accepts the union types AlertN1Row uses for the
// affected_venues / affected_infras fields — either a list of int or
// a JSON-encoded "{}" placeholder. Normalizes so the pgx driver gets
// a value it can bind to a BIGINT[] column.
//
// When the input is a []byte (JSON "{}"), we bind an empty slice to
// match the Postgres array semantics. Anything else passes through.
func coerceArray(v any) any {
	if b, ok := v.([]byte); ok {
		s := strings.TrimSpace(string(b))
		if s == "{}" || s == "[]" || s == "" {
			return []int64{}
		}
		// Json-list of ints; defer to driver json/array decoding.
		return v
	}
	return v
}
