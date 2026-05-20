package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/webhook"
)

// WebhookStore implements webhook.Store. The notification + alert
// flows go through this store to:
//
//	1. Resolve which webhooks subscriber row applies for an org
//	   (joined to the org's msp_id).
//	2. Insert error rows into webhook_events when the per-msp queue
//	   counter is at or above the cap.
//	3. Look up display_name from "Organization" for webhook payload
//	   building (used by process_webhook_payload + schedule webhooks).
//
// SQL uses positional placeholders and explicit ::jsonb casts where
// needed.
type WebhookStore struct {
	pool *pgxpool.Pool
}

// NewWebhookStore constructs the store.
func NewWebhookStore(pool *pgxpool.Pool) *WebhookStore {
	return &WebhookStore{pool: pool}
}

// LookupForOrg implements webhook.Store. Finds the first enabled
// webhook row that subscribes to the org's parent msp.
//
//	SELECT webhook_id, org_id
//	FROM   webhooks
//	WHERE  org_id IN (
//	         SELECT msp_id FROM "Organization"
//	         WHERE  org_id = $1 AND is_active = true)
//	  AND  enabled = true
//
// Returns (zero, false, nil) on no rows so the caller can short-circuit.
// Only the first row is returned (LIMIT 1 is explicit).
func (s *WebhookStore) LookupForOrg(ctx context.Context, orgID int64) (webhook.Subscriber, bool, error) {
	if s == nil || s.pool == nil {
		return webhook.Subscriber{}, false, nil
	}
	const q = `
		SELECT webhook_id, org_id
		FROM webhooks
		WHERE org_id IN (
			SELECT msp_id FROM "Organization"
			WHERE org_id = $1 AND is_active = true
		)
		  AND enabled = true
		LIMIT 1
	`
	var sub webhook.Subscriber
	err := s.pool.QueryRow(ctx, q, orgID).Scan(&sub.WebhookID, &sub.MspID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return webhook.Subscriber{}, false, nil
		}
		return webhook.Subscriber{}, false, err
	}
	return sub, true, nil
}

// InsertWebhookError logs a failed publish into webhook_events. The
// `payload` and `error` columns are JSONB; pre-encoded bytes are
// accepted from the caller.
func (s *WebhookStore) InsertWebhookError(ctx context.Context, p webhook.ErrorRow) error {
	if s == nil || s.pool == nil {
		return errors.New("webhook store: nil pool")
	}
	const q = `
		INSERT INTO webhook_events (
			timestamp, webhook_id, org_id, payload, status_code, category, error
		) VALUES (
			$1, $2, $3, $4::jsonb, $5, $6, $7::jsonb
		)
	`
	_, err := s.pool.Exec(ctx, q,
		p.Timestamp,
		p.WebhookID,
		p.OrgID,
		jsonString(p.PayloadJSON),
		p.StatusCode,
		p.Category,
		jsonString(p.ErrorJSON),
	)
	return err
}

// GetOrgDisplayName returns the org's display name. Both the alarm
// webhook builder and the schedule webhook builder need to enrich
// webhook_json with `org.name`.
//
// Returns ("", false, nil) on no rows.
func (s *WebhookStore) GetOrgDisplayName(ctx context.Context, orgID int64) (string, bool, error) {
	if s == nil || s.pool == nil {
		return "", false, nil
	}
	const q = `SELECT display_name FROM "Organization" WHERE org_id = $1 AND is_active = true`
	var name sql.NullString
	if err := s.pool.QueryRow(ctx, q, orgID).Scan(&name); err != nil {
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

// LookupWiredCarrierUpPayload retrieves the most recent
// wired.carrier-up event payload for the device. Used by the webhook
// builder for `wired.carrier-down` enrichment — the carrier-down
// webhook copies speed+duplex from the prior carrier-up so the
// consumer can show "was X Mbps, now down".
//
// Returns the raw JSONB bytes (caller decodes); nil + (false, nil)
// on no rows.
func (s *WebhookStore) LookupWiredCarrierUpPayload(ctx context.Context, deviceSerial string) ([]byte, bool, error) {
	if s == nil || s.pool == nil {
		return nil, false, nil
	}
	const q = `
		SELECT payload
		FROM events
		WHERE device_serial = $1 AND event_type = 'wired.carrier-up'
		ORDER BY timestamp DESC
		LIMIT 1
	`
	var payload []byte
	err := s.pool.QueryRow(ctx, q, deviceSerial).Scan(&payload)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return payload, true, nil
}

// timeNowFn is overridable in tests to pin the timestamp written to
// webhook_events. Production uses time.Now().UTC().
var webhookTimeNowFn = func() time.Time { return time.Now().UTC() }
