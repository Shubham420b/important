// Package webhook owns the webhook-publish path used by the
// notification, alerts, and tickets flows. Public surface:
//
//	Service.Send(ctx, orgID, webhookJSON, eventType)
//
// Orchestration:
//
//  1. Resolve the webhook subscriber row for the org (joins to msp_id).
//     No subscriber → silent return.
//  2. Reserve a slot in the per-msp queue counter (Redis INCR).
//     Over-cap → insert an error row into webhook_events instead of
//     publishing.
//  3. Publish to WEBHOOK_TOPIC keyed by msp_id with the standard
//     {id, message:{category, data:{org_id, msp_id, webhook_json,
//     event_type}}} envelope.
//
// Callers (alerts service, tickets service, events service, IP-change
// emitter) build the inner webhook_json themselves — this package
// only owns the gating + envelope wrapping. Each caller has its own
// builder; Send is pure transport.
package webhook

import (
	"context"
	"errors"
	"fmt"
	"time"

	gojson "github.com/goccy/go-json"
)

// jsonDecode is a tiny indirection so callers in this file don't
// need to know which JSON library we use. Errors are silenced — the
// callers (extractErrorRowFields) treat decode failures as "absent"
// and fall back to zero values.
func jsonDecode(data []byte, dst any) error {
	return gojson.Unmarshal(data, dst)
}

// Store is the persistence contract. Implementation lives in
// internal/infra/db/store/webhook.go and owns every SQL string that
// touches webhook-related tables.
type Store interface {
	// LookupForOrg returns the first enabled webhook subscriber row
	// whose org_id matches the org's msp_id. (false, nil) on no
	// rows — the publish path silently skips.
	LookupForOrg(ctx context.Context, orgID int64) (Subscriber, bool, error)

	// InsertWebhookError records a publish suppression in the
	// webhook_events table. Used when the queue counter is at cap.
	InsertWebhookError(ctx context.Context, p ErrorRow) error

	// GetOrgDisplayName resolves the org's display name. Used by the
	// alarm-webhook builder which injects org.name into the inner
	// payload before publishing.
	GetOrgDisplayName(ctx context.Context, orgID int64) (string, bool, error)

	// LookupWiredCarrierUpPayload returns the most recent
	// wired.carrier-up event payload for a device — used for
	// carrier-down enrichment.
	LookupWiredCarrierUpPayload(ctx context.Context, deviceSerial string) ([]byte, bool, error)
}

// QueueCounter is the per-msp queue-depth gate. Implementation lives
// in internal/infra/redis/cache/webhook_queue.go.
type QueueCounter interface {
	// Reserve atomically increments the per-msp counter and returns
	// (depth, ok, err). When ok=false the caller MUST NOT publish to
	// Kafka and SHOULD insert an error row via Store.InsertWebhookError.
	Reserve(ctx context.Context, mspID int64) (int64, bool, error)
	// Cap returns the configured cap (default 1000).
	Cap() int64
}

// Publisher abstracts the Kafka producer so the domain stays free of
// confluent-kafka-go imports. Implementation in
// internal/transport/delivery/webhook.go.
type Publisher interface {
	// Publish emits the wrapped envelope. Key is the msp_id.
	Publish(ctx context.Context, env Envelope) error
}

// Subscriber is the row read from the webhooks table.
type Subscriber struct {
	WebhookID int64
	// MspID is the org_id column on webhooks (which holds the msp_id
	// for the consumer's parent org).
	MspID int64
}

// Envelope is what gets published to Kafka.
//
//	{
//	  "id": "unknown",
//	  "message": {
//	    "category": "send-webhook",   // WEBHOOK_PAYLOAD_CATEGORY
//	    "data": {
//	      "org_id":       <int>,
//	      "msp_id":       <int>,
//	      "webhook_json": <object>,   // caller-provided inner payload
//	      "event_type":   "<string>"
//	    }
//	  }
//	}
//
// The encoder in transport/delivery/webhook.go renders this verbatim;
// the field order is preserved so downstream consumers parse cleanly.
type Envelope struct {
	OrgID       int64
	MspID       int64
	EventType   string
	WebhookJSON []byte // pre-encoded inner JSON; treated as raw JSON value
}

// ErrorRow captures the columns for the webhook_events INSERT used
// when the queue is at cap.
type ErrorRow struct {
	Timestamp   time.Time
	WebhookID   int64
	OrgID       int64
	PayloadJSON []byte // the would-be webhook_json (full inner JSON)
	StatusCode  int
	Category    string // webhook_json["type"] — "alarm" / "event" / "ticket" / "command"
	ErrorJSON   []byte
}

// Service is the public façade.
type Service struct {
	store     Store
	queue     QueueCounter
	publisher Publisher
}

// NewService validates and wires.
func NewService(store Store, queue QueueCounter, publisher Publisher) (*Service, error) {
	if store == nil {
		return nil, errors.New("webhook: store required")
	}
	if publisher == nil {
		return nil, errors.New("webhook: publisher required")
	}
	// queue is allowed to be nil — degrades to "no cap" (used in
	// tests; production wires a Redis-backed counter).
	return &Service{store: store, queue: queue, publisher: publisher}, nil
}

// Send publishes one webhook. The webhookJSON argument is the inner
// payload (e.g. the alarm json with type/timestamp/payload). It is
// passed through unchanged — encoding is the caller's responsibility.
func (s *Service) Send(ctx context.Context, orgID int64, webhookJSON []byte, eventType string) error {
	if len(webhookJSON) == 0 {
		return errors.New("webhook: empty webhook_json")
	}

	sub, ok, err := s.store.LookupForOrg(ctx, orgID)
	if err != nil {
		return fmt.Errorf("webhook: lookup subscriber: %w", err)
	}
	if !ok {
		// No subscriber wired up — log and return. Not an error.
		return nil
	}

	// Reserve a slot in the queue. nil queue = no gate (test mode).
	if s.queue != nil {
		_, allowed, err := s.queue.Reserve(ctx, sub.MspID)
		if err != nil {
			return fmt.Errorf("webhook: reserve queue slot: %w", err)
		}
		if !allowed {
			return s.recordCapExceeded(ctx, sub, webhookJSON)
		}
	}

	return s.publisher.Publish(ctx, Envelope{
		OrgID:       orgID,
		MspID:       sub.MspID,
		EventType:   eventType,
		WebhookJSON: webhookJSON,
	})
}

// LookupOrgDisplayName proxies to the store. Exposed so the alerts /
// tickets / events callers can enrich their webhook_json with org.name
// without re-importing the store.
func (s *Service) LookupOrgDisplayName(ctx context.Context, orgID int64) (string, error) {
	v, _, err := s.store.GetOrgDisplayName(ctx, orgID)
	return v, err
}

// LookupWiredCarrierUpPayload — same proxy for the wired.carrier-down
// enrichment path.
func (s *Service) LookupWiredCarrierUpPayload(ctx context.Context, deviceSerial string) ([]byte, error) {
	v, _, err := s.store.LookupWiredCarrierUpPayload(ctx, deviceSerial)
	return v, err
}

// recordCapExceeded inserts the error row used when the queue is full.
//
// The error row's columns:
//   - timestamp = webhook_json.timestamp (the pre-formatted string
//     the caller already built)
//   - org_id    = webhook_json.payload.org.id (the inner-content
//     org id, NOT the msp_id; downstream filters key on this)
//   - category  = webhook_json.type ("alarm"|"event"|"ticket"|"command")
//   - status_code = 888 (sentinel for queue-full)
//
// We extract from the raw JSON rather than carrying the fields
// through the Service signature because the caller already built
// the inner JSON.
func (s *Service) recordCapExceeded(ctx context.Context, sub Subscriber, webhookJSON []byte) error {
	tsStr, orgID, category := extractErrorRowFields(webhookJSON)

	// pgx wants a time.Time, so we parse the timestamp string back.
	// Fallback to time.Now when parsing fails (defensive — the
	// caller's webhook_json was either malformed or missing the
	// field; either way we still want the error row inserted).
	var ts time.Time
	if tsStr != "" {
		if t, err := time.Parse("2006-01-02 15:04:05", tsStr); err == nil {
			ts = t
		} else if t, err := time.Parse(time.RFC3339Nano, tsStr); err == nil {
			ts = t
		}
	}
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	rowOrgID := orgID
	if rowOrgID == 0 {
		rowOrgID = sub.MspID // last-resort fallback
	}

	return s.store.InsertWebhookError(ctx, ErrorRow{
		Timestamp:   ts,
		WebhookID:   sub.WebhookID,
		OrgID:       rowOrgID,
		PayloadJSON: webhookJSON,
		StatusCode:  888,
		Category:    category,
		ErrorJSON:   []byte(`{"error":{"statusCode":888,"message":"Webhook queue limit reached"}}`),
	})
}

// extractErrorRowFields pulls the three webhook_json fields the
// error row insert needs (timestamp, payload.org.id, type). Returns
// zero values for any field that isn't a string / int / present.
//
// We use the stdlib json decoder rather than fishing through the
// gojson.RawMessage to keep the error path simple — failure here is
// already best-effort.
func extractErrorRowFields(webhookJSON []byte) (timestamp string, orgID int64, category string) {
	type orgBlock struct {
		ID int64 `json:"id"`
	}
	type payloadBlock struct {
		Org orgBlock `json:"org"`
	}
	var wj struct {
		Type      string       `json:"type"`
		Timestamp string       `json:"timestamp"`
		Payload   payloadBlock `json:"payload"`
	}
	_ = jsonDecode(webhookJSON, &wj)
	return wj.Timestamp, wj.Payload.Org.ID, wj.Type
}
