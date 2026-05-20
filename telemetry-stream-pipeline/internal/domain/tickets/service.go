// Package tickets owns the notification flow's ticket-routing path.
//
// The ticket flow does NOT write to any DB table — it's a metadata
// SELECT (one of three queries depending on which ID is set) followed
// by a webhook publish.
package tickets

import (
	"context"
	"errors"
	"fmt"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Store is the ticket-metadata read contract. Implementation in
// internal/infra/db/store/tickets.go. Three variants of the metadata
// SELECT, picked by which ID is non-zero.
type Store interface {
	GetInfraMetadata(ctx context.Context, infraID shared.InfraID) (InfraMetadata, bool, error)
	GetVenueMetadata(ctx context.Context, venueID shared.VenueID) (VenueMetadata, bool, error)
	GetOrgMetadata(ctx context.Context, orgID shared.OrgID) (OrgMetadata, bool, error)
}

// WebhookSink is the webhook publish contract. Re-declared here so
// the tickets domain doesn't need to import the webhook package
// directly (loose coupling).
type WebhookSink interface {
	Send(ctx context.Context, orgID int64, webhookJSON []byte, eventType string) error
}

// InfraMetadata is the row returned by the infra-anchored ticket
// query.
type InfraMetadata struct {
	InfraID     shared.InfraID
	MAC         string
	Category    int // 1=AP, 2=Switch
	Name        string
	VenueID     shared.VenueID
	VenueName   string
	OrgID       shared.OrgID
	OrgName     string
	InfraType   string
}

// VenueMetadata is the row returned by the venue-anchored ticket query.
type VenueMetadata struct {
	VenueID   shared.VenueID
	VenueName string
	OrgID     shared.OrgID
	OrgName   string
}

// OrgMetadata is the row returned by the org-anchored ticket query.
type OrgMetadata struct {
	OrgID   shared.OrgID
	OrgName string
}

// Service is the public façade.
type Service struct {
	store   Store
	webhook WebhookSink
}

// NewService validates and constructs.
func NewService(store Store, webhook WebhookSink) (*Service, error) {
	if store == nil {
		return nil, errors.New("tickets: store required")
	}
	// webhook may be nil in degraded-mode tests.
	return &Service{store: store, webhook: webhook}, nil
}

// Inputs is the bundle assembled by the notification flow before
// calling Process.
type Inputs struct {
	// Required: at least one of these is non-zero. Resolution falls
	// through infra → venue → org.
	InfraID shared.InfraID
	VenueID shared.VenueID
	OrgID   shared.OrgID

	// PayloadTimestampStr is the formatted timestamp written into
	// the webhook envelope ("YYYY-MM-DD HH:MM:SS"). Pre-formatted
	// so we don't double-format.
	PayloadTimestampStr string

	// InnerPayload is the message's `payload` dict — augmented in
	// place by the build_ticket_payload step with org/venue/infra
	// blocks. We carry it as a Go map so we can mutate without
	// re-decoding.
	InnerPayload map[string]any
}

// Process runs the metadata SELECT, builds the webhook payload
// structure, and publishes via the webhook sink.
//
// Returns nil + early-exits on missing metadata (logs and returns).
func (s *Service) Process(ctx context.Context, in Inputs) error {
	if in.InnerPayload == nil {
		return errors.New("tickets: nil inner payload")
	}

	// Pick the right SELECT based on which ID is set. Order is
	// infra → venue → org.
	switch {
	case in.InfraID != 0:
		md, ok, err := s.store.GetInfraMetadata(ctx, in.InfraID)
		if err != nil {
			return fmt.Errorf("tickets: infra metadata: %w", err)
		}
		if !ok {
			return nil
		}
		applyInfraMetadata(in.InnerPayload, md)

	case in.VenueID != 0:
		md, ok, err := s.store.GetVenueMetadata(ctx, in.VenueID)
		if err != nil {
			return fmt.Errorf("tickets: venue metadata: %w", err)
		}
		if !ok {
			return nil
		}
		applyVenueMetadata(in.InnerPayload, md)

	case in.OrgID != 0:
		md, ok, err := s.store.GetOrgMetadata(ctx, in.OrgID)
		if err != nil {
			return fmt.Errorf("tickets: org metadata: %w", err)
		}
		if !ok {
			return nil
		}
		applyOrgMetadata(in.InnerPayload, md)

	default:
		// No anchor ID set — log a warning and return.
		return nil
	}

	// Build the webhook envelope. Outer shape:
	//   {type:"ticket", timestamp:<str>, payload:<inner>}
	wh := map[string]any{
		"type":      "ticket",
		"timestamp": in.PayloadTimestampStr,
		"payload":   in.InnerPayload,
	}
	body, err := gojson.Marshal(wh)
	if err != nil {
		return fmt.Errorf("tickets: encode webhook: %w", err)
	}

	if s.webhook == nil {
		return nil
	}
	return s.webhook.Send(ctx, in.OrgID.Int64(), body, "")
}

// applyInfraMetadata is the infra branch — adds org/venue/infra
// blocks to inner_payload.
func applyInfraMetadata(inner map[string]any, md InfraMetadata) {
	infraType := "switch"
	if md.Category == 1 {
		infraType = "ap"
	}
	inner["org"] = map[string]any{
		"id":   md.OrgID.Int64(),
		"name": md.OrgName,
	}
	inner["venue"] = map[string]any{
		"id":   md.VenueID.Int64(),
		"name": md.VenueName,
	}
	inner["infra"] = map[string]any{
		"id":    md.InfraID.Int64(),
		"name":  md.Name,
		"type":  infraType,
		"mac":   md.MAC,
		"model": md.InfraType,
	}
}

// applyVenueMetadata — venue branch.
func applyVenueMetadata(inner map[string]any, md VenueMetadata) {
	inner["org"] = map[string]any{
		"id":   md.OrgID.Int64(),
		"name": md.OrgName,
	}
	inner["venue"] = map[string]any{
		"id":   md.VenueID.Int64(),
		"name": md.VenueName,
	}
}

// applyOrgMetadata — org branch.
func applyOrgMetadata(inner map[string]any, md OrgMetadata) {
	inner["org"] = map[string]any{
		"id":   md.OrgID.Int64(),
		"name": md.OrgName,
	}
}
