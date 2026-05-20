// Package flows holds per-topic Processor implementations: parsing
// of the inbound Kafka payload and orchestration of the domain
// service. Each flow file registers itself with the pipeline router
// during application wiring.
package flows

import (
	"encoding/json"
	"fmt"

	gjson "github.com/tidwall/gjson"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// CGW envelopes carry the cloud-header as a JSON string, not as a
// nested object. The header may also be absent (especially on
// cloud_*_mark variants when produced from older controllers). We
// return nil for missing/empty headers; callers treat that as "no
// overlay" rather than failing.
//
// Field names:
//
//	shasta-org             → OrgID
//	shasta-venue           → VenueID
//	shasta-infra           → InfraID (note: maps to infra_item_id)
//	shasta-infra-category  → InfraCategory (1=AP, 2=Switch)
//	shasta-site-venue      → SiteVenueID

type cloudHeaderRaw struct {
	Org           json.Number `json:"shasta-org,omitempty"`
	Venue         json.Number `json:"shasta-venue,omitempty"`
	Infra         json.Number `json:"shasta-infra,omitempty"`
	InfraCategory json.Number `json:"shasta-infra-category,omitempty"`
	SiteVenue     json.Number `json:"shasta-site-venue,omitempty"`
}

// parseCloudHeader handles the two CGW shapes seen in production:
//
//  1. cloud-header is a string field whose value is JSON.
//  2. cloud-header is a nested object directly.
//
// We look up the field via gjson first to dispatch on type without
// fully unmarshalling the outer envelope.
func parseCloudHeader(raw []byte) (*infrastructure.CloudHeader, error) {
	res := gjson.GetBytes(raw, "cloud-header")
	if !res.Exists() {
		return nil, nil
	}
	var jsonBytes []byte
	switch res.Type {
	case gjson.String:
		jsonBytes = []byte(res.Str)
		if len(jsonBytes) == 0 {
			return nil, nil
		}
	case gjson.JSON:
		// Object form — re-render to bytes for json.Unmarshal.
		jsonBytes = []byte(res.Raw)
	case gjson.Null:
		return nil, nil
	default:
		return nil, fmt.Errorf("cloud-header: unsupported type %v", res.Type)
	}

	var raw2 cloudHeaderRaw
	dec := json.NewDecoder(bytesReader(jsonBytes))
	dec.UseNumber()
	if err := dec.Decode(&raw2); err != nil {
		return nil, fmt.Errorf("cloud-header: decode: %w", err)
	}
	return raw2.toTyped()
}

func (h cloudHeaderRaw) toTyped() (*infrastructure.CloudHeader, error) {
	out := &infrastructure.CloudHeader{}
	any := false
	if h.Org != "" {
		v, err := h.Org.Int64()
		if err != nil {
			return nil, fmt.Errorf("cloud-header: shasta-org: %w", err)
		}
		o := shared.OrgID(v)
		out.OrgID = &o
		any = true
	}
	if h.Venue != "" {
		v, err := h.Venue.Int64()
		if err != nil {
			return nil, fmt.Errorf("cloud-header: shasta-venue: %w", err)
		}
		ven := shared.VenueID(v)
		out.VenueID = &ven
		any = true
	}
	if h.Infra != "" {
		v, err := h.Infra.Int64()
		if err != nil {
			return nil, fmt.Errorf("cloud-header: shasta-infra: %w", err)
		}
		i := shared.InfraID(v)
		out.InfraID = &i
		any = true
	}
	if h.InfraCategory != "" {
		v, err := h.InfraCategory.Int64()
		if err != nil {
			return nil, fmt.Errorf("cloud-header: shasta-infra-category: %w", err)
		}
		c := int(v)
		out.InfraCategory = &c
		any = true
	}
	if h.SiteVenue != "" {
		v, err := h.SiteVenue.Int64()
		if err != nil {
			return nil, fmt.Errorf("cloud-header: shasta-site-venue: %w", err)
		}
		s := shared.SiteVenueID(v)
		out.SiteVenueID = &s
		any = true
	}
	if !any {
		return nil, nil
	}
	return out, nil
}
