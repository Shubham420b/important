// Package infrastructure exposes the cross-flow lookup that every
// topic processor uses to resolve a MAC into org/venue/infra context.
//
// Cache semantics:
//   - Hash key "<device_serial>" stores stable metadata.
//   - Hash key "<device_serial>_stats" stores mutable per-device state
//     (currently only used by the connection flow; readers in other
//     flows treat absence as null).
//   - Cloud-header values, when present on an inbound message,
//     OVERRIDE cached metadata for org_id/venue_id/infra_id/
//     infra_category/site_venue_id. This is critical for hand-off
//     scenarios where the cache has not yet been refreshed.
package infrastructure

import (
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Infrastructure represents the metadata cached for a single MAC.
type Infrastructure struct {
	OrgID         shared.OrgID
	VenueID       shared.VenueID
	InfraID       shared.InfraID
	DeviceSerial  shared.MAC
	InfraName     string
	InfraSerial   string
	InfraCategory int    // 1=AP, 2=Switch
	InfraTypeID   shared.InfraTypeID
	InfraType     string
	OrgName       string
	VenueName     string
	OrgTypeID     shared.OrgTypeID
	Enabled       bool
	IsStale       bool
	IsRealInfra   bool

	ParentOrgID   shared.ParentOrgID
	ParentVenueID shared.ParentVenueID
	SiteVenueID   shared.SiteVenueID
	MspID         shared.MspID

	// VenueState mirrors the integer state machine "Venue".state in
	// production Aurora. State == 4 means "live"; alert evaluation
	// only fires for live venues.
	VenueState int
}

// Stats represents the mutable "{mac}_stats" hash. Writers populate
// only the fields they own; readers tolerate missing fields.
type Stats struct {
	InfraStatus    string // "connected" | "disconnected" | ""
	DhcpVSI        string
	PublicIP       string
	RebootReason   string

	// UEList is a JSON-encoded list of currently-associated user
	// equipment. Cleared to "[]" on disconnect so downstream
	// consumers don't see phantom clients on a downed device.
	// Empty string means "do not write" (HSET semantics).
	UEList string
}

// CloudHeader is the typed form of the cloud-header envelope sent in
// every CGW payload. Fields use pointer types so we can distinguish
// "absent" from "zero".
type CloudHeader struct {
	OrgID         *shared.OrgID
	VenueID       *shared.VenueID
	InfraID       *shared.InfraID
	InfraCategory *int
	SiteVenueID   *shared.SiteVenueID
}

// Context is the composite result returned by Service.GetContext.
// Flow code reads this struct directly without hitting the cache or
// DB again.
type Context struct {
	Infra Infrastructure
	Stats Stats
}

// ApplyCloudHeader overrides the cached metadata fields with values
// from the cloud-header, but only when the header field is non-nil.
func (c *Context) ApplyCloudHeader(h *CloudHeader) {
	if h == nil {
		return
	}
	if h.OrgID != nil {
		c.Infra.OrgID = *h.OrgID
	}
	if h.VenueID != nil {
		c.Infra.VenueID = *h.VenueID
	}
	if h.InfraID != nil {
		c.Infra.InfraID = *h.InfraID
	}
	if h.InfraCategory != nil {
		c.Infra.InfraCategory = *h.InfraCategory
	}
	if h.SiteVenueID != nil {
		c.Infra.SiteVenueID = *h.SiteVenueID
	}
}
