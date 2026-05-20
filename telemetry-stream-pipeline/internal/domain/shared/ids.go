package shared

// Strongly-typed IDs prevent accidental cross-wiring (e.g. assigning
// an OrgID where a VenueID is expected). All map to int64 in the DB.

type (
	OrgID         int64
	VenueID       int64
	InfraID       int64
	ShardID       int64
	SiteVenueID   int64
	ParentVenueID int64
	ParentOrgID   int64
	MspID         int64
	OrgTypeID     int64
	InfraTypeID   int64
)

// Int64 helpers — used by SQL drivers and JSON marshalers.
func (o OrgID) Int64() int64       { return int64(o) }
func (v VenueID) Int64() int64     { return int64(v) }
func (i InfraID) Int64() int64     { return int64(i) }
func (s ShardID) Int64() int64     { return int64(s) }
func (s SiteVenueID) Int64() int64 { return int64(s) }
