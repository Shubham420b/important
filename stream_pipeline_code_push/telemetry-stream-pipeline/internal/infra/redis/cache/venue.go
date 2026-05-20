package cache

import (
	"context"
	"strconv"

	infraredis "github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/redis"
)

// VenueCache reads and writes the cached venue metadata.
//
//	venue_<id> → HASH { venue_id, venue_name, state }
//
// Read sites: alerts service state-gating, notification flow venue
// lookups.
// Write sites: cache fill after a DB lookup.
//
// `state` is stored as a string in Redis; we surface it as an int
// and carry the "0=unknown/missing" convention from the connection
// and state flows.
type VenueCache struct {
	client *infraredis.Client
}

// NewVenueCache constructs the cache.
func NewVenueCache(client *infraredis.Client) *VenueCache {
	return &VenueCache{client: client}
}

// Venue is the resolved venue record.
type Venue struct {
	VenueID   int64
	VenueName string
	// State convention: 4 == "live"; alert evaluation gates on
	// this. 0 means missing / unknown.
	State int
}

// Get reads venue_<venueID>. Returns (zero, false, nil) on miss so
// callers can fall back to the DB without distinguishing redis
// errors from a cold cache.
func (c *VenueCache) Get(ctx context.Context, venueID int64) (Venue, bool, error) {
	if c == nil || c.client == nil || venueID == 0 {
		return Venue{}, false, nil
	}
	fields, hit, err := c.client.HGetAll(ctx, infraredis.VenueKey(venueID))
	if err != nil {
		return Venue{}, false, err
	}
	if !hit {
		return Venue{}, false, nil
	}
	v := Venue{VenueName: fields["venue_name"]}
	if id, err := strconv.ParseInt(fields["venue_id"], 10, 64); err == nil {
		v.VenueID = id
	} else {
		v.VenueID = venueID // fall back to caller-provided
	}
	if s, err := strconv.Atoi(fields["state"]); err == nil {
		v.State = s
	}
	return v, true, nil
}

// Set writes the venue metadata back into the cache. Used after a
// DB-fallback miss in the venue service. Empty fields are written
// as empty strings (HSET semantics) so a partial write doesn't
// remove fields the caller didn't intend to clear.
func (c *VenueCache) Set(ctx context.Context, v Venue) error {
	if c == nil || c.client == nil || v.VenueID == 0 {
		return nil
	}
	return c.client.HSetMap(ctx, infraredis.VenueKey(v.VenueID), map[string]string{
		"venue_id":   strconv.FormatInt(v.VenueID, 10),
		"venue_name": v.VenueName,
		"state":      strconv.Itoa(v.State),
	})
}
