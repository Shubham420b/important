package cache

import (
	"context"

	infraredis "github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/redis"
)

// IdentityCache reads identity metadata an external auth service
// writes into Redis. The notification flow uses it to hydrate
// `email` / `user_name` placeholders in cloud-event templates.
//
// The cache is read-only on the pipeline side — we never write the
// keys. Two key shapes:
//
//	identity:<uuid>       → HASH {email, user_name}     (UUID identity_id)
//	api_key:<numeric_id>  → HASH {user_name}            (digit-only id; email is forced nil)
//
// The predicate treats any non-digit string as a UUID. We avoid
// stricter validation because malformed inputs that don't match
// either form should still resolve to a "no email / no user_name"
// record without erroring.
type IdentityCache struct {
	client *infraredis.Client
}

// NewIdentityCache constructs the cache.
func NewIdentityCache(client *infraredis.Client) *IdentityCache {
	return &IdentityCache{client: client}
}

// Identity is the resolved identity record. Both fields can be empty;
// callers should treat that as "no user info available".
type Identity struct {
	Email    string
	UserName string
}

// Lookup resolves the identity record. Empty identityID returns a
// zero Identity. On Redis errors we degrade to an empty record so a
// transient Redis outage doesn't poison the event flow.
func (c *IdentityCache) Lookup(ctx context.Context, identityID string) (Identity, error) {
	if c == nil || c.client == nil || identityID == "" {
		return Identity{}, nil
	}

	if isAllDigits(identityID) {
		// API-key path: HGETALL api_key:<id>, return {email:"",
		// user_name:user_data.user_name}.
		key := infraredis.APIKeyKey(identityID)
		fields, _, err := c.client.HGetAll(ctx, key)
		if err != nil {
			return Identity{}, err
		}
		return Identity{UserName: fields["user_name"]}, nil
	}

	// UUID path: HGETALL identity:<uuid>. Both fields read.
	key := infraredis.IdentityKey(identityID)
	fields, _, err := c.client.HGetAll(ctx, key)
	if err != nil {
		return Identity{}, err
	}
	return Identity{
		Email:    fields["email"],
		UserName: fields["user_name"],
	}, nil
}

// isAllDigits reports whether every byte in s is an ASCII digit.
// Empty string returns false (Lookup short-circuits on empty too).
func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

