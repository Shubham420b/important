package redis

import (
	"context"
	"errors"

	"github.com/redis/go-redis/v9"
)

// HGetAll fetches every field of a hash. Returns nil (no error) when
// the key does not exist; callers can distinguish miss from
// cache-populated-but-empty via the boolean second return.
//
// This wrapper exists so the rest of the codebase doesn't import
// go-redis directly for the most common cache-aside lookup.
func (c *Client) HGetAll(ctx context.Context, key string) (map[string]string, bool, error) {
	res, err := c.Client.HGetAll(ctx, key).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if len(res) == 0 {
		return nil, false, nil
	}
	return res, true, nil
}

// HSet writes one or more field/value pairs into a hash. Pairs are
// passed as key, value, key, value (matching go-redis's variadic API).
func (c *Client) HSet(ctx context.Context, key string, kv ...any) error {
	if len(kv) == 0 {
		return nil
	}
	return c.Client.HSet(ctx, key, kv...).Err()
}

// HSetMap is a typed wrapper around HSet for the common case of
// "write this whole map". Empty maps are a no-op.
func (c *Client) HSetMap(ctx context.Context, key string, fields map[string]string) error {
	if len(fields) == 0 {
		return nil
	}
	return c.Client.HSet(ctx, key, fields).Err()
}

// HSetField is a single-field hash write. Equivalent to
// redis-cli HSET key field value.
func (c *Client) HSetField(ctx context.Context, key, field, value string) error {
	return c.Client.HSet(ctx, key, field, value).Err()
}

// HGetField retrieves one hash field. Returns ("", false, nil) on miss.
func (c *Client) HGetField(ctx context.Context, key, field string) (string, bool, error) {
	v, err := c.Client.HGet(ctx, key, field).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", false, nil
		}
		return "", false, err
	}
	return v, true, nil
}

// IncrBy atomically increments a counter. Used by the webhook queue
// depth tracker.
func (c *Client) IncrBy(ctx context.Context, key string, n int64) (int64, error) {
	return c.Client.IncrBy(ctx, key, n).Result()
}
