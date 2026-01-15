// Package dedup implements event-ID deduplication on Redis using SET NX with
// a TTL, so that the memory used per event is bounded in time.
package dedup

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultPrefix is the key namespace for dedup entries.
const DefaultPrefix = "dedup:"

// Redis reserves event IDs as keys with a TTL.
type Redis struct {
	c      redis.UniversalClient
	ttl    time.Duration
	prefix string
}

// New returns a deduper on c. ttl bounds how long an ID is remembered; an
// empty prefix uses DefaultPrefix.
func New(c redis.UniversalClient, ttl time.Duration, prefix string) *Redis {
	if prefix == "" {
		prefix = DefaultPrefix
	}
	return &Redis{c: c, ttl: ttl, prefix: prefix}
}

// Reserve runs SET NX EX for every id in one pipeline. fresh[i] is true when
// ids[i] was not present before this call.
func (r *Redis) Reserve(ctx context.Context, ids []string) ([]bool, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	pipe := r.c.Pipeline()
	cmds := make([]*redis.BoolCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.SetNX(ctx, r.prefix+id, "1", r.ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("redis SET NX pipeline: %w", err)
	}
	fresh := make([]bool, len(ids))
	for i, cmd := range cmds {
		fresh[i] = cmd.Val()
	}
	return fresh, nil
}

// Release deletes the keys for ids.
func (r *Redis) Release(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = r.prefix + id
	}
	if err := r.c.Del(ctx, keys...).Err(); err != nil {
		return fmt.Errorf("redis DEL: %w", err)
	}
	return nil
}

// Ping checks the connection, for /healthz.
func (r *Redis) Ping(ctx context.Context) error {
	if err := r.c.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis: %w", err)
	}
	return nil
}
