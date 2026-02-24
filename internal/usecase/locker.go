// Package usecase provides a redislock-backed Locker adapter.
package usecase

import (
	"context"
	"time"

	"github.com/bsm/redislock"
	"github.com/redis/go-redis/v9"
)

const defaultLockTTL = 5 * time.Second

// redisLocker adapts bsm/redislock to the Locker interface.
type redisLocker struct {
	locker *redislock.Client
}

// NewRedisLocker returns a Locker backed by the given redis.Client.
func NewRedisLocker(rdb *redis.Client) Locker {
	return &redisLocker{locker: redislock.New(rdb)}
}

// Lock acquires a distributed lock for key with a 5-second TTL.
// It retries up to 5 times with linear back-off before returning an error.
func (l *redisLocker) Lock(ctx context.Context, key string) (func(), error) {
	lock, err := l.locker.Obtain(ctx, key, defaultLockTTL, &redislock.Options{
		RetryStrategy: redislock.LimitRetry(redislock.LinearBackoff(50*time.Millisecond), 5),
	})
	if err != nil {
		return nil, err
	}
	release := func() {
		_ = lock.Release(context.Background())
	}
	return release, nil
}
