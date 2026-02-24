// Package cache provides the Redis client and a distributed lock helper.
package cache

import (
	"context"
	"fmt"
	"time"

	"github.com/bsm/redislock"
	"github.com/redis/go-redis/v9"
)

// Config holds the Redis connection parameters.
type Config struct {
	Addr     string // e.g. "localhost:6379"
	Password string
	DB       int
}

// Client wraps redis.Client and exposes a distributed-lock helper.
type Client struct {
	rdb    *redis.Client
	locker *redislock.Client
}

// New creates a new Redis client and verifies connectivity.
func New(ctx context.Context, cfg Config) (*Client, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})
	if _, err := rdb.Ping(ctx).Result(); err != nil {
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	locker := redislock.New(rdb)
	return &Client{rdb: rdb, locker: locker}, nil
}

// Unwrap returns the underlying redis.Client.
func (c *Client) Unwrap() *redis.Client { return c.rdb }

// Close shuts down the Redis connection.
func (c *Client) Close() error { return c.rdb.Close() }

// AcquireLock acquires a Redis distributed lock for the given key.
// ttl controls how long the lock is held before automatic expiry.
// Returns the lock and a release function.
func (c *Client) AcquireLock(ctx context.Context, key string, ttl time.Duration) (*redislock.Lock, error) {
	lock, err := c.locker.Obtain(ctx, key, ttl, &redislock.Options{
		RetryStrategy: redislock.LimitRetry(redislock.LinearBackoff(50*time.Millisecond), 5),
	})
	if err != nil {
		return nil, fmt.Errorf("acquire lock %q: %w", key, err)
	}
	return lock, nil
}
