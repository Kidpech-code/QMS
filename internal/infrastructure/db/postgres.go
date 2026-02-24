// Package db provides the PostgreSQL connection pool and transaction manager.
package db

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Kidpech-code/qms/internal/domain"
)

// Config holds the PostgreSQL connection parameters.
type Config struct {
	DSN             string // e.g. "postgres://user:pass@host:5432/dbname?sslmode=disable"
	MaxConns        int32
	MinConns        int32
}

// Pool wraps pgxpool.Pool and also exposes a TxManager.
type Pool struct {
	pool *pgxpool.Pool
}

// New creates a new connection pool and verifies connectivity.
func New(ctx context.Context, cfg Config) (*Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	if cfg.MaxConns > 0 {
		poolCfg.MaxConns = cfg.MaxConns
	}
	if cfg.MinConns > 0 {
		poolCfg.MinConns = cfg.MinConns
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Pool{pool: pool}, nil
}

// Unwrap returns the underlying pgxpool.Pool for use by repositories.
func (p *Pool) Unwrap() *pgxpool.Pool { return p.pool }

// Close shuts down the connection pool.
func (p *Pool) Close() { p.pool.Close() }

// ─── TxManager implementation ─────────────────────────────────────────────────

// pgTx wraps a pgx.Tx and satisfies domain.Tx.
type pgTx struct{ tx pgx.Tx }

func (p *pgTx) unwrap() pgx.Tx { return p.tx }

// TxManager wraps Pool and implements domain.TxManager.
type TxManager struct{ pool *pgxpool.Pool }

// NewTxManager returns a new TxManager backed by pool.
func NewTxManager(p *Pool) *TxManager { return &TxManager{pool: p.pool} }

// WithTx executes fn inside a single serializable-read-committed transaction.
// The transaction is committed when fn returns nil; otherwise it is rolled back.
func (m *TxManager) WithTx(ctx context.Context, fn func(domain.Tx) error) error {
	tx, err := m.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.ReadCommitted,
		AccessMode: pgx.ReadWrite,
	})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	if err := fn(&pgTx{tx: tx}); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

// ExtractTx unwraps a domain.Tx back to pgx.Tx for repository use.
// Panics if tx is not a *pgTx – this is an internal contract violation.
func ExtractTx(tx domain.Tx) pgx.Tx {
	return tx.(*pgTx).unwrap()
}
