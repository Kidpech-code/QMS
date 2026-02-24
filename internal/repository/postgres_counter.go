package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Kidpech-code/qms/internal/domain"
	"github.com/google/uuid"
)

// pgCounterRepository implements domain.CounterRepository against PostgreSQL.
type pgCounterRepository struct {
	pool *pgxpool.Pool
}

// NewPGCounterRepository returns a CounterRepository backed by pool.
func NewPGCounterRepository(pool *pgxpool.Pool) domain.CounterRepository {
	return &pgCounterRepository{pool: pool}
}

// GetByID loads a counter by primary key including its prefix subscriptions.
func (r *pgCounterRepository) GetByID(ctx context.Context, id uuid.UUID) (*domain.Counter, error) {
	const q = `
		SELECT id, name, is_active
		FROM   counters
		WHERE  id = $1`

	var c domain.Counter
	err := r.pool.QueryRow(ctx, q, id).Scan(&c.ID, &c.Name, &c.IsActive)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrCounterNotFound
		}
		return nil, fmt.Errorf("get counter by id: %w", err)
	}

	prefixes, err := r.loadPrefixes(ctx, id)
	if err != nil {
		return nil, err
	}
	c.Prefixes = prefixes
	return &c, nil
}

// ListActive returns all active counters with their prefix subscriptions.
func (r *pgCounterRepository) ListActive(ctx context.Context) ([]*domain.Counter, error) {
	const q = `
		SELECT id, name, is_active
		FROM   counters
		WHERE  is_active = true
		ORDER  BY name`

	rows, err := r.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("list active counters: %w", err)
	}
	defer rows.Close()

	var counters []*domain.Counter
	for rows.Next() {
		var c domain.Counter
		if err := rows.Scan(&c.ID, &c.Name, &c.IsActive); err != nil {
			return nil, fmt.Errorf("scan counter: %w", err)
		}
		counters = append(counters, &c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Bulk-load prefix subscriptions for all counters in one query.
	for _, c := range counters {
		c.Prefixes, err = r.loadPrefixes(ctx, c.ID)
		if err != nil {
			return nil, err
		}
	}
	return counters, nil
}

func (r *pgCounterRepository) loadPrefixes(ctx context.Context, counterID uuid.UUID) ([]string, error) {
	const q = `
		SELECT prefix
		FROM   counter_prefixes
		WHERE  counter_id = $1
		ORDER  BY prefix`

	rows, err := r.pool.Query(ctx, q, counterID)
	if err != nil {
		return nil, fmt.Errorf("load counter prefixes: %w", err)
	}
	defer rows.Close()

	var prefixes []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, fmt.Errorf("scan counter prefix: %w", err)
		}
		prefixes = append(prefixes, p)
	}
	return prefixes, rows.Err()
}
