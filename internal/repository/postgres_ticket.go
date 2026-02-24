// Package repository provides PostgreSQL-backed implementations of the domain
// repository interfaces.
package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Kidpech-code/qms/internal/domain"
	infradb "github.com/Kidpech-code/qms/internal/infrastructure/db"
	"github.com/google/uuid"
)

// pgTicketRepository implements domain.TicketRepository against PostgreSQL.
type pgTicketRepository struct {
	pool *pgxpool.Pool
}

// NewPGTicketRepository returns a production-ready TicketRepository.
func NewPGTicketRepository(pool *pgxpool.Pool) domain.TicketRepository {
	return &pgTicketRepository{pool: pool}
}

// ─── CreateTicket ─────────────────────────────────────────────────────────────

// CreateTicket inserts a new ticket row outside of any caller-managed
// transaction.  Ticket issuance is a low-contention write; it does not need
// the distributed-lock machinery required by CallNext.
func (r *pgTicketRepository) CreateTicket(ctx context.Context, t *domain.Ticket) error {
	const q = `
		INSERT INTO tickets
			(id, ticket_no, prefix, is_vip, status, created_at)
		VALUES
			($1, $2, $3, $4, $5, $6)`

	_, err := r.pool.Exec(ctx, q,
		t.ID, t.TicketNo, t.Prefix, t.IsVIP, string(t.Status), t.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("create ticket: %w", err)
	}
	return nil
}

// ─── GetNextTicket ────────────────────────────────────────────────────────────

// GetNextTicket selects the single highest-priority WAITING ticket for prefix.
//
// Design choices – preventing race conditions:
//
//  1. SELECT … FOR UPDATE SKIP LOCKED ensures that exactly one concurrent
//     goroutine / database session can own the row at a time.  Any competing
//     transaction that arrives while the row is locked will simply skip it and
//     move on to the next available row – no blocking, no deadlocks.
//
//  2. VIP tickets are sorted first (is_vip DESC) so they bypass ordinary
//     customers within the same prefix, satisfying the VIP-bypass requirement.
//
//  3. Within the same VIP tier, tickets are ordered by created_at ASC
//     (FIFO / fair ordering).
//
//  4. LIMIT 1 ensures only one row is returned and locked per invocation.
//
// This function MUST be called within a transaction obtained via TxManager so
// that the FOR UPDATE lock is held until both the ticket update and event
// insert are committed atomically.
func (r *pgTicketRepository) GetNextTicket(ctx context.Context, tx domain.Tx, prefix string) (*domain.Ticket, error) {
	const q = `
		SELECT id, ticket_no, prefix, is_vip, status,
		       counter_id, teller_id,
		       created_at, called_at, served_at, completed_at
		FROM   tickets
		WHERE  status = 'WAITING'
		  AND  prefix = $1
		ORDER  BY is_vip DESC, created_at ASC
		LIMIT  1
		FOR UPDATE SKIP LOCKED`

	pgTx := infradb.ExtractTx(tx)
	row := pgTx.QueryRow(ctx, q, prefix)
	return scanTicket(row)
}

// ─── UpdateTicket ─────────────────────────────────────────────────────────────

// UpdateTicket persists all mutable fields of an existing ticket.  It MUST be
// called inside the same transaction as GetNextTicket so the state update and
// the audit-log event are written atomically (all-or-nothing).
func (r *pgTicketRepository) UpdateTicket(ctx context.Context, tx domain.Tx, t *domain.Ticket) error {
	const q = `
		UPDATE tickets SET
			status       = $2,
			counter_id   = $3,
			teller_id    = $4,
			called_at    = $5,
			served_at    = $6,
			completed_at = $7
		WHERE id = $1`

	pgTx := infradb.ExtractTx(tx)
	_, err := pgTx.Exec(ctx, q,
		t.ID,
		string(t.Status),
		t.CounterID,
		t.TellerID,
		t.CalledAt,
		t.ServedAt,
		t.CompletedAt,
	)
	if err != nil {
		return fmt.Errorf("update ticket: %w", err)
	}
	return nil
}

// ─── InsertTicketEvent ────────────────────────────────────────────────────────

// InsertTicketEvent appends a new row to ticket_events inside the caller's
// transaction.  This guarantees the audit log and ticket state are always in
// sync – if the commit fails, both writes are rolled back together.
//
// DurationSeconds is computed here from the previous event's occurred_at so
// that BI/KPI queries never need to join across multiple rows at query time.
func (r *pgTicketRepository) InsertTicketEvent(ctx context.Context, tx domain.Tx, e *domain.TicketEvent) error {
	const q = `
		INSERT INTO ticket_events
			(id, ticket_id, from_status, to_status,
			 counter_id, teller_id, duration_seconds, notes, occurred_at)
		VALUES
			($1, $2, $3, $4, $5, $6, $7, $8, $9)`

	pgTx := infradb.ExtractTx(tx)
	_, err := pgTx.Exec(ctx, q,
		e.ID,
		e.TicketID,
		string(e.FromStatus),
		string(e.ToStatus),
		e.CounterID,
		e.TellerID,
		e.DurationSeconds,
		e.Notes,
		e.OccurredAt,
	)
	if err != nil {
		return fmt.Errorf("insert ticket event: %w", err)
	}
	return nil
}

// ─── GetTicketByID ────────────────────────────────────────────────────────────

func (r *pgTicketRepository) GetTicketByID(ctx context.Context, id uuid.UUID) (*domain.Ticket, error) {
	const q = `
		SELECT id, ticket_no, prefix, is_vip, status,
		       counter_id, teller_id,
		       created_at, called_at, served_at, completed_at
		FROM   tickets
		WHERE  id = $1`

	row := r.pool.QueryRow(ctx, q, id)
	t, err := scanTicket(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrTicketNotFound
		}
		return nil, err
	}
	return t, nil
}

// ─── GetLastEventTime ─────────────────────────────────────────────────────────

// GetLastEventTime returns the occurred_at of the most recent ticket_events row
// where to_status = fromStatus.  This lets the use case calculate how many
// seconds the ticket spent in its previous state.
func (r *pgTicketRepository) GetLastEventTime(ctx context.Context, ticketID uuid.UUID, fromStatus domain.TicketStatus) (*time.Time, error) {
	const q = `
		SELECT occurred_at
		FROM   ticket_events
		WHERE  ticket_id  = $1
		  AND  to_status  = $2
		ORDER  BY occurred_at DESC
		LIMIT  1`

	var t time.Time
	err := r.pool.QueryRow(ctx, q, ticketID, string(fromStatus)).Scan(&t)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil // no prior event – first transition
		}
		return nil, fmt.Errorf("get last event time: %w", err)
	}
	return &t, nil
}

// ─── ListWaitingByPrefix ──────────────────────────────────────────────────────

func (r *pgTicketRepository) ListWaitingByPrefix(ctx context.Context, prefix string) ([]*domain.Ticket, error) {
	const q = `
		SELECT id, ticket_no, prefix, is_vip, status,
		       counter_id, teller_id,
		       created_at, called_at, served_at, completed_at
		FROM   tickets
		WHERE  status = 'WAITING'
		  AND  prefix = $1
		ORDER  BY is_vip DESC, created_at ASC`

	rows, err := r.pool.Query(ctx, q, prefix)
	if err != nil {
		return nil, fmt.Errorf("list waiting by prefix: %w", err)
	}
	defer rows.Close()

	var tickets []*domain.Ticket
	for rows.Next() {
		t, err := scanTicket(rows)
		if err != nil {
			return nil, err
		}
		tickets = append(tickets, t)
	}
	return tickets, rows.Err()
}

// ─── helpers ──────────────────────────────────────────────────────────────────

// scanTicket is a single-place scanner for any row that returns the ticket
// column projection used throughout this file.
func scanTicket(row pgx.Row) (*domain.Ticket, error) {
	var t domain.Ticket
	var status string
	err := row.Scan(
		&t.ID, &t.TicketNo, &t.Prefix, &t.IsVIP, &status,
		&t.CounterID, &t.TellerID,
		&t.CreatedAt, &t.CalledAt, &t.ServedAt, &t.CompletedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrTicketNotFound
		}
		return nil, fmt.Errorf("scan ticket: %w", err)
	}
	t.Status = domain.TicketStatus(status)
	return &t, nil
}
