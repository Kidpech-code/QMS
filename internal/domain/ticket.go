// Package domain contains core business entities, state machine rules, and
// repository/use-case interfaces for the Queue Management System.
package domain

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// ─── Ticket Status ────────────────────────────────────────────────────────────

// TicketStatus represents the lifecycle state of a ticket.
type TicketStatus string

const (
	StatusWaiting     TicketStatus = "WAITING"
	StatusCalling     TicketStatus = "CALLING"
	StatusServing     TicketStatus = "SERVING"
	StatusCompleted   TicketStatus = "COMPLETED"
	StatusNoShow      TicketStatus = "NO_SHOW"
	StatusHold        TicketStatus = "HOLD"
	StatusTransferred TicketStatus = "TRANSFERRED"
)

// validTransitions defines the allowed state machine transitions.
var validTransitions = map[TicketStatus][]TicketStatus{
	StatusWaiting:  {StatusCalling},
	StatusCalling:  {StatusServing, StatusNoShow},
	StatusServing:  {StatusCompleted, StatusNoShow, StatusHold, StatusTransferred},
	StatusHold:     {StatusWaiting, StatusServing},
	StatusCompleted:   {},
	StatusNoShow:      {},
	StatusTransferred: {},
}

// CanTransitionTo returns true when the transition from the current status to
// next is permitted by the state machine.
func (s TicketStatus) CanTransitionTo(next TicketStatus) bool {
	allowed, ok := validTransitions[s]
	if !ok {
		return false
	}
	for _, a := range allowed {
		if a == next {
			return true
		}
	}
	return false
}

// ─── Ticket ───────────────────────────────────────────────────────────────────

// Ticket is the aggregate root for a customer's queue position.
type Ticket struct {
	ID          uuid.UUID
	TicketNo    string       // e.g. "A001", "V003"
	Prefix      string       // routing prefix: "A", "B", "V", …
	IsVIP       bool
	Status      TicketStatus
	CounterID   *uuid.UUID   // assigned when CALLING/SERVING
	TellerID    *uuid.UUID   // assigned when CALLING/SERVING
	CreatedAt   time.Time
	CalledAt    *time.Time
	ServedAt    *time.Time
	CompletedAt *time.Time
}

// Validate ensures the ticket has the minimum required data.
func (t *Ticket) Validate() error {
	if t.Prefix == "" {
		return fmt.Errorf("ticket prefix must not be empty")
	}
	if t.TicketNo == "" {
		return fmt.Errorf("ticket number must not be empty")
	}
	return nil
}

// ─── TicketEvent (Audit / Event-Sourcing Log) ─────────────────────────────────

// TicketEvent records every state transition for audit and KPI purposes.
// DurationSeconds is the number of seconds the ticket spent in FromStatus.
type TicketEvent struct {
	ID              uuid.UUID
	TicketID        uuid.UUID
	FromStatus      TicketStatus
	ToStatus        TicketStatus
	CounterID       *uuid.UUID
	TellerID        *uuid.UUID
	DurationSeconds *int64 // nil for the very first status assignment
	OccurredAt      time.Time
	Notes           string
}

// ─── Counter ──────────────────────────────────────────────────────────────────

// Counter represents a physical service counter / teller desk.
type Counter struct {
	ID       uuid.UUID
	Name     string   // e.g. "Counter 1"
	Prefixes []string // routing prefixes this counter handles
	IsActive bool
}

// ─── Interfaces ───────────────────────────────────────────────────────────────

// Tx is an opaque handle to an in-flight database transaction.  Implementations
// carry the actual *sql.Tx / pgx.Tx internally.  The interface is intentionally
// kept empty so that infrastructure packages can satisfy it while the domain
// layer remains database-agnostic.
type Tx interface{}

// TxManager abstracts transaction lifecycle so use-cases remain DB-agnostic.
type TxManager interface {
	// WithTx executes fn inside a single ACID transaction.  The transaction is
	// committed when fn returns nil, or rolled back on any error.
	WithTx(ctx context.Context, fn func(tx Tx) error) error
}

// TicketRepository defines the persistence operations required by use-cases.
type TicketRepository interface {
	// CreateTicket persists a new ticket (outside of a transaction – ticket
	// issuance is an idempotent, low-contention write).
	CreateTicket(ctx context.Context, ticket *Ticket) error

	// GetNextTicket selects the highest-priority WAITING ticket for prefix and
	// locks it with SELECT … FOR UPDATE SKIP LOCKED to prevent double-calling.
	// MUST be called inside a transaction obtained from TxManager.
	GetNextTicket(ctx context.Context, tx Tx, prefix string) (*Ticket, error)

	// UpdateTicket persists all mutable fields of a ticket inside a transaction.
	UpdateTicket(ctx context.Context, tx Tx, ticket *Ticket) error

	// InsertTicketEvent appends an audit-log row inside the same transaction,
	// ensuring event and state-change are always written atomically.
	InsertTicketEvent(ctx context.Context, tx Tx, event *TicketEvent) error

	// GetTicketByID loads a ticket by primary key (read-only, no lock).
	GetTicketByID(ctx context.Context, id uuid.UUID) (*Ticket, error)

	// GetLastEventTime returns the time the ticket last entered fromStatus,
	// used to compute DurationSeconds for the next event.
	GetLastEventTime(ctx context.Context, ticketID uuid.UUID, fromStatus TicketStatus) (*time.Time, error)

	// ListWaitingByPrefix returns the ordered waiting queue for a prefix.
	ListWaitingByPrefix(ctx context.Context, prefix string) ([]*Ticket, error)
}

// CounterRepository defines persistence operations for counters.
type CounterRepository interface {
	GetByID(ctx context.Context, id uuid.UUID) (*Counter, error)
	ListActive(ctx context.Context) ([]*Counter, error)
}

// QueueUsecase is the primary application boundary for queue operations.
type QueueUsecase interface {
	// IssueTicket creates a new ticket for the requested service prefix.
	IssueTicket(ctx context.Context, prefix string, isVIP bool) (*Ticket, error)

	// CallNext atomically dequeues the next best ticket for a counter/teller.
	// VIP tickets are always prioritised within the same prefix.
	// Uses SELECT FOR UPDATE SKIP LOCKED to prevent concurrent double-calls.
	CallNext(ctx context.Context, counterID, tellerID uuid.UUID) (*Ticket, error)

	// ServeTicket transitions a CALLING ticket to SERVING.
	ServeTicket(ctx context.Context, ticketID, tellerID uuid.UUID) (*Ticket, error)

	// CompleteTicket transitions a SERVING ticket to COMPLETED.
	CompleteTicket(ctx context.Context, ticketID, tellerID uuid.UUID) (*Ticket, error)

	// MarkNoShow transitions a CALLING or SERVING ticket to NO_SHOW.
	MarkNoShow(ctx context.Context, ticketID, tellerID uuid.UUID) (*Ticket, error)

	// HoldTicket transitions a SERVING ticket to HOLD (waiting for documents).
	HoldTicket(ctx context.Context, ticketID, tellerID uuid.UUID, notes string) (*Ticket, error)

	// TransferTicket moves a SERVING ticket to a different prefix queue.
	TransferTicket(ctx context.Context, ticketID, tellerID uuid.UUID, newPrefix string) (*Ticket, error)

	// GetTicket fetches a ticket by ID.
	GetTicket(ctx context.Context, id uuid.UUID) (*Ticket, error)

	// ListQueue returns the current waiting queue for a prefix.
	ListQueue(ctx context.Context, prefix string) ([]*Ticket, error)
}

// EventPublisher publishes domain events to the message bus so WebSocket hubs
// and voice announcers can react in real-time.
type EventPublisher interface {
	PublishTicketCalled(ctx context.Context, ticket *Ticket) error
	PublishTicketStateChanged(ctx context.Context, ticket *Ticket, from, to TicketStatus) error
}
