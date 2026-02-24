// Package usecase implements the application-level orchestration layer.  It
// coordinates domain entities, repositories, distributed locks, and the event
// publisher to execute transactional business operations.
package usecase

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"

	"github.com/Kidpech-code/qms/internal/domain"
	"github.com/google/uuid"
)

// ─── Locker interface ─────────────────────────────────────────────────────────

// Locker is a minimal interface around bsm/redislock so the use case layer
// remains decoupled from a specific locking library.
type Locker interface {
	// Lock acquires an exclusive distributed lock for key and returns a release
	// function.  The caller MUST always call release() when done.
	Lock(ctx context.Context, key string) (release func(), err error)
}

// ─── queueUsecase ─────────────────────────────────────────────────────────────

// queueUsecase implements domain.QueueUsecase.
type queueUsecase struct {
	ticketRepo  domain.TicketRepository
	counterRepo domain.CounterRepository
	txMgr       domain.TxManager
	locker      Locker
	publisher   domain.EventPublisher
	log         *zap.Logger
}

// New returns an initialised QueueUsecase.
func New(
	ticketRepo domain.TicketRepository,
	counterRepo domain.CounterRepository,
	txMgr domain.TxManager,
	locker Locker,
	publisher domain.EventPublisher,
	log *zap.Logger,
) domain.QueueUsecase {
	return &queueUsecase{
		ticketRepo:  ticketRepo,
		counterRepo: counterRepo,
		txMgr:       txMgr,
		locker:      locker,
		publisher:   publisher,
		log:         log,
	}
}

// ─── IssueTicket ──────────────────────────────────────────────────────────────

// IssueTicket creates a new ticket for the requested service prefix.
// Ticket numbers are generated as <PREFIX><sequence> e.g. "A001".
func (uc *queueUsecase) IssueTicket(ctx context.Context, prefix string, isVIP bool) (*domain.Ticket, error) {
	if prefix == "" {
		return nil, domain.ErrInvalidPrefix
	}

	// Use a distributed lock so ticket numbers within the same prefix are
	// assigned without gaps, even under high concurrency.
	release, err := uc.locker.Lock(ctx, fmt.Sprintf("qms:issue:%s", prefix))
	if err != nil {
		return nil, fmt.Errorf("acquire issue lock: %w", err)
	}
	defer release()

	// Derive the next sequence number from the current queue length.
	waiting, err := uc.ticketRepo.ListWaitingByPrefix(ctx, prefix)
	if err != nil {
		return nil, fmt.Errorf("list waiting: %w", err)
	}
	seq := len(waiting) + 1

	now := time.Now().UTC()
	t := &domain.Ticket{
		ID:        uuid.New(),
		TicketNo:  fmt.Sprintf("%s%03d", prefix, seq),
		Prefix:    prefix,
		IsVIP:     isVIP,
		Status:    domain.StatusWaiting,
		CreatedAt: now,
	}
	if err := t.Validate(); err != nil {
		return nil, err
	}
	if err := uc.ticketRepo.CreateTicket(ctx, t); err != nil {
		return nil, fmt.Errorf("persist ticket: %w", err)
	}
	uc.log.Info("ticket issued",
		zap.String("ticket_no", t.TicketNo),
		zap.String("prefix", prefix),
		zap.Bool("vip", isVIP),
	)
	return t, nil
}

// ─── CallNext ─────────────────────────────────────────────────────────────────

// CallNext atomically dequeues the next best ticket for a counter/teller.
//
// Concurrency guarantee:
//
//  1. A Redis distributed lock (per prefix) prevents two tellers from racing
//     into the PostgreSQL transaction simultaneously.
//
//  2. Inside the transaction, SELECT … FOR UPDATE SKIP LOCKED provides a
//     second, database-level defence: even if two goroutines somehow both
//     acquire the lock, only one will receive the row; the other will get
//     ErrNoTicketsAvailable and retry or surface the error to the client.
//
//  3. The ticket state update (WAITING → CALLING) and the TicketEvent insert
//     occur inside a single pgx.Tx, guaranteeing 100% accurate KPI data even
//     in the presence of network failures or process crashes.
func (uc *queueUsecase) CallNext(ctx context.Context, counterID, tellerID uuid.UUID) (*domain.Ticket, error) {
	counter, err := uc.counterRepo.GetByID(ctx, counterID)
	if err != nil {
		return nil, err
	}
	if !counter.IsActive {
		return nil, domain.ErrCounterInactive
	}
	if len(counter.Prefixes) == 0 {
		return nil, fmt.Errorf("counter has no prefix subscriptions")
	}

	// Try prefixes in order (the slice is ordered; callers should put VIP
	// prefixes first when configuring a counter).
	for _, prefix := range counter.Prefixes {
		ticket, err := uc.callNextForPrefix(ctx, prefix, counterID, tellerID)
		if err != nil {
			if isNoTickets(err) {
				continue // try the next subscribed prefix
			}
			return nil, err
		}
		return ticket, nil
	}
	return nil, domain.ErrNoTicketsAvailable
}

// callNextForPrefix handles a single prefix: lock → TX → SELECT FOR UPDATE →
// state transition → event insert → publish.
func (uc *queueUsecase) callNextForPrefix(
	ctx context.Context,
	prefix string,
	counterID, tellerID uuid.UUID,
) (*domain.Ticket, error) {
	// ── 1. Acquire Redis distributed lock for the prefix ──────────────────
	// TTL of 5 s is generous enough for the DB round-trips while guaranteeing
	// eventual release if the pod crashes mid-transaction.
	release, err := uc.locker.Lock(ctx, fmt.Sprintf("qms:call:%s", prefix))
	if err != nil {
		return nil, fmt.Errorf("acquire call lock for prefix %q: %w", prefix, err)
	}
	defer release()

	var called *domain.Ticket

	// ── 2. ACID transaction ───────────────────────────────────────────────
	txErr := uc.txMgr.WithTx(ctx, func(tx domain.Tx) error {
		// ── 3. SELECT … FOR UPDATE SKIP LOCKED ────────────────────────────
		// Returns ErrTicketNotFound (mapped to ErrNoTicketsAvailable below)
		// when there is nothing available.
		next, err := uc.ticketRepo.GetNextTicket(ctx, tx, prefix)
		if err != nil {
			return err
		}

		// ── 4. Compute duration the ticket spent in WAITING ───────────────
		lastEventTime, err := uc.ticketRepo.GetLastEventTime(ctx, next.ID, domain.StatusWaiting)
		if err != nil {
			return fmt.Errorf("get last event time: %w", err)
		}
		now := time.Now().UTC()
		var durationSec *int64
		if lastEventTime != nil {
			d := int64(now.Sub(*lastEventTime).Seconds())
			durationSec = &d
		} else {
			// Fall back to time since ticket creation when no prior event exists.
			d := int64(now.Sub(next.CreatedAt).Seconds())
			durationSec = &d
		}

		// ── 5. State transition: WAITING → CALLING ────────────────────────
		prevStatus := next.Status
		if !prevStatus.CanTransitionTo(domain.StatusCalling) {
			return fmt.Errorf("%w: %s → %s", domain.ErrInvalidTransition, prevStatus, domain.StatusCalling)
		}
		next.Status = domain.StatusCalling
		next.CounterID = &counterID
		next.TellerID = &tellerID
		next.CalledAt = &now

		// ── 6. Persist ticket state (inside TX) ───────────────────────────
		if err := uc.ticketRepo.UpdateTicket(ctx, tx, next); err != nil {
			return err
		}

		// ── 7. Insert audit-log event (inside same TX — all or nothing) ───
		event := &domain.TicketEvent{
			ID:              uuid.New(),
			TicketID:        next.ID,
			FromStatus:      prevStatus,
			ToStatus:        domain.StatusCalling,
			CounterID:       &counterID,
			TellerID:        &tellerID,
			DurationSeconds: durationSec,
			OccurredAt:      now,
		}
		if err := uc.ticketRepo.InsertTicketEvent(ctx, tx, event); err != nil {
			return err
		}

		called = next
		return nil
	})
	if txErr != nil {
		if txErr == domain.ErrTicketNotFound {
			return nil, domain.ErrNoTicketsAvailable
		}
		return nil, txErr
	}

	// ── 8. Publish real-time event (outside TX, best-effort) ─────────────
	// We publish AFTER the commit so listeners see a consistent database state.
	if err := uc.publisher.PublishTicketCalled(ctx, called); err != nil {
		uc.log.Warn("failed to publish ticket called event",
			zap.String("ticket_id", called.ID.String()),
			zap.Error(err),
		)
	}

	uc.log.Info("ticket called",
		zap.String("ticket_no", called.TicketNo),
		zap.String("prefix", prefix),
		zap.String("counter_id", counterID.String()),
		zap.String("teller_id", tellerID.String()),
	)
	return called, nil
}

// ─── ServeTicket ──────────────────────────────────────────────────────────────

// ServeTicket transitions a CALLING ticket to SERVING (customer arrives at counter).
func (uc *queueUsecase) ServeTicket(ctx context.Context, ticketID, tellerID uuid.UUID) (*domain.Ticket, error) {
	return uc.transition(ctx, ticketID, &tellerID, nil, domain.StatusServing, "")
}

// ─── CompleteTicket ───────────────────────────────────────────────────────────

func (uc *queueUsecase) CompleteTicket(ctx context.Context, ticketID, tellerID uuid.UUID) (*domain.Ticket, error) {
	return uc.transition(ctx, ticketID, &tellerID, nil, domain.StatusCompleted, "")
}

// ─── MarkNoShow ───────────────────────────────────────────────────────────────

func (uc *queueUsecase) MarkNoShow(ctx context.Context, ticketID, tellerID uuid.UUID) (*domain.Ticket, error) {
	return uc.transition(ctx, ticketID, &tellerID, nil, domain.StatusNoShow, "")
}

// ─── HoldTicket ───────────────────────────────────────────────────────────────

func (uc *queueUsecase) HoldTicket(ctx context.Context, ticketID, tellerID uuid.UUID, notes string) (*domain.Ticket, error) {
	return uc.transition(ctx, ticketID, &tellerID, nil, domain.StatusHold, notes)
}

// ─── TransferTicket ───────────────────────────────────────────────────────────

// TransferTicket moves a SERVING ticket to a different service prefix queue.
// The ticket retains its ID but gets a new prefix so it appears in the target
// queue without the customer needing a new physical ticket.
func (uc *queueUsecase) TransferTicket(ctx context.Context, ticketID, tellerID uuid.UUID, newPrefix string) (*domain.Ticket, error) {
	if newPrefix == "" {
		return nil, domain.ErrInvalidPrefix
	}

	ticket, err := uc.ticketRepo.GetTicketByID(ctx, ticketID)
	if err != nil {
		return nil, err
	}
	if !ticket.Status.CanTransitionTo(domain.StatusTransferred) {
		return nil, fmt.Errorf("%w: %s → %s", domain.ErrInvalidTransition, ticket.Status, domain.StatusTransferred)
	}

	now := time.Now().UTC()
	prevStatus := ticket.Status

	var updated *domain.Ticket
	txErr := uc.txMgr.WithTx(ctx, func(tx domain.Tx) error {
		ticket.Status = domain.StatusTransferred
		ticket.CompletedAt = &now

		if err := uc.ticketRepo.UpdateTicket(ctx, tx, ticket); err != nil {
			return err
		}

		dur := buildDuration(ticket.CreatedAt, now)
		event := &domain.TicketEvent{
			ID:              uuid.New(),
			TicketID:        ticket.ID,
			FromStatus:      prevStatus,
			ToStatus:        domain.StatusTransferred,
			TellerID:        &tellerID,
			DurationSeconds: &dur,
			OccurredAt:      now,
			Notes:           fmt.Sprintf("transferred to prefix %q", newPrefix),
		}
		if err := uc.ticketRepo.InsertTicketEvent(ctx, tx, event); err != nil {
			return err
		}

		// Issue a new WAITING ticket in the target prefix.
		newTicket := &domain.Ticket{
			ID:        uuid.New(),
			TicketNo:  fmt.Sprintf("%s-T", ticket.TicketNo), // keep lineage visible
			Prefix:    newPrefix,
			IsVIP:     ticket.IsVIP,
			Status:    domain.StatusWaiting,
			CreatedAt: now,
		}
		if err := uc.ticketRepo.CreateTicket(ctx, newTicket); err != nil {
			return err
		}
		updated = newTicket
		return nil
	})
	if txErr != nil {
		return nil, txErr
	}

	_ = uc.publisher.PublishTicketStateChanged(ctx, updated, prevStatus, domain.StatusTransferred)
	return updated, nil
}

// ─── GetTicket / ListQueue ────────────────────────────────────────────────────

func (uc *queueUsecase) GetTicket(ctx context.Context, id uuid.UUID) (*domain.Ticket, error) {
	return uc.ticketRepo.GetTicketByID(ctx, id)
}

func (uc *queueUsecase) ListQueue(ctx context.Context, prefix string) ([]*domain.Ticket, error) {
	return uc.ticketRepo.ListWaitingByPrefix(ctx, prefix)
}

// ─── helpers ──────────────────────────────────────────────────────────────────

// transition is the generic state-change helper used by ServeTicket,
// CompleteTicket, MarkNoShow and HoldTicket.
func (uc *queueUsecase) transition(
	ctx context.Context,
	ticketID uuid.UUID,
	tellerID *uuid.UUID,
	counterID *uuid.UUID,
	toStatus domain.TicketStatus,
	notes string,
) (*domain.Ticket, error) {
	ticket, err := uc.ticketRepo.GetTicketByID(ctx, ticketID)
	if err != nil {
		return nil, err
	}

	if !ticket.Status.CanTransitionTo(toStatus) {
		return nil, fmt.Errorf("%w: %s → %s", domain.ErrInvalidTransition, ticket.Status, toStatus)
	}

	now := time.Now().UTC()
	prevStatus := ticket.Status

	var updated *domain.Ticket
	txErr := uc.txMgr.WithTx(ctx, func(tx domain.Tx) error {
		ticket.Status = toStatus
		switch toStatus {
		case domain.StatusServing:
			ticket.ServedAt = &now
		case domain.StatusCompleted, domain.StatusNoShow, domain.StatusHold:
			ticket.CompletedAt = &now
		}

		if err := uc.ticketRepo.UpdateTicket(ctx, tx, ticket); err != nil {
			return err
		}

		lastEventTime, _ := uc.ticketRepo.GetLastEventTime(ctx, ticket.ID, prevStatus)
		dur := durationFrom(lastEventTime, ticket.CreatedAt, now)
		event := &domain.TicketEvent{
			ID:              uuid.New(),
			TicketID:        ticket.ID,
			FromStatus:      prevStatus,
			ToStatus:        toStatus,
			CounterID:       counterID,
			TellerID:        tellerID,
			DurationSeconds: &dur,
			OccurredAt:      now,
			Notes:           notes,
		}
		if err := uc.ticketRepo.InsertTicketEvent(ctx, tx, event); err != nil {
			return err
		}

		updated = ticket
		return nil
	})
	if txErr != nil {
		return nil, txErr
	}

	_ = uc.publisher.PublishTicketStateChanged(ctx, updated, prevStatus, toStatus)
	uc.log.Info("ticket transitioned",
		zap.String("ticket_id", ticketID.String()),
		zap.String("from", string(prevStatus)),
		zap.String("to", string(toStatus)),
	)
	return updated, nil
}

func isNoTickets(err error) bool {
	return err == domain.ErrNoTicketsAvailable || err == domain.ErrTicketNotFound
}

func buildDuration(since, now time.Time) int64 {
	d := now.Sub(since)
	if d < 0 {
		return 0
	}
	return int64(d.Seconds())
}

func durationFrom(lastEvent *time.Time, createdAt, now time.Time) int64 {
	if lastEvent != nil {
		return buildDuration(*lastEvent, now)
	}
	return buildDuration(createdAt, now)
}
