package usecase_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/Kidpech-code/qms/internal/domain"
	"github.com/Kidpech-code/qms/internal/usecase"
	"github.com/google/uuid"
)

// ─── Mock implementations ─────────────────────────────────────────────────────

// mockTx satisfies domain.Tx.
type mockTx struct{}

// mockTxManager executes fn immediately with a mockTx.
type mockTxManager struct{ shouldFail bool }

func (m *mockTxManager) WithTx(ctx context.Context, fn func(domain.Tx) error) error {
	if m.shouldFail {
		return errors.New("simulated tx failure")
	}
	return fn(&mockTx{})
}

// mockTicketRepo records calls and returns canned responses.
type mockTicketRepo struct {
	nextTicket   *domain.Ticket
	getByIDFunc  func(id uuid.UUID) (*domain.Ticket, error)
	created      []*domain.Ticket
	updated      []*domain.Ticket
	events       []*domain.TicketEvent
	lastEventErr error
}

func (m *mockTicketRepo) CreateTicket(_ context.Context, t *domain.Ticket) error {
	m.created = append(m.created, t)
	return nil
}

func (m *mockTicketRepo) GetNextTicket(_ context.Context, _ domain.Tx, _ string) (*domain.Ticket, error) {
	if m.nextTicket == nil {
		return nil, domain.ErrTicketNotFound
	}
	return m.nextTicket, nil
}

func (m *mockTicketRepo) UpdateTicket(_ context.Context, _ domain.Tx, t *domain.Ticket) error {
	m.updated = append(m.updated, t)
	return nil
}

func (m *mockTicketRepo) InsertTicketEvent(_ context.Context, _ domain.Tx, e *domain.TicketEvent) error {
	m.events = append(m.events, e)
	return nil
}

func (m *mockTicketRepo) GetTicketByID(_ context.Context, id uuid.UUID) (*domain.Ticket, error) {
	if m.getByIDFunc != nil {
		return m.getByIDFunc(id)
	}
	return nil, domain.ErrTicketNotFound
}

func (m *mockTicketRepo) GetLastEventTime(_ context.Context, _ uuid.UUID, _ domain.TicketStatus) (*time.Time, error) {
	return nil, m.lastEventErr
}

func (m *mockTicketRepo) ListWaitingByPrefix(_ context.Context, _ string) ([]*domain.Ticket, error) {
	return nil, nil
}

// mockCounterRepo returns a configured counter.
type mockCounterRepo struct {
	counter *domain.Counter
}

func (m *mockCounterRepo) GetByID(_ context.Context, _ uuid.UUID) (*domain.Counter, error) {
	if m.counter == nil {
		return nil, domain.ErrCounterNotFound
	}
	return m.counter, nil
}

func (m *mockCounterRepo) ListActive(_ context.Context) ([]*domain.Counter, error) {
	return nil, nil
}

// mockLocker always succeeds.
type mockLocker struct{}

func (m *mockLocker) Lock(_ context.Context, _ string) (func(), error) {
	return func() {}, nil
}

// mockPublisher discards events.
type mockPublisher struct{ calls int }

func (m *mockPublisher) PublishTicketCalled(_ context.Context, _ *domain.Ticket) error {
	m.calls++
	return nil
}

func (m *mockPublisher) PublishTicketStateChanged(_ context.Context, _ *domain.Ticket, _, _ domain.TicketStatus) error {
	m.calls++
	return nil
}

// ─── Helper ───────────────────────────────────────────────────────────────────

func newUC(ticketRepo domain.TicketRepository, counterRepo domain.CounterRepository, txMgr domain.TxManager, pub domain.EventPublisher) domain.QueueUsecase {
	return usecase.New(ticketRepo, counterRepo, txMgr, &mockLocker{}, pub, zap.NewNop())
}

// ─── IssueTicket tests ────────────────────────────────────────────────────────

func TestIssueTicket_OK(t *testing.T) {
	repo := &mockTicketRepo{}
	pub := &mockPublisher{}
	uc := newUC(repo, &mockCounterRepo{}, &mockTxManager{}, pub)

	tkt, err := uc.IssueTicket(context.Background(), "A", false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tkt.Prefix != "A" {
		t.Errorf("expected prefix A, got %s", tkt.Prefix)
	}
	if tkt.Status != domain.StatusWaiting {
		t.Errorf("expected WAITING, got %s", tkt.Status)
	}
	if tkt.TicketNo != "A001" {
		t.Errorf("expected ticket_no A001, got %s", tkt.TicketNo)
	}
	if len(repo.created) != 1 {
		t.Errorf("expected 1 ticket created, got %d", len(repo.created))
	}
}

func TestIssueTicket_VIP(t *testing.T) {
	repo := &mockTicketRepo{}
	uc := newUC(repo, &mockCounterRepo{}, &mockTxManager{}, &mockPublisher{})

	tkt, err := uc.IssueTicket(context.Background(), "V", true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !tkt.IsVIP {
		t.Error("expected IsVIP=true")
	}
}

func TestIssueTicket_EmptyPrefix(t *testing.T) {
	uc := newUC(&mockTicketRepo{}, &mockCounterRepo{}, &mockTxManager{}, &mockPublisher{})
	_, err := uc.IssueTicket(context.Background(), "", false)
	if !errors.Is(err, domain.ErrInvalidPrefix) {
		t.Errorf("expected ErrInvalidPrefix, got %v", err)
	}
}

// ─── CallNext tests ───────────────────────────────────────────────────────────

func TestCallNext_OK(t *testing.T) {
	counterID := uuid.New()
	tellerID := uuid.New()
	ticketID := uuid.New()

	waitingTicket := &domain.Ticket{
		ID:        ticketID,
		TicketNo:  "A001",
		Prefix:    "A",
		Status:    domain.StatusWaiting,
		CreatedAt: time.Now().Add(-2 * time.Minute),
	}

	repo := &mockTicketRepo{nextTicket: waitingTicket}
	counter := &domain.Counter{
		ID:       counterID,
		Name:     "Counter 1",
		Prefixes: []string{"A"},
		IsActive: true,
	}
	pub := &mockPublisher{}
	uc := newUC(repo, &mockCounterRepo{counter: counter}, &mockTxManager{}, pub)

	tkt, err := uc.CallNext(context.Background(), counterID, tellerID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tkt.Status != domain.StatusCalling {
		t.Errorf("expected CALLING, got %s", tkt.Status)
	}
	if pub.calls != 1 {
		t.Errorf("expected 1 publish call, got %d", pub.calls)
	}
	if len(repo.updated) != 1 {
		t.Errorf("expected 1 ticket updated, got %d", len(repo.updated))
	}
	if len(repo.events) != 1 {
		t.Errorf("expected 1 ticket event inserted, got %d", len(repo.events))
	}
	ev := repo.events[0]
	if ev.FromStatus != domain.StatusWaiting || ev.ToStatus != domain.StatusCalling {
		t.Errorf("wrong event statuses: %s → %s", ev.FromStatus, ev.ToStatus)
	}
}

func TestCallNext_NoTicketsAvailable(t *testing.T) {
	counterID := uuid.New()
	tellerID := uuid.New()

	repo := &mockTicketRepo{nextTicket: nil} // no tickets
	counter := &domain.Counter{
		ID:       counterID,
		Name:     "Counter 1",
		Prefixes: []string{"A"},
		IsActive: true,
	}
	uc := newUC(repo, &mockCounterRepo{counter: counter}, &mockTxManager{}, &mockPublisher{})

	_, err := uc.CallNext(context.Background(), counterID, tellerID)
	if !errors.Is(err, domain.ErrNoTicketsAvailable) {
		t.Errorf("expected ErrNoTicketsAvailable, got %v", err)
	}
}

func TestCallNext_CounterInactive(t *testing.T) {
	counterID := uuid.New()
	tellerID := uuid.New()

	counter := &domain.Counter{
		ID:       counterID,
		IsActive: false,
		Prefixes: []string{"A"},
	}
	uc := newUC(&mockTicketRepo{}, &mockCounterRepo{counter: counter}, &mockTxManager{}, &mockPublisher{})

	_, err := uc.CallNext(context.Background(), counterID, tellerID)
	if !errors.Is(err, domain.ErrCounterInactive) {
		t.Errorf("expected ErrCounterInactive, got %v", err)
	}
}

func TestCallNext_DBTransactionFails_RollsBack(t *testing.T) {
	counterID := uuid.New()
	tellerID := uuid.New()

	waitingTicket := &domain.Ticket{
		ID:        uuid.New(),
		TicketNo:  "A001",
		Prefix:    "A",
		Status:    domain.StatusWaiting,
		CreatedAt: time.Now(),
	}
	repo := &mockTicketRepo{nextTicket: waitingTicket}
	counter := &domain.Counter{
		ID:       counterID,
		IsActive: true,
		Prefixes: []string{"A"},
	}
	pub := &mockPublisher{}
	uc := newUC(repo, &mockCounterRepo{counter: counter}, &mockTxManager{shouldFail: true}, pub)

	_, err := uc.CallNext(context.Background(), counterID, tellerID)
	if err == nil {
		t.Fatal("expected error from failed transaction, got nil")
	}
	// No publish should have occurred
	if pub.calls != 0 {
		t.Errorf("expected no publish calls, got %d", pub.calls)
	}
}

// ─── CompleteTicket tests ─────────────────────────────────────────────────────

func TestCompleteTicket_OK(t *testing.T) {
	ticketID := uuid.New()
	tellerID := uuid.New()

	serving := &domain.Ticket{
		ID:        ticketID,
		TicketNo:  "A001",
		Prefix:    "A",
		Status:    domain.StatusServing,
		CreatedAt: time.Now().Add(-5 * time.Minute),
	}

	repo := &mockTicketRepo{}
	repo.getByIDFunc = func(_ uuid.UUID) (*domain.Ticket, error) { return serving, nil }
	pub := &mockPublisher{}
	uc := newUC(repo, &mockCounterRepo{}, &mockTxManager{}, pub)

	tkt, err := uc.CompleteTicket(context.Background(), ticketID, tellerID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tkt.Status != domain.StatusCompleted {
		t.Errorf("expected COMPLETED, got %s", tkt.Status)
	}
}

func TestCompleteTicket_InvalidTransition(t *testing.T) {
	ticketID := uuid.New()
	tellerID := uuid.New()

	waiting := &domain.Ticket{
		ID:        ticketID,
		Status:    domain.StatusWaiting, // cannot jump directly to COMPLETED
		CreatedAt: time.Now(),
	}
	repo := &mockTicketRepo{}
	repo.getByIDFunc = func(_ uuid.UUID) (*domain.Ticket, error) { return waiting, nil }
	uc := newUC(repo, &mockCounterRepo{}, &mockTxManager{}, &mockPublisher{})

	_, err := uc.CompleteTicket(context.Background(), ticketID, tellerID)
	if !errors.Is(err, domain.ErrInvalidTransition) {
		t.Errorf("expected ErrInvalidTransition, got %v", err)
	}
}

// ─── HoldTicket tests ─────────────────────────────────────────────────────────

func TestHoldTicket_OK(t *testing.T) {
	ticketID := uuid.New()
	tellerID := uuid.New()

	serving := &domain.Ticket{
		ID:        ticketID,
		Status:    domain.StatusServing,
		CreatedAt: time.Now(),
	}
	repo := &mockTicketRepo{}
	repo.getByIDFunc = func(_ uuid.UUID) (*domain.Ticket, error) { return serving, nil }
	uc := newUC(repo, &mockCounterRepo{}, &mockTxManager{}, &mockPublisher{})

	tkt, err := uc.HoldTicket(context.Background(), ticketID, tellerID, "waiting for passport")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tkt.Status != domain.StatusHold {
		t.Errorf("expected HOLD, got %s", tkt.Status)
	}
	if len(repo.events) == 0 || repo.events[0].Notes != "waiting for passport" {
		t.Error("expected notes to be persisted in event")
	}
}
