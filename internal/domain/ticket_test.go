package domain_test

import (
	"testing"

	"github.com/Kidpech-code/qms/internal/domain"
)

// ─── State Machine Tests ──────────────────────────────────────────────────────

func TestCanTransitionTo_ValidPaths(t *testing.T) {
	cases := []struct {
		from domain.TicketStatus
		to   domain.TicketStatus
	}{
		{domain.StatusWaiting, domain.StatusCalling},
		{domain.StatusCalling, domain.StatusServing},
		{domain.StatusCalling, domain.StatusNoShow},
		{domain.StatusServing, domain.StatusCompleted},
		{domain.StatusServing, domain.StatusNoShow},
		{domain.StatusServing, domain.StatusHold},
		{domain.StatusServing, domain.StatusTransferred},
		{domain.StatusHold, domain.StatusWaiting},
		{domain.StatusHold, domain.StatusServing},
	}

	for _, tc := range cases {
		if !tc.from.CanTransitionTo(tc.to) {
			t.Errorf("expected %s → %s to be valid", tc.from, tc.to)
		}
	}
}

func TestCanTransitionTo_InvalidPaths(t *testing.T) {
	cases := []struct {
		from domain.TicketStatus
		to   domain.TicketStatus
	}{
		{domain.StatusWaiting, domain.StatusServing},      // skip CALLING
		{domain.StatusWaiting, domain.StatusCompleted},    // skip all
		{domain.StatusCompleted, domain.StatusWaiting},    // terminal → any
		{domain.StatusCompleted, domain.StatusCalling},    // terminal → any
		{domain.StatusNoShow, domain.StatusServing},       // terminal → any
		{domain.StatusTransferred, domain.StatusWaiting},  // terminal → any
		{domain.StatusCalling, domain.StatusWaiting},      // back is not allowed from CALLING
		{domain.StatusServing, domain.StatusCalling},      // back is not allowed from SERVING
		{domain.StatusServing, domain.StatusWaiting},      // back is not allowed from SERVING
	}

	for _, tc := range cases {
		if tc.from.CanTransitionTo(tc.to) {
			t.Errorf("expected %s → %s to be INVALID", tc.from, tc.to)
		}
	}
}

// ─── Ticket Validation Tests ──────────────────────────────────────────────────

func TestTicket_Validate_OK(t *testing.T) {
	tkt := &domain.Ticket{
		Prefix:   "A",
		TicketNo: "A001",
		Status:   domain.StatusWaiting,
	}
	if err := tkt.Validate(); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestTicket_Validate_EmptyPrefix(t *testing.T) {
	tkt := &domain.Ticket{
		Prefix:   "",
		TicketNo: "A001",
	}
	if err := tkt.Validate(); err == nil {
		t.Fatal("expected error for empty prefix")
	}
}

func TestTicket_Validate_EmptyTicketNo(t *testing.T) {
	tkt := &domain.Ticket{
		Prefix:   "A",
		TicketNo: "",
	}
	if err := tkt.Validate(); err == nil {
		t.Fatal("expected error for empty ticket number")
	}
}
