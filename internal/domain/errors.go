package domain

import "errors"

// Sentinel errors used throughout the application layers.
var (
	// ErrTicketNotFound is returned when a ticket ID does not exist.
	ErrTicketNotFound = errors.New("ticket not found")

	// ErrCounterNotFound is returned when a counter ID does not exist.
	ErrCounterNotFound = errors.New("counter not found")

	// ErrNoTicketsAvailable is returned by CallNext when the prefix queue is empty.
	ErrNoTicketsAvailable = errors.New("no tickets available in queue")

	// ErrInvalidTransition is returned when a state transition is not permitted
	// by the state machine defined in ticket.go.
	ErrInvalidTransition = errors.New("invalid ticket state transition")

	// ErrCounterInactive is returned when a call is directed to a disabled counter.
	ErrCounterInactive = errors.New("counter is not active")

	// ErrInvalidPrefix is returned when the requested service prefix is unknown.
	ErrInvalidPrefix = errors.New("invalid service prefix")
)
