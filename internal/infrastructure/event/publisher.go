// Package event provides a Redis Pub/Sub based event publisher for real-time
// broadcast to WebSocket hubs and voice announcers.
package event

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/Kidpech-code/qms/internal/domain"
)

const (
	channelTicketCalled  = "qms:ticket:called"
	channelTicketChanged = "qms:ticket:state_changed"
)

// ticketCalledPayload is the JSON envelope published when a ticket is called.
type ticketCalledPayload struct {
	TicketID  string `json:"ticket_id"`
	TicketNo  string `json:"ticket_no"`
	Prefix    string `json:"prefix"`
	IsVIP     bool   `json:"is_vip"`
	CounterID string `json:"counter_id,omitempty"`
	TellerID  string `json:"teller_id,omitempty"`
}

// ticketStateChangedPayload is the JSON envelope for generic state changes.
type ticketStateChangedPayload struct {
	TicketID   string `json:"ticket_id"`
	TicketNo   string `json:"ticket_no"`
	Prefix     string `json:"prefix"`
	FromStatus string `json:"from_status"`
	ToStatus   string `json:"to_status"`
	CounterID  string `json:"counter_id,omitempty"`
	TellerID   string `json:"teller_id,omitempty"`
}

// Publisher implements domain.EventPublisher using Redis Pub/Sub.
type Publisher struct{ rdb *redis.Client }

// New returns a new Publisher backed by rdb.
func New(rdb *redis.Client) *Publisher { return &Publisher{rdb: rdb} }

// PublishTicketCalled publishes a "ticket called" event so the display board and
// voice announcer receive the signal in real-time.
func (p *Publisher) PublishTicketCalled(ctx context.Context, ticket *domain.Ticket) error {
	payload := ticketCalledPayload{
		TicketID:  ticket.ID.String(),
		TicketNo:  ticket.TicketNo,
		Prefix:    ticket.Prefix,
		IsVIP:     ticket.IsVIP,
	}
	if ticket.CounterID != nil {
		payload.CounterID = ticket.CounterID.String()
	}
	if ticket.TellerID != nil {
		payload.TellerID = ticket.TellerID.String()
	}
	return p.publish(ctx, channelTicketCalled, payload)
}

// PublishTicketStateChanged publishes a generic state-change event.
func (p *Publisher) PublishTicketStateChanged(ctx context.Context, ticket *domain.Ticket, from, to domain.TicketStatus) error {
	payload := ticketStateChangedPayload{
		TicketID:   ticket.ID.String(),
		TicketNo:   ticket.TicketNo,
		Prefix:     ticket.Prefix,
		FromStatus: string(from),
		ToStatus:   string(to),
	}
	if ticket.CounterID != nil {
		payload.CounterID = ticket.CounterID.String()
	}
	if ticket.TellerID != nil {
		payload.TellerID = ticket.TellerID.String()
	}
	return p.publish(ctx, channelTicketChanged, payload)
}

func (p *Publisher) publish(ctx context.Context, channel string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	if err := p.rdb.Publish(ctx, channel, b).Err(); err != nil {
		return fmt.Errorf("redis publish %q: %w", channel, err)
	}
	return nil
}
