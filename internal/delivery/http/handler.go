// Package http contains the HTTP handler implementations for the QMS REST API.
package http

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/Kidpech-code/qms/internal/domain"
)

// Handler holds the dependencies required by the HTTP handlers.
type Handler struct {
	queue domain.QueueUsecase
	log   *zap.Logger
}

// NewHandler returns a new Handler.
func NewHandler(q domain.QueueUsecase, log *zap.Logger) *Handler {
	return &Handler{queue: q, log: log}
}

// ─── IssueTicket ──────────────────────────────────────────────────────────────

// issueTicketRequest is the JSON body for POST /tickets.
type issueTicketRequest struct {
	Prefix string `json:"prefix"`
	IsVIP  bool   `json:"is_vip"`
}

// IssueTicket godoc
//
//	@Summary     Issue a new queue ticket
//	@Description Creates a new WAITING ticket for the given service prefix.
//	@Tags        tickets
//	@Accept      json
//	@Produce     json
//	@Param       body body issueTicketRequest true "Request body"
//	@Success     201  {object} ticketResponse
//	@Router      /tickets [post]
func (h *Handler) IssueTicket(w http.ResponseWriter, r *http.Request) {
	var req issueTicketRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	ticket, err := h.queue.IssueTicket(r.Context(), req.Prefix, req.IsVIP)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, toTicketResponse(ticket))
}

// ─── CallNext ─────────────────────────────────────────────────────────────────

// callNextRequest is the JSON body for POST /counters/{counterID}/call-next.
type callNextRequest struct {
	TellerID string `json:"teller_id"`
}

// CallNext godoc
//
//	@Summary     Call the next ticket for a counter
//	@Description Dequeues and calls the next best WAITING ticket (VIP priority).
//	@Tags        counters
//	@Accept      json
//	@Produce     json
//	@Param       counterID path string true "Counter UUID"
//	@Param       body      body callNextRequest true "Request body"
//	@Success     200       {object} ticketResponse
//	@Router      /counters/{counterID}/call-next [post]
func (h *Handler) CallNext(w http.ResponseWriter, r *http.Request) {
	counterID, ok := parseUUID(w, chi.URLParam(r, "counterID"))
	if !ok {
		return
	}
	var req callNextRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	tellerID, ok := parseUUID(w, req.TellerID)
	if !ok {
		return
	}

	ticket, err := h.queue.CallNext(r.Context(), counterID, tellerID)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toTicketResponse(ticket))
}

// ─── ServeTicket ──────────────────────────────────────────────────────────────

// ServeTicket godoc
//
//	@Summary     Mark a ticket as being served
//	@Tags        tickets
//	@Param       ticketID path string true "Ticket UUID"
//	@Param       body     body tellerRequest true "Request body"
//	@Success     200      {object} ticketResponse
//	@Router      /tickets/{ticketID}/serve [post]
func (h *Handler) ServeTicket(w http.ResponseWriter, r *http.Request) {
	ticketID, tellerID, ok := parseTicketAndTeller(w, r)
	if !ok {
		return
	}
	ticket, err := h.queue.ServeTicket(r.Context(), ticketID, tellerID)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toTicketResponse(ticket))
}

// ─── CompleteTicket ───────────────────────────────────────────────────────────

// CompleteTicket godoc
//
//	@Summary     Mark a ticket as completed
//	@Tags        tickets
//	@Param       ticketID path string true "Ticket UUID"
//	@Param       body     body tellerRequest true "Request body"
//	@Success     200      {object} ticketResponse
//	@Router      /tickets/{ticketID}/complete [post]
func (h *Handler) CompleteTicket(w http.ResponseWriter, r *http.Request) {
	ticketID, tellerID, ok := parseTicketAndTeller(w, r)
	if !ok {
		return
	}
	ticket, err := h.queue.CompleteTicket(r.Context(), ticketID, tellerID)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toTicketResponse(ticket))
}

// ─── MarkNoShow ───────────────────────────────────────────────────────────────

// MarkNoShow godoc
//
//	@Summary     Mark a ticket as no-show
//	@Tags        tickets
//	@Param       ticketID path string true "Ticket UUID"
//	@Param       body     body tellerRequest true "Request body"
//	@Success     200      {object} ticketResponse
//	@Router      /tickets/{ticketID}/no-show [post]
func (h *Handler) MarkNoShow(w http.ResponseWriter, r *http.Request) {
	ticketID, tellerID, ok := parseTicketAndTeller(w, r)
	if !ok {
		return
	}
	ticket, err := h.queue.MarkNoShow(r.Context(), ticketID, tellerID)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toTicketResponse(ticket))
}

// ─── HoldTicket ───────────────────────────────────────────────────────────────

// holdRequest extends tellerRequest with optional notes.
type holdRequest struct {
	TellerID string `json:"teller_id"`
	Notes    string `json:"notes"`
}

// HoldTicket godoc
//
//	@Summary     Put a ticket on hold
//	@Tags        tickets
//	@Param       ticketID path string true "Ticket UUID"
//	@Param       body     body holdRequest true "Request body"
//	@Success     200      {object} ticketResponse
//	@Router      /tickets/{ticketID}/hold [post]
func (h *Handler) HoldTicket(w http.ResponseWriter, r *http.Request) {
	ticketID, ok := parseUUID(w, chi.URLParam(r, "ticketID"))
	if !ok {
		return
	}
	var req holdRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	tellerID, ok := parseUUID(w, req.TellerID)
	if !ok {
		return
	}
	ticket, err := h.queue.HoldTicket(r.Context(), ticketID, tellerID, req.Notes)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toTicketResponse(ticket))
}

// ─── TransferTicket ───────────────────────────────────────────────────────────

// transferRequest is the JSON body for the transfer endpoint.
type transferRequest struct {
	TellerID  string `json:"teller_id"`
	NewPrefix string `json:"new_prefix"`
}

// TransferTicket godoc
//
//	@Summary     Transfer a ticket to another service prefix
//	@Tags        tickets
//	@Param       ticketID path string true "Ticket UUID"
//	@Param       body     body transferRequest true "Request body"
//	@Success     200      {object} ticketResponse
//	@Router      /tickets/{ticketID}/transfer [post]
func (h *Handler) TransferTicket(w http.ResponseWriter, r *http.Request) {
	ticketID, ok := parseUUID(w, chi.URLParam(r, "ticketID"))
	if !ok {
		return
	}
	var req transferRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	tellerID, ok := parseUUID(w, req.TellerID)
	if !ok {
		return
	}
	ticket, err := h.queue.TransferTicket(r.Context(), ticketID, tellerID, req.NewPrefix)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toTicketResponse(ticket))
}

// ─── GetTicket ────────────────────────────────────────────────────────────────

// GetTicket godoc
//
//	@Summary     Get a ticket by ID
//	@Tags        tickets
//	@Param       ticketID path string true "Ticket UUID"
//	@Success     200      {object} ticketResponse
//	@Router      /tickets/{ticketID} [get]
func (h *Handler) GetTicket(w http.ResponseWriter, r *http.Request) {
	ticketID, ok := parseUUID(w, chi.URLParam(r, "ticketID"))
	if !ok {
		return
	}
	ticket, err := h.queue.GetTicket(r.Context(), ticketID)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toTicketResponse(ticket))
}

// ─── ListQueue ────────────────────────────────────────────────────────────────

// ListQueue godoc
//
//	@Summary     List the waiting queue for a prefix
//	@Tags        queue
//	@Param       prefix query string true "Service prefix (e.g. A, B, V)"
//	@Success     200    {array} ticketResponse
//	@Router      /queue [get]
func (h *Handler) ListQueue(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	if prefix == "" {
		writeErrorMsg(w, http.StatusBadRequest, "prefix query param is required")
		return
	}
	tickets, err := h.queue.ListQueue(r.Context(), prefix)
	if err != nil {
		h.writeError(w, err)
		return
	}
	resp := make([]ticketResponse, 0, len(tickets))
	for _, t := range tickets {
		resp = append(resp, toTicketResponse(t))
	}
	writeJSON(w, http.StatusOK, resp)
}

// ─── Shared request/response types ───────────────────────────────────────────

// tellerRequest is the minimal JSON body used by most state-transition endpoints.
type tellerRequest struct {
	TellerID string `json:"teller_id"`
}

// ticketResponse is the canonical JSON representation of a ticket.
type ticketResponse struct {
	ID          string  `json:"id"`
	TicketNo    string  `json:"ticket_no"`
	Prefix      string  `json:"prefix"`
	IsVIP       bool    `json:"is_vip"`
	Status      string  `json:"status"`
	CounterID   *string `json:"counter_id,omitempty"`
	TellerID    *string `json:"teller_id,omitempty"`
	CreatedAt   string  `json:"created_at"`
	CalledAt    *string `json:"called_at,omitempty"`
	ServedAt    *string `json:"served_at,omitempty"`
	CompletedAt *string `json:"completed_at,omitempty"`
}

func toTicketResponse(t *domain.Ticket) ticketResponse {
	r := ticketResponse{
		ID:        t.ID.String(),
		TicketNo:  t.TicketNo,
		Prefix:    t.Prefix,
		IsVIP:     t.IsVIP,
		Status:    string(t.Status),
		CreatedAt: t.CreatedAt.Format("2006-01-02T15:04:05Z07:00"),
	}
	if t.CounterID != nil {
		s := t.CounterID.String()
		r.CounterID = &s
	}
	if t.TellerID != nil {
		s := t.TellerID.String()
		r.TellerID = &s
	}
	if t.CalledAt != nil {
		s := t.CalledAt.Format("2006-01-02T15:04:05Z07:00")
		r.CalledAt = &s
	}
	if t.ServedAt != nil {
		s := t.ServedAt.Format("2006-01-02T15:04:05Z07:00")
		r.ServedAt = &s
	}
	if t.CompletedAt != nil {
		s := t.CompletedAt.Format("2006-01-02T15:04:05Z07:00")
		r.CompletedAt = &s
	}
	return r
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

func (h *Handler) writeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrTicketNotFound):
		writeErrorMsg(w, http.StatusNotFound, err.Error())
	case errors.Is(err, domain.ErrCounterNotFound):
		writeErrorMsg(w, http.StatusNotFound, err.Error())
	case errors.Is(err, domain.ErrNoTicketsAvailable):
		writeErrorMsg(w, http.StatusNoContent, err.Error())
	case errors.Is(err, domain.ErrInvalidTransition):
		writeErrorMsg(w, http.StatusConflict, err.Error())
	case errors.Is(err, domain.ErrCounterInactive):
		writeErrorMsg(w, http.StatusForbidden, err.Error())
	case errors.Is(err, domain.ErrInvalidPrefix):
		writeErrorMsg(w, http.StatusBadRequest, err.Error())
	default:
		h.log.Error("internal error", zap.Error(err))
		writeErrorMsg(w, http.StatusInternalServerError, "internal server error")
	}
}

type errorResponse struct {
	Error string `json:"error"`
}

func writeErrorMsg(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, errorResponse{Error: msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func decodeJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		writeErrorMsg(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return false
	}
	return true
}

func parseUUID(w http.ResponseWriter, s string) (uuid.UUID, bool) {
	id, err := uuid.Parse(s)
	if err != nil {
		writeErrorMsg(w, http.StatusBadRequest, "invalid UUID: "+s)
		return uuid.UUID{}, false
	}
	return id, true
}

func parseTicketAndTeller(w http.ResponseWriter, r *http.Request) (ticketID, tellerID uuid.UUID, ok bool) {
	ticketID, ok = parseUUID(w, chi.URLParam(r, "ticketID"))
	if !ok {
		return
	}
	var req tellerRequest
	if !decodeJSON(w, r, &req) {
		ok = false
		return
	}
	tellerID, ok = parseUUID(w, req.TellerID)
	return
}
