package http

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/Kidpech-code/qms/internal/delivery/websocket"
)

// NewRouter builds and returns the Chi router with all routes registered.
func NewRouter(h *Handler, wsHub *websocket.Hub) http.Handler {
	r := chi.NewRouter()

	// ── Middlewares ───────────────────────────────────────────────────────
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(30 * time.Second))

	// ── Health probe (used by Kubernetes liveness/readiness checks) ───────
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	// ── REST API v1 ───────────────────────────────────────────────────────
	r.Route("/api/v1", func(r chi.Router) {
		// Ticket lifecycle
		r.Post("/tickets", h.IssueTicket)
		r.Get("/tickets/{ticketID}", h.GetTicket)
		r.Post("/tickets/{ticketID}/serve", h.ServeTicket)
		r.Post("/tickets/{ticketID}/complete", h.CompleteTicket)
		r.Post("/tickets/{ticketID}/no-show", h.MarkNoShow)
		r.Post("/tickets/{ticketID}/hold", h.HoldTicket)
		r.Post("/tickets/{ticketID}/transfer", h.TransferTicket)

		// Counter operations
		r.Post("/counters/{counterID}/call-next", h.CallNext)

		// Queue display (Digital Signage / Kiosk)
		r.Get("/queue", h.ListQueue)
	})

	// ── WebSocket endpoint (Digital Signage / Flutter real-time board) ────
	r.Get("/ws", wsHub.ServeWS)

	return r
}
