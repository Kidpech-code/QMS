// Package websocket provides a WebSocket hub that subscribes to the Redis
// Pub/Sub channels published by the event publisher and broadcasts JSON messages
// to all connected Flutter clients (Display Board, Kiosk, Teller Dashboard).
package websocket

import (
	"context"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	// In production, replace with a proper origin check.
	CheckOrigin: func(_ *http.Request) bool { return true },
}

// client represents a single connected WebSocket client.
type client struct {
	conn *websocket.Conn
	send chan []byte
}

// Hub manages connected WebSocket clients and fans-out Redis Pub/Sub messages.
type Hub struct {
	rdb      *redis.Client
	log      *zap.Logger
	mu       sync.RWMutex
	clients  map[*client]struct{}
	channels []string // Redis Pub/Sub channels to subscribe to
}

// NewHub creates a new Hub.  channels should list every Redis channel the hub
// should subscribe to (e.g. "qms:ticket:called", "qms:ticket:state_changed").
func NewHub(rdb *redis.Client, channels []string, log *zap.Logger) *Hub {
	return &Hub{
		rdb:      rdb,
		log:      log,
		clients:  make(map[*client]struct{}),
		channels: channels,
	}
}

// Run starts the Redis Pub/Sub subscription loop.  It blocks until ctx is
// cancelled.  Run must be started in its own goroutine.
func (h *Hub) Run(ctx context.Context) {
	pubsub := h.rdb.Subscribe(ctx, h.channels...)
	defer pubsub.Close()

	ch := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			h.broadcast([]byte(msg.Payload))
		}
	}
}

// ServeWS upgrades an HTTP connection to WebSocket and registers the client.
func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.log.Warn("websocket upgrade failed", zap.Error(err))
		return
	}

	c := &client{conn: conn, send: make(chan []byte, 256)}
	h.register(c)
	defer h.unregister(c)

	// writePump – drain the send channel
	go func() {
		for msg := range c.send {
			if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		}
	}()

	// readPump – keep the connection alive; discard inbound frames
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			break
		}
	}
}

func (h *Hub) register(c *client) {
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
}

func (h *Hub) unregister(c *client) {
	h.mu.Lock()
	delete(h.clients, c)
	close(c.send)
	h.mu.Unlock()
}

func (h *Hub) broadcast(msg []byte) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for c := range h.clients {
		select {
		case c.send <- msg:
		default:
			// slow client – drop the message rather than block
		}
	}
}
