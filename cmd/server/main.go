// cmd/server/main.go is the application entry point.
//
// Responsibilities:
//   - Read configuration from environment variables.
//   - Wire all dependencies (DB, Redis, repositories, use-cases, handlers).
//   - Start the HTTP server.
//   - Start the WebSocket hub's Redis Pub/Sub loop.
//   - Trap OS signals (SIGINT / SIGTERM) and perform a graceful shutdown so
//     in-flight DB transactions are committed before the process exits.
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	infradb "github.com/Kidpech-code/qms/internal/infrastructure/db"
	"github.com/Kidpech-code/qms/internal/infrastructure/event"

	deliveryhttp "github.com/Kidpech-code/qms/internal/delivery/http"
	"github.com/Kidpech-code/qms/internal/delivery/websocket"
	"github.com/Kidpech-code/qms/internal/repository"
	"github.com/Kidpech-code/qms/internal/usecase"

	"github.com/redis/go-redis/v9"
)

func main() {
	// ── Structured logger ─────────────────────────────────────────────────
	log, _ := zap.NewProduction()
	defer log.Sync() //nolint:errcheck

	// ── Configuration from environment ───────────────────────────────────
	postgresDSN := envOrDefault("POSTGRES_DSN", "postgres://qms:qms@localhost:5432/qms?sslmode=disable")
	redisAddr := envOrDefault("REDIS_ADDR", "localhost:6379")
	redisPass := envOrDefault("REDIS_PASSWORD", "")
	addr := envOrDefault("SERVER_ADDR", ":8080")

	// ── PostgreSQL ────────────────────────────────────────────────────────
	ctx := context.Background()
	pool, err := infradb.New(ctx, infradb.Config{
		DSN:      postgresDSN,
		MaxConns: 20,
		MinConns: 2,
	})
	if err != nil {
		log.Fatal("connect to postgres", zap.Error(err))
	}
	defer pool.Close()

	txMgr := infradb.NewTxManager(pool)

	// ── Redis ─────────────────────────────────────────────────────────────
	rdb := redis.NewClient(&redis.Options{
		Addr:     redisAddr,
		Password: redisPass,
	})
	if _, err := rdb.Ping(ctx).Result(); err != nil {
		log.Fatal("connect to redis", zap.Error(err))
	}
	defer rdb.Close()

	// ── Repositories ──────────────────────────────────────────────────────
	ticketRepo := repository.NewPGTicketRepository(pool.Unwrap())
	counterRepo := repository.NewPGCounterRepository(pool.Unwrap())

	// ── Event publisher (Redis Pub/Sub) ───────────────────────────────────
	publisher := event.New(rdb)

	// ── Distributed lock ──────────────────────────────────────────────────
	locker := usecase.NewRedisLocker(rdb)

	// ── Use cases ─────────────────────────────────────────────────────────
	queueUC := usecase.New(ticketRepo, counterRepo, txMgr, locker, publisher, log)

	// ── HTTP handler + router ─────────────────────────────────────────────
	handler := deliveryhttp.NewHandler(queueUC, log)

	// ── WebSocket hub ─────────────────────────────────────────────────────
	hub := websocket.NewHub(rdb, []string{
		"qms:ticket:called",
		"qms:ticket:state_changed",
	}, log)

	router := deliveryhttp.NewRouter(handler, hub)

	// ── HTTP server ───────────────────────────────────────────────────────
	srv := &http.Server{
		Addr:         addr,
		Handler:      router,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// ── Start WebSocket hub in background ─────────────────────────────────
	hubCtx, hubCancel := context.WithCancel(context.Background())
	defer hubCancel()
	go hub.Run(hubCtx)

	// ── Start HTTP server in background ───────────────────────────────────
	serverErrs := make(chan error, 1)
	go func() {
		log.Info("QMS server starting", zap.String("addr", addr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrs <- err
		}
	}()

	// ── Graceful shutdown ─────────────────────────────────────────────────
	// Wait for SIGINT or SIGTERM.  On receipt, give in-flight requests up to
	// 30 seconds to finish (which covers the longest DB transaction + network
	// round-trip) before forcefully closing connections.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-serverErrs:
		log.Fatal("server error", zap.Error(err))
	case sig := <-quit:
		log.Info("shutdown signal received", zap.String("signal", sig.String()))
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("graceful shutdown failed", zap.Error(err))
	} else {
		log.Info("server stopped gracefully")
	}
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
