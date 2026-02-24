-- Migration: 001_init.sql
-- Creates the core schema for the Queue Management System.
--
-- Design notes:
--   * ticket_events uses an append-only INSERT pattern (Event Sourcing) – rows
--     are never updated or deleted, only inserted.
--   * duration_seconds is pre-computed at write time so BI/KPI aggregate
--     queries (AVG, SUM) are cheap column scans without sub-selects.
--   * The (prefix, status, is_vip, created_at) compound index on tickets
--     supports the SELECT … FOR UPDATE SKIP LOCKED query in O(log n + k).

-- ── Extensions ────────────────────────────────────────────────────────────────

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ── counters ──────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS counters (
    id        UUID        PRIMARY KEY DEFAULT uuid_generate_v4(),
    name      TEXT        NOT NULL,
    is_active BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Each row links a counter to a service prefix it is authorised to serve.
CREATE TABLE IF NOT EXISTS counter_prefixes (
    counter_id UUID NOT NULL REFERENCES counters(id) ON DELETE CASCADE,
    prefix     TEXT NOT NULL,
    PRIMARY KEY (counter_id, prefix)
);

-- ── tickets ───────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS tickets (
    id           UUID         PRIMARY KEY DEFAULT uuid_generate_v4(),
    ticket_no    TEXT         NOT NULL,
    prefix       TEXT         NOT NULL,
    is_vip       BOOLEAN      NOT NULL DEFAULT FALSE,

    -- Current state (mutable – updated by state-machine transitions)
    status       TEXT         NOT NULL DEFAULT 'WAITING'
                              CHECK (status IN (
                                  'WAITING','CALLING','SERVING',
                                  'COMPLETED','NO_SHOW','HOLD','TRANSFERRED'
                              )),

    counter_id   UUID         REFERENCES counters(id),
    teller_id    UUID,        -- application-managed; no FK to keep it simple

    -- Timestamps for KPI calculations
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    called_at    TIMESTAMPTZ,
    served_at    TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);

-- Supports the VIP-priority FIFO dequeue query with row-level locking.
CREATE INDEX IF NOT EXISTS idx_tickets_queue
    ON tickets (prefix, status, is_vip DESC, created_at ASC);

-- ── ticket_events (Audit Log / Event Sourcing) ────────────────────────────────

CREATE TABLE IF NOT EXISTS ticket_events (
    id               UUID         PRIMARY KEY DEFAULT uuid_generate_v4(),
    ticket_id        UUID         NOT NULL REFERENCES tickets(id),
    from_status      TEXT         NOT NULL,
    to_status        TEXT         NOT NULL,

    -- Who processed this transition
    counter_id       UUID         REFERENCES counters(id),
    teller_id        UUID,

    -- Pre-computed duration in the from_status for fast KPI aggregations
    duration_seconds BIGINT,

    notes            TEXT,
    occurred_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Supports per-ticket event history lookups.
CREATE INDEX IF NOT EXISTS idx_ticket_events_ticket_id
    ON ticket_events (ticket_id, occurred_at DESC);

-- Supports KPI aggregations by status transition type.
CREATE INDEX IF NOT EXISTS idx_ticket_events_transition
    ON ticket_events (from_status, to_status, occurred_at);

-- ── Seed data (example counters) ─────────────────────────────────────────────

INSERT INTO counters (id, name, is_active) VALUES
    ('11111111-0000-0000-0000-000000000001', 'Counter A1', TRUE),
    ('11111111-0000-0000-0000-000000000002', 'Counter A2', TRUE),
    ('11111111-0000-0000-0000-000000000003', 'Counter B1', TRUE),
    ('11111111-0000-0000-0000-000000000004', 'VIP Counter', TRUE)
ON CONFLICT DO NOTHING;

INSERT INTO counter_prefixes (counter_id, prefix) VALUES
    ('11111111-0000-0000-0000-000000000001', 'A'),
    ('11111111-0000-0000-0000-000000000001', 'V'),
    ('11111111-0000-0000-0000-000000000002', 'A'),
    ('11111111-0000-0000-0000-000000000003', 'B'),
    ('11111111-0000-0000-0000-000000000004', 'V'),
    ('11111111-0000-0000-0000-000000000004', 'A'),
    ('11111111-0000-0000-0000-000000000004', 'B')
ON CONFLICT DO NOTHING;
