-- ─────────────────────────────────────────────
-- Copy-Trade Orchestration Platform
-- Minimal schema — architecture demo only
-- ─────────────────────────────────────────────

-- ─────────────────────────────────────────────
-- IDEMPOTENCY TABLE
-- Prevents duplicate execution of replicated tasks.
-- Maps idempotency_key → execution result.
-- Key format: {expert_id}-{sequence_id}-{follower_id}
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key     VARCHAR(255) PRIMARY KEY,
    expert_id           VARCHAR(64)  NOT NULL,
    follower_id         VARCHAR(64)  NOT NULL,
    sequence_id         BIGINT       NOT NULL,
    status              VARCHAR(20)  NOT NULL DEFAULT 'pending',
    -- pending | executed | failed | duplicate
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    executed_at         TIMESTAMPTZ,
    worker_id           VARCHAR(64),
    retry_count         INTEGER      NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_idempotency_expert_follower
    ON idempotency_keys (expert_id, follower_id);

CREATE INDEX IF NOT EXISTS idx_idempotency_status
    ON idempotency_keys (status);

-- ─────────────────────────────────────────────
-- SEQUENCE STATE TABLE
-- Tracks the last confirmed sequence_id executed
-- per (expert_id, follower_id) pair.
-- Used to enforce strict BUY-before-SELL ordering.
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS sequence_state (
    expert_id           VARCHAR(64)  NOT NULL,
    follower_id         VARCHAR(64)  NOT NULL,
    last_sequence_id    BIGINT       NOT NULL DEFAULT 0,
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (expert_id, follower_id)
);

-- ─────────────────────────────────────────────
-- TRADE SIGNALS TABLE
-- Records every expert trade signal received.
-- Written by ingestion-service.
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS trade_signals (
    signal_id           VARCHAR(64)  PRIMARY KEY,
    expert_id           VARCHAR(64)  NOT NULL,
    instrument          VARCHAR(32)  NOT NULL,
    action              VARCHAR(10)  NOT NULL,  -- BUY | SELL
    quantity            NUMERIC(18,8) NOT NULL,
    price               NUMERIC(18,8) NOT NULL,
    sequence_id         BIGINT       NOT NULL,
    status              VARCHAR(20)  NOT NULL DEFAULT 'received',
    -- received | fanning_out | completed
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    follower_count      INTEGER      NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_signals_expert
    ON trade_signals (expert_id);

-- ─────────────────────────────────────────────
-- EXECUTION LOG TABLE
-- Append-only audit of every worker execution.
-- Mirrors QA3 Shadow Audit Writer concept.
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS execution_log (
    id                  BIGSERIAL    PRIMARY KEY,
    idempotency_key     VARCHAR(255) NOT NULL,
    expert_id           VARCHAR(64)  NOT NULL,
    follower_id         VARCHAR(64)  NOT NULL,
    signal_id           VARCHAR(64)  NOT NULL,
    sequence_id         BIGINT       NOT NULL,
    action              VARCHAR(10)  NOT NULL,
    status              VARCHAR(20)  NOT NULL,
    worker_id           VARCHAR(64),
    duration_ms         INTEGER,
    retry_count         INTEGER      NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_execlog_signal
    ON execution_log (signal_id);

-- ─────────────────────────────────────────────
-- WORKER HEALTH TABLE
-- Written by each worker on startup/heartbeat.
-- Read by monitoring queries.
-- ─────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS worker_health (
    worker_id           VARCHAR(64)  PRIMARY KEY,
    hostname            VARCHAR(128),
    status              VARCHAR(20)  NOT NULL DEFAULT 'active',
    -- active | degraded | stopped
    last_heartbeat      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    tasks_processed     BIGINT       NOT NULL DEFAULT 0,
    tasks_failed        BIGINT       NOT NULL DEFAULT 0
);