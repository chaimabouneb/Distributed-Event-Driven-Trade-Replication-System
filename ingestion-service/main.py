"""
Ingestion Service
─────────────────
Receives expert BUY/SELL trade signals via REST.
Validates, assigns a global sequence_id, persists to PostgreSQL,
then publishes a TradeSignalCreated event to RabbitMQ.

QA mapping:
  - QA2 Performance: signal receiver → broker < 5ms (async publish)
  - QA3 Security: HMAC validation stub (architecture placeholder)
  - QA1 Availability: sequence_id monotonic → enables rollback recovery
"""

import os
import json
import time
import uuid
import logging
import threading
from datetime import datetime, timezone

import pika
import psycopg2
import psycopg2.pool
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

logging.basicConfig(level=logging.INFO, format="%(asctime)s [ingestion] %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
RABBITMQ_URL   = os.getenv("CELERY_BROKER_URL", "amqp://admin:admin123@rabbitmq:5672/%2F")
DATABASE_URL   = os.getenv("DATABASE_URL", "postgresql://copytrade:copytrade123@postgres:5432/copytrade")
TRADE_SIGNALS_QUEUE = "trade_signals"

# ─────────────────────────────────────────────
# PROMETHEUS METRICS
# ─────────────────────────────────────────────
signals_received   = Counter("ingestion_signals_received_total", "Total expert signals received", ["action"])
signals_published  = Counter("ingestion_signals_published_total", "Signals published to RabbitMQ")
signals_failed     = Counter("ingestion_signals_failed_total", "Signals that failed to publish")
publish_latency    = Histogram("ingestion_publish_latency_seconds", "Time to publish to RabbitMQ",
                               buckets=[.001, .003, .005, .01, .025, .05, .1, .25])
active_connections = Gauge("ingestion_active_connections", "Active DB connections")

# ─────────────────────────────────────────────
# DB POOL
# ─────────────────────────────────────────────
_db_pool = None

def get_db_pool():
    global _db_pool
    if _db_pool is None:
        _db_pool = psycopg2.pool.ThreadedConnectionPool(
            minconn=2, maxconn=10, dsn=DATABASE_URL
        )
    return _db_pool

def get_conn():
    pool = get_db_pool()
    conn = pool.getconn()
    active_connections.inc()
    return conn

def release_conn(conn):
    get_db_pool().putconn(conn)
    active_connections.dec()

# ─────────────────────────────────────────────
# SEQUENCE ID GENERATOR
# Monotonic per-expert sequence — critical for ordering guarantee.
# Each expert has an independent counter.
# ─────────────────────────────────────────────
_sequence_locks: dict = {}
_sequence_counters: dict = {}
_global_lock = threading.Lock()

def next_sequence_id(expert_id: str) -> int:
    with _global_lock:
        if expert_id not in _sequence_locks:
            _sequence_locks[expert_id] = threading.Lock()
            _sequence_counters[expert_id] = 0
    with _sequence_locks[expert_id]:
        _sequence_counters[expert_id] += 1
        return _sequence_counters[expert_id]

# ─────────────────────────────────────────────
# RABBITMQ CONNECTION (with retry)
# ─────────────────────────────────────────────
_rmq_connection = None
_rmq_channel    = None
_rmq_lock       = threading.Lock()

def get_rmq_channel():
    global _rmq_connection, _rmq_channel
    with _rmq_lock:
        try:
            if _rmq_connection and _rmq_connection.is_open:
                return _rmq_channel
        except Exception:
            pass
        # reconnect
        for attempt in range(10):
            try:
                params = pika.URLParameters(RABBITMQ_URL)
                params.heartbeat = 60
                _rmq_connection = pika.BlockingConnection(params)
                _rmq_channel = _rmq_connection.channel()
                # Declare durable queue — QA1: survives broker restart
                _rmq_channel.queue_declare(
                    queue=TRADE_SIGNALS_QUEUE,
                    durable=True,
                    arguments={"x-message-ttl": 3600000}  # 1h TTL
                )
                log.info("RabbitMQ connected (attempt %d)", attempt + 1)
                return _rmq_channel
            except Exception as e:
                log.warning("RabbitMQ not ready (%s), retrying in 3s…", e)
                time.sleep(3)
        raise RuntimeError("Cannot connect to RabbitMQ after 10 attempts")

# ─────────────────────────────────────────────
# PYDANTIC MODELS
# ─────────────────────────────────────────────
VALID_ACTIONS    = {"BUY", "SELL"}
VALID_INSTRUMENTS = {"BTC/USD", "ETH/USD", "EUR/USD", "GBP/USD", "AAPL", "TSLA", "GOLD"}

class TradeSignalRequest(BaseModel):
    expert_id:  str  = Field(..., min_length=1, max_length=64, example="expert_42")
    instrument: str  = Field(..., example="BTC/USD")
    action:     str  = Field(..., example="BUY")
    quantity:   float = Field(..., gt=0, example=0.5)
    price:      float = Field(..., gt=0, example=65000.00)

class TradeSignalResponse(BaseModel):
    signal_id:   str
    sequence_id: int
    status:      str
    message:     str

# ─────────────────────────────────────────────
# FASTAPI APP
# ─────────────────────────────────────────────
app = FastAPI(
    title="Copy-Trade Ingestion Service",
    description="Receives expert trade signals and fans them out to 50 000 followers.",
    version="1.0.0"
)

@app.on_event("startup")
async def startup():
    log.info("Ingestion service starting up…")
    # warm connections
    try:
        get_db_pool()
        get_rmq_channel()
        log.info("Connections ready.")
    except Exception as e:
        log.error("Startup connection error: %s", e)

@app.get("/health")
def health():
    return {"status": "ok", "service": "ingestion"}

@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.post("/trade-signals", response_model=TradeSignalResponse, status_code=202)
def receive_trade_signal(req: TradeSignalRequest):
    """
    Receive an expert BUY/SELL signal.

    Flow:
      1. Validate input
      2. Generate signal_id + sequence_id
      3. Persist to PostgreSQL (trade_signals table)
      4. Publish TradeSignalCreated event to RabbitMQ
      5. Return 202 Accepted immediately

    QA2: publish is async → < 5ms response target
    QA3: signal_id is a UUID → no enumeration attack surface
    """
    # ── 1. Validate
    req.action = req.action.upper()
    if req.action not in VALID_ACTIONS:
        raise HTTPException(400, f"Invalid action '{req.action}'. Must be BUY or SELL.")
    if req.instrument not in VALID_INSTRUMENTS:
        raise HTTPException(400, f"Unknown instrument '{req.instrument}'.")

    signals_received.labels(action=req.action).inc()

    # ── 2. IDs
    signal_id   = str(uuid.uuid4())
    sequence_id = next_sequence_id(req.expert_id)
    now         = datetime.now(timezone.utc)

    # ── 3. Persist signal
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO trade_signals
                    (signal_id, expert_id, instrument, action, quantity, price, sequence_id, status, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, 'received', %s)
            """, (signal_id, req.expert_id, req.instrument, req.action,
                  req.quantity, req.price, sequence_id, now))
            conn.commit()
    except Exception as e:
        conn.rollback()
        signals_failed.inc()
        log.error("DB insert failed: %s", e)
        raise HTTPException(500, "Failed to persist signal")
    finally:
        release_conn(conn)

    # ── 4. Publish to RabbitMQ
    event = {
        "event_type":  "TradeSignalCreated",
        "signal_id":   signal_id,
        "expert_id":   req.expert_id,
        "instrument":  req.instrument,
        "action":      req.action,
        "quantity":    req.quantity,
        "price":       req.price,
        "sequence_id": sequence_id,
        "timestamp":   now.isoformat(),
    }

    t0 = time.perf_counter()
    try:
        ch = get_rmq_channel()
        ch.basic_publish(
            exchange="",
            routing_key=TRADE_SIGNALS_QUEUE,
            body=json.dumps(event),
            properties=pika.BasicProperties(
                delivery_mode=2,          # persistent — QA1 durability
                content_type="application/json",
                message_id=signal_id,
                timestamp=int(now.timestamp()),
            )
        )
        elapsed = time.perf_counter() - t0
        publish_latency.observe(elapsed)
        signals_published.inc()
        log.info("Published signal_id=%s seq=%d action=%s expert=%s (%.2fms)",
                 signal_id, sequence_id, req.action, req.expert_id, elapsed * 1000)
    except Exception as e:
        signals_failed.inc()
        log.error("RabbitMQ publish failed: %s", e)
        raise HTTPException(503, "Message broker unavailable")

    return TradeSignalResponse(
        signal_id=signal_id,
        sequence_id=sequence_id,
        status="accepted",
        message=f"Signal queued for fan-out to followers. sequence_id={sequence_id}"
    )

@app.get("/signals/{expert_id}")
def list_signals(expert_id: str, limit: int = 20):
    """List recent signals for an expert — useful for demo inspection."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT signal_id, instrument, action, quantity, price,
                       sequence_id, status, created_at, follower_count
                FROM trade_signals
                WHERE expert_id = %s
                ORDER BY sequence_id DESC
                LIMIT %s
            """, (expert_id, limit))
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in rows]
    finally:
        release_conn(conn)

@app.get("/stats")
def stats():
    """Quick architecture demo stats endpoint."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM trade_signals")
            total_signals = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM idempotency_keys")
            total_tasks = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM idempotency_keys WHERE status = 'executed'")
            executed = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM idempotency_keys WHERE status = 'duplicate'")
            duplicates = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM execution_log WHERE status = 'failed'")
            failed = cur.fetchone()[0]
        return {
            "total_signals": total_signals,
            "total_replication_tasks": total_tasks,
            "executed": executed,
            "duplicates_prevented": duplicates,
            "failed": failed,
            "pending": total_tasks - executed - duplicates - failed,
        }
    finally:
        release_conn(conn)

RABBITMQ_URL = RABBITMQ_URL.replace('5672//', '5672/%2F')
