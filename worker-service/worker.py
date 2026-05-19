"""
Worker Service — CORE ARCHITECTURE COMPONENT
─────────────────────────────────────────────
Consumes replication tasks from RabbitMQ.
Implements:
  - Idempotency (via PostgreSQL idempotency_keys table)
  - Ordering guarantee (via sequence_state table)
  - Simulated execution (sleep + random outcome)
  - Retry on out-of-order tasks
  - Prometheus metrics

QA mapping:
  QA3 Integrity: idempotency_key checked before execution
  QA1 Availability: NACK + requeue on transient failure
  QA2 Performance: minimal DB round-trips, indexed lookups
"""

import os
import json
import time
import uuid
import random
import logging
import socket
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST

import pika
import psycopg2

logging.basicConfig(level=logging.INFO, format="%(asctime)s [worker] %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
RABBITMQ_URL       = os.getenv("CELERY_BROKER_URL", "amqp://admin:admin123@rabbitmq:5672/%2F")
DATABASE_URL       = os.getenv("DATABASE_URL", "postgresql://copytrade:copytrade123@postgres:5432/copytrade")
REPLICATION_QUEUE  = "replication_tasks"
METRICS_PORT       = int(os.getenv("METRICS_PORT", "8002"))
WORKER_ID          = f"{socket.gethostname()}-{uuid.uuid4().hex[:6]}"

# Simulated execution config
EXEC_MIN_MS        = int(os.getenv("EXEC_MIN_MS", "5"))
EXEC_MAX_MS        = int(os.getenv("EXEC_MAX_MS", "30"))
FAILURE_RATE       = float(os.getenv("FAILURE_RATE", "0.02"))  # 2% simulated failures
MAX_RETRY_REQUEUE  = int(os.getenv("MAX_RETRY_REQUEUE", "3"))

# ─────────────────────────────────────────────
# PROMETHEUS METRICS
# ─────────────────────────────────────────────
tasks_received    = Counter("worker_tasks_received_total", "Tasks received", ["worker_id"])
tasks_executed    = Counter("worker_tasks_executed_total", "Tasks executed successfully", ["worker_id"])
tasks_duplicates  = Counter("worker_tasks_duplicates_total", "Duplicate tasks skipped", ["worker_id"])
tasks_failed      = Counter("worker_tasks_failed_total", "Tasks that failed execution", ["worker_id"])
tasks_requeued    = Counter("worker_tasks_requeued_total", "Tasks requeued (out-of-order)", ["worker_id"])
exec_latency      = Histogram("worker_exec_latency_seconds", "Task execution latency",
                              buckets=[.005, .01, .025, .05, .1, .25, .5, 1.0])
tasks_in_flight   = Gauge("worker_tasks_in_flight", "Tasks currently being processed")

# ─────────────────────────────────────────────
# PROMETHEUS HTTP SERVER
# ─────────────────────────────────────────────
class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/metrics":
            data = generate_latest()
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.end_headers()
            self.wfile.write(data)
        elif self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')
        else:
            self.send_response(404)
            self.end_headers()
    def log_message(self, *args): pass

def start_metrics_server():
    server = HTTPServer(("0.0.0.0", METRICS_PORT), MetricsHandler)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    log.info("Metrics server on :%d (worker_id=%s)", METRICS_PORT, WORKER_ID)

# ─────────────────────────────────────────────
# DB HELPERS
# ─────────────────────────────────────────────
def get_db_conn():
    for attempt in range(10):
        try:
            conn = psycopg2.connect(DATABASE_URL)
            conn.autocommit = False
            return conn
        except Exception as e:
            log.warning("DB not ready: %s (attempt %d)", e, attempt + 1)
            time.sleep(3)
    raise RuntimeError("Cannot connect to PostgreSQL")

def register_heartbeat(conn):
    """Write worker presence to worker_health table."""
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO worker_health (worker_id, hostname, status, last_heartbeat)
            VALUES (%s, %s, 'active', NOW())
            ON CONFLICT (worker_id) DO UPDATE
            SET last_heartbeat = NOW(), status = 'active'
        """, (WORKER_ID, socket.gethostname()))
    conn.commit()

# ─────────────────────────────────────────────
# IDEMPOTENCY CHECK
# ─────────────────────────────────────────────
def check_and_claim_idempotency(conn, task: dict) -> bool:
    """
    Try to insert idempotency_key with status='pending'.
    Returns True if this worker claimed the task (first time).
    Returns False if duplicate (already executed or claimed).

    Uses INSERT ... ON CONFLICT DO NOTHING — atomic, no race condition.
    """
    key = task["idempotency_key"]
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO idempotency_keys
                (idempotency_key, expert_id, follower_id, sequence_id, status, worker_id)
            VALUES (%s, %s, %s, %s, 'pending', %s)
            ON CONFLICT (idempotency_key) DO NOTHING
        """, (key, task["expert_id"], task["follower_id"], task["sequence_id"], WORKER_ID))
        inserted = cur.rowcount  # 1 = claimed, 0 = duplicate
    conn.commit()
    return inserted == 1

# ─────────────────────────────────────────────
# ORDERING CHECK
# ─────────────────────────────────────────────
def check_ordering(conn, task: dict) -> bool:
    """
    Ensures this task's sequence_id is the next expected one for this
    (expert_id, follower_id) pair.

    Strategy: compare task.sequence_id against last_sequence_id in sequence_state.
    If task.sequence_id > last_sequence_id + 1 → out of order → requeue.
    If task.sequence_id <= last_sequence_id → already processed (should have been caught
    by idempotency, but belt-and-suspenders).

    Returns True if ordering is satisfied.
    """
    expert_id   = task["expert_id"]
    follower_id = task["follower_id"]
    seq_id      = task["sequence_id"]

    with conn.cursor() as cur:
        cur.execute("""
            SELECT last_sequence_id FROM sequence_state
            WHERE expert_id = %s AND follower_id = %s
            FOR UPDATE
        """, (expert_id, follower_id))
        row = cur.fetchone()
        last_seq = row[0] if row else 0

    if seq_id > last_seq + 1:
        # Out of order — something before this hasn't arrived yet
        log.debug("Out-of-order: expert=%s follower=%s seq=%d last=%d",
                  expert_id, follower_id, seq_id, last_seq)
        return False
    return True

def advance_sequence(conn, task: dict):
    """Update sequence_state after successful execution."""
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO sequence_state (expert_id, follower_id, last_sequence_id)
            VALUES (%s, %s, %s)
            ON CONFLICT (expert_id, follower_id) DO UPDATE
            SET last_sequence_id = GREATEST(sequence_state.last_sequence_id, EXCLUDED.last_sequence_id),
                updated_at = NOW()
        """, (task["expert_id"], task["follower_id"], task["sequence_id"]))
    conn.commit()

# ─────────────────────────────────────────────
# SIMULATED EXECUTION
# ─────────────────────────────────────────────
def simulate_execution(task: dict) -> tuple[bool, int]:
    """
    Simulate brokerage execution.
    Returns (success: bool, duration_ms: int)
    """
    delay_ms = random.randint(EXEC_MIN_MS, EXEC_MAX_MS)
    time.sleep(delay_ms / 1000.0)

    # Simulate occasional failures (2% rate)
    success = random.random() > FAILURE_RATE
    return success, delay_ms

# ─────────────────────────────────────────────
# FINALIZE TASK
# ─────────────────────────────────────────────
def finalize_task(conn, task: dict, status: str, duration_ms: int):
    """Update idempotency_keys + write to execution_log."""
    key = task["idempotency_key"]

    with conn.cursor() as cur:
        # Update idempotency record
        cur.execute("""
            UPDATE idempotency_keys
            SET status = %s, executed_at = NOW()
            WHERE idempotency_key = %s
        """, (status, key))

        # Append-only audit log
        cur.execute("""
            INSERT INTO execution_log
                (idempotency_key, expert_id, follower_id, signal_id,
                 sequence_id, action, status, worker_id, duration_ms)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            key,
            task["expert_id"],
            task["follower_id"],
            task["signal_id"],
            task["sequence_id"],
            task["action"],
            status,
            WORKER_ID,
            duration_ms,
        ))

    conn.commit()

# ─────────────────────────────────────────────
# MAIN TASK HANDLER
# ─────────────────────────────────────────────
def on_task_received(ch, method, properties, body):
    t_start = time.perf_counter()
    tasks_in_flight.inc()

    try:
        task = json.loads(body)
    except Exception:
        log.error("Invalid JSON body — discarding")
        ch.basic_ack(delivery_tag=method.delivery_tag)
        tasks_in_flight.dec()
        return

    tasks_received.labels(worker_id=WORKER_ID).inc()
    key = task.get("idempotency_key", "unknown")
    seq = task.get("sequence_id", -1)

    log.debug("Received task key=%s expert=%s follower=%s seq=%d action=%s",
              key, task.get("expert_id"), task.get("follower_id"), seq, task.get("action"))

    conn = get_db_conn()
    try:
        # ── 1. Idempotency check
        claimed = check_and_claim_idempotency(conn, task)
        if not claimed:
            # Duplicate — skip silently
            tasks_duplicates.labels(worker_id=WORKER_ID).inc()
            log.debug("DUPLICATE skipped: key=%s", key)
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        # ── 2. Ordering check
        # NOTE: for demo with 50k followers, strict ordering per-follower
        # adds significant DB load. We enforce ordering only for the
        # same (expert, follower) pair — this is correct and efficient
        # because sequence_state is indexed on (expert_id, follower_id).
        in_order = check_ordering(conn, task)
        if not in_order:
            # Release the claim (set back to allow retry)
            with conn.cursor() as cur:
                cur.execute("DELETE FROM idempotency_keys WHERE idempotency_key = %s", (key,))
            conn.commit()

            tasks_requeued.labels(worker_id=WORKER_ID).inc()
            # NACK + requeue — RabbitMQ will redeliver
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            log.debug("OUT-OF-ORDER requeued: key=%s seq=%d", key, seq)
            return

        # ── 3. Simulate execution
        success, duration_ms = simulate_execution(task)

        if success:
            # Advance ordering state
            advance_sequence(conn, task)
            finalize_task(conn, task, "executed", duration_ms)
            tasks_executed.labels(worker_id=WORKER_ID).inc()
            exec_latency.observe(duration_ms / 1000.0)

            # Update worker heartbeat every 1000 tasks (cheap)
            if random.randint(0, 999) == 0:
                register_heartbeat(conn)

            ch.basic_ack(delivery_tag=method.delivery_tag)
        else:
            # Simulated execution failure — update status, NACK for retry
            finalize_task(conn, task, "failed", duration_ms)
            tasks_failed.labels(worker_id=WORKER_ID).inc()
            log.warning("Execution FAILED (simulated): key=%s — will retry", key)
            # Reset to allow retry
            with conn.cursor() as cur:
                cur.execute("UPDATE idempotency_keys SET status = 'pending' WHERE idempotency_key = %s", (key,))
            conn.commit()
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    except Exception as e:
        log.error("Unexpected worker error: %s", e)
        try:
            conn.rollback()
        except Exception:
            pass
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
    finally:
        conn.close()
        tasks_in_flight.dec()
        elapsed = time.perf_counter() - t_start
        log.debug("Task handled in %.2fms", elapsed * 1000)

# ─────────────────────────────────────────────
# RABBITMQ CONNECTION
# ─────────────────────────────────────────────
def connect_rabbitmq():
    for attempt in range(15):
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            params.heartbeat = 60
            conn = pika.BlockingConnection(params)
            ch   = conn.channel()
            ch.queue_declare(queue=REPLICATION_QUEUE, durable=True,
                             arguments={"x-message-ttl": 3600000})
            log.info("RabbitMQ connected (attempt %d)", attempt + 1)
            return conn, ch
        except Exception as e:
            log.warning("RabbitMQ not ready: %s (retrying…)", e)
            time.sleep(3)
    raise RuntimeError("Cannot connect to RabbitMQ")

# ─────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────
def main():
    log.info("Worker service starting (worker_id=%s)…", WORKER_ID)
    start_metrics_server()

    rmq_conn, ch = connect_rabbitmq()

    # Register heartbeat
    db = get_db_conn()
    try:
        register_heartbeat(db)
    finally:
        db.close()

    # QoS: process 10 tasks concurrently per worker instance
    # This is the key performance tuning knob
    ch.basic_qos(prefetch_count=10)
    ch.basic_consume(queue=REPLICATION_QUEUE, on_message_callback=on_task_received)

    log.info("Worker ready — consuming from '%s'…", REPLICATION_QUEUE)
    try:
        ch.start_consuming()
    except KeyboardInterrupt:
        log.info("Worker shutting down…")
        ch.stop_consuming()
    rmq_conn.close()

if __name__ == "__main__":
    main()

RABBITMQ_URL = RABBITMQ_URL.replace('5672//', '5672/%2F')
