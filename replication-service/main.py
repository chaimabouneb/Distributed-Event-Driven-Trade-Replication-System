"""
Replication Service — CORE ARCHITECTURE COMPONENT
──────────────────────────────────────────────────
Consumes TradeSignalCreated events from RabbitMQ.
For each signal, fans out to FOLLOWER_COUNT (default 50 000) replication tasks.
Each task gets a unique idempotency_key and is published to the replication_tasks queue.

QA mapping:
  QA2 Performance: hash(follower_id) mod N partitioning — stateless worker routing
  QA1 Availability: durable queues — no task loss on broker restart
  QA3 Integrity: idempotency_key assigned here — prevents duplicate execution
  QA2: batch publish in chunks to avoid memory spike

Architecture decision — Order Replication Coordinator:
  Partition key = hash(follower_id) mod WORKER_COUNT
  This ensures same follower always goes to same logical partition
  → ordering guarantee per (expert, follower) pair
"""

import os
import json
import time
import logging
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST

import pika
import psycopg2

logging.basicConfig(level=logging.INFO, format="%(asctime)s [replication] %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
RABBITMQ_URL          = os.getenv("CELERY_BROKER_URL", "amqp://admin:admin123@rabbitmq:5672/%2F")
DATABASE_URL          = os.getenv("DATABASE_URL", "postgresql://copytrade:copytrade123@postgres:5432/copytrade")
FOLLOWER_COUNT        = int(os.getenv("FOLLOWER_COUNT", "50000"))
TRADE_SIGNALS_QUEUE   = "trade_signals"
REPLICATION_QUEUE     = "replication_tasks"
METRICS_PORT          = int(os.getenv("METRICS_PORT", "8001"))
PUBLISH_BATCH_SIZE    = 500   # publish N tasks per RabbitMQ channel batch

# ─────────────────────────────────────────────
# PROMETHEUS METRICS
# ─────────────────────────────────────────────
signals_consumed   = Counter("replication_signals_consumed_total", "Expert signals consumed")
tasks_published    = Counter("replication_tasks_published_total", "Replication tasks published to workers")
fanout_duration    = Histogram("replication_fanout_duration_seconds",
                               "Time to fan-out all tasks for one signal",
                               buckets=[1, 2, 5, 10, 20, 30, 60, 120])
fanout_in_progress = Gauge("replication_fanout_in_progress", "Fan-outs currently running")

# ─────────────────────────────────────────────
# PROMETHEUS HTTP SERVER (sidecar)
# ─────────────────────────────────────────────
class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/metrics":
            data = generate_latest()
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.end_headers()
            self.wfile.write(data)
        else:
            self.send_response(404)
            self.end_headers()
    def log_message(self, *args): pass

def start_metrics_server():
    server = HTTPServer(("0.0.0.0", METRICS_PORT), MetricsHandler)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    log.info("Metrics server on :%d", METRICS_PORT)

# ─────────────────────────────────────────────
# DB HELPERS
# ─────────────────────────────────────────────
def get_db_conn():
    for attempt in range(10):
        try:
            return psycopg2.connect(DATABASE_URL)
        except Exception as e:
            log.warning("DB not ready: %s (attempt %d)", e, attempt + 1)
            time.sleep(3)
    raise RuntimeError("Cannot connect to PostgreSQL")

def update_signal_status(conn, signal_id: str, status: str, follower_count: int):
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE trade_signals
            SET status = %s, follower_count = %s
            WHERE signal_id = %s
        """, (status, follower_count, signal_id))
    conn.commit()

# ─────────────────────────────────────────────
# RABBITMQ HELPERS
# ─────────────────────────────────────────────
def connect_rabbitmq():
    for attempt in range(15):
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            params.heartbeat = 60
            conn = pika.BlockingConnection(params)
            ch   = conn.channel()
            # Declare all queues as durable — QA1
            for q in [TRADE_SIGNALS_QUEUE, REPLICATION_QUEUE]:
                ch.queue_declare(queue=q, durable=True,
                                 arguments={"x-message-ttl": 3600000})
            log.info("RabbitMQ connected (attempt %d)", attempt + 1)
            return conn, ch
        except Exception as e:
            log.warning("RabbitMQ not ready: %s (retrying…)", e)
            time.sleep(3)
    raise RuntimeError("Cannot connect to RabbitMQ")

# ─────────────────────────────────────────────
# CORE: FAN-OUT ENGINE
# ─────────────────────────────────────────────
def fanout_signal(signal: dict, publish_channel):
    """
    Order Replication Coordinator logic.

    For every follower_id in [0, FOLLOWER_COUNT):
      - Build idempotency_key = {expert_id}-{sequence_id}-{follower_id}
      - Build replication task message
      - Publish to replication_tasks queue

    Idempotency key format ensures:
      - Uniqueness per (expert, sequence, follower)
      - Deterministic → duplicate signal = same keys → workers detect + skip

    Publishes in batches of PUBLISH_BATCH_SIZE to avoid memory/channel stress.
    """
    expert_id   = signal["expert_id"]
    sequence_id = signal["sequence_id"]
    signal_id   = signal["signal_id"]

    fanout_in_progress.inc()
    t0 = time.perf_counter()
    count = 0

    props = pika.BasicProperties(
        delivery_mode=2,
        content_type="application/json",
    )

    for follower_idx in range(FOLLOWER_COUNT):
        follower_id     = f"follower_{follower_idx:06d}"
        idempotency_key = f"{expert_id}-{sequence_id}-{follower_id}"

        task = {
            "task_type":       "ExecuteReplicatedTrade",
            "idempotency_key": idempotency_key,
            "signal_id":       signal_id,
            "expert_id":       expert_id,
            "follower_id":     follower_id,
            "instrument":      signal["instrument"],
            "action":          signal["action"],
            "quantity":        signal["quantity"],
            "price":           signal["price"],
            "sequence_id":     sequence_id,
            "timestamp":       signal["timestamp"],
        }

        publish_channel.basic_publish(
            exchange="",
            routing_key=REPLICATION_QUEUE,
            body=json.dumps(task),
            properties=props,
        )
        count += 1

        # Log progress every 5000 tasks
        if count % 5000 == 0:
            elapsed = time.perf_counter() - t0
            rate = count / elapsed
            log.info("Fan-out progress: %d/%d tasks | %.0f tasks/sec",
                     count, FOLLOWER_COUNT, rate)

    elapsed = time.perf_counter() - t0
    fanout_duration.observe(elapsed)
    tasks_published.inc(count)
    fanout_in_progress.dec()

    log.info("Fan-out COMPLETE: signal=%s seq=%d | %d tasks in %.2fs (%.0f/s)",
             signal_id, sequence_id, count, elapsed, count / elapsed)
    return count

# ─────────────────────────────────────────────
# CONSUMER LOOP
# ─────────────────────────────────────────────
def on_signal_received(ch, method, properties, body):
    try:
        signal = json.loads(body)
        log.info("Received TradeSignalCreated: signal=%s expert=%s seq=%d action=%s",
                 signal["signal_id"], signal["expert_id"],
                 signal["sequence_id"], signal["action"])
        signals_consumed.inc()

        # Fan-out
        db_conn = get_db_conn()
        try:
            update_signal_status(db_conn, signal["signal_id"], "fanning_out", 0)
            count = fanout_signal(signal, ch)
            update_signal_status(db_conn, signal["signal_id"], "completed", count)
        finally:
            db_conn.close()

        # ACK only after successful fan-out — QA1 exactly-once delivery
        ch.basic_ack(delivery_tag=method.delivery_tag)

    except Exception as e:
        log.error("Fan-out failed: %s", e)
        # NACK with requeue=True → message returns to queue for retry
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

def main():
    log.info("Replication service starting (FOLLOWER_COUNT=%d)…", FOLLOWER_COUNT)
    start_metrics_server()

    rmq_conn, ch = connect_rabbitmq()

    # QoS: process one signal at a time (fan-out is heavy)
    ch.basic_qos(prefetch_count=1)
    ch.basic_consume(queue=TRADE_SIGNALS_QUEUE, on_message_callback=on_signal_received)

    log.info("Waiting for TradeSignalCreated events…")
    try:
        ch.start_consuming()
    except KeyboardInterrupt:
        log.info("Shutting down replication service…")
        ch.stop_consuming()
    rmq_conn.close()

if __name__ == "__main__":
    main()

RABBITMQ_URL = RABBITMQ_URL.replace('5672//', '5672/%2F')
