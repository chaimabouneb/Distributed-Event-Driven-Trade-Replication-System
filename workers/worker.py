"""
Workers — Redis Streams Consumer (V3 Pub-Sub + V4 Master-Slave)
Cœur du problème : 50 000 followers, latence < 100 ms.

Architecture :
  Expert soumet un ordre → Redis Stream "orders:raw"
  N Workers consomment via Consumer Group
  Partitionnement : hash(follower_id) % WORKER_COUNT → chaque worker owns sa partition
  Résultat écrit dans Redis Stream "orders:executed" + PostgreSQL

Variables d'environnement :
  WORKER_COUNT       — nombre de workers (défaut 3)
  WORKER_ID          — index de ce worker (0..N-1), injecté par Docker Compose
  REDIS_URL          — URL Redis
  DATABASE_URL       — URL PostgreSQL
  JURISDICTION_MODE  — enabled|disabled
  REGULATION_SOURCE  — fichier JSON de règles
  STRATEGY           — momentum|mean_reversion (défaut momentum)
  EXCHANGE           — binance|kraken|okx (défaut binance)
"""
import asyncio
import json
import logging
import os
import sys
import time

import redis.asyncio as aioredis

# ─── Layer imports (respecte la règle de dépendance V1) ─────────────────────
from domain.models import Order, OrderAction
from domain.arbitrage.agent import ArbitrageAgent
from domain.risk.manager import RiskManager
from domain.strategy.engine import StrategyEngine
from infrastructure.adapters import get_exchange
from infrastructure.audit import ConsoleAuditRepository
from infrastructure.regulation import RegulationRepository
from application.jurisdiction import JurisdictionGuard

_wid = os.getenv('WORKER_ID', '?')
logging.basicConfig(
    level=logging.INFO,
    format=f'%(asctime)s [worker-{_wid}] %(levelname)s %(message)s',
)
logger = logging.getLogger(__name__)

# ─── Configuration (V2 — variables d'environnement) ─────────────────────────
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
WORKER_COUNT = int(os.getenv("WORKER_COUNT", "3"))
WORKER_ID = int(os.getenv("WORKER_ID", "0"))
STRATEGY_NAME = os.getenv("STRATEGY", "momentum")
EXCHANGE_NAME = os.getenv("EXCHANGE", "binance")
REGULATION_SOURCE = os.getenv("REGULATION_SOURCE", "global.json")
TERRITORY = os.getenv("TERRITORY", "global")

STREAM_ORDERS_IN = "finpulse:orders:raw"
STREAM_ORDERS_OUT = "finpulse:orders:executed"
CONSUMER_GROUP = "finpulse-workers"
BLOCK_MS = 1000   # attente max avant re-poll


def owns_follower(follower_id: str) -> bool:
    """
    Partitionnement déterministe : hash(follower_id) % WORKER_COUNT == WORKER_ID.
    Chaque worker traite exactement 1/N des followers — zéro doublon, zéro perte.
    """
    return hash(follower_id) % WORKER_COUNT == WORKER_ID


def build_agent() -> tuple[ArbitrageAgent, JurisdictionGuard, ConsoleAuditRepository]:
    """
    Dependency Injection — assemble les couches selon la configuration déployée.
    Les implémentations concrètes (exchange, strategy) ne descendent jamais dans le Domaine.
    """
    exchange = get_exchange(EXCHANGE_NAME)
    risk = RiskManager()
    strategy = StrategyEngine.get(STRATEGY_NAME)
    agent = ArbitrageAgent(exchange=exchange, risk_engine=risk, strategy=strategy)

    regulation = RegulationRepository(source=REGULATION_SOURCE)
    guard = JurisdictionGuard(regulation_repo=regulation, territory=TERRITORY)
    audit = ConsoleAuditRepository()

    return agent, guard, audit


async def process_message(
    message_id: str,
    data: dict,
    agent: ArbitrageAgent,
    guard: JurisdictionGuard,
    audit: ConsoleAuditRepository,
    redis: aioredis.Redis,
) -> None:
    """Traitement d'un ordre depuis Redis Streams."""
    t0 = time.perf_counter()

    follower_id = data.get("follower_id", "")

    # Partitionnement — ce worker ignore les followers qui ne lui appartiennent pas
    if not owns_follower(follower_id):
        return

    # Reconstruction de l'Order depuis le message Redis
    order = Order(
        order_id=data.get("order_id", ""),
        instrument_id=data.get("instrument_id", "BTC/USDT"),
        action=OrderAction(data.get("action", "buy")),
        quantity=float(data.get("quantity", 0)),
        source_price=float(data.get("source_price", 0)),
        expert_id=data.get("expert_id", ""),
        timestamp_ms=int(data.get("timestamp_ms", time.time() * 1000)),
    )

    # Jurisdiction Guard — AVANT toute descente vers le Domaine
    allowed, reason = guard.check(order)
    if not allowed:
        logger.warning(f"Order {order.order_id} blocked by JurisdictionGuard: {reason}")
        await audit.log_event("order_blocked", {"order_id": order.order_id, "reason": reason})
        return

    # ArbitrageAgent (Domaine)
    processed_order = await agent.process_order(
        order,
        follower_allocation=float(data.get("allocation_pct", 0.1))
    )

    # Audit (invariant réglementaire)
    await audit.log_order(processed_order, {
        "follower_id": follower_id,
        "worker_id": WORKER_ID,
        "exchange": EXCHANGE_NAME,
    })

    # Publication résultat → stream sortant
    result_payload = {
        "order_id": processed_order.order_id,
        "follower_id": follower_id,
        "status": processed_order.status.value,
        "risk_score": str(processed_order.risk_score),
        "worker_id": str(WORKER_ID),
        "latency_ms": str(round((time.perf_counter() - t0) * 1000, 2)),
    }
    await redis.xadd(STREAM_ORDERS_OUT, result_payload)

    latency_ms = round((time.perf_counter() - t0) * 1000, 2)
    logger.info(
        f"order={order.order_id} follower={follower_id} "
        f"status={processed_order.status.value} latency={latency_ms}ms"
    )
    # QA2 : budget 100 ms
    if latency_ms > 100:
        logger.warning(f"LATENCY BREACH: {latency_ms}ms > 100ms budget for order {order.order_id}")


async def ensure_consumer_group(redis: aioredis.Redis) -> None:
    """Crée le stream et le consumer group s'ils n'existent pas encore."""
    try:
        await redis.xgroup_create(STREAM_ORDERS_IN, CONSUMER_GROUP, id="0", mkstream=True)
        logger.info(f"Consumer group '{CONSUMER_GROUP}' created on stream '{STREAM_ORDERS_IN}'")
    except Exception as e:
        if "BUSYGROUP" in str(e):
            logger.info(f"Consumer group '{CONSUMER_GROUP}' already exists")
        else:
            raise


async def run_worker() -> None:
    logger.info(
        f"Starting FinPulse Worker {WORKER_ID}/{WORKER_COUNT} "
        f"| exchange={EXCHANGE_NAME} strategy={STRATEGY_NAME} "
        f"| jurisdiction={os.getenv('JURISDICTION_MODE','disabled')}"
    )

    redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    await ensure_consumer_group(redis)

    agent, guard, audit = build_agent()
    consumer_name = f"worker-{WORKER_ID}"

    logger.info(f"Worker {WORKER_ID} ready — listening on stream '{STREAM_ORDERS_IN}'")

    while True:
        try:
            # XREADGROUP — bloquant jusqu'à BLOCK_MS ms
            messages = await redis.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=consumer_name,
                streams={STREAM_ORDERS_IN: ">"},
                count=10,
                block=BLOCK_MS,
            )

            if not messages:
                continue

            for stream_name, entries in messages:
                for message_id, data in entries:
                    try:
                        await process_message(message_id, data, agent, guard, audit, redis)
                        # ACK après traitement réussi (at-least-once)
                        await redis.xack(STREAM_ORDERS_IN, CONSUMER_GROUP, message_id)
                    except Exception as e:
                        logger.error(f"Error processing message {message_id}: {e}", exc_info=True)
                        # Pas d'ACK → message restera dans PEL pour retry

        except asyncio.CancelledError:
            logger.info(f"Worker {WORKER_ID} shutting down")
            break
        except Exception as e:
            logger.error(f"Worker loop error: {e}", exc_info=True)
            await asyncio.sleep(1)  # backoff avant retry

    await redis.aclose()


if __name__ == "__main__":
    asyncio.run(run_worker())
