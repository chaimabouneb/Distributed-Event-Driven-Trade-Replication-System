"""
Infrastructure Layer — Audit Repository
Append-only vers PostgreSQL Cold DB.
Invariant réglementaire — jamais désactivable, jamais feature-flaggé.
Tactique : Maintain Audit Trail (QA3).
"""
import asyncio
import json
import logging
import time
from domain.interfaces import IAuditRepository
from domain.models import Order

logger = logging.getLogger(__name__)


class PostgresAuditRepository(IAuditRepository):
    """
    Implémentation append-only de IAuditRepository.
    Toutes les écritures sont INSERTS — jamais de UPDATE/DELETE sur les logs.
    """

    def __init__(self, db_pool=None):
        self._pool = db_pool  # asyncpg pool injecté au démarrage

    async def log_order(self, order: Order, context: dict) -> None:
        payload = {
            "order_id": order.order_id,
            "instrument_id": order.instrument_id,
            "action": order.action.value,
            "quantity": order.quantity,
            "risk_score": order.risk_score,
            "status": order.status.value,
            "timestamp_ms": order.timestamp_ms,
            "expert_id": order.expert_id,
            **context,
        }
        await self._insert("order_audit", payload)

    async def log_event(self, event_type: str, payload: dict) -> None:
        await self._insert("event_audit", {
            "event_type": event_type,
            "payload": json.dumps(payload),
            "timestamp_ms": int(time.time() * 1000),
        })

    async def _insert(self, table: str, data: dict) -> None:
        if self._pool is None:
            # Mode prototype sans DB : log vers stdout
            logger.info(f"[AUDIT:{table}] {json.dumps(data)}")
            return
        async with self._pool.acquire() as conn:
            cols = ", ".join(data.keys())
            placeholders = ", ".join(f"${i+1}" for i in range(len(data)))
            await conn.execute(
                f"INSERT INTO {table} ({cols}) VALUES ({placeholders})",
                *data.values()
            )


class ConsoleAuditRepository(IAuditRepository):
    """Implémentation console pour tests / CI sans base de données."""

    async def log_order(self, order: Order, context: dict) -> None:
        logger.info(f"[AUDIT:order] {order.order_id} status={order.status.value} risk={order.risk_score:.3f}")

    async def log_event(self, event_type: str, payload: dict) -> None:
        logger.info(f"[AUDIT:event] {event_type} payload={json.dumps(payload)}")
