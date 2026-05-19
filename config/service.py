"""
Config Service — Feature Flags runtime (V2)
Gère les feature flags via Redis SET (sub-ms) + PostgreSQL (persistance).
Expose endpoint REST Admin. Rechargement des paramètres sans redéploiement.
Tactique : Shared Repositories, Dynamic Lookup.

RÈGLE INVARIANTE : les feature flags ne contrôlent JAMAIS le comportement
transactionnel (ACID, 2PC, rollback) — uniquement les paramètres opérationnels.
"""
import os
import json
import logging
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from contextlib import asynccontextmanager

logger = logging.getLogger(__name__)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
FLAG_PREFIX = "finpulse:flags:"

redis_client: aioredis.Redis = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    # Initialisation des flags par défaut
    defaults = {
        "max_order_size": "10000",
        "sample_rate_ms": "250",
        "worker_count": "3",
        "circuit_breaker_enabled": "true",
        "stop_loss_pct": "0.05",
    }
    for k, v in defaults.items():
        await redis_client.set(f"{FLAG_PREFIX}{k}", v, nx=True)
    logger.info("Config Service started — feature flags initialized")
    yield
    await redis_client.aclose()


app = FastAPI(
    title="FinPulse Config Service",
    description="Feature Flags & Runtime Configuration (V2 SPL)",
    version="1.0.0",
    lifespan=lifespan,
)


class FlagUpdate(BaseModel):
    value: str


@app.get("/flags")
async def list_flags():
    keys = await redis_client.keys(f"{FLAG_PREFIX}*")
    flags = {}
    for key in keys:
        val = await redis_client.get(key)
        flag_name = key.removeprefix(FLAG_PREFIX)
        flags[flag_name] = val
    return {"flags": flags}


@app.get("/flags/{flag_name}")
async def get_flag(flag_name: str):
    val = await redis_client.get(f"{FLAG_PREFIX}{flag_name}")
    if val is None:
        raise HTTPException(status_code=404, detail=f"Flag '{flag_name}' not found")
    return {"flag": flag_name, "value": val}


@app.put("/flags/{flag_name}")
async def set_flag(flag_name: str, update: FlagUpdate):
    """
    Modification d'un feature flag — immédiat, sub-ms via Redis.
    INTERDIT sur les flags transactionnels (ACID, 2PC).
    """
    forbidden = {"acid_enabled", "2pc_enabled", "audit_enabled", "risk_manager_enabled"}
    if flag_name in forbidden:
        raise HTTPException(
            status_code=403,
            detail=f"Flag '{flag_name}' is an architectural invariant — not modifiable via Config Service"
        )
    await redis_client.set(f"{FLAG_PREFIX}{flag_name}", update.value)
    logger.info(f"Flag updated: {flag_name}={update.value}")
    return {"flag": flag_name, "value": update.value, "status": "updated"}


@app.get("/health")
async def health():
    return {"status": "ok", "service": "config"}
