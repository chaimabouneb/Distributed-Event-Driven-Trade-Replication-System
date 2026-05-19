"""
Presentation Layer — API Gateway (FastAPI)
Couche 4 : Dashboard UI, Trading Controller, WebSocket Handler, Auth Gateway.
Communique uniquement avec la couche Application via Orchestrator.
Ne contient aucune logique métier — Information Hiding.
"""
import asyncio
import json
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from typing import Annotated

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Header, WebSocket, WebSocketDisconnect
from pydantic import BaseModel

logger = logging.getLogger(__name__)

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
STREAM_ORDERS_IN = "finpulse:orders:raw"
STREAM_ORDERS_OUT = "finpulse:orders:executed"

redis_client: aioredis.Redis = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    logger.info("FinPulse API Gateway started")
    yield
    await redis_client.aclose()


app = FastAPI(
    title="FinPulse API Gateway",
    description="Copy-Trade Orchestration Platform — Presentation Layer",
    version="1.0.0",
    lifespan=lifespan,
)


# ─── Pydantic Models (Presentation Layer only) ──────────────────────────────

class OrderRequest(BaseModel):
    instrument_id: str
    action: str           # "buy" | "sell"
    quantity: float
    source_price: float
    follower_ids: list[str]   # liste des followers à notifier
    allocation_pct: float = 0.1


class OrderResponse(BaseModel):
    order_id: str
    queued_count: int
    stream: str
    timestamp_ms: int


# ─── Auth Gateway ────────────────────────────────────────────────────────────

def verify_token(authorization: str | None) -> str:
    """
    Valide le JWT en entrée. Production : utiliser python-jose + secret.
    Ici : validation simplifiée pour le prototype.
    """
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing or invalid Authorization header")
    token = authorization.removeprefix("Bearer ")
    # TODO: décoder et vérifier la signature JWT
    # Pour le prototype : on extrait l'expert_id du token opaque
    return token.split(".")[-1] if "." in token else "expert-demo"


# ─── Trading Controller ──────────────────────────────────────────────────────

@app.post("/orders/expert", response_model=OrderResponse)
async def submit_expert_order(
    order: OrderRequest,
    authorization: Annotated[str | None, Header()] = None,
):
    """
    Point d'entrée HTTP pour les ordres Expert.
    Valide la forme de la requête → publie dans Redis Streams → retour immédiat.
    Aucune logique métier ici — délégué aux workers via Redis.
    """
    expert_id = verify_token(authorization)

    if order.quantity <= 0:
        raise HTTPException(status_code=400, detail="quantity must be > 0")
    if order.action not in ("buy", "sell"):
        raise HTTPException(status_code=400, detail="action must be 'buy' or 'sell'")
    if not order.follower_ids:
        raise HTTPException(status_code=400, detail="follower_ids cannot be empty")

    order_id = str(uuid.uuid4())
    timestamp_ms = int(time.time() * 1000)
    queued = 0

    # Publication dans Redis Streams — un message par follower
    # Les workers partitionnent par hash(follower_id) % N
    for follower_id in order.follower_ids:
        message = {
            "order_id": f"{order_id}-{follower_id[:8]}",
            "instrument_id": order.instrument_id,
            "action": order.action,
            "quantity": str(order.quantity),
            "source_price": str(order.source_price),
            "expert_id": expert_id,
            "follower_id": follower_id,
            "allocation_pct": str(order.allocation_pct),
            "timestamp_ms": str(timestamp_ms),
        }
        await redis_client.xadd(STREAM_ORDERS_IN, message)
        queued += 1

    logger.info(f"Expert {expert_id}: queued {queued} follower orders for instrument {order.instrument_id}")

    return OrderResponse(
        order_id=order_id,
        queued_count=queued,
        stream=STREAM_ORDERS_IN,
        timestamp_ms=timestamp_ms,
    )


@app.get("/orders/results")
async def get_recent_results(limit: int = 20):
    """Lecture des derniers ordres exécutés depuis le stream de sortie."""
    messages = await redis_client.xrevrange(STREAM_ORDERS_OUT, count=limit)
    results = [
        {"message_id": mid, **data}
        for mid, data in messages
    ]
    return {"results": results, "count": len(results)}


@app.get("/health")
async def health():
    ping = await redis_client.ping()
    return {
        "status": "ok",
        "redis": "ok" if ping else "error",
        "jurisdiction_mode": os.getenv("JURISDICTION_MODE", "disabled"),
        "regulation_source": os.getenv("REGULATION_SOURCE", "global.json"),
    }


# ─── WebSocket Handler — confirmations temps réel ───────────────────────────

@app.websocket("/ws/orders")
async def websocket_orders(websocket: WebSocket):
    """
    Gère les connexions persistantes des followers.
    Délègue tout traitement à l'Orchestrator (ici: écoute Redis Streams).
    """
    await websocket.accept()
    last_id = "$"
    try:
        while True:
            messages = await redis_client.xread(
                streams={STREAM_ORDERS_OUT: last_id},
                block=500,
                count=5,
            )
            if messages:
                for _, entries in messages:
                    for message_id, data in entries:
                        await websocket.send_text(json.dumps(data))
                        last_id = message_id
    except WebSocketDisconnect:
        logger.info("WebSocket client disconnected")
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
