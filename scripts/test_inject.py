#!/usr/bin/env python3
"""
Script de test — Injecte des ordres dans Redis Streams et observe les workers.
Usage : python scripts/test_inject.py [--followers N] [--orders N]

Ce script simule un Expert qui soumet un ordre pour N followers.
Les workers consomment via Consumer Group + hash partitioning.
"""
import asyncio
import argparse
import json
import time
import uuid
import redis.asyncio as aioredis

REDIS_URL = "redis://localhost:6379"
STREAM_IN = "finpulse:orders:raw"
STREAM_OUT = "finpulse:orders:executed"


async def inject_orders(n_followers: int, n_orders: int):
    r = aioredis.from_url(REDIS_URL, decode_responses=True)

    # Génère des follower_ids fictifs
    followers = [f"follower-{i:05d}" for i in range(n_followers)]
    print(f"[inject] {n_followers} followers, {n_orders} ordres expert")

    for order_idx in range(n_orders):
        expert_order_id = str(uuid.uuid4())
        instrument = "BTC/USDT"
        price = 50000.0 + (order_idx * 10)

        t0 = time.perf_counter()
        for follower_id in followers:
            msg = {
                "order_id": f"{expert_order_id}-{follower_id[:8]}",
                "instrument_id": instrument,
                "action": "buy" if order_idx % 2 == 0 else "sell",
                "quantity": "0.001",
                "source_price": str(price),
                "expert_id": "expert-demo",
                "follower_id": follower_id,
                "allocation_pct": "0.05",
                "timestamp_ms": str(int(time.time() * 1000)),
            }
            await r.xadd(STREAM_IN, msg)

        publish_ms = (time.perf_counter() - t0) * 1000
        print(f"[order {order_idx+1}/{n_orders}] {n_followers} messages publiés en {publish_ms:.1f}ms")
        await asyncio.sleep(0.5)

    print(f"\n[inject] Terminé. Lecture des résultats depuis '{STREAM_OUT}'...")
    await asyncio.sleep(2)

    results = await r.xrange(STREAM_OUT, count=50)
    print(f"\n[results] {len(results)} ordres exécutés :")
    for msg_id, data in results[-10:]:  # affiche les 10 derniers
        print(f"  order={data.get('order_id','?')[:16]}... "
              f"follower={data.get('follower_id','?')[:16]} "
              f"status={data.get('status','?')} "
              f"worker={data.get('worker_id','?')} "
              f"latency={data.get('latency_ms','?')}ms")

    await r.aclose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--followers", type=int, default=10, help="Nombre de followers (défaut 10)")
    parser.add_argument("--orders", type=int, default=3, help="Nombre d'ordres expert (défaut 3)")
    args = parser.parse_args()
    asyncio.run(inject_orders(args.followers, args.orders))
