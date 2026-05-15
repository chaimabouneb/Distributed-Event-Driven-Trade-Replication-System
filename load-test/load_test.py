"""
Load test — sends N expert trade signals to the ingestion service.
Usage:
  python load_test.py --signals 5 --expert expert_42
"""

import argparse
import httpx
import time
import random

BASE_URL = "http://localhost:8000"

INSTRUMENTS = ["BTC/USD", "ETH/USD", "EUR/USD", "GBP/USD"]

def send_signal(expert_id: str, action: str, instrument: str, seq: int):
    payload = {
        "expert_id": expert_id,
        "instrument": instrument,
        "action": action,
        "quantity": round(random.uniform(0.1, 2.0), 2),
        "price": round(random.uniform(1000, 70000), 2),
    }
    t0 = time.perf_counter()
    r = httpx.post(f"{BASE_URL}/trade-signals", json=payload, timeout=10)
    elapsed = (time.perf_counter() - t0) * 1000
    print(f"  [{seq}] {action} {instrument} → {r.status_code} | {elapsed:.1f}ms | {r.json().get('signal_id','?')[:8]}")
    return r.status_code == 202

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--signals", type=int, default=3)
    parser.add_argument("--expert", type=str, default="expert_42")
    parser.add_argument("--delay", type=float, default=1.0, help="Seconds between signals")
    args = parser.parse_args()

    print(f"\n=== Load Test: {args.signals} signals for {args.expert} ===\n")

    # Always send BUY before SELL to test ordering
    for i in range(args.signals):
        action = "BUY" if i % 2 == 0 else "SELL"
        instrument = random.choice(INSTRUMENTS)
        ok = send_signal(args.expert, action, instrument, i + 1)
        if args.delay > 0:
            time.sleep(args.delay)

    print(f"\n=== Done. Check stats at {BASE_URL}/stats ===")
    r = httpx.get(f"{BASE_URL}/stats")
    import json
    print(json.dumps(r.json(), indent=2))

if __name__ == "__main__":
    main()