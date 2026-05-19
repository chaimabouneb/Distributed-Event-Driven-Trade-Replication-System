"""
Infrastructure Layer — Exchange Adapters
Implémentations de IExchangeConnector pour chaque bourse.
Chaque adaptateur = module indépendant. Ajout bourse = new file, zéro modif Domaine.
"""
import asyncio
import logging
import random
from domain.interfaces import IExchangeConnector
from domain.models import Order

logger = logging.getLogger(__name__)


class BinanceAdapter(IExchangeConnector):
    """
    Adaptateur Binance (mock pour prototype).
    Production : remplacer les méthodes par python-binance / httpx calls.
    """

    async def submit_order(self, order: Order) -> dict:
        # TODO: remplacer par appel API Binance réel
        await asyncio.sleep(0.005)  # simulate ~5ms network latency
        return {
            "exchange": "binance",
            "exchange_order_id": f"BNB-{order.order_id[:8]}",
            "status": "filled",
            "filled_qty": order.quantity,
        }

    async def get_market_snapshot(self, instrument_id: str) -> dict:
        # TODO: remplacer par Binance WebSocket ticker
        return {
            "instrument": instrument_id,
            "last_price": 50000.0 + random.uniform(-100, 100),
            "moving_average": 49980.0,
            "volume_24h": 12345.67,
        }

    def exchange_name(self) -> str:
        return "binance"


class KrakenAdapter(IExchangeConnector):
    """Adaptateur Kraken (mock)."""

    async def submit_order(self, order: Order) -> dict:
        await asyncio.sleep(0.008)
        return {
            "exchange": "kraken",
            "exchange_order_id": f"KRK-{order.order_id[:8]}",
            "status": "filled",
            "filled_qty": order.quantity,
        }

    async def get_market_snapshot(self, instrument_id: str) -> dict:
        return {
            "instrument": instrument_id,
            "last_price": 49990.0 + random.uniform(-150, 150),
            "moving_average": 49970.0,
            "volume_24h": 8901.23,
        }

    def exchange_name(self) -> str:
        return "kraken"


class OKXAdapter(IExchangeConnector):
    """
    Adaptateur OKX — Démonstration du défi SC-V1 / SC-V2.
    2 fichiers créés (ce fichier + enregistrement DI), 0 fichier Domaine modifié.
    """

    async def submit_order(self, order: Order) -> dict:
        await asyncio.sleep(0.006)
        return {
            "exchange": "okx",
            "exchange_order_id": f"OKX-{order.order_id[:8]}",
            "status": "filled",
            "filled_qty": order.quantity,
        }

    async def get_market_snapshot(self, instrument_id: str) -> dict:
        return {
            "instrument": instrument_id,
            "last_price": 50010.0 + random.uniform(-80, 80),
            "moving_average": 49995.0,
            "volume_24h": 6543.89,
        }

    def exchange_name(self) -> str:
        return "okx"


# ─── Dependency Injection Registry ──────────────────────────────────────────
# Enregistrement des adaptateurs disponibles selon config de déploiement.
# La logique de sélection ne descend JAMAIS dans le Domaine.

EXCHANGE_REGISTRY: dict[str, IExchangeConnector] = {
    "binance": BinanceAdapter(),
    "kraken": KrakenAdapter(),
    "okx": OKXAdapter(),
}


def get_exchange(name: str) -> IExchangeConnector:
    adapter = EXCHANGE_REGISTRY.get(name.lower())
    if not adapter:
        raise ValueError(f"Unknown exchange: {name}. Available: {list(EXCHANGE_REGISTRY)}")
    return adapter
