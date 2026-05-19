"""
Domain Layer — Arbitrage Agent (Cœur métier)
PROTÉGÉ : n'importe rien de l'Infrastructure, rien des couches supérieures.
Reçoit un Order abstrait — ignore totalement l'identité du trader.
"""
from domain.interfaces import IExchangeConnector, IRiskEngine, IStrategy
from domain.models import Order, OrderStatus
import logging

logger = logging.getLogger(__name__)


class ArbitrageAgent:
    """
    Décide de l'action d'arbitrage selon la stratégie active.
    Core asset fixe — invariant métier présent dans toutes les configurations.
    Consomme uniquement des interfaces abstraites — jamais d'implémentation concrète.
    """

    def __init__(
        self,
        exchange: IExchangeConnector,
        risk_engine: IRiskEngine,
        strategy: IStrategy,
    ):
        # Injection de dépendances — les implémentations concrètes restent hors Domaine
        self._exchange = exchange
        self._risk = risk_engine
        self._strategy = strategy

    async def process_order(self, order: Order, follower_allocation: float = 1.0) -> Order:
        """
        Pipeline d'arbitrage :
        1. Évaluation du risque (in-process, jamais réseau)
        2. Décision stratégique
        3. Soumission à la bourse via interface abstraite
        """
        # Étape 1 — Risk (ACID, non configurable)
        risk_score = await self._risk.evaluate(order, follower_allocation)
        order.risk_score = risk_score.score

        if not risk_score.approved:
            logger.warning(f"Order {order.order_id} rejected by RiskManager: {risk_score.reason}")
            order.status = OrderStatus.REJECTED
            return order

        # Étape 2 — Décision stratégique
        snapshot = await self._exchange.get_market_snapshot(order.instrument_id)
        should_replicate = await self._strategy.should_replicate(order, snapshot)

        if not should_replicate:
            logger.info(f"Strategy {self._strategy.strategy_name} skipped order {order.order_id}")
            order.status = OrderStatus.CANCELLED
            return order

        # Étape 3 — Soumission
        result = await self._exchange.submit_order(order)
        order.status = OrderStatus.EXECUTED
        logger.info(f"Order {order.order_id} executed via {self._exchange.exchange_name()}: {result}")
        return order
