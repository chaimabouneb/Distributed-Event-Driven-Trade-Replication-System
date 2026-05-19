"""
Domain Layer — Risk Manager
Règles ACID non configurables — invariant de sécurité.
Core asset fixe : toute modification nécessite une revue complète.
"""
from domain.interfaces import IRiskEngine
from domain.models import Order, RiskScore
import logging

logger = logging.getLogger(__name__)

# Constantes ACID — non feature-flaggables
MAX_ORDER_SIZE = 10_000.0       # USD
MAX_RISK_SCORE = 0.85           # au-delà = rejet automatique
MAX_ALLOCATION_PCT = 0.20       # max 20% du capital sur un seul ordre


class RiskManager(IRiskEngine):
    """
    Évalue le risque de chaque ordre selon le profil follower.
    Invariant : jamais désactivable, jamais feature-flaggé.
    In-process strict — jamais appelé via réseau depuis le chemin critique.
    """

    async def evaluate(self, order: Order, follower_allocation: float) -> RiskScore:
        reasons = []

        # Règle 1 — Taille maximale absolue
        notional = order.quantity * order.source_price
        if notional > MAX_ORDER_SIZE:
            return RiskScore(
                order_id=order.order_id,
                score=1.0,
                reason=f"Order size {notional:.2f} exceeds MAX_ORDER_SIZE {MAX_ORDER_SIZE}",
                approved=False,
            )

        # Règle 2 — Allocation follower
        if follower_allocation > MAX_ALLOCATION_PCT:
            reasons.append(f"High allocation {follower_allocation:.0%}")

        # Score composite (simplifié pour le prototype)
        score = min(1.0, (notional / MAX_ORDER_SIZE) * 0.6 + follower_allocation * 0.4)

        approved = score < MAX_RISK_SCORE
        return RiskScore(
            order_id=order.order_id,
            score=round(score, 3),
            reason="; ".join(reasons) if reasons else "OK",
            approved=approved,
        )
