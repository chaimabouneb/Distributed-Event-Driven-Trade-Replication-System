"""
Domain Layer — Order Model
Couche 2 (PROTÉGÉE) — Aucune dépendance Infrastructure / couches supérieures.
"""
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional
import uuid
import time


class OrderAction(str, Enum):
    BUY = "buy"
    SELL = "sell"


class OrderStatus(str, Enum):
    PENDING = "pending"
    EXECUTED = "executed"
    REJECTED = "rejected"
    CANCELLED = "cancelled"


@dataclass
class Order:
    """
    Représentation abstraite d'un ordre d'arbitrage.
    Créé par l'Orchestrator après passage Jurisdiction Guard.
    Consommé par l'ArbitrageAgent.
    INVARIANT : jamais de session_id, trader_id, ou référence d'adaptateur ici.
    """
    instrument_id: str
    action: OrderAction
    quantity: float
    order_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    risk_score: float = 0.0
    status: OrderStatus = OrderStatus.PENDING
    expert_id: str = ""       # référence opaque — pas de logique dessus dans le Domaine
    source_price: float = 0.0

    def is_valid(self) -> bool:
        return self.quantity > 0 and self.instrument_id != ""


@dataclass
class Follower:
    follower_id: str
    expert_id: str
    allocation_pct: float   # % du capital alloué au copy-trade
    active: bool = True
    risk_tolerance: float = 0.5   # 0.0 conservateur → 1.0 agressif


@dataclass
class Position:
    position_id: str
    follower_id: str
    instrument_id: str
    quantity: float
    entry_price: float
    timestamp_ms: int = field(default_factory=lambda: int(time.time() * 1000))


@dataclass
class RiskScore:
    order_id: str
    score: float          # 0.0 = safe, 1.0 = max risk
    reason: str = ""
    approved: bool = True
