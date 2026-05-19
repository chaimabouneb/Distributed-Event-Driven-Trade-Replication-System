"""
Domain Layer — Interfaces abstraites (contrats inter-couches)
Ces interfaces sont DÉFINIES dans le Domaine, IMPLÉMENTÉES dans l'Infrastructure.
Règle fondamentale : le Domaine n'importe rien de l'Infrastructure.
"""
from abc import ABC, abstractmethod
from typing import List, Optional
from domain.models import Order, RiskScore


class IExchangeConnector(ABC):
    """
    Contrat d'accès à une bourse.
    Défini ici (Domaine) → implémenté dans infrastructure/adapters/.
    Ajout OKX = créer OKXAdapter(IExchangeConnector), zéro modification Domaine.
    """
    @abstractmethod
    async def submit_order(self, order: Order) -> dict:
        ...

    @abstractmethod
    async def get_market_snapshot(self, instrument_id: str) -> dict:
        ...

    @abstractmethod
    def exchange_name(self) -> str:
        ...


class IAuditRepository(ABC):
    """
    Contrat d'audit append-only. Invariant réglementaire — jamais désactivable.
    Défini ici → implémenté dans infrastructure/audit/.
    """
    @abstractmethod
    async def log_order(self, order: Order, context: dict) -> None:
        ...

    @abstractmethod
    async def log_event(self, event_type: str, payload: dict) -> None:
        ...


class IRiskEngine(ABC):
    """
    Contrat d'évaluation du risque. In-process strict (jamais via réseau).
    Défini et implémenté dans le Domaine.
    """
    @abstractmethod
    async def evaluate(self, order: Order, follower_allocation: float) -> RiskScore:
        ...


class IStrategy(ABC):
    """
    Contrat de stratégie d'arbitrage.
    Split Module : ajout stratégie = new class IStrategy, zéro modif ArbitrageAgent.
    """
    @abstractmethod
    async def should_replicate(self, order: Order, market_snapshot: dict) -> bool:
        ...

    @property
    @abstractmethod
    def strategy_name(self) -> str:
        ...
