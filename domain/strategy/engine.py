"""
Domain Layer — Strategy Engine
Interface IStrategy : ajout stratégie = new class, zéro modification ArbitrageAgent.
Tactique Split Module (QA4).
"""
from domain.interfaces import IStrategy
from domain.models import Order


class MomentumStrategy(IStrategy):
    """
    Stratégie momentum : réplique si le prix courant > prix d'entrée de l'expert.
    Stratégie par défaut (Configuration A & B).
    """

    async def should_replicate(self, order: Order, market_snapshot: dict) -> bool:
        current_price = market_snapshot.get("last_price", 0)
        if current_price == 0:
            return True  # pas de données = on suit l'expert
        # Momentum simple : répliquer si spread < 0.5%
        spread_pct = abs(current_price - order.source_price) / max(order.source_price, 1)
        return spread_pct < 0.005

    @property
    def strategy_name(self) -> str:
        return "momentum"


class MeanReversionStrategy(IStrategy):
    """
    Stratégie mean-reversion : réplique si le prix s'écarte du moving average.
    Exemple de stratégie alternative — ajout sans toucher ArbitrageAgent.
    """

    async def should_replicate(self, order: Order, market_snapshot: dict) -> bool:
        ma = market_snapshot.get("moving_average", order.source_price)
        deviation = abs(order.source_price - ma) / max(ma, 1)
        return deviation > 0.002   # réplique si écart > 0.2%

    @property
    def strategy_name(self) -> str:
        return "mean_reversion"


class StrategyEngine:
    """
    Registre des stratégies disponibles.
    Injection dans ArbitrageAgent via IStrategy.
    """
    _registry: dict[str, IStrategy] = {
        "momentum": MomentumStrategy(),
        "mean_reversion": MeanReversionStrategy(),
    }

    @classmethod
    def get(cls, name: str) -> IStrategy:
        strategy = cls._registry.get(name)
        if not strategy:
            raise ValueError(f"Unknown strategy: {name}. Available: {list(cls._registry)}")
        return strategy

    @classmethod
    def register(cls, name: str, strategy: IStrategy) -> None:
        """Enregistrer une nouvelle stratégie sans modifier le reste du code."""
        cls._registry[name] = strategy
