"""
Application Layer — Jurisdiction Guard
Filtre de conformité réglementaire positionné avant toute descente vers le Domaine.
Optionnel selon variable JURISDICTION_MODE (réf. V2).
Tactique : Jurisdiction Filter (QA4).
INVARIANT : seule porte d'entrée vers le Domaine pour les ordres entrants.
"""
import logging
import os
from domain.models import Order, OrderStatus
from infrastructure.regulation import RegulationRepository

logger = logging.getLogger(__name__)


class JurisdictionGuard:
    """
    Quand JURISDICTION_MODE=enabled : intercepte chaque ordre, consulte Regulation Repository.
    Quand JURISDICTION_MODE=disabled : laisse passer (Configuration A — International).
    Bloque par construction — aucun bypass autorisé.
    """

    def __init__(self, regulation_repo: RegulationRepository, territory: str = "global"):
        self._repo = regulation_repo
        self._territory = territory
        self._active = os.getenv("JURISDICTION_MODE", "disabled") == "enabled"
        if self._active:
            logger.info(f"JurisdictionGuard ACTIVE — territory={territory}")
        else:
            logger.info("JurisdictionGuard DISABLED (JURISDICTION_MODE=disabled)")

    def check(self, order: Order) -> tuple[bool, str]:
        """
        Retourne (allowed: bool, reason: str).
        Appelé par l'Orchestrator AVANT toute descente vers le Domaine.
        """
        if not self._active:
            return True, "jurisdiction_check_disabled"

        # Vérification instrument blacklist
        if not self._repo.is_instrument_allowed(order.instrument_id, self._territory):
            return False, f"Instrument {order.instrument_id} blacklisted in {self._territory}"

        # Vérification taille maximale par juridiction
        max_size = self._repo.get_max_order_size(self._territory)
        notional = order.quantity * order.source_price
        if notional > max_size:
            return False, f"Order size {notional:.2f} exceeds {self._territory} limit {max_size}"

        return True, "ok"

    def reload(self) -> None:
        """Rechargement des règles sans redémarrage (Dynamic Lookup)."""
        self._repo.load()
        logger.info("JurisdictionGuard rules reloaded")
