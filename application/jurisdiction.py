"""
JurisdictionGuard — Application Layer
Vérifie les règles réglementaires AVANT que l'ordre descende dans le Domaine.

Règles vérifiées (dans l'ordre) :
  1. Instrument blacklisté dans le territoire → blocked
  2. Notional > max_order_size du territoire → blocked
  3. Sinon → allowed
"""
from domain.models import Order
from infrastructure.regulation import RegulationRepository
import logging
import os

logger = logging.getLogger(__name__)

JURISDICTION_MODE = os.getenv("JURISDICTION_MODE", "disabled")


class JurisdictionGuard:
    def __init__(self, regulation_repo: RegulationRepository, territory: str):
        self.repo = regulation_repo
        self.territory = territory
        self.enabled = JURISDICTION_MODE == "enabled"

        if self.enabled:
            logger.info(f"JurisdictionGuard ACTIVE — territory={territory}")
        else:
            logger.info("JurisdictionGuard DISABLED (JURISDICTION_MODE=disabled)")

    def check(self, order: Order) -> tuple[bool, str]:
        """
        Returns (allowed: bool, reason: str).
        If allowed=False, the worker must NOT process the order.
        """
        if not self.enabled:
            return True, ""

        rules = self.repo.get_rules()

        # Rule 1 — Blacklisted instruments
        blacklist = rules.get("blacklisted_instruments", [])
        if order.instrument_id in blacklist:
            reason = f"Instrument {order.instrument_id} blacklisted in {self.territory}"
            logger.warning(f"JurisdictionGuard BLOCKED: {reason}")
            return False, reason

        # Rule 2 — Max order size (notional = quantity * source_price)
        max_order_size = rules.get("max_order_size")
        if max_order_size is not None:
            notional = order.quantity * order.source_price
            if notional > max_order_size:
                reason = (
                    f"Notional {notional:.2f} USD exceeds {self.territory} "
                    f"limit {max_order_size} USD"
                )
                logger.warning(f"JurisdictionGuard BLOCKED: {reason}")
                return False, reason

        return True, ""
