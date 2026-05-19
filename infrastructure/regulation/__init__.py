"""
Infrastructure Layer — Regulation Repository
Charge les règles de conformité depuis PostgreSQL ou fichier JSON rechargeable à chaud.
Tactique : Dynamic Lookup (QA4).
Scénario SC-V2 : ajout juridiction Algérie = 1 fichier JSON, 0 code modifié.
"""
import json
import logging
import os
from pathlib import Path
from dataclasses import dataclass
from typing import List

logger = logging.getLogger(__name__)

REGULATIONS_DIR = Path(__file__).parent / "regulations"


@dataclass
class JurisdictionRule:
    rule_id: str
    territory: str
    instrument_blacklist: List[str]
    max_order_size: float
    effective_date: str


class RegulationRepository:
    """
    Expose IRegulationSource consommée par le Jurisdiction Guard.
    Source configurée par variable d'environnement REGULATION_SOURCE.
    Rechargement runtime sans redémarrage (Dynamic Lookup).
    """

    def __init__(self, source: str = "global.json"):
        self._source = source
        self._rules: dict[str, JurisdictionRule] = {}
        self.load()

    def load(self) -> None:
        """Rechargement à chaud — appelable sans redémarrage."""
        path = REGULATIONS_DIR / self._source
        if not path.exists():
            logger.warning(f"Regulation file not found: {path}, using empty rules")
            self._rules = {}
            return
        with open(path) as f:
            data = json.load(f)
        self._rules = {
            r["territory"]: JurisdictionRule(**r)
            for r in data.get("rules", [])
        }
        logger.info(f"Loaded {len(self._rules)} jurisdiction rules from {self._source}")

    def get_rule(self, territory: str) -> JurisdictionRule | None:
        return self._rules.get(territory)

    def is_instrument_allowed(self, instrument_id: str, territory: str) -> bool:
        rule = self.get_rule(territory)
        if rule is None:
            return True  # pas de règle = autorisé (mode international)
        return instrument_id not in rule.instrument_blacklist

    def get_max_order_size(self, territory: str) -> float:
        rule = self.get_rule(territory)
        return rule.max_order_size if rule else float("inf")
