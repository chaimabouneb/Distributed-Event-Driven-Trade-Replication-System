"""
RegulationRepository — Infrastructure Layer
Charge les règles réglementaires depuis un fichier JSON de configuration.

Le fichier JSON doit être placé dans /app/config/<source>.
Structure attendue :
{
  "territory": "DZ",
  "max_order_size": 5000,
  "blacklisted_instruments": ["DOGE/USDT", "SHIB/USDT"],
  "allowed_instruments": ["BTC/USDT", "ETH/USDT"]
}
"""
import json
import logging
import os
from pathlib import Path

logger = logging.getLogger(__name__)

# Config files live in /app/config/
CONFIG_DIR = Path(os.getenv("CONFIG_DIR", "/app/config"))


class RegulationRepository:
    def __init__(self, source: str):
        self.source = source
        self._rules: dict = {}
        self._load()

    def _load(self) -> None:
        path = CONFIG_DIR / self.source
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            self._rules = data
            # Count meaningful rules for the log message
            rule_count = sum([
                1 if "max_order_size" in data else 0,
                len(data.get("blacklisted_instruments", [])),
                len(data.get("allowed_instruments", [])),
            ])
            logger.info(f"Loaded {rule_count} jurisdiction rules from {self.source}")
        except FileNotFoundError:
            logger.warning(f"Regulation file not found: {path} — using empty rules")
            self._rules = {}
        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON in {path}: {e} — using empty rules")
            self._rules = {}

    def get_rules(self) -> dict:
        """Return the full rules dict."""
        return self._rules

    def get_max_order_size(self) -> float | None:
        return self._rules.get("max_order_size")

    def get_blacklisted_instruments(self) -> list[str]:
        return self._rules.get("blacklisted_instruments", [])

    def get_allowed_instruments(self) -> list[str]:
        return self._rules.get("allowed_instruments", [])

    def get_territory(self) -> str:
        return self._rules.get("territory", "global")
