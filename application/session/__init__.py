"""
Application Layer — Session Manager
Maintient le contexte de session sans jamais l'exposer au Domaine.
Garantit que l'ArbitrageAgent ignore totalement l'identité du trader.
Tactique : Isolation de session (QA3).
"""
import time
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class Session:
    """
    Contexte de session du trader.
    JAMAIS exposé en dessous de la couche Application.
    """
    session_id: str
    trader_id: str
    token_jwt: str
    expiration: int   # Unix timestamp
    permissions: list[str] = field(default_factory=list)
    is_expert: bool = False

    def is_valid(self) -> bool:
        return int(time.time()) < self.expiration


class SessionManager:
    """
    Registry des sessions actives.
    L'ArbitrageAgent ne reçoit jamais un objet Session — uniquement un Order abstrait.
    """
    _sessions: dict[str, Session] = {}

    def register(self, session: Session) -> None:
        self._sessions[session.session_id] = session

    def get(self, session_id: str) -> Optional[Session]:
        session = self._sessions.get(session_id)
        if session and not session.is_valid():
            self.revoke(session_id)
            return None
        return session

    def revoke(self, session_id: str) -> None:
        self._sessions.pop(session_id, None)

    def get_expert_id(self, session_id: str) -> Optional[str]:
        """
        Expose uniquement l'expert_id opaque vers le Domaine — jamais l'objet Session complet.
        """
        session = self.get(session_id)
        return session.trader_id if session and session.is_expert else None
