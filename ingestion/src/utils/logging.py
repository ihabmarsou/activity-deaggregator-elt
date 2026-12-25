"""Configuration du logging structuré : un identifiant de run est injecté dans chaque ligne."""

from __future__ import annotations

import logging
import uuid

LOG_FORMAT = "%(asctime)s | %(levelname)s | run=%(run_id)s | %(name)s | %(message)s"


class _RunIdFilter(logging.Filter):
    def __init__(self, run_id: str) -> None:
        super().__init__()
        self.run_id = run_id

    def filter(self, record: logging.LogRecord) -> bool:
        record.run_id = self.run_id
        return True


def new_run_id() -> str:
    """Génère un identifiant court de run pour corréler les logs."""
    return uuid.uuid4().hex[:8]


def configure_logging(run_id: str | None = None, level: int = logging.INFO) -> str:
    """Configure le logger racine et retourne l'identifiant de run actif."""
    active_run_id = run_id or new_run_id()
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    handler.addFilter(_RunIdFilter(active_run_id))

    root = logging.getLogger()
    for existing in list(root.handlers):
        root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(level)
    return active_run_id
