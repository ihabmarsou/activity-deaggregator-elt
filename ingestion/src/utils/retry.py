"""Mécanisme générique de retry avec backoff exponentiel pour les opérations I/O."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable

logger = logging.getLogger(__name__)


def retry_call[T](
    fn: Callable[[], T],
    *,
    retryable_exceptions: tuple[type[BaseException], ...],
    should_retry: Callable[[BaseException], bool] | None = None,
    max_attempts: int = 3,
    base_delay_seconds: float = 1.0,
    backoff_factor: float = 2.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    operation_name: str = "operation",
) -> T:
    """Exécute ``fn`` avec reprises en cas d'exception transitoire."""
    if max_attempts < 1:
        raise ValueError("max_attempts doit être >= 1")

    delay = base_delay_seconds
    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except retryable_exceptions as exc:
            if should_retry is not None and not should_retry(exc):
                raise
            if attempt >= max_attempts:
                logger.error(
                    "Échec définitif de %s après %d tentative(s) : %s",
                    operation_name,
                    attempt,
                    exc,
                )
                raise
            logger.warning(
                "Erreur transitoire sur %s (tentative %d/%d) : %s. Nouvelle tentative dans %.2fs.",
                operation_name,
                attempt,
                max_attempts,
                exc,
                delay,
            )
            if delay > 0:
                sleep_fn(delay)
            delay *= backoff_factor

    raise AssertionError("Code inaccessible")
