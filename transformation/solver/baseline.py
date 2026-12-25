"""Baseline naïve servant de point de comparaison pour évaluer le solveur QP/MILP."""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np

from transformation.solver.model import Window


def window_mean_baseline(
    n_days: int, working_mask: np.ndarray, windows: Sequence[Window]
) -> np.ndarray:
    """Répartit chaque total uniformément sur les jours ouvrés de la fenêtre.

    Les fenêtres sont appliquées de la plus longue à la plus courte : pour chaque jour,
    la plus petite fenêtre qui le couvre l'emporte.
    """
    working_mask = np.asarray(working_mask, dtype=bool)
    estimate = np.zeros(n_days)
    for w in sorted(windows, key=lambda item: item.end_idx - item.start_idx, reverse=True):
        span = working_mask[w.start_idx : w.end_idx + 1]
        n_working = int(span.sum())
        if n_working:
            estimate[w.start_idx : w.end_idx + 1][span] = w.total / n_working
    return estimate
