"""Utilitaires déterministes pour les tests du solveur (calendrier FR, vérité terrain)."""

from __future__ import annotations

from datetime import date, timedelta

import holidays
import numpy as np

from transformation.solver.model import Window


def make_calendar(start: date, n_days: int) -> tuple[list[date], np.ndarray]:
    """Génère une plage de dates et un masque booléen des jours ouvrés français."""
    fr = holidays.country_holidays("FR", years=range(start.year, start.year + 3))
    days = [start + timedelta(days=i) for i in range(n_days)]
    mask = np.array([d.weekday() < 5 and d not in fr for d in days])
    return days, mask


def simulate_truth(mask: np.ndarray, rate: float, seed: int) -> np.ndarray:
    """Simule une série d'activité journalière par loi de Poisson sur les jours ouvrés."""
    rng = np.random.default_rng(seed)
    return np.where(mask, rng.poisson(rate, len(mask)), 0)


def simulate_exports(
    days: list[date], mask: np.ndarray, truth: np.ndarray, seed: int
) -> dict[int, list[Window]]:
    """Simule des exports irréguliers 7/15/30 jours indexés par jour de dépôt."""
    rng = np.random.default_rng(seed)
    exports: dict[int, list[Window]] = {}
    idx = 6
    while idx < len(days):
        if mask[idx]:
            step = int(rng.choice([1, 2, 3, 4, 5, 7], p=[0.2, 0.25, 0.2, 0.15, 0.12, 0.08]))
            spans = [(idx - 6, idx)]
            if idx >= 14 and (step >= 4 or rng.random() < 0.30):
                spans.append((idx - 14, idx))
            if idx >= 29 and (days[idx].day >= 25 or step >= 5 or rng.random() < 0.15):
                spans.append((idx - 29, idx))
            exports[idx] = [Window(s, e, int(truth[s : e + 1].sum())) for s, e in spans]
            idx += step
        else:
            idx += 1
    return exports


def flatten(exports: dict[int, list[Window]], up_to: int) -> list[Window]:
    """Aplatit les fenêtres déposées jusqu'à l'indice ``up_to``."""
    return [w for k, ws in exports.items() if k <= up_to for w in ws]
