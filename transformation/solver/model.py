"""Modèle mathématique de reconstruction (pur : aucun accès base de données ni S3).

Pour un utilisateur, on cherche une série journalière entière ``z >= 0`` telle que la somme
de ``z`` sur chaque fenêtre observée soit égale au total exporté, avec ``z = 0`` les jours non
ouvrés (week-ends et jours fériés français).

1. **Étape continue** (moindres carrés bornés, ``lsq_linear``) : fidélité aux fenêtres +
   lissage entre jours ouvrés consécutifs + **ancrage souple** vers les valeurs déjà publiées.
2. **Arrondi entier exact** (MILP, HiGHS) : sommes de fenêtres prioritaires (variables d'écart
   fortement pénalisées), écart L1 minimal à la solution continue.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import numpy as np
from scipy.optimize import Bounds, LinearConstraint, lsq_linear, milp
from scipy.sparse import csc_matrix, csr_matrix, hstack, identity, vstack

_MILP_UPPER_BOUND = 1e6


@dataclass(frozen=True)
class Window:
    """Fenêtre observée : indices de jours inclusifs (``start_idx`` .. ``end_idx``) et total."""

    start_idx: int
    end_idx: int
    total: int


@dataclass(frozen=True)
class SolverParams:
    """Hyperparamètres de régularisation et de pénalisation du solveur."""

    smooth_weight: float = 0.25
    slack_penalty: float = 1000.0
    anchor_weight: float = 0.5


@dataclass(frozen=True)
class SolveResult:
    """Résultat complet de la reconstruction d'une série utilisateur."""

    estimates: np.ndarray
    continuous: np.ndarray
    qp_status: str
    milp_status: str
    max_slack: float


def _window_matrix(windows: Sequence[Window], n_days: int) -> csr_matrix:
    rows = np.concatenate([np.full(w.end_idx - w.start_idx + 1, r) for r, w in enumerate(windows)])
    cols = np.concatenate([np.arange(w.start_idx, w.end_idx + 1) for w in windows])
    return csr_matrix((np.ones(len(rows)), (rows, cols)), shape=(len(windows), n_days))


def _smoothing_matrix(working_idx: np.ndarray, n_days: int, weight: float) -> csr_matrix | None:
    k = len(working_idx) - 1
    if k <= 0:
        return None
    r = np.arange(k)
    return csr_matrix(
        (
            np.concatenate([np.full(k, weight), np.full(k, -weight)]),
            (np.concatenate([r, r]), np.concatenate([working_idx[:-1], working_idx[1:]])),
        ),
        shape=(k, n_days),
    )


def _anchor_matrix(
    anchors: Mapping[int, int], n_days: int, weight: float
) -> tuple[csr_matrix, np.ndarray] | None:
    if not anchors or weight <= 0:
        return None
    idx = np.fromiter(anchors.keys(), dtype=int)
    vals = np.fromiter(anchors.values(), dtype=float)
    a = csr_matrix(
        (np.full(len(idx), weight), (np.arange(len(idx)), idx)),
        shape=(len(idx), n_days),
    )
    return a, weight * vals


def _validate(n_days: int, working_mask: np.ndarray, windows: Sequence[Window]) -> None:
    if len(working_mask) != n_days:
        raise ValueError("working_mask doit avoir une longueur égale à n_days")
    if not windows:
        raise ValueError("au moins une fenêtre est requise")
    for w in windows:
        if not 0 <= w.start_idx <= w.end_idx < n_days:
            raise ValueError(f"fenêtre hors de la plage de jours : {w}")
        if w.total < 0:
            raise ValueError(f"total négatif : {w}")


def solve_series(
    n_days: int,
    working_mask: np.ndarray,
    windows: Sequence[Window],
    anchors: Mapping[int, int] | None = None,
    params: SolverParams | None = None,
) -> SolveResult:
    """Reconstruit la série journalière entière d'un utilisateur."""
    params = params or SolverParams()
    working_mask = np.asarray(working_mask, dtype=bool)
    _validate(n_days, working_mask, windows)

    anchors = {i: int(v) for i, v in (anchors or {}).items() if 0 <= i < n_days and working_mask[i]}

    m = len(windows)
    a_obs = _window_matrix(windows, n_days)
    b_obs = np.array([w.total for w in windows], dtype=float)
    working_idx = np.flatnonzero(working_mask)

    blocks, targets = [a_obs], [b_obs]
    smooth = _smoothing_matrix(working_idx, n_days, params.smooth_weight)
    if smooth is not None:
        blocks.append(smooth)
        targets.append(np.zeros(smooth.shape[0]))
    anchor = _anchor_matrix(anchors, n_days, params.anchor_weight)
    if anchor is not None:
        blocks.append(anchor[0])
        targets.append(anchor[1])

    x_cont = np.zeros(n_days)
    if len(working_idx) > 0:
        a_lsq = vstack(blocks, format="csr")[:, working_idx]
        res_qp = lsq_linear(a_lsq, np.concatenate(targets), bounds=(0.0, np.inf), method="trf")
        x_cont[working_idx] = np.clip(res_qp.x, 0.0, None)
        qp_status = "OPTIMAL" if res_qp.success else f"WARN({res_qp.status})"
    else:
        qp_status = "ALL_FIXED"

    n_vars = 3 * n_days + 2 * m
    cost = np.concatenate(
        [
            np.zeros(n_days),
            np.ones(n_days),
            np.ones(n_days),
            np.full(m, params.slack_penalty),
            np.full(m, params.slack_penalty),
        ]
    )
    integrality = np.zeros(n_vars, dtype=int)
    integrality[:n_days] = 1

    ub_days = np.where(working_mask, _MILP_UPPER_BOUND, 0.0)
    var_lb = np.zeros(n_vars)
    var_ub = np.concatenate([ub_days, np.full(2 * n_days + 2 * m, np.inf)])

    i_n = identity(n_days, format="csc")
    i_m = identity(m, format="csc")
    z_nm = csc_matrix((n_days, m))
    z_mn = csc_matrix((m, n_days))
    a_eq = vstack(
        [
            hstack([i_n, -i_n, i_n, z_nm, z_nm], format="csc"),
            hstack([csc_matrix(a_obs), z_mn, z_mn, i_m, -i_m], format="csc"),
        ],
        format="csc",
    )
    b_eq = np.concatenate([x_cont, b_obs])

    res_milp = milp(
        c=cost,
        integrality=integrality,
        bounds=Bounds(var_lb, var_ub),
        constraints=LinearConstraint(a_eq, b_eq, b_eq),
    )

    if res_milp.success and res_milp.x is not None:
        x_int = np.rint(res_milp.x[:n_days]).astype(int)
        milp_status = "OPTIMAL"
    else:
        x_int = np.rint(x_cont).astype(int)
        milp_status = f"FALLBACK({res_milp.status})"
    x_int[~working_mask] = 0

    max_slack = float(np.max(np.abs(a_obs @ x_int - b_obs)))
    return SolveResult(x_int, x_cont, qp_status, milp_status, max_slack)
