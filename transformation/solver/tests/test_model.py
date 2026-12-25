"""Tests unitaires du solveur mathématique pur (QP + MILP) et de la baseline."""

from __future__ import annotations

from datetime import date

import numpy as np
import pytest

from transformation.solver.baseline import window_mean_baseline
from transformation.solver.model import SolverParams, Window, solve_series
from transformation.solver.tests.helpers import (
    flatten,
    make_calendar,
    simulate_exports,
    simulate_truth,
)

N = 120


@pytest.fixture(scope="module")
def case():
    days, mask = make_calendar(date(2025, 1, 1), N)
    truth = simulate_truth(mask, 9.0, seed=1)
    windows = flatten(simulate_exports(days, mask, truth, seed=11), N - 1)
    return mask, truth, windows


def test_hard_constraints_hold(case):
    mask, _, windows = case
    res = solve_series(N, mask, windows)
    assert res.estimates.dtype.kind == "i"
    assert (res.estimates >= 0).all()
    assert (res.estimates[~mask] == 0).all()
    assert (res.continuous[~mask] == 0).all()


def test_window_sums_are_exact_on_consistent_data(case):
    mask, _, windows = case
    res = solve_series(N, mask, windows)
    assert res.milp_status == "OPTIMAL"
    assert res.max_slack == 0
    for w in windows:
        assert res.estimates[w.start_idx : w.end_idx + 1].sum() == w.total


def test_solver_beats_naive_baseline():
    errors_solver, errors_baseline = [], []
    for seed in range(4):
        days, mask = make_calendar(date(2025, 1, 1), N)
        truth = simulate_truth(mask, 9.0, seed)
        windows = flatten(simulate_exports(days, mask, truth, seed + 100), N - 1)
        est = solve_series(N, mask, windows).estimates
        base = np.rint(window_mean_baseline(N, mask, windows))
        errors_solver.append(np.abs(est - truth)[mask].mean())
        errors_baseline.append(np.abs(base - truth)[mask].mean())
    assert np.mean(errors_solver) < 0.75 * np.mean(errors_baseline)


def test_inconsistent_observations_are_reported_not_hidden():
    mask = np.ones(15, dtype=bool)
    windows = [Window(0, 6, 50), Window(0, 14, 3)]
    res = solve_series(15, mask, windows)
    assert res.max_slack >= 20


def test_anchors_keep_history_stable_when_new_window_arrives(case):
    mask, _, windows = case
    first = solve_series(N, mask, windows[:-1])
    anchors = {i: int(v) for i, v in enumerate(first.estimates) if mask[i] and i < N - 20}
    second = solve_series(N, mask, windows, anchors)
    drift = np.abs(second.estimates - first.estimates)[: N - 20][mask[: N - 20]].mean()
    assert drift < 0.15
    assert second.max_slack == 0


def test_anchors_on_non_working_days_are_ignored(case):
    mask, _, windows = case
    sunday = int(np.flatnonzero(~mask)[0])
    res = solve_series(N, mask, windows, {sunday: 99})
    assert res.estimates[sunday] == 0


def test_all_non_working_days():
    res = solve_series(3, np.zeros(3, dtype=bool), [Window(0, 2, 0)])
    assert res.qp_status == "ALL_FIXED"
    assert res.estimates.tolist() == [0, 0, 0]
    assert res.max_slack == 0


def test_zero_anchor_weight_disables_anchoring(case):
    mask, _, windows = case
    a = solve_series(N, mask, windows)
    b = solve_series(N, mask, windows, {5: 1000}, SolverParams(anchor_weight=0.0))
    assert np.array_equal(a.estimates, b.estimates)


@pytest.mark.parametrize(
    "windows",
    [[], [Window(-1, 3, 5)], [Window(0, 10, 5)], [Window(4, 2, 5)], [Window(0, 2, -1)]],
)
def test_invalid_inputs_raise(windows):
    with pytest.raises(ValueError):
        solve_series(5, np.ones(5, dtype=bool), windows)


def test_mask_length_must_match():
    with pytest.raises(ValueError):
        solve_series(5, np.ones(4, dtype=bool), [Window(0, 2, 5)])


def test_baseline_prefers_smallest_covering_window():
    mask = np.ones(10, dtype=bool)
    est = window_mean_baseline(10, mask, [Window(0, 9, 100), Window(5, 9, 50)])
    assert est[:5].tolist() == [10.0] * 5
    assert est[5:].tolist() == [10.0] * 5
