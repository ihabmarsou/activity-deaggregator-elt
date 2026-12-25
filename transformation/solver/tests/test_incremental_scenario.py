"""Scénario incrémental : un run par jour ouvré avec ancrage souple."""

from __future__ import annotations

from datetime import date

import numpy as np
import pytest

from transformation.solver.model import solve_series
from transformation.solver.tests.helpers import (
    flatten,
    make_calendar,
    simulate_exports,
    simulate_truth,
)

N = 130
FIRST_RUN = 50
HORIZON = 14


@pytest.mark.parametrize("seed", [0, 1])
def test_daily_runs_stay_consistent_and_history_is_stable(seed: int):
    days, mask = make_calendar(date(2025, 1, 1), N)
    truth = simulate_truth(mask, 9.0, seed)
    exports = simulate_exports(days, mask, truth, seed + 100)

    stable: dict[int, int] = {}
    worst_slack, drifts, runs = 0.0, [], 0

    for run_day in (i for i in range(FIRST_RUN, N) if mask[i]):
        windows = flatten(exports, run_day)
        if not windows:
            continue
        last = max(w.end_idx for w in windows)
        n = last + 1
        anchors = {i: v for i, v in stable.items() if i < n}

        result = solve_series(n, mask[:n], windows, anchors)

        worst_slack = max(worst_slack, result.max_slack)
        if anchors:
            drifts.append(np.mean([abs(result.estimates[i] - v) for i, v in anchors.items()]))
        for i in range(n):
            if i <= last - HORIZON:
                stable[i] = int(result.estimates[i])
        runs += 1

    assert runs > 30
    assert worst_slack == 0
    assert np.mean(drifts) < 0.05
    assert max(drifts) < 0.5
    covered = sorted(stable)
    final_error = np.abs(np.array([stable[i] for i in covered]) - truth[covered])[mask[covered]]
    assert final_error.mean() < 2.0
