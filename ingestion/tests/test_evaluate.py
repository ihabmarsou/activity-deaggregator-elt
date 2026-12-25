"""Tests unitaires du module d'évaluation (sans réseau ni PostgreSQL réel)."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest
from transformation.solver.model import solve_series
from transformation.solver.tests.helpers import (
    flatten,
    make_calendar,
    simulate_exports,
    simulate_truth,
)

from ingestion.src.simulation import evaluate as eval_mod
from ingestion.src.utils.exceptions import ConfigurationError
from ingestion.tests.fakes import FakeS3


class _Cursor:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return list(self._rows)


class _FakeEvalConn:
    def __init__(self, marts_rows, obs_rows):
        self.marts_rows = marts_rows
        self.obs_rows = obs_rows

    def execute(self, sql: str):
        norm = " ".join(sql.split()).upper()
        if "FROM MARTS.FCT_DAILY_USER_ACTIVITY" in norm:
            return _Cursor(self.marts_rows)
        if "FROM INTERMEDIATE.INT_WINDOW_OBSERVATIONS_DEDUPLICATED" in norm:
            return _Cursor(self.obs_rows)
        raise AssertionError(f"SQL inattendu : {sql}")


def _build_synthetic_case():
    days, mask = make_calendar(date(2025, 1, 1), 60)
    truth = simulate_truth(mask, 9.0, seed=7)
    exports = simulate_exports(days, mask, truth, seed=77)
    windows = flatten(exports, len(days) - 1)
    solved = solve_series(len(days), mask, windows)

    truth_rows = [("user_1", d, int(v)) for d, v in zip(days, truth, strict=True)]
    marts_rows = [
        ("user_1", d, int(est), float(cont), i < len(days) - 14, bool(w))
        for i, (d, est, cont, w) in enumerate(
            zip(days, solved.estimates, solved.continuous, mask, strict=True)
        )
    ]
    obs_rows = [("user_1", days[w.start_idx], days[w.end_idx], w.total) for w in windows]
    return truth_rows, marts_rows, obs_rows


def test_run_evaluation_generates_png_and_beats_baseline(tmp_path, settings):
    truth_rows, marts_rows, obs_rows = _build_synthetic_case()

    s3 = FakeS3()
    csv_lines = ["user_id,activity_date,true_activity"] + [
        f"{u},{d.isoformat()},{v}" for u, d, v in truth_rows
    ]
    s3.put_object("test-bucket", "sim/ground_truth.csv", "\n".join(csv_lines).encode("utf-8"))

    conn = _FakeEvalConn(marts_rows, obs_rows)
    out_png = tmp_path / "assets" / "marts_vs_truth.png"

    all_m, work_m, chart_path = eval_mod.run_evaluation(
        settings,
        output_path=out_png,
        last_n_days=45,
        s3=s3,
        conn=conn,
    )

    assert chart_path == out_png
    assert out_png.exists() and out_png.stat().st_size > 1000
    assert all_m.n_rows == 60
    assert work_m.n_rows < 60
    assert work_m.mae_solver <= work_m.mae_baseline


def test_prepare_evaluation_frame_handles_empty_join():
    df_truth = pd.DataFrame(columns=["user_id", "activity_date", "true_activity"])
    df_marts = pd.DataFrame(
        columns=[
            "user_id",
            "activity_date",
            "estimated_activity",
            "continuous_estimate",
            "is_stable",
            "is_working_day",
        ]
    )
    df_obs = pd.DataFrame(columns=["user_id", "window_start", "window_end", "observed_total"])

    merged = eval_mod.prepare_evaluation_frame(df_truth, df_marts, df_obs)
    assert merged.empty
    with pytest.raises(ValueError, match="Aucune donnée"):
        eval_mod.compute_metrics(merged, "empty")


def test_plot_comparison_rejects_unknown_user(tmp_path):
    df = pd.DataFrame(
        {
            "user_id": ["u1"],
            "activity_date": [date(2025, 1, 2)],
            "true_activity": [np.int64(5)],
            "estimated_activity": [np.int64(5)],
            "baseline_estimate": [np.int64(5)],
            "is_working_day": [True],
        }
    )
    with pytest.raises(ValueError, match="unknown"):
        eval_mod.plot_comparison(df, tmp_path / "x.png", user_id="unknown")


def test_cli_exit_codes(monkeypatch):
    def bad_cfg():
        raise ConfigurationError("DATABASE_URL manquante")

    monkeypatch.setattr(eval_mod, "load_settings", bad_cfg)
    assert eval_mod.main([]) == 2

    monkeypatch.setattr(eval_mod, "load_settings", lambda: object())

    def fail_eval(*_args, **_kwargs):
        raise ValueError("aucune donnée")

    monkeypatch.setattr(eval_mod, "run_evaluation", fail_eval)
    assert eval_mod.main([]) == 1
