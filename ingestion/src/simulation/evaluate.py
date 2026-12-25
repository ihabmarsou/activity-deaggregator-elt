"""Évaluation du solveur ``marts`` face à la vérité terrain simulée et à la baseline naïve.

Ce module vit strictement dans ``ingestion/src/simulation/`` : il n'est jamais importé
par le code de production (vérifié par ``test_architecture.py``).
"""

from __future__ import annotations

import argparse
import io
import logging
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from transformation.solver.baseline import window_mean_baseline
from transformation.solver.model import Window

from ingestion.src.loaders.postgres_raw import connect_postgres
from ingestion.src.simulation.feeder import SimulationPaths, get_s3_client
from ingestion.src.utils.config import PROJECT_ROOT, Settings, load_settings
from ingestion.src.utils.exceptions import ConfigurationError, PipelineError
from ingestion.src.utils.logging import configure_logging

logger = logging.getLogger(__name__)

DEFAULT_OUTPUT_PATH = PROJECT_ROOT / "docs" / "assets" / "marts_vs_truth.png"

_MARTS_QUERY = """
SELECT
    f.user_id,
    f.activity_date,
    f.estimated_activity,
    f.continuous_estimate,
    f.is_stable,
    c.is_working_day
FROM marts.fct_daily_user_activity AS f
INNER JOIN marts.dim_calendar AS c
    ON f.activity_date = c.calendar_date
ORDER BY f.user_id, f.activity_date
"""

_OBS_QUERY = """
SELECT
    user_id,
    window_start,
    window_end,
    observed_total
FROM intermediate.int_window_observations_deduplicated
ORDER BY user_id, window_end, window_start
"""


@dataclass(frozen=True)
class EvaluationMetrics:
    """Métriques comparatives Solveur vs Baseline sur un périmètre donné."""

    scope: str
    n_rows: int
    mae_solver: float
    rmse_solver: float
    wape_solver: float
    bias_solver: float
    max_abs_error_solver: int
    mae_baseline: float
    rmse_baseline: float
    wape_baseline: float
    bias_baseline: float
    max_abs_error_baseline: int


def compute_baseline_series(df_eval: pd.DataFrame, df_obs: pd.DataFrame) -> pd.Series:
    """Calcule la baseline naïve (moyenne uniforme par jour ouvré) alignée sur ``df_eval``."""
    baseline_values = pd.Series(0.0, index=df_eval.index, dtype=float)

    for user_id, user_df in df_eval.groupby("user_id", sort=False):
        ordered = user_df.sort_values("activity_date")
        dates = ordered["activity_date"].tolist()
        date_to_idx = {d: idx for idx, d in enumerate(dates)}
        working_mask = ordered["is_working_day"].to_numpy(dtype=bool)

        user_obs = df_obs[df_obs["user_id"] == user_id]
        windows: list[Window] = []
        for row in user_obs.itertuples(index=False):
            start_idx = date_to_idx.get(row.window_start)
            end_idx = date_to_idx.get(row.window_end)
            if start_idx is not None and end_idx is not None and start_idx <= end_idx:
                windows.append(Window(start_idx, end_idx, int(row.observed_total)))

        if windows:
            est = np.rint(window_mean_baseline(len(dates), working_mask, windows))
            baseline_values.loc[ordered.index] = est

    return baseline_values.astype(int)


def prepare_evaluation_frame(
    df_truth: pd.DataFrame,
    df_marts: pd.DataFrame,
    df_obs: pd.DataFrame,
) -> pd.DataFrame:
    """Joint vérité terrain, estimations ``marts`` et baseline naïve."""
    truth = df_truth.copy()
    marts = df_marts.copy()
    obs = df_obs.copy()

    truth["activity_date"] = pd.to_datetime(truth["activity_date"]).dt.date
    marts["activity_date"] = pd.to_datetime(marts["activity_date"]).dt.date
    obs["window_start"] = pd.to_datetime(obs["window_start"]).dt.date
    obs["window_end"] = pd.to_datetime(obs["window_end"]).dt.date

    merged = truth.merge(marts, on=["user_id", "activity_date"], how="inner")
    if merged.empty:
        return merged

    merged["is_working_day"] = merged["is_working_day"].astype(bool)
    merged["baseline_estimate"] = compute_baseline_series(merged, obs)
    merged["solver_error"] = merged["estimated_activity"] - merged["true_activity"]
    merged["baseline_error"] = merged["baseline_estimate"] - merged["true_activity"]
    return merged.sort_values(["user_id", "activity_date"]).reset_index(drop=True)


def compute_metrics(df_eval: pd.DataFrame, scope: str) -> EvaluationMetrics:
    """Calcule MAE, RMSE, WAPE (%), Biais et Max Abs Error pour Solveur vs Baseline."""
    if df_eval.empty:
        raise ValueError("Aucune donnée à évaluer après jointure vérité terrain / marts.")

    total_true = float(df_eval["true_activity"].sum())
    solver_abs = df_eval["solver_error"].abs()
    base_abs = df_eval["baseline_error"].abs()

    wape_solver = (solver_abs.sum() / total_true * 100.0) if total_true > 0 else 0.0
    wape_baseline = (base_abs.sum() / total_true * 100.0) if total_true > 0 else 0.0

    return EvaluationMetrics(
        scope=scope,
        n_rows=len(df_eval),
        mae_solver=round(float(solver_abs.mean()), 3),
        rmse_solver=round(float(np.sqrt((df_eval["solver_error"] ** 2).mean())), 3),
        wape_solver=round(float(wape_solver), 2),
        bias_solver=round(float(df_eval["solver_error"].mean()), 3),
        max_abs_error_solver=int(solver_abs.max()),
        mae_baseline=round(float(base_abs.mean()), 3),
        rmse_baseline=round(float(np.sqrt((df_eval["baseline_error"] ** 2).mean())), 3),
        wape_baseline=round(float(wape_baseline), 2),
        bias_baseline=round(float(df_eval["baseline_error"].mean()), 3),
        max_abs_error_baseline=int(base_abs.max()),
    )


def plot_comparison(
    df_eval: pd.DataFrame,
    output_path: Path = DEFAULT_OUTPUT_PATH,
    *,
    user_id: str | None = None,
    last_n_days: int = 90,
) -> Path:
    """Génère le graphique PNG comparant Vérité terrain, Solveur ``marts`` et Baseline."""
    if df_eval.empty:
        raise ValueError("Impossible de tracer le graphique : DataFrame vide.")

    target_user = user_id or sorted(df_eval["user_id"].unique())[0]
    sub = (
        df_eval[df_eval["user_id"] == target_user]
        .sort_values("activity_date")
        .tail(last_n_days)
        .copy()
    )
    if sub.empty:
        raise ValueError(f"Aucune donnée trouvée pour l'utilisateur {target_user!r}.")

    dates_dt = pd.to_datetime(sub["activity_date"])

    fig, ax = plt.subplots(figsize=(13, 5.2), dpi=150)

    # Mise en évidence des jours non ouvrés (week-ends et jours fériés FR)
    for dt_val, is_work in zip(dates_dt, sub["is_working_day"], strict=True):
        if not is_work:
            ax.axvspan(
                dt_val - pd.Timedelta(hours=12),
                dt_val + pd.Timedelta(hours=12),
                color="#e5e7eb",
                alpha=0.75,
                zorder=0,
            )

    ax.plot(
        dates_dt,
        sub["true_activity"],
        label="Vérité terrain simulée",
        color="#2563eb",
        linewidth=2.0,
        marker="o",
        markersize=3.2,
        zorder=3,
    )
    ax.plot(
        dates_dt,
        sub["estimated_activity"],
        label="Reconstruction marts (QP + MILP)",
        color="#f97316",
        linewidth=2.0,
        zorder=4,
    )
    ax.plot(
        dates_dt,
        sub["baseline_estimate"],
        label="Baseline naïve (moyenne fenêtre)",
        color="#6b7280",
        linewidth=1.3,
        linestyle="--",
        alpha=0.85,
        zorder=2,
    )

    ax.set_title(
        f"Activité journalière ({target_user}, {len(sub)} derniers jours) — "
        "Vérité terrain vs Solveur marts",
        fontsize=12,
        fontweight="bold",
        pad=12,
    )
    ax.set_xlabel("Date")
    ax.set_ylabel("Activité journalière (requêtes)")
    ax.set_ylim(bottom=0)
    ax.grid(axis="y", linestyle=":", alpha=0.6)
    ax.xaxis.set_major_locator(mdates.AutoDateLocator(minticks=6, maxticks=12))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
    fig.autofmt_xdate(rotation=25)
    ax.legend(loc="upper right", frameon=True, facecolor="white", framealpha=0.9)
    fig.tight_layout()

    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=150)
    plt.close(fig)
    logger.info("Graphique d'évaluation généré : %s", output_path)
    return output_path


def _load_truth_dataframe(
    settings: Settings,
    *,
    ground_truth_csv: Path | None = None,
    s3=None,
) -> pd.DataFrame:
    if ground_truth_csv is not None:
        return pd.read_csv(ground_truth_csv)
    client = s3 or get_s3_client(settings)
    paths = SimulationPaths.from_settings(settings)
    obj = client.get_object(Bucket=settings.s3_bucket_name, Key=paths.ground_truth_key)
    return pd.read_csv(io.BytesIO(obj["Body"].read()))


def run_evaluation(
    settings: Settings,
    *,
    ground_truth_csv: Path | None = None,
    output_path: Path = DEFAULT_OUTPUT_PATH,
    user_id: str | None = None,
    last_n_days: int = 90,
    s3=None,
    conn=None,
) -> tuple[EvaluationMetrics, EvaluationMetrics, Path]:
    """Exécute l'évaluation complète et sauvegarde ``docs/assets/marts_vs_truth.png``."""
    df_truth = _load_truth_dataframe(settings, ground_truth_csv=ground_truth_csv, s3=s3)

    if conn is not None:
        marts_rows = conn.execute(_MARTS_QUERY).fetchall()
        obs_rows = conn.execute(_OBS_QUERY).fetchall()
    else:
        with connect_postgres(settings.database_url) as db_conn:
            marts_rows = db_conn.execute(_MARTS_QUERY).fetchall()
            obs_rows = db_conn.execute(_OBS_QUERY).fetchall()

    df_marts = pd.DataFrame(
        marts_rows,
        columns=[
            "user_id",
            "activity_date",
            "estimated_activity",
            "continuous_estimate",
            "is_stable",
            "is_working_day",
        ],
    )
    df_obs = pd.DataFrame(
        obs_rows,
        columns=["user_id", "window_start", "window_end", "observed_total"],
    )

    df_eval = prepare_evaluation_frame(df_truth, df_marts, df_obs)
    all_metrics = compute_metrics(df_eval, "Tous les jours")
    working_metrics = compute_metrics(df_eval[df_eval["is_working_day"]], "Jours ouvrés uniquement")
    chart_path = plot_comparison(df_eval, output_path, user_id=user_id, last_n_days=last_n_days)

    non_working_nonzero = int(
        (df_eval.loc[~df_eval["is_working_day"], "estimated_activity"] != 0).sum()
    )
    logger.info(
        "Évaluation [%s] | Solveur MAE=%.3f (WAPE=%.2f%%) vs Baseline MAE=%.3f (WAPE=%.2f%%) | "
        "Non ouvrés != 0 : %d",
        working_metrics.scope,
        working_metrics.mae_solver,
        working_metrics.wape_solver,
        working_metrics.mae_baseline,
        working_metrics.wape_baseline,
        non_working_nonzero,
    )
    return all_metrics, working_metrics, chart_path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="elt-evaluate",
        description=(
            "Évalue marts.fct_daily_user_activity vs vérité terrain et génère le graphique."
        ),
    )
    parser.add_argument(
        "--ground-truth-csv",
        type=Path,
        default=None,
        help="Chemin local optionnel vers ground_truth.csv (sinon lu sur S3 sous SIM_S3_PREFIX).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT_PATH,
        help="Chemin du graphique PNG généré.",
    )
    parser.add_argument("--user-id", default=None, help="Utilisateur à tracer sur le graphique.")
    parser.add_argument("--days", type=int, default=90, help="Nombre de derniers jours à tracer.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Logs détaillés (DEBUG).")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(level=logging.DEBUG if args.verbose else logging.INFO)
    try:
        settings = load_settings()
        run_evaluation(
            settings,
            ground_truth_csv=args.ground_truth_csv,
            output_path=args.output,
            user_id=args.user_id,
            last_n_days=args.days,
        )
    except ConfigurationError as exc:
        logger.error("%s", exc)
        return 2
    except (PipelineError, ValueError) as exc:
        logger.error("Échec de l'évaluation : %s", exc)
        return 1
    except Exception:
        logger.exception("Erreur inattendue dans elt-evaluate.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
