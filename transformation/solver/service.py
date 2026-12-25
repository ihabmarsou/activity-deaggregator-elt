"""Service d'exécution du solveur mathématique avec Write-Audit-Publish (WAP).

Séquence transactionnelle :
1. Verrou consultatif PostgreSQL (``pg_advisory_xact_lock``) ;
2. Lecture de ``intermediate.int_window_observations_deduplicated``,
   ``intermediate.int_calendar_days`` et des ancres dans ``raw.solver_daily_reconstructions`` ;
3. Résolution utilisateur par utilisateur via :func:`solve_series` ;
4. Upsert des seules lignes modifiées dans ``raw.solver_daily_reconstructions`` ;
5. Audit WAP (:func:`run_audit`) dans la même transaction.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta

import numpy as np
import psycopg
from ingestion.src.loaders.postgres_raw import connect_postgres
from ingestion.src.utils.config import Settings, load_settings
from ingestion.src.utils.exceptions import (
    ConfigurationError,
    PipelineError,
    ReconstructionError,
)
from ingestion.src.utils.logging import configure_logging

from transformation.solver.audit import run_audit
from transformation.solver.model import SolverParams, Window, solve_series

logger = logging.getLogger(__name__)

LOCK_RECONSTRUCTION = 70_003


@dataclass(frozen=True)
class Observation:
    user_id: str
    window_start: date
    window_end: date
    observed_total: int


@dataclass(frozen=True)
class CalendarDay:
    day: date
    is_working: bool


@dataclass(frozen=True)
class ExistingActivity:
    value: int
    is_stable: bool


ActivityRow = tuple[str, date, int, float, bool]


@dataclass(frozen=True)
class ReconstructionConfig:
    """Paramètres de reconstruction issus de la configuration."""

    anchor_horizon_days: int = 14
    audit_tolerance: int = 2
    params: SolverParams = SolverParams()

    @classmethod
    def from_settings(cls, settings: Settings) -> ReconstructionConfig:
        return cls(
            anchor_horizon_days=settings.anchor_horizon_days,
            audit_tolerance=settings.audit_tolerance,
            params=SolverParams(anchor_weight=settings.anchor_weight),
        )


@dataclass
class ReconstructionReport:
    """Résumé d'exécution du solveur."""

    users: int = 0
    windows: int = 0
    rows_written: int = 0
    rows_unchanged: int = 0
    max_slack: float = 0.0
    milp_fallbacks: int = 0
    qp_warnings: int = 0


def select_anchors(
    existing: dict[date, ExistingActivity],
    days: list[date],
    working_mask: np.ndarray,
) -> dict[int, int]:
    """Sélectionne les ancres souples pour les jours marqués ``is_stable = TRUE``."""
    anchors: dict[int, int] = {}
    for i, day in enumerate(days):
        prev = existing.get(day)
        if prev is not None and prev.is_stable and working_mask[i]:
            anchors[i] = prev.value
    return anchors


def _ensure_calendar_covers(calendar: list[CalendarDay], start: date, end: date) -> None:
    expected = (end - start).days + 1
    if len(calendar) != expected:
        raise ReconstructionError(
            f"intermediate.int_calendar_days ne couvre pas la plage {start} -> {end} "
            f"({len(calendar)} jours trouvés, {expected} attendus)."
        )


def _fetch_observations(conn: psycopg.Connection) -> list[Observation]:
    rows = conn.execute(
        """
        SELECT user_id, window_start, window_end, observed_total
        FROM intermediate.int_window_observations_deduplicated
        ORDER BY user_id, window_end, window_start
        """
    ).fetchall()
    return [Observation(r[0], r[1], r[2], int(r[3])) for r in rows]


def _fetch_calendar(conn: psycopg.Connection, start: date, end: date) -> list[CalendarDay]:
    rows = conn.execute(
        """
        SELECT calendar_date, is_working_day
        FROM intermediate.int_calendar_days
        WHERE calendar_date BETWEEN %s AND %s
        ORDER BY calendar_date
        """,
        (start, end),
    ).fetchall()
    return [CalendarDay(r[0], bool(r[1])) for r in rows]


def _fetch_existing_activity(
    conn: psycopg.Connection, start: date, end: date
) -> dict[str, dict[date, ExistingActivity]]:
    existing: dict[str, dict[date, ExistingActivity]] = {}
    rows = conn.execute(
        """
        SELECT user_id, activity_date, estimated_activity, is_stable
        FROM raw.solver_daily_reconstructions
        WHERE activity_date BETWEEN %s AND %s
        """,
        (start, end),
    )
    for uid, d, value, stable in rows:
        existing.setdefault(uid, {})[d] = ExistingActivity(int(value), bool(stable))
    return existing


def _upsert_reconstructions(cur: psycopg.Cursor, rows: list[ActivityRow]) -> None:
    if not rows:
        return
    cur.executemany(
        """
        INSERT INTO raw.solver_daily_reconstructions (
            user_id, activity_date, estimated_activity, continuous_estimate, is_stable, _loaded_at
        )
        VALUES (%s, %s, %s, %s, %s, NOW())
        ON CONFLICT (user_id, activity_date) DO UPDATE SET
            estimated_activity  = EXCLUDED.estimated_activity,
            continuous_estimate = EXCLUDED.continuous_estimate,
            is_stable           = EXCLUDED.is_stable,
            _loaded_at          = NOW()
        """,
        rows,
    )


def reconstruct_all_users(
    conn: psycopg.Connection, config: ReconstructionConfig | None = None
) -> ReconstructionReport:
    """Reconstruit la série de chaque utilisateur et valide par audit WAP atomique."""
    config = config or ReconstructionConfig()
    report = ReconstructionReport()

    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_RECONSTRUCTION,))

        observations = _fetch_observations(conn)
        if not observations:
            logger.warning(
                "intermediate.int_window_observations_deduplicated vide : aucune reconstruction."
            )
            return report

        min_date = min(o.window_start for o in observations)
        max_date = max(o.window_end for o in observations)
        calendar = _fetch_calendar(conn, min_date, max_date)
        _ensure_calendar_covers(calendar, min_date, max_date)

        days = [c.day for c in calendar]
        day_index = {d: i for i, d in enumerate(days)}
        working = np.array([c.is_working for c in calendar], dtype=bool)
        existing = _fetch_existing_activity(conn, min_date, max_date)
        stable_cutoff = max_date - timedelta(days=config.anchor_horizon_days)

        by_user: dict[str, list[Observation]] = defaultdict(list)
        for obs in observations:
            by_user[obs.user_id].append(obs)

        activity_rows: list[ActivityRow] = []

        for uid in sorted(by_user):
            obs_list = by_user[uid]
            lo = day_index[min(o.window_start for o in obs_list)]
            hi = day_index[max(o.window_end for o in obs_list)]
            user_days = days[lo : hi + 1]
            user_mask = working[lo : hi + 1]
            windows = [
                Window(
                    day_index[o.window_start] - lo,
                    day_index[o.window_end] - lo,
                    o.observed_total,
                )
                for o in obs_list
            ]
            anchors = select_anchors(existing.get(uid, {}), user_days, user_mask)

            result = solve_series(len(user_days), user_mask, windows, anchors, config.params)

            report.users += 1
            report.windows += len(windows)
            report.max_slack = max(report.max_slack, result.max_slack)
            report.milp_fallbacks += int(result.milp_status != "OPTIMAL")
            report.qp_warnings += int(result.qp_status.startswith("WARN"))

            if result.milp_status != "OPTIMAL" or result.max_slack > config.audit_tolerance:
                logger.warning(
                    "Reconstruction %s dégradée : MILP=%s, écart max=%.2f",
                    uid,
                    result.milp_status,
                    result.max_slack,
                )

            known = existing.get(uid, {})
            for i, day in enumerate(user_days):
                value = int(result.estimates[i])
                stable = day <= stable_cutoff
                prev = known.get(day)
                if prev is not None and prev.value == value and prev.is_stable == stable:
                    report.rows_unchanged += 1
                    continue
                activity_rows.append((uid, day, value, float(result.continuous[i]), stable))

        with conn.cursor() as cur:
            _upsert_reconstructions(cur, activity_rows)
        report.rows_written = len(activity_rows)

        run_audit(conn, config.audit_tolerance)

    logger.info(
        "Reconstruction publiée dans raw.solver_daily_reconstructions : %d utilisateur(s), "
        "%d fenêtre(s), %d ligne(s) écrite(s), %d inchangée(s), écart max=%.2f, %d repli(s) MILP.",
        report.users,
        report.windows,
        report.rows_written,
        report.rows_unchanged,
        report.max_slack,
        report.milp_fallbacks,
    )
    return report


def run_reconstruction(settings: Settings) -> ReconstructionReport:
    """Point d'entrée transactionnel du solveur mathématique."""
    try:
        with connect_postgres(settings.database_url) as conn:
            return reconstruct_all_users(conn, ReconstructionConfig.from_settings(settings))
    except psycopg.Error as exc:
        raise ReconstructionError(
            f"Erreur base de données pendant la reconstruction : {exc}"
        ) from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="elt-solve",
        description="Exécute le solveur QP/MILP avec audit pré-publication (WAP).",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Logs détaillés (DEBUG)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(level=logging.DEBUG if args.verbose else logging.INFO)
    try:
        settings = load_settings()
        run_reconstruction(settings)
    except ConfigurationError as exc:
        logger.error("%s", exc)
        return 2
    except PipelineError as exc:
        logger.error("Échec du solveur : %s", exc)
        return 1
    except Exception:
        logger.exception("Erreur inattendue dans elt-solve.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
