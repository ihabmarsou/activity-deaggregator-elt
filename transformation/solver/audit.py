"""Audit pré-publication (Write-Audit-Publish).

Ces contrôles s'exécutent dans la même transaction PostgreSQL que l'écriture dans
``raw.solver_daily_reconstructions`` : toute anomalie lève
:class:`ReconstructionInconsistencyError`, déclenchant un rollback complet.
"""

from __future__ import annotations

import psycopg
from ingestion.src.utils.exceptions import ReconstructionInconsistencyError

_WINDOW_VIOLATIONS_SQL = """
SELECT
    w.user_id,
    w.window_start,
    w.window_end,
    w.observed_total,
    COALESCE(SUM(s.estimated_activity), 0) AS reconstructed_total,
    COUNT(*) OVER () AS n_violations
FROM intermediate.int_window_observations_deduplicated AS w
LEFT JOIN raw.solver_daily_reconstructions AS s
    ON s.user_id = w.user_id
   AND s.activity_date BETWEEN w.window_start AND w.window_end
GROUP BY w.observation_id, w.user_id, w.window_start, w.window_end, w.observed_total
HAVING ABS(COALESCE(SUM(s.estimated_activity), 0) - w.observed_total) > %s
ORDER BY ABS(COALESCE(SUM(s.estimated_activity), 0) - w.observed_total) DESC
LIMIT 5
"""

_NON_WORKING_SQL = """
SELECT COUNT(*)
FROM raw.solver_daily_reconstructions AS s
JOIN intermediate.int_calendar_days AS c
    ON c.calendar_date = s.activity_date
WHERE NOT c.is_working_day
  AND s.estimated_activity <> 0
"""


def run_audit(conn: psycopg.Connection, tolerance: int) -> None:
    """Vérifie la cohérence des reconstructions avant le commit transactionnel."""
    problems: list[str] = []

    violations = conn.execute(_WINDOW_VIOLATIONS_SQL, (tolerance,)).fetchall()
    if violations:
        total = violations[0][5]
        examples = "; ".join(
            f"{uid} [{ws} -> {we}] observé={obs} reconstruit={rec}"
            for uid, ws, we, obs, rec, _ in violations
        )
        problems.append(
            f"{total} fenêtre(s) dont la somme reconstruite s'écarte de plus de {tolerance} "
            f"de l'observation (pires cas : {examples})"
        )

    non_working_row = conn.execute(_NON_WORKING_SQL).fetchone()
    non_working = int(non_working_row[0]) if non_working_row else 0
    if non_working:
        problems.append(f"{non_working} jour(s) non ouvré(s) avec une activité non nulle")

    if problems:
        raise ReconstructionInconsistencyError(
            "Audit pré-publication (WAP) en échec, rollback effectué : " + " | ".join(problems)
        )
