"""DAG Airflow quotidien de la plateforme ELT activity-deaggregator-elt.

Chaîne d'exécution :
1. ``init_raw_tables`` : initialisation idempotente du schéma ``raw`` ;
2. ``extract_load_s3_to_raw`` : ingestion Python brute depuis S3 (idempotente par ETag) ;
3. ``dbt_source_freshness`` : contrôle de fraîcheur sur les sources ``raw`` (``_loaded_at``) ;
4. ``dbt_build_staging_and_intermediate`` : seed + modèles/tests ``staging``/``intermediate`` ;
5. ``run_solver_reconstruction_wap`` : solveur QP/MILP avec verrou consultatif et audit WAP ;
6. ``dbt_build_marts`` : publication/audit des tables BI (``dim_*``, ``fct_daily_user_activity``) ;
7. ``dbt_docs_generate`` : mise à jour du catalogue dbt.

L'orchestrateur ne manipule aucune donnée en mémoire : il coordonne uniquement les tâches.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from airflow.decorators import dag, task

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = PROJECT_ROOT / "transformation"


def _build_subprocess_env() -> dict[str, str]:
    """Prépare les variables ``PG*`` pour dbt à partir de ``DATABASE_URL`` si présentes."""
    env = os.environ.copy()
    database_url = env.get("DATABASE_URL", "").strip()
    if database_url and not env.get("PGHOST"):
        parsed = urlparse(database_url)
        query = parse_qs(parsed.query)
        env.update(
            {
                "PGHOST": parsed.hostname or "",
                "PGPORT": str(parsed.port or 5432),
                "PGUSER": unquote(parsed.username or ""),
                "PGPASSWORD": unquote(parsed.password or ""),
                "PGDATABASE": parsed.path.lstrip("/"),
                "PGSSLMODE": query.get("sslmode", ["require"])[0],
            }
        )
    env.setdefault("DBT_TARGET", "prod")
    return env


def _run_dbt_cli(args: list[str], *, allow_warn_exit_code: bool = False) -> None:
    """Exécute une commande dbt dans ``transformation/`` avec le profil du dépôt."""
    env = _build_subprocess_env()
    tolerance = int(env.get("AUDIT_TOLERANCE") or "2")
    cmd = [
        "dbt",
        *args,
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(DBT_DIR),
        "--vars",
        json.dumps({"audit_tolerance": tolerance}),
    ]
    logger.info("Exécution commande dbt : %s", " ".join(cmd))
    result = subprocess.run(cmd, env=env, check=False, capture_output=True, text=True)
    if result.stdout:
        logger.info("%s", result.stdout)
    if result.stderr:
        logger.warning("%s", result.stderr)

    # dbt source freshness retourne 1 en cas de warning si configuré, 2 en cas d'erreur critique.
    if result.returncode != 0 and not (allow_warn_exit_code and result.returncode == 1):
        raise RuntimeError(f"Échec de `{' '.join(cmd)}` (code={result.returncode})")


def _on_failure_alert(context: dict) -> None:
    """Callback d'alerte en cas d'échec d'une tâche du DAG."""
    dag_id = context.get("dag").dag_id if context.get("dag") else "elt_daily_activity"
    task_id = context.get("task_instance").task_id if context.get("task_instance") else "unknown"
    run_id = context.get("run_id", "unknown")
    logger.error("ALERTE PIPELINE | dag=%s | task=%s | run_id=%s", dag_id, task_id, run_id)
    # TODO: Brancher ici l'envoi d'alerte Slack / PagerDuty via SLACK_ALERT_WEBHOOK_URL
    # ou une Connection Airflow dédiée (ex: SlackWebhookHook).


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _on_failure_alert,
}


@dag(
    dag_id="elt_daily_activity_pipeline",
    description="Pipeline ELT quotidien : S3 -> raw -> dbt stg/int -> Solveur WAP -> dbt marts.",
    schedule="0 6 * * 1-5",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["elt", "activity-deaggregator", "dbt", "solver"],
)
def elt_daily_activity_pipeline():
    """Définition du workflow ELT de bout en bout."""

    @task
    def init_raw_tables() -> None:
        from ingestion.src.loaders.postgres_raw import init_raw_tables as run_init
        from ingestion.src.utils.config import load_settings

        run_init(load_settings())

    @task
    def extract_load_s3_to_raw() -> dict[str, int]:
        from ingestion.src.loaders.postgres_raw import ingest_s3_to_raw
        from ingestion.src.utils.config import load_settings

        report = ingest_s3_to_raw(load_settings())
        return {
            "files_seen": report.files_seen,
            "files_loaded": report.files_loaded,
            "files_skipped": report.files_skipped,
            "files_ignored": report.files_ignored,
            "files_rejected": report.files_rejected,
            "rows_loaded": report.rows_loaded,
        }

    @task
    def dbt_source_freshness() -> None:
        _run_dbt_cli(["source", "freshness", "--select", "source:raw"], allow_warn_exit_code=True)

    @task
    def dbt_build_staging_and_intermediate() -> None:
        _run_dbt_cli(["seed"])
        _run_dbt_cli(
            ["build", "--select", "staging", "intermediate", "--exclude", "tag:marts_audit"]
        )

    @task
    def run_solver_reconstruction_wap() -> dict[str, float | int]:
        from ingestion.src.utils.config import load_settings
        from transformation.solver.service import run_reconstruction

        report = run_reconstruction(load_settings())
        return {
            "users": report.users,
            "windows": report.windows,
            "rows_written": report.rows_written,
            "rows_unchanged": report.rows_unchanged,
            "max_slack": report.max_slack,
            "milp_fallbacks": report.milp_fallbacks,
        }

    @task
    def dbt_build_marts() -> None:
        _run_dbt_cli(["build", "--select", "marts"])

    @task
    def dbt_docs_generate() -> None:
        _run_dbt_cli(["docs", "generate"])

    raw_ready = init_raw_tables()
    ingested = extract_load_s3_to_raw()
    freshness = dbt_source_freshness()
    silver_ready = dbt_build_staging_and_intermediate()
    solved = run_solver_reconstruction_wap()
    marts_ready = dbt_build_marts()
    docs_ready = dbt_docs_generate()

    raw_ready >> ingested >> freshness >> silver_ready >> solved >> marts_ready >> docs_ready


elt_daily_activity_dag = elt_daily_activity_pipeline()
