"""Simulateur : vérité terrain journalière + exports CSV irréguliers à rythme humain.

Disposition S3 (tout sous ``SIM_S3_PREFIX``, par défaut ``sim/``) ::

    sim/ground_truth.csv                    vérité terrain (évaluation uniquement)
    sim/state.json                          état du simulateur
    sim/raw/csv_<7|15|30>_<YYYY-MM-DD>.csv  exports déposés

Pour que l'ingestion consomme ces exports en démo, définir ``S3_PREFIX=sim/raw/``.
"""

from __future__ import annotations

import csv
import io
import json
import logging
from dataclasses import dataclass
from datetime import date, timedelta

import boto3
import holidays
import numpy as np
import psycopg
from botocore.exceptions import ClientError

from ingestion.src.utils.config import Settings
from ingestion.src.utils.exceptions import IngestionError

logger = logging.getLogger(__name__)

PIPELINE_TABLES = (
    "marts.fct_daily_user_activity",
    "marts.dim_users",
    "marts.dim_calendar",
    "solver.daily_reconstructions",
    "intermediate.int_window_observations_deduplicated",
    "intermediate.err_int_activity_exports_rejected",
    "raw.s3_activity_exports",
    "raw.ops_ingested_files",
)


@dataclass(frozen=True)
class SimulationPaths:
    """Clés S3 du simulateur, toutes isolées sous ``SIM_S3_PREFIX``."""

    prefix: str

    @property
    def raw_prefix(self) -> str:
        return f"{self.prefix}raw/"

    @property
    def ground_truth_key(self) -> str:
        return f"{self.prefix}ground_truth.csv"

    @property
    def state_key(self) -> str:
        return f"{self.prefix}state.json"

    @classmethod
    def from_settings(cls, settings: Settings) -> SimulationPaths:
        return cls(settings.sim_s3_prefix)


def get_s3_client(settings: Settings):
    return boto3.client("s3", region_name=settings.aws_region)


def _read_s3_bytes(s3, bucket: str, key: str) -> bytes | None:
    try:
        return s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code", "") in {"NoSuchKey", "404"}:
            return None
        raise


def _load_state_s3(s3, bucket: str, paths: SimulationPaths) -> dict:
    raw = _read_s3_bytes(s3, bucket, paths.state_key)
    if not raw:
        return {"last_upload_date": None, "next_interval_days": 1, "run_count": 0}
    return json.loads(raw.decode("utf-8"))


def _save_state_s3(s3, bucket: str, paths: SimulationPaths, state: dict) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=paths.state_key,
        Body=json.dumps(state, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def _load_ground_truth_s3(
    s3, bucket: str, paths: SimulationPaths
) -> tuple[list[tuple[str, date, int]], set[date]]:
    raw = _read_s3_bytes(s3, bucket, paths.ground_truth_key)
    if not raw:
        return [], set()
    rows: list[tuple[str, date, int]] = []
    dates_set: set[date] = set()
    for r in csv.DictReader(io.StringIO(raw.decode("utf-8"))):
        d = date.fromisoformat(r["activity_date"])
        rows.append((r["user_id"], d, int(r["true_activity"])))
        dates_set.add(d)
    return rows, dates_set


def _write_ground_truth_s3(
    s3, bucket: str, paths: SimulationPaths, rows: list[tuple[str, date, int]]
) -> None:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["user_id", "activity_date", "true_activity"])
    for uid, d, val in rows:
        writer.writerow([uid, d.isoformat(), val])
    s3.put_object(
        Bucket=bucket,
        Key=paths.ground_truth_key,
        Body=buf.getvalue().encode("utf-8"),
        ContentType="text/csv",
    )


def _has_raw_csvs_s3(s3, bucket: str, paths: SimulationPaths) -> bool:
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=paths.raw_prefix, MaxKeys=20)
    return any(obj["Key"].lower().endswith(".csv") for obj in resp.get("Contents", []))


def clean_s3_simulation(settings: Settings, clean_truth: bool = False, s3=None) -> int:
    """Supprime les fichiers de simulation sous ``SIM_S3_PREFIX`` uniquement."""
    s3 = s3 or get_s3_client(settings)
    bucket = settings.s3_bucket_name
    paths = SimulationPaths.from_settings(settings)

    keys: list[dict[str, str]] = []
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=paths.raw_prefix
    ):
        keys.extend(
            {"Key": o["Key"]} for o in page.get("Contents", []) if o["Key"].lower().endswith(".csv")
        )
    keys.append({"Key": paths.state_key})
    if clean_truth:
        keys.append({"Key": paths.ground_truth_key})

    deleted_count = 0
    for i in range(0, len(keys), 1000):
        resp = s3.delete_objects(Bucket=bucket, Delete={"Objects": keys[i : i + 1000]}) or {}
        errors = resp.get("Errors") or []
        if errors:
            first = errors[0]
            raise IngestionError(
                f"Impossible de supprimer {len(errors)} objet(s) sous s3://{bucket}/{paths.prefix} "
                f"({first.get('Code', 'Error')} sur {first.get('Key')} : {first.get('Message')}). "
                f"Vérifiez le droit IAM s3:DeleteObject ou changez SIM_S3_PREFIX dans .env."
            )
        deleted_count += len(keys[i : i + 1000])
    logger.info(
        "Nettoyage S3 simulation terminé (%d objets supprimés sous s3://%s/%s).",
        deleted_count,
        bucket,
        paths.prefix,
    )
    return deleted_count


def reset_pipeline_tables(conn: psycopg.Connection) -> list[str]:
    """Vide les tables de démonstration dans ``raw``, ``intermediate``, ``solver`` et ``marts``."""
    existing = {
        f"{schema}.{table}"
        for schema, table in conn.execute(
            "SELECT table_schema, table_name FROM information_schema.tables "
            "WHERE table_schema IN ('raw', 'staging', 'intermediate', 'solver', 'marts') "
            "AND table_type = 'BASE TABLE'"
        )
    }
    targets = [t for t in PIPELINE_TABLES if t in existing]
    if targets:
        conn.execute(f"TRUNCATE {', '.join(targets)} RESTART IDENTITY")
    logger.warning("Tables de démo vidées : %s", ", ".join(targets) or "(aucune)")
    return targets


def _upload_window_csv(
    s3,
    bucket: str,
    paths: SimulationPaths,
    window: int,
    end_idx: int,
    dates: list[date],
    truth: dict[str, np.ndarray],
    *,
    extra_rows: list[tuple[str, str]] | None = None,
) -> str | None:
    start_idx = end_idx - window + 1
    if start_idx < 0:
        return None
    filename = f"csv_{window}_{dates[end_idx].isoformat()}.csv"
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["user_id", "prompt_count"])
    for uid, series in truth.items():
        writer.writerow([uid, int(series[start_idx : end_idx + 1].sum())])
    for bad_uid, bad_count in extra_rows or []:
        writer.writerow([bad_uid, bad_count])
    s3.put_object(
        Bucket=bucket,
        Key=f"{paths.raw_prefix}{filename}",
        Body=buf.getvalue().encode("utf-8"),
        ContentType="text/csv",
    )
    return filename


def _inject_simulation_errors(
    s3,
    bucket: str,
    paths: SimulationPaths,
    dates: list[date],
    uploaded_7d_dates: list[date],
) -> tuple[int, int]:
    """Injecte un faible volume d'anomalies (lignes négatives/invalides + 1 fichier corrompu)."""
    bad_rows_injected = 0
    row_anomalies: list[tuple[str, str]] = [
        ("user_err_neg", "-5"),
        ("user_err_nan", "abc"),
        ("", "12"),
    ]
    if uploaded_7d_dates:
        step = max(1, len(uploaded_7d_dates) // len(row_anomalies))
        chosen_indices = [
            min(i * step, len(uploaded_7d_dates) - 1) for i in range(len(row_anomalies))
        ]
        # Évite de réécrire deux fois le même fichier si l'historique est très court.
        seen_dates: set[date] = set()
        for idx, (bad_uid, bad_count) in zip(chosen_indices, row_anomalies, strict=True):
            target_date = uploaded_7d_dates[idx]
            if target_date in seen_dates:
                continue
            seen_dates.add(target_date)
            key = f"{paths.raw_prefix}csv_7_{target_date.isoformat()}.csv"
            existing = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
            buf = io.StringIO()
            csv.writer(buf).writerow([bad_uid, bad_count])
            s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=(existing + buf.getvalue()).encode("utf-8"),
                ContentType="text/csv",
            )
            bad_rows_injected += 1

    # 1 fichier corrompu (non UTF-8) sur une date inutilisée pour préserver les données valides.
    used_dates = set(uploaded_7d_dates)
    corrupt_date = next((d for d in dates[6:] if d not in used_dates), None)
    corrupted_files = 0
    if corrupt_date is not None:
        corrupt_key = f"{paths.raw_prefix}csv_7_{corrupt_date.isoformat()}.csv"
        s3.put_object(
            Bucket=bucket,
            Key=corrupt_key,
            Body=b"user_id,prompt_count\n\xff\xfe,12\n",
            ContentType="text/csv",
        )
        corrupted_files = 1

    logger.info(
        "Simulateur : %d anomalie(s) ligne et %d fichier(s) corrompu(s) injectés.",
        bad_rows_injected,
        corrupted_files,
    )
    return bad_rows_injected, corrupted_files


def _bootstrap_raw_exports_s3(
    s3,
    bucket: str,
    paths: SimulationPaths,
    dates: list[date],
    truth: dict[str, np.ndarray],
    fr_holidays,
    seed: int = 123,
    *,
    inject_errors: bool = True,
) -> tuple[int, date | None]:
    """Génère tout l'historique d'exports irréguliers si ``sim/raw/`` est vide."""
    rng = np.random.default_rng(seed)
    uploaded_count = 0
    last_upload_date: date | None = None
    uploaded_7d_dates: list[date] = []

    idx = 6
    while idx < len(dates):
        d = dates[idx]
        if d.weekday() >= 5 or d in fr_holidays:
            idx += 1
            continue

        step = int(rng.choice([1, 2, 3, 4, 5, 7], p=[0.20, 0.25, 0.20, 0.15, 0.12, 0.08]))

        if _upload_window_csv(s3, bucket, paths, 7, idx, dates, truth):
            uploaded_count += 1
            last_upload_date = d
            uploaded_7d_dates.append(d)
        want_15 = idx >= 14 and (step >= 4 or rng.random() < 0.30)
        if want_15 and _upload_window_csv(s3, bucket, paths, 15, idx, dates, truth):
            uploaded_count += 1
        want_30 = idx >= 29 and (d.day >= 25 or step >= 5 or rng.random() < 0.15)
        if want_30 and _upload_window_csv(s3, bucket, paths, 30, idx, dates, truth):
            uploaded_count += 1

        idx += step

    last_working_idx = next(
        (
            i
            for i in range(len(dates) - 1, -1, -1)
            if dates[i].weekday() < 5 and dates[i] not in fr_holidays
        ),
        None,
    )
    if last_working_idx is not None:
        for w in (7, 15, 30):
            if _upload_window_csv(s3, bucket, paths, w, last_working_idx, dates, truth):
                uploaded_count += 1
                if w == 7:
                    uploaded_7d_dates.append(dates[last_working_idx])
        last_upload_date = dates[last_working_idx]

    if inject_errors:
        _, corrupted_files = _inject_simulation_errors(s3, bucket, paths, dates, uploaded_7d_dates)
        uploaded_count += corrupted_files

    return uploaded_count, last_upload_date


def run_daily_simulation_feeder(
    settings: Settings,
    as_of_date: date | None = None,
    users: list[str] | None = None,
    default_start_date: date = date(2025, 1, 1),
    seed: int = 42,
    s3=None,
) -> int:
    """Alimente S3 sous ``SIM_S3_PREFIX`` (vérité terrain + exports irréguliers)."""
    users = users or [f"user_{i}" for i in range(1, 6)]
    today = as_of_date or date.today()
    s3 = s3 or get_s3_client(settings)
    bucket = settings.s3_bucket_name
    paths = SimulationPaths.from_settings(settings)

    rows, existing_dates = _load_ground_truth_s3(s3, bucket, paths)
    start_date = (max(existing_dates) + timedelta(days=1)) if existing_dates else default_start_date

    if start_date <= today:
        fr_holidays = holidays.country_holidays("FR", years=range(start_date.year, today.year + 1))
        rng = np.random.default_rng(seed + len(existing_dates))
        base_rates = {uid: 6.0 + idx * 3.0 for idx, uid in enumerate(users)}

        added_days = 0
        cur = start_date
        while cur <= today:
            is_working = (cur.weekday() < 5) and (cur not in fr_holidays)
            seasonality = 1.0 + 0.15 * np.sin(2 * np.pi * cur.timetuple().tm_yday / 365.25)
            for uid in users:
                val = (
                    int(rng.poisson(lam=max(base_rates[uid] * seasonality, 0.5)))
                    if is_working
                    else 0
                )
                rows.append((uid, cur, val))
            added_days += 1
            cur += timedelta(days=1)

        _write_ground_truth_s3(s3, bucket, paths, rows)
        logger.info(
            "Simulateur : +%d jour(s) ajoutés dans s3://%s/%s.",
            added_days,
            bucket,
            paths.ground_truth_key,
        )

    if not rows:
        return 0

    dates = sorted({d for _, d, _ in rows})
    date_to_idx = {d: i for i, d in enumerate(dates)}
    truth = {uid: np.zeros(len(dates), dtype=int) for uid in users}
    for uid, d, val in rows:
        if uid in truth and d in date_to_idx:
            truth[uid][date_to_idx[d]] = val

    fr_holidays_all = holidays.country_holidays(
        "FR", years=range(dates[0].year, dates[-1].year + 1)
    )
    state = _load_state_s3(s3, bucket, paths)
    state["run_count"] = int(state.get("run_count", 0)) + 1

    if not _has_raw_csvs_s3(s3, bucket, paths):
        logger.info("Simulateur : %s est vide -> bootstrap historique.", paths.raw_prefix)
        n_boot, last_d = _bootstrap_raw_exports_s3(
            s3, bucket, paths, dates, truth, fr_holidays_all, seed=seed + 100
        )
        rng = np.random.default_rng(seed + 200)
        state["last_upload_date"] = last_d.isoformat() if last_d else None
        state["next_interval_days"] = int(
            rng.choice([1, 2, 3, 5, 7], p=[0.20, 0.30, 0.25, 0.15, 0.10])
        )
        _save_state_s3(s3, bucket, paths, state)
        logger.info(
            "Simulateur : bootstrap terminé (%d CSV déposés dans s3://%s/%s).",
            n_boot,
            bucket,
            paths.raw_prefix,
        )
        return n_boot

    if today.weekday() >= 5 or today in fr_holidays_all:
        _save_state_s3(s3, bucket, paths, state)
        logger.info("Simulateur : %s non ouvré -> aucun dépôt.", today)
        return 0

    last_upload = (
        date.fromisoformat(state["last_upload_date"]) if state.get("last_upload_date") else None
    )
    interval = int(state.get("next_interval_days", 1))
    days_since_upload = (today - last_upload).days if last_upload else interval

    if days_since_upload < interval:
        _save_state_s3(s3, bucket, paths, state)
        logger.info(
            "Simulateur : pause humaine (%d/%d jours depuis le dernier export) -> aucun dépôt.",
            days_since_upload,
            interval,
        )
        return 0

    end_idx = len(dates) - 1
    rng = np.random.default_rng(seed + 1000 + state["run_count"])

    uploaded: list[str] = []
    if name := _upload_window_csv(s3, bucket, paths, 7, end_idx, dates, truth):
        uploaded.append(name)
    want_15 = days_since_upload >= 4 or rng.random() < 0.30
    if want_15 and (name := _upload_window_csv(s3, bucket, paths, 15, end_idx, dates, truth)):
        uploaded.append(name)
    want_30 = today.day >= 25 or days_since_upload >= 6 or rng.random() < 0.15
    if want_30 and (name := _upload_window_csv(s3, bucket, paths, 30, end_idx, dates, truth)):
        uploaded.append(name)

    state["last_upload_date"] = today.isoformat()
    state["next_interval_days"] = int(rng.choice([1, 2, 3, 5, 7], p=[0.20, 0.30, 0.25, 0.15, 0.10]))
    _save_state_s3(s3, bucket, paths, state)

    logger.info("Simulateur : %d CSV déposés (%s).", len(uploaded), ", ".join(uploaded))
    return len(uploaded)
