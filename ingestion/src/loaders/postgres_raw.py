"""Chargement brut idempotent dans PostgreSQL (schéma ``raw``).

Responsabilités strictes (Load uniquement) :
* Initialise les tables ``raw.*`` et ``solver.*`` si nécessaire ;
* Synchronise de manière idempotente ``raw.calendar`` (2024-01-01 -> 31/12 année en cours) ;
* Assure l'idempotence par couple ``(source_uri, source_etag)`` dans ``raw.ops_ingested_files`` ;
* Insère les lignes CSV brutes en ``TEXT`` avec la métadonnée ``_loaded_at`` dans
  ``raw.s3_activity_exports`` sans modifier ni filtrer les valeurs métier.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import holidays
import psycopg
from botocore.exceptions import BotoCoreError, ClientError
from psycopg.types.json import Jsonb

from ingestion.src.connectors.s3_exports import (
    DEFAULT_FILE_PATTERN,
    ExtractedCsvFile,
    S3ExportSource,
    extract_csv_rows,
    make_s3_client,
    matches_source_filename,
)
from ingestion.src.utils.config import Settings, SourceConfig, load_source_config
from ingestion.src.utils.exceptions import IngestionError
from ingestion.src.utils.retry import retry_call

logger = logging.getLogger(__name__)

LEGACY_ETAG = "legacy"
CALENDAR_START_DATE = date(2024, 1, 1)


@dataclass
class IngestionReport:
    """Bilan quantitatif d'une passe d'Extract & Load."""

    files_seen: int = 0
    files_loaded: int = 0
    files_skipped: int = 0
    files_ignored: int = 0
    files_rejected: int = 0
    rows_loaded: int = 0


def connect_postgres(
    database_url: str,
    *,
    max_attempts: int = 3,
    base_delay_seconds: float = 1.0,
) -> psycopg.Connection:
    """Ouvre une connexion PostgreSQL (autocommit) avec retries sur erreur réseau transitoire."""
    return retry_call(
        lambda: psycopg.connect(database_url, autocommit=True, connect_timeout=30),
        retryable_exceptions=(psycopg.OperationalError,),
        max_attempts=max_attempts,
        base_delay_seconds=base_delay_seconds,
        operation_name="postgres.connect",
    )


def ensure_raw_schema(conn: psycopg.Connection, init_sql_path: Path) -> None:
    """Exécute le DDL idempotent d'initialisation du schéma ``raw``."""
    sql_text = init_sql_path.read_text(encoding="utf-8")
    with conn.transaction():
        conn.execute(sql_text)
    logger.info("Schéma et tables raw initialisés depuis %s.", init_sql_path.name)


def generate_french_calendar(
    start_date: date = CALENDAR_START_DATE,
    end_year: int | None = None,
) -> list[tuple[date, bool, str | None]]:
    """Génère ``(calendar_date, is_public_holiday, holiday_name)`` jusqu'au 31/12 cible."""
    target_end_year = date.today().year if end_year is None else end_year
    end_date = date(target_end_year, 12, 31)
    if end_date < start_date:
        return []

    fr_holidays = holidays.country_holidays(
        "FR",
        years=range(start_date.year, target_end_year + 1),
        language="fr",
    )
    total_days = (end_date - start_date).days + 1
    rows: list[tuple[date, bool, str | None]] = []
    for offset in range(total_days):
        day = start_date + timedelta(days=offset)
        holiday_name = fr_holidays.get(day)
        rows.append((day, holiday_name is not None, holiday_name))
    return rows


def sync_french_calendar(
    conn: psycopg.Connection,
    *,
    start_date: date = CALENDAR_START_DATE,
    end_year: int | None = None,
) -> int:
    """Charge de façon idempotente ``raw.calendar`` jusqu'au 31/12 de l'année en cours."""
    rows = generate_french_calendar(start_date=start_date, end_year=end_year)
    if not rows:
        return 0
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO raw.calendar (calendar_date, is_public_holiday, holiday_name)
            VALUES (%s, %s, %s)
            ON CONFLICT (calendar_date) DO UPDATE
            SET is_public_holiday = EXCLUDED.is_public_holiday,
                holiday_name      = EXCLUDED.holiday_name,
                _loaded_at        = NOW()
            """,
            rows,
        )
    target_year = date.today().year if end_year is None else end_year
    logger.info(
        "Calendrier FR synchronisé dans raw.calendar (%s -> %d-12-31 : %d jours).",
        start_date.isoformat(),
        target_year,
        len(rows),
    )
    return len(rows)


def fetch_registry(conn: psycopg.Connection) -> dict[str, set[str]]:
    """Retourne ``{source_uri: {source_etag, ...}}`` des fichiers déjà enregistrés."""
    registry: dict[str, set[str]] = {}
    for source_uri, etag in conn.execute(
        "SELECT source_uri, source_etag FROM raw.ops_ingested_files"
    ):
        registry.setdefault(source_uri, set()).add(etag)
    return registry


def adopt_legacy_file(
    conn: psycopg.Connection,
    source_uri: str,
    source_etag: str,
    file_name: str,
) -> None:
    """Associe l'ETag S3 courant à un fichier ``legacy`` sans rechargement."""
    conn.execute(
        """
        INSERT INTO raw.ops_ingested_files (source_uri, source_etag, status, file_name)
        VALUES (%s, %s, 'adopted', %s)
        ON CONFLICT (source_uri, source_etag) DO NOTHING
        """,
        (source_uri, source_etag, file_name),
    )


def load_raw_file(
    conn: psycopg.Connection,
    *,
    source_uri: str,
    source_etag: str,
    file_name: str,
    extracted: ExtractedCsvFile,
    status: str,
    error_reason: str | None = None,
) -> bool:
    """Charge atomiquement le registre du fichier et toutes ses lignes brutes dans ``raw.*``.

    Retourne ``False`` si ``(source_uri, source_etag)`` a déjà été enregistré (concurrence).
    """
    with conn.transaction(), conn.cursor() as cur:
        inserted = cur.execute(
            """
            INSERT INTO raw.ops_ingested_files
                (source_uri, source_etag, status, rows_loaded, file_name, raw_header, error_reason)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_uri, source_etag) DO NOTHING
            RETURNING 1
            """,
            (
                source_uri,
                source_etag,
                status,
                len(extracted.rows),
                file_name,
                extracted.raw_header,
                error_reason,
            ),
        ).fetchone()
        if not inserted:
            return False

        if extracted.rows:
            cur.executemany(
                """
                INSERT INTO raw.s3_activity_exports (
                    user_id_raw,
                    prompt_count_raw,
                    extra_columns,
                    _raw_header,
                    _raw_line,
                    _line_number,
                    _row_column_count,
                    _file_name,
                    _source_uri,
                    _source_etag
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                [
                    (
                        r.user_id_raw,
                        r.prompt_count_raw,
                        Jsonb(r.extra_columns) if r.extra_columns is not None else None,
                        extracted.raw_header,
                        r.raw_line,
                        r.line_number,
                        r.column_count,
                        file_name,
                        source_uri,
                        source_etag,
                    )
                    for r in extracted.rows
                ],
            )
    return True


def _decode_text(raw: bytes, encoding: str) -> tuple[str | None, str | None]:
    try:
        return raw.decode(encoding), None
    except UnicodeDecodeError as exc:
        return None, f"fichier non décodable en {encoding.upper()} ({exc.reason})"


def ingest_exports(
    conn: psycopg.Connection,
    source: S3ExportSource,
    *,
    source_config: SourceConfig | None = None,
) -> IngestionReport:
    """Extrait les nouveaux CSV (ou modifiés via ETag) et les charge bruts dans ``raw.*``."""
    pattern = source_config.file_pattern if source_config else DEFAULT_FILE_PATTERN
    encoding = source_config.encoding if source_config else "utf-8"

    report = IngestionReport()
    objects = source.list_csv_objects()
    report.files_seen = len(objects)
    logger.info(
        "%d fichier(s) CSV détecté(s) sur s3://%s/%s",
        len(objects),
        source.bucket,
        source.prefix,
    )
    if not objects:
        return report

    registry = fetch_registry(conn)

    for obj in objects:
        uri = source.source_uri(obj.key)
        known_etags = registry.get(uri, set())

        if obj.etag in known_etags:
            report.files_skipped += 1
            continue

        if LEGACY_ETAG in known_etags:
            adopt_legacy_file(conn, uri, obj.etag, obj.file_name)
            registry[uri] = known_etags | {obj.etag}
            report.files_skipped += 1
            logger.info("Fichier legacy adopté sans rechargement : %s", uri)
            continue

        if not matches_source_filename(obj.key, pattern):
            logger.warning("Fichier ignoré (nom hors nomenclature source) : %s", obj.key)
            report.files_ignored += 1
            continue

        text, decode_error = _decode_text(source.read_bytes(obj.key), encoding)
        if text is None:
            status = "rejected"
            extracted = ExtractedCsvFile()
        else:
            extracted = extract_csv_rows(text)
            status = "loaded" if extracted.rows else "empty"

        loaded = load_raw_file(
            conn,
            source_uri=uri,
            source_etag=obj.etag,
            file_name=obj.file_name,
            extracted=extracted,
            status=status,
            error_reason=decode_error,
        )
        if not loaded:
            report.files_skipped += 1
            continue

        registry[uri] = known_etags | {obj.etag}
        report.rows_loaded += len(extracted.rows)
        if status == "rejected":
            report.files_rejected += 1
            logger.error("Fichier illisible enregistré en échec : %s — %s", uri, decode_error)
        else:
            report.files_loaded += 1

    logger.info(
        "Extract & Load terminé : %d fichier(s) chargé(s), %d ignoré(s)/déjà connu(s), "
        "%d illisible(s), %d ligne(s) brute(s) insérée(s).",
        report.files_loaded,
        report.files_skipped + report.files_ignored,
        report.files_rejected,
        report.rows_loaded,
    )
    return report


def init_raw_tables(settings: Settings) -> None:
    """Initialise les schémas/tables ``raw.*`` + ``solver.*`` et le calendrier FR."""
    try:
        with connect_postgres(settings.database_url) as conn:
            ensure_raw_schema(conn, settings.init_raw_sql_path)
            sync_french_calendar(conn)
    except psycopg.Error as exc:
        raise IngestionError(f"Erreur base de données à l'initialisation raw : {exc}") from exc


def ingest_s3_to_raw(settings: Settings, *, s3_client=None) -> IngestionReport:
    """Point d'entrée de la brique d'ingestion (S3 -> ``raw`` + synchro calendrier FR)."""
    source_config = (
        load_source_config(settings.sources_config_path)
        if settings.sources_config_path.exists()
        else None
    )
    client = s3_client or make_s3_client(settings)
    source = S3ExportSource(
        client,
        settings.s3_bucket_name,
        settings.s3_prefix,
        source_config=source_config,
    )
    try:
        with connect_postgres(settings.database_url) as conn:
            sync_french_calendar(conn)
            return ingest_exports(conn, source, source_config=source_config)
    except psycopg.Error as exc:
        raise IngestionError(f"Erreur base de données pendant l'ingestion : {exc}") from exc
    except (BotoCoreError, ClientError) as exc:
        raise IngestionError(f"Erreur S3 pendant l'ingestion : {exc}") from exc
