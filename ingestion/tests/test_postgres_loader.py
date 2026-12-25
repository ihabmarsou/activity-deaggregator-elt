"""Tests unitaires du loader PostgreSQL brut et du CLI elt-ingest (sans BDD ni réseau)."""

from __future__ import annotations

from datetime import date

import pytest

from ingestion.src import main as cli_main
from ingestion.src.connectors.s3_exports import S3ExportSource
from ingestion.src.loaders.postgres_raw import (
    LEGACY_ETAG,
    generate_french_calendar,
    ingest_exports,
    sync_french_calendar,
)
from ingestion.src.utils.exceptions import ConfigurationError, IngestionError

GOOD_CSV = b"user_id,prompt_count\nu1,10\nu2,20\n"


def test_loads_new_files_and_is_idempotent(fake_db, fake_s3):
    fake_s3.put_object("bucket", "raw/csv_7_2025-01-10.csv", GOOD_CSV)
    source = S3ExportSource(fake_s3, "bucket", "raw/")

    first = ingest_exports(fake_db, source)
    second = ingest_exports(fake_db, source)

    assert (first.files_loaded, first.rows_loaded) == (1, 2)
    assert (second.files_loaded, second.files_skipped) == (0, 1)
    assert len(fake_db.raw_exports) == 2
    assert fake_db.raw_exports[0]["user_id_raw"] == "u1"
    assert fake_db.raw_exports[0]["prompt_count_raw"] == "10"


def test_modified_file_same_name_is_reloaded_with_new_etag(fake_db, fake_s3):
    fake_s3.put_object("bucket", "raw/csv_7_2025-01-10.csv", GOOD_CSV)
    source = S3ExportSource(fake_s3, "bucket", "raw/")
    ingest_exports(fake_db, source)

    fake_s3.put_object("bucket", "raw/csv_7_2025-01-10.csv", b"user_id,prompt_count\nu1,99\n")
    report = ingest_exports(fake_db, source)

    assert report.files_loaded == 1
    assert len(fake_db.ops_ingested_files) == 2
    assert len(fake_db.raw_exports) == 3


def test_invalid_csv_rows_are_loaded_raw_for_dbt_quarantine(fake_db, fake_s3):
    """Le loader ne filtre aucune ligne CSV : toutes atterrissent brutes dans raw."""
    fake_s3.put_object(
        "bucket",
        "raw/csv_7_2025-01-10.csv",
        b"user_id,prompt_count\nu1,abc\nu2,-5\n,10\n",
    )
    source = S3ExportSource(fake_s3, "bucket", "raw/")
    report = ingest_exports(fake_db, source)

    assert report.files_loaded == 1
    assert report.rows_loaded == 3
    assert [r["prompt_count_raw"] for r in fake_db.raw_exports] == ["abc", "-5", "10"]


def test_non_utf8_file_is_recorded_as_rejected_and_not_retried(fake_db, fake_s3):
    fake_s3.put_object("bucket", "raw/csv_7_2025-01-10.csv", b"user_id,prompt_count\n\xff\xfe,1\n")
    source = S3ExportSource(fake_s3, "bucket", "raw/")

    first = ingest_exports(fake_db, source)
    second = ingest_exports(fake_db, source)

    assert first.files_rejected == 1
    assert second.files_skipped == 1
    assert len(fake_db.raw_exports) == 0
    meta = next(iter(fake_db.ops_ingested_files.values()))
    assert meta["status"] == "rejected"
    assert "UTF-8" in (meta["error_reason"] or "")


def test_empty_file_is_registered_once(fake_db, fake_s3):
    fake_s3.put_object("bucket", "raw/csv_7_2025-01-10.csv", b"")
    source = S3ExportSource(fake_s3, "bucket", "raw/")

    first = ingest_exports(fake_db, source)
    second = ingest_exports(fake_db, source)

    assert first.files_loaded == 1
    assert second.files_skipped == 1
    meta = next(iter(fake_db.ops_ingested_files.values()))
    assert meta["status"] == "empty"


def test_badly_named_files_are_ignored(fake_db, fake_s3):
    fake_s3.put_object("bucket", "raw/export_final.csv", GOOD_CSV)
    source = S3ExportSource(fake_s3, "bucket", "raw/")
    report = ingest_exports(fake_db, source)
    assert report.files_ignored == 1
    assert fake_db.ops_ingested_files == {}


def test_legacy_file_is_adopted_without_reload(fake_db, fake_s3):
    fake_s3.put_object("bucket", "raw/csv_7_2025-01-10.csv", GOOD_CSV)
    uri = "s3://bucket/raw/csv_7_2025-01-10.csv"
    fake_db.ops_ingested_files[(uri, LEGACY_ETAG)] = {
        "source_uri": uri,
        "source_etag": LEGACY_ETAG,
        "status": "legacy",
        "rows_loaded": 2,
        "file_name": "csv_7_2025-01-10.csv",
    }
    source = S3ExportSource(fake_s3, "bucket", "raw/")
    first = ingest_exports(fake_db, source)
    second = ingest_exports(fake_db, source)

    assert first.files_loaded == 0 and second.files_loaded == 0
    assert len(fake_db.raw_exports) == 0
    statuses = {v["status"] for v in fake_db.ops_ingested_files.values()}
    assert statuses == {"legacy", "adopted"}


def test_generate_and_sync_french_calendar_is_idempotent(fake_db):
    current_year = date.today().year
    generated = generate_french_calendar()
    assert generated
    assert generated[0][0] == date(2024, 1, 1)
    assert generated[-1][0] == date(current_year, 12, 31)
    assert (date(2025, 1, 1), True, "Jour de l'an") in generated
    assert (date(2025, 1, 2), False, None) in generated

    # 2024 est bissextile (366j) + 2025 (365j) + 2026 (365j) = 1096 jours
    first_count = sync_french_calendar(fake_db, start_date=date(2024, 1, 1), end_year=2026)
    second_count = sync_french_calendar(fake_db, start_date=date(2024, 1, 1), end_year=2026)

    assert first_count == 1096
    assert second_count == 1096
    assert len(fake_db.calendar) == 1096
    assert fake_db.calendar[date(2026, 5, 1)] == (True, "Fête du Travail")
    assert fake_db.calendar[date(2026, 5, 4)] == (False, None)


def test_cli_exit_codes(monkeypatch, settings):
    def bad_cfg():
        raise ConfigurationError("DATABASE_URL absente")

    monkeypatch.setattr(cli_main, "load_settings", bad_cfg)
    assert cli_main.main(["extract-load"]) == 2

    monkeypatch.setattr(cli_main, "load_settings", lambda: settings)
    from ingestion.src.loaders import postgres_raw

    def fail_ingest(_settings):
        raise IngestionError("S3 indisponible")

    monkeypatch.setattr(postgres_raw, "ingest_s3_to_raw", fail_ingest)
    assert cli_main.main(["extract-load"]) == 1

    monkeypatch.setattr(postgres_raw, "ingest_s3_to_raw", lambda _s: None)
    assert cli_main.main(["extract-load"]) == 0


@pytest.mark.parametrize("argv", [["init-raw"], ["extract-load"], ["simulate", "feed"]])
def test_cli_accepts_subcommands(argv):
    parsed = cli_main.build_parser().parse_args(argv)
    assert parsed.command == argv[0]
