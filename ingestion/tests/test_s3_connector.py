"""Tests unitaires du connecteur S3 (pagination, retries et extraction brute)."""

from __future__ import annotations

import io

import pytest
from botocore.exceptions import ClientError

from ingestion.src.connectors.s3_exports import (
    S3ExportSource,
    extract_csv_rows,
    matches_source_filename,
)
from ingestion.src.utils.config import SourceConfig
from ingestion.tests.fakes import FakeS3


@pytest.mark.parametrize(
    "name",
    [
        "csv_7_2025-03-17.csv",
        "raw/CSV_30_2025-01-31.CSV",
        "sim/raw/csv_15_2025-12-31.csv",
    ],
)
def test_matches_valid_filenames(name: str):
    assert matches_source_filename(name) is True


@pytest.mark.parametrize(
    "name",
    [
        "csv_8_2025-03-17.csv",
        "csv_7_2025-13-45.csv",
        "export.csv",
        "csv_7_20250317.csv",
    ],
)
def test_rejects_non_matching_filenames(name: str):
    assert matches_source_filename(name) is False


def test_extract_csv_rows_preserves_raw_values_without_filtering():
    """Toutes les lignes (même invalides ou non nettoyées) sont extraites brutes pour dbt."""
    csv_text = (
        "\ufeffPrompt_Count,User_ID,extra_col\n"
        " 12 , user_1 , foo\n"
        ", user_2 , bar\n"
        "-5,user_3,baz\n"
        "abc,user_1,qux\n"
        "only_one_col\n"
    )
    extracted = extract_csv_rows(csv_text)

    assert extracted.raw_header == "Prompt_Count,User_ID,extra_col"
    assert len(extracted.rows) == 5

    assert extracted.rows[0].user_id_raw == " user_1 "
    assert extracted.rows[0].prompt_count_raw == " 12 "
    assert extracted.rows[0].extra_columns == {"extra_col": " foo"}
    assert extracted.rows[0].line_number == 2

    assert extracted.rows[2].prompt_count_raw == "-5"
    assert extracted.rows[3].prompt_count_raw == "abc"
    assert extracted.rows[4].column_count == 1
    assert extracted.rows[4].user_id_raw is None


def test_extract_csv_rows_missing_required_headers_keeps_raw_lines():
    extracted = extract_csv_rows("foo,bar\n1,2\n")
    assert extracted.raw_header == "foo,bar"
    assert len(extracted.rows) == 1
    assert extracted.rows[0].user_id_raw is None
    assert extracted.rows[0].prompt_count_raw is None
    assert extracted.rows[0].raw_line == "1,2"


def test_extract_csv_rows_handles_empty_and_header_only():
    assert extract_csv_rows("") == extract_csv_rows("")
    empty = extract_csv_rows("")
    assert empty.raw_header is None and empty.rows == []

    header_only = extract_csv_rows("user_id,prompt_count\n")
    assert header_only.raw_header == "user_id,prompt_count"
    assert header_only.rows == []


def test_s3_paginator_lists_sorted_csv_across_pages():
    fake_s3 = FakeS3(page_size=2)
    fake_s3.put_object("b", "raw/csv_7_2025-01-12.csv", b"user_id,prompt_count\n")
    fake_s3.put_object("b", "raw/readme.txt", b"ignored")
    fake_s3.put_object("b", "raw/csv_7_2025-01-10.csv", b"user_id,prompt_count\n")
    fake_s3.put_object("b", "raw/csv_15_2025-01-11.csv", b"user_id,prompt_count\n")

    source = S3ExportSource(fake_s3, "b", "raw/")
    objs = source.list_csv_objects()
    assert [o.file_name for o in objs] == [
        "csv_15_2025-01-11.csv",
        "csv_7_2025-01-10.csv",
        "csv_7_2025-01-12.csv",
    ]


def test_s3_read_bytes_retries_on_transient_503_then_succeeds():
    class _FlakyS3:
        def __init__(self):
            self.calls = 0

        def get_object(self, Bucket, Key):  # noqa: N803
            self.calls += 1
            if self.calls < 3:
                raise ClientError(
                    {
                        "Error": {"Code": "ServiceUnavailable"},
                        "ResponseMetadata": {"HTTPStatusCode": 503},
                    },
                    "GetObject",
                )
            return {"Body": io.BytesIO(b"user_id,prompt_count\nu1,5\n")}

    cfg = SourceConfig(
        name="s3_activity_exports",
        file_pattern=r"^csv_(7|15|30)_(\d{4}-\d{2}-\d{2})\.csv$",
        encoding="utf-8",
        required_columns=("user_id", "prompt_count"),
        retry_max_attempts=3,
        retry_base_delay_seconds=0.0,
        retry_backoff_factor=1.0,
    )
    flaky = _FlakyS3()
    source = S3ExportSource(flaky, "b", "raw/", source_config=cfg)
    assert source.read_bytes("raw/csv_7_2025-01-10.csv") == b"user_id,prompt_count\nu1,5\n"
    assert flaky.calls == 3


def test_s3_read_bytes_does_not_retry_on_404():
    class _MissingS3:
        def __init__(self):
            self.calls = 0

        def get_object(self, Bucket, Key):  # noqa: N803
            self.calls += 1
            raise ClientError(
                {"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                "GetObject",
            )

    missing = _MissingS3()
    source = S3ExportSource(missing, "b", "raw/")
    with pytest.raises(ClientError):
        source.read_bytes("raw/missing.csv")
    assert missing.calls == 1
