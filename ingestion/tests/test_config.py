"""Tests unitaires de la configuration centralisée."""

from __future__ import annotations

import pytest

from ingestion.src.utils.config import load_settings, load_source_config, normalize_prefix
from ingestion.src.utils.exceptions import ConfigurationError

BASE_ENV = {
    "DATABASE_URL": "postgresql://u:p@h/db",
    "AWS_REGION": "eu-west-3",
    "S3_BUCKET_NAME": "bucket",
}


def env(**overrides: str) -> dict[str, str]:
    return {**BASE_ENV, **overrides}


def test_defaults():
    s = load_settings(env())
    assert s.s3_prefix == "raw/"
    assert s.sim_s3_prefix == "sim/"
    assert s.anchor_horizon_days == 14
    assert s.anchor_weight == 0.5
    assert s.audit_tolerance == 2


def test_all_missing_variables_reported_at_once():
    with pytest.raises(ConfigurationError) as exc:
        load_settings({})
    for name in ("DATABASE_URL", "AWS_REGION", "S3_BUCKET_NAME"):
        assert name in str(exc.value)


def test_empty_string_treated_as_unset():
    s = load_settings(env(S3_PREFIX="", ANCHOR_HORIZON_DAYS="  ", SIM_S3_PREFIX=""))
    assert s.s3_prefix == "raw/"
    assert s.anchor_horizon_days == 14
    assert s.sim_s3_prefix == "sim/"


def test_empty_required_variable_fails():
    with pytest.raises(ConfigurationError, match="S3_BUCKET_NAME"):
        load_settings(env(S3_BUCKET_NAME=""))


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("raw", "raw/"), ("/raw/", "raw/"), ("sim/raw", "sim/raw/"), ("  a/b//  ", "a/b/")],
)
def test_prefix_normalization(raw: str, expected: str):
    assert normalize_prefix(raw) == expected


def test_invalid_numbers_are_aggregated():
    with pytest.raises(ConfigurationError) as exc:
        load_settings(env(ANCHOR_HORIZON_DAYS="abc", ANCHOR_WEIGHT="-1", AUDIT_TOLERANCE="1.5"))
    msg = str(exc.value)
    assert "ANCHOR_HORIZON_DAYS" in msg
    assert "ANCHOR_WEIGHT" in msg
    assert "AUDIT_TOLERANCE" in msg


def test_horizon_must_be_positive():
    with pytest.raises(ConfigurationError, match="ANCHOR_HORIZON_DAYS"):
        load_settings(env(ANCHOR_HORIZON_DAYS="0"))


def test_paths_point_inside_repository():
    s = load_settings(env())
    assert s.sources_config_path.exists()
    assert s.init_raw_sql_path.exists()


def test_load_source_config_reads_yaml():
    cfg = load_source_config()
    assert cfg.name == "s3_activity_exports"
    assert cfg.encoding == "utf-8"
    assert cfg.required_columns == ("user_id", "prompt_count")
    assert cfg.retry_max_attempts >= 1
