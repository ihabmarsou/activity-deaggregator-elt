"""Fixtures partagées pour les tests d'ingestion."""

from __future__ import annotations

import pytest

from ingestion.src.utils.config import Settings
from ingestion.tests.fakes import FakeRawPostgres, FakeS3


@pytest.fixture
def settings() -> Settings:
    return Settings(
        database_url="postgresql://user:pass@localhost:5432/testdb",
        aws_region="eu-west-3",
        s3_bucket_name="test-bucket",
        s3_prefix="raw/",
        sim_s3_prefix="sim/",
    )


@pytest.fixture
def fake_s3() -> FakeS3:
    return FakeS3()


@pytest.fixture
def fake_db() -> FakeRawPostgres:
    return FakeRawPostgres()
