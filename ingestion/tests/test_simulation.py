"""Tests unitaires du simulateur de données (isolation sous SIM_S3_PREFIX)."""

from __future__ import annotations

from datetime import date

from ingestion.src.simulation.feeder import (
    SimulationPaths,
    clean_s3_simulation,
    run_daily_simulation_feeder,
)
from ingestion.tests.fakes import FakeS3

USERS = ["user_1", "user_2"]


def test_paths_are_derived_from_a_single_prefix():
    p = SimulationPaths("sim/")
    assert p.raw_prefix == "sim/raw/"
    assert p.ground_truth_key == "sim/ground_truth.csv"
    assert p.state_key == "sim/state.json"


def test_bootstrap_writes_only_under_sim_prefix(settings):
    s3 = FakeS3()
    n = run_daily_simulation_feeder(settings, date(2025, 3, 14), USERS, s3=s3)
    assert n > 0
    assert s3.writes
    assert all(k.startswith("sim/") for k in s3.writes)
    assert s3.keys("raw/") == []
    assert "sim/ground_truth.csv" in s3.objects
    assert "sim/state.json" in s3.objects
    assert any(k.startswith("sim/raw/csv_7_") for k in s3.objects)


def test_ground_truth_has_zero_on_non_working_days(settings):
    s3 = FakeS3()
    run_daily_simulation_feeder(settings, date(2025, 3, 14), USERS, s3=s3)
    lines = s3.objects["sim/ground_truth.csv"].decode().splitlines()[1:]
    by_day: dict[date, int] = {}
    for line in lines:
        _, d, v = line.split(",")
        by_day[date.fromisoformat(d)] = by_day.get(date.fromisoformat(d), 0) + int(v)
    assert by_day[date(2025, 1, 1)] == 0  # Jour de l'an
    assert by_day[date(2025, 1, 4)] == 0  # Samedi
    assert by_day[date(2025, 1, 6)] > 0 or by_day[date(2025, 1, 7)] > 0


def test_no_upload_on_weekend_in_daily_mode(settings):
    s3 = FakeS3()
    run_daily_simulation_feeder(settings, date(2025, 3, 14), USERS, s3=s3)
    before = set(s3.keys("sim/raw/"))
    uploaded = run_daily_simulation_feeder(settings, date(2025, 3, 15), USERS, s3=s3)
    assert uploaded == 0
    assert set(s3.keys("sim/raw/")) == before


def test_clean_only_deletes_simulation_data(settings):
    s3 = FakeS3()
    s3.put_object("bucket", "raw/csv_7_2025-01-07.csv", b"user_id,prompt_count\nu,1\n")
    run_daily_simulation_feeder(settings, date(2025, 3, 14), USERS, s3=s3)

    clean_s3_simulation(settings, clean_truth=True, s3=s3)

    assert s3.keys("sim/") == []
    assert s3.keys("raw/") == ["raw/csv_7_2025-01-07.csv"]


def test_clean_can_preserve_ground_truth(settings):
    s3 = FakeS3()
    run_daily_simulation_feeder(settings, date(2025, 3, 14), USERS, s3=s3)
    clean_s3_simulation(settings, clean_truth=False, s3=s3)
    assert s3.keys("sim/") == ["sim/ground_truth.csv"]
