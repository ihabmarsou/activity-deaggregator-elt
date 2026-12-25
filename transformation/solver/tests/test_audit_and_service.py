"""Tests unitaires du service de reconstruction, du verrou consultatif et de l'audit WAP."""

from __future__ import annotations

from datetime import date

import pytest
from ingestion.src.utils.exceptions import (
    ConfigurationError,
    ReconstructionError,
    ReconstructionInconsistencyError,
)

from transformation.solver import audit as audit_mod
from transformation.solver import service as service_mod
from transformation.solver.tests.helpers import make_calendar


class _Tx:
    def __init__(self, conn: FakeSolverConn) -> None:
        self.conn = conn

    def __enter__(self):
        self.conn._snapshot = dict(self.conn.reconstructions)
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is not None and self.conn._snapshot is not None:
            self.conn.reconstructions = dict(self.conn._snapshot)
        self.conn._snapshot = None
        return False


class _Cursor:
    def __init__(self, conn: FakeSolverConn, rows=None) -> None:
        self.conn = conn
        self._rows = rows or []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def __iter__(self):
        return iter(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def executemany(self, sql: str, seq_of_params):
        for p in seq_of_params:
            self.conn.execute(sql, p)


class FakeSolverConn:
    """Simulation transactionnelle de PostgreSQL pour tester le Write-Audit-Publish."""

    def __init__(self) -> None:
        self.observations: list[tuple[str, date, date, int]] = []
        self.calendar: dict[date, bool] = {}
        self.reconstructions: dict[tuple[str, date], tuple[int, float, bool]] = {}
        self.locks_acquired: list[int] = []
        self._snapshot = None

    def transaction(self) -> _Tx:
        return _Tx(self)

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    def execute(self, sql: str, params=None) -> _Cursor:
        norm = " ".join(sql.split()).upper()

        if "PG_ADVISORY_XACT_LOCK" in norm:
            self.locks_acquired.append(int(params[0]))
            return _Cursor(self, [])

        if "FROM INTERMEDIATE.INT_WINDOW_OBSERVATIONS_DEDUPLICATED" in norm:
            if "HAVING ABS" in norm:
                tolerance = int(params[0])
                violations = []
                for idx, (uid, ws, we, obs_total) in enumerate(self.observations):
                    rec_total = sum(
                        val
                        for (u, d), (val, _, _) in self.reconstructions.items()
                        if u == uid and ws <= d <= we
                    )
                    if abs(rec_total - obs_total) > tolerance:
                        violations.append((uid, ws, we, obs_total, rec_total, idx))
                total_v = len(violations)
                formatted = [
                    (u, ws, we, obs, rec, total_v) for u, ws, we, obs, rec, _ in violations[:5]
                ]
                return _Cursor(self, formatted)
            rows = sorted(self.observations, key=lambda r: (r[0], r[2], r[1]))
            return _Cursor(self, rows)

        if "FROM INTERMEDIATE.INT_CALENDAR_DAYS" in norm and "WHERE CALENDAR_DATE BETWEEN" in norm:
            start, end = params
            rows = sorted(
                ((d, is_w) for d, is_w in self.calendar.items() if start <= d <= end),
                key=lambda r: r[0],
            )
            return _Cursor(self, rows)

        if "WHERE NOT C.IS_WORKING_DAY AND S.ESTIMATED_ACTIVITY <> 0" in norm:
            count = sum(
                1
                for (_, d), (val, _, _) in self.reconstructions.items()
                if not self.calendar.get(d, True) and val != 0
            )
            return _Cursor(self, [(count,)])

        if "FROM RAW.SOLVER_DAILY_RECONSTRUCTIONS" in norm and "SELECT USER_ID" in norm:
            start, end = params
            rows = [
                (uid, d, val, stable)
                for (uid, d), (val, _, stable) in self.reconstructions.items()
                if start <= d <= end
            ]
            return _Cursor(self, rows)

        if "INSERT INTO RAW.SOLVER_DAILY_RECONSTRUCTIONS" in norm:
            uid, d, val, cont, stable = params
            self.reconstructions[(uid, d)] = (int(val), float(cont), bool(stable))
            return _Cursor(self, [])

        raise AssertionError(f"Requête SQL non gérée dans FakeSolverConn : {sql}")


def test_empty_observations_is_a_noop():
    conn = FakeSolverConn()
    report = service_mod.reconstruct_all_users(conn)
    assert report.users == 0
    assert conn.reconstructions == {}
    assert conn.locks_acquired == [service_mod.LOCK_RECONSTRUCTION]


def test_reconstruct_and_rerun_without_changes():
    conn = FakeSolverConn()
    days, mask = make_calendar(date(2025, 1, 1), 20)
    conn.calendar = dict(zip(days, mask.tolist(), strict=True))
    conn.observations = [("u1", days[0], days[6], 30), ("u1", days[7], days[13], 25)]

    first = service_mod.reconstruct_all_users(conn)
    second = service_mod.reconstruct_all_users(conn)

    assert first.users == 1
    assert first.rows_written == 14
    assert first.max_slack == 0
    assert second.rows_written == 0
    assert second.rows_unchanged == 14


def test_wap_rollback_on_inconsistent_observations():
    conn = FakeSolverConn()
    days, mask = make_calendar(date(2025, 1, 1), 35)
    conn.calendar = dict(zip(days, mask.tolist(), strict=True))
    conn.observations = [("u1", days[0], days[6], 20)]

    service_mod.reconstruct_all_users(conn)
    snapshot_before = dict(conn.reconstructions)

    # Injection d'observations contradictoires : 7j = 90 inclus dans 30j = 3
    conn.observations.extend(
        [
            ("u1", days[0], days[29], 3),
            ("u1", days[23], days[29], 90),
        ]
    )
    with pytest.raises(ReconstructionInconsistencyError, match="rollback effectué"):
        service_mod.reconstruct_all_users(conn, service_mod.ReconstructionConfig(audit_tolerance=2))

    assert conn.reconstructions == snapshot_before


def test_audit_detects_non_working_day_activity():
    conn = FakeSolverConn()
    conn.calendar = {date(2025, 1, 5): False}  # Dimanche
    conn.reconstructions[("u1", date(2025, 1, 5))] = (4, 4.0, False)

    with pytest.raises(ReconstructionInconsistencyError, match="non ouvré"):
        audit_mod.run_audit(conn, tolerance=2)


def test_calendar_gap_raises_reconstruction_error():
    conn = FakeSolverConn()
    conn.calendar = {date(2025, 1, 1): True}  # Plage incomplète
    conn.observations = [("u1", date(2025, 1, 1), date(2025, 1, 7), 10)]

    with pytest.raises(ReconstructionError, match="int_calendar_days"):
        service_mod.reconstruct_all_users(conn)


def test_solver_cli_exit_codes(monkeypatch):
    def bad_cfg():
        raise ConfigurationError("DATABASE_URL manquante")

    monkeypatch.setattr(service_mod, "load_settings", bad_cfg)
    assert service_mod.main([]) == 2

    monkeypatch.setattr(service_mod, "load_settings", lambda: object())

    def fail_run(_s):
        raise ReconstructionInconsistencyError("WAP failure")

    monkeypatch.setattr(service_mod, "run_reconstruction", fail_run)
    assert service_mod.main([]) == 1

    monkeypatch.setattr(service_mod, "run_reconstruction", lambda _s: None)
    assert service_mod.main([]) == 0
