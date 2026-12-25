"""Doublures en mémoire (FakeS3 et FakeConnection) pour les tests unitaires sans réseau."""

from __future__ import annotations

import hashlib
import io

from botocore.exceptions import ClientError


class _Paginator:
    def __init__(self, client: FakeS3, page_size: int = 1000) -> None:
        self.client = client
        self.page_size = page_size

    def paginate(self, Bucket: str, Prefix: str = ""):  # noqa: N803
        contents = self.client._contents(Prefix)
        if not contents:
            yield {}
            return
        for i in range(0, len(contents), self.page_size):
            yield {"Contents": contents[i : i + self.page_size]}


class FakeS3:
    """Simulation en mémoire d'un bucket AWS S3 compatible boto3."""

    def __init__(self, page_size: int = 1000) -> None:
        self.objects: dict[str, bytes] = {}
        self.writes: list[str] = []
        self.page_size = page_size

    def put_object(self, Bucket, Key, Body, ContentType=None):  # noqa: N803
        self.objects[Key] = Body if isinstance(Body, bytes) else Body.encode("utf-8")
        self.writes.append(Key)

    def get_object(self, Bucket, Key):  # noqa: N803
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}

    def _contents(self, prefix: str, limit: int | None = None):
        keys = sorted(k for k in self.objects if k.startswith(prefix))
        if limit is not None:
            keys = keys[:limit]
        return [
            {"Key": k, "ETag": '"' + hashlib.md5(self.objects[k]).hexdigest() + '"'} for k in keys
        ]

    def list_objects_v2(self, Bucket, Prefix="", MaxKeys=1000):  # noqa: N803
        contents = self._contents(Prefix, MaxKeys)
        return {"Contents": contents} if contents else {}

    def get_paginator(self, name: str) -> _Paginator:
        assert name == "list_objects_v2"
        return _Paginator(self, page_size=self.page_size)

    def delete_objects(self, Bucket, Delete):  # noqa: N803
        for obj in Delete["Objects"]:
            self.objects.pop(obj["Key"], None)

    def keys(self, prefix: str = "") -> list[str]:
        return sorted(k for k in self.objects if k.startswith(prefix))


class _FakeTransaction:
    def __init__(self, db: FakeRawPostgres) -> None:
        self.db = db

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class _FakeCursor:
    def __init__(self, db: FakeRawPostgres, rows=None) -> None:
        self.db = db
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

    def execute(self, sql: str, params=None):
        return self.db.execute(sql, params)

    def executemany(self, sql: str, seq_of_params):
        for params in seq_of_params:
            self.db.execute(sql, params)


class FakeRawPostgres:
    """Simulation en mémoire des tables ``raw.ops_ingested_files``, ``raw.s3_activity_exports``
    et ``raw.calendar``.
    """

    def __init__(self) -> None:
        self.ops_ingested_files: dict[tuple[str, str], dict] = {}
        self.raw_exports: list[dict] = []
        self.calendar: dict[object, tuple[bool, str | None]] = {}

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction(self)

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def execute(self, sql: str, params=None) -> _FakeCursor:
        normalized = " ".join(sql.split()).upper()

        if normalized.startswith("SELECT SOURCE_URI, SOURCE_ETAG FROM RAW.OPS_INGESTED_FILES"):
            rows = [(k[0], k[1]) for k in self.ops_ingested_files]
            return _FakeCursor(self, rows)

        if "INSERT INTO RAW.OPS_INGESTED_FILES" in normalized:
            if "STATUS = 'ADOPTED'" in normalized or "'ADOPTED'" in normalized:
                source_uri, source_etag, file_name = params
                key = (source_uri, source_etag)
                if key not in self.ops_ingested_files:
                    self.ops_ingested_files[key] = {
                        "source_uri": source_uri,
                        "source_etag": source_etag,
                        "status": "adopted",
                        "rows_loaded": 0,
                        "file_name": file_name,
                        "raw_header": None,
                        "error_reason": None,
                    }
                return _FakeCursor(self, [])

            source_uri, source_etag, status, rows_loaded, file_name, raw_header, error_reason = (
                params
            )
            key = (source_uri, source_etag)
            if key in self.ops_ingested_files:
                return _FakeCursor(self, [])
            self.ops_ingested_files[key] = {
                "source_uri": source_uri,
                "source_etag": source_etag,
                "status": status,
                "rows_loaded": rows_loaded,
                "file_name": file_name,
                "raw_header": raw_header,
                "error_reason": error_reason,
            }
            return _FakeCursor(self, [(1,)])

        if "INSERT INTO RAW.CALENDAR" in normalized:
            calendar_date, is_public_holiday, holiday_name = params
            self.calendar[calendar_date] = (bool(is_public_holiday), holiday_name)
            return _FakeCursor(self, [])

        if "INSERT INTO RAW.S3_ACTIVITY_EXPORTS" in normalized:
            (
                user_id_raw,
                prompt_count_raw,
                extra_columns,
                raw_header,
                raw_line,
                line_number,
                row_column_count,
                file_name,
                source_uri,
                source_etag,
            ) = params
            self.raw_exports.append(
                {
                    "user_id_raw": user_id_raw,
                    "prompt_count_raw": prompt_count_raw,
                    "extra_columns": extra_columns.obj if extra_columns is not None else None,
                    "_raw_header": raw_header,
                    "_raw_line": raw_line,
                    "_line_number": line_number,
                    "_row_column_count": row_column_count,
                    "_file_name": file_name,
                    "_source_uri": source_uri,
                    "_source_etag": source_etag,
                }
            )
            return _FakeCursor(self, [])

        raise AssertionError(f"Requête SQL non supportée par FakeRawPostgres : {sql}")
