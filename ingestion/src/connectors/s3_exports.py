"""Connecteur AWS S3 pour l'extraction brute des exports CSV.

Responsabilités strictes (Extract uniquement) :
* Authentification boto3, pagination ``list_objects_v2`` et retries sur erreurs transitoires ;
* Filtrage des clés correspondant au pattern de la source configurée ;
* Décodage texte et lecture structurelle CSV sans aucun nettoyage, typage ni filtrage de lignes.
"""

from __future__ import annotations

import csv
import io
import re
from dataclasses import dataclass, field
from datetime import date

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from ingestion.src.utils.config import Settings, SourceConfig
from ingestion.src.utils.retry import retry_call

DEFAULT_FILE_PATTERN = r"^csv_(7|15|30)_(\d{4}-\d{2}-\d{2})\.csv$"
_TRANSIENT_HTTP_STATUS = {429, 500, 502, 503, 504}
_TRANSIENT_ERROR_CODES = {
    "SlowDown",
    "Throttling",
    "RequestTimeout",
    "ServiceUnavailable",
    "InternalError",
}


@dataclass(frozen=True)
class S3Object:
    """Métadonnées minimales d'un objet S3 listé."""

    key: str
    etag: str

    @property
    def file_name(self) -> str:
        return self.key.rsplit("/", 1)[-1]


@dataclass(frozen=True)
class RawCsvRow:
    """Ligne CSV brute destinée à la table ``raw.s3_activity_exports``."""

    line_number: int
    raw_line: str
    column_count: int
    user_id_raw: str | None
    prompt_count_raw: str | None
    extra_columns: dict[str, str] | None = None


@dataclass
class ExtractedCsvFile:
    """Contenu structurel d'un fichier CSV prêt pour le chargement brut."""

    raw_header: str | None = None
    rows: list[RawCsvRow] = field(default_factory=list)


def is_transient_s3_error(exc: BaseException) -> bool:
    """Indique si une erreur boto3 mérite une nouvelle tentative."""
    if isinstance(exc, ClientError):
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = exc.response.get("Error", {}).get("Code", "")
        return status in _TRANSIENT_HTTP_STATUS or code in _TRANSIENT_ERROR_CODES
    return isinstance(exc, BotoCoreError)


def matches_source_filename(key_or_name: str, pattern: str = DEFAULT_FILE_PATTERN) -> bool:
    """Vérifie si le nom de fichier correspond au format attendu avec une date calendrier valide."""
    name = key_or_name.rsplit("/", 1)[-1]
    match = re.match(pattern, name, re.IGNORECASE)
    if not match:
        return False
    if match.lastindex and match.lastindex >= 2:
        try:
            date.fromisoformat(match.group(2))
        except ValueError:
            return False
    return True


def extract_csv_rows(text: str) -> ExtractedCsvFile:
    """Extrait les lignes brutes d'un CSV sans nettoyer, typer ni rejeter de lignes.

    Les valeurs sont conservées exactement telles qu'elles apparaissent dans le fichier source ;
    toute validation métier (colonnes requises, entier positif, doublons) est déléguée à dbt.
    """
    result = ExtractedCsvFile()
    lines = text.lstrip("\ufeff").splitlines()
    if not lines:
        return result

    reader = csv.reader(io.StringIO("\n".join(lines)))
    header = next(reader, None)
    if header is None:
        return result

    result.raw_header = lines[0]
    normalized_header = [col.strip().lower() for col in header]

    user_idx = normalized_header.index("user_id") if "user_id" in normalized_header else None
    count_idx = (
        normalized_header.index("prompt_count") if "prompt_count" in normalized_header else None
    )
    extra_indices = [
        (idx, col_name)
        for idx, col_name in enumerate(normalized_header)
        if idx not in {user_idx, count_idx} and col_name
    ]

    for row in reader:
        if not row:
            continue
        line_no = reader.line_num
        raw_line = lines[line_no - 1] if 0 < line_no <= len(lines) else ",".join(row)
        user_id_raw = row[user_idx] if user_idx is not None and user_idx < len(row) else None
        prompt_count_raw = (
            row[count_idx] if count_idx is not None and count_idx < len(row) else None
        )
        extras = {col_name: row[idx] for idx, col_name in extra_indices if idx < len(row)}
        result.rows.append(
            RawCsvRow(
                line_number=line_no,
                raw_line=raw_line,
                column_count=len(row),
                user_id_raw=user_id_raw,
                prompt_count_raw=prompt_count_raw,
                extra_columns=extras or None,
            )
        )
    return result


def make_s3_client(settings: Settings):
    """Construit le client boto3 officiel pour AWS S3."""
    return boto3.client("s3", region_name=settings.aws_region)


class S3ExportSource:
    """Client d'extraction S3 avec pagination et retries configurables."""

    def __init__(
        self,
        client,
        bucket: str,
        prefix: str,
        *,
        source_config: SourceConfig | None = None,
    ) -> None:
        self.client = client
        self.bucket = bucket
        self.prefix = prefix
        self.max_attempts = source_config.retry_max_attempts if source_config else 3
        self.base_delay_seconds = source_config.retry_base_delay_seconds if source_config else 1.0
        self.backoff_factor = source_config.retry_backoff_factor if source_config else 2.0

    def source_uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"

    def list_csv_objects(self) -> list[S3Object]:
        """Liste tous les objets ``*.csv`` du préfixe avec pagination et retries."""

        def _list() -> list[S3Object]:
            paginator = self.client.get_paginator("list_objects_v2")
            objects: list[S3Object] = []
            for page in paginator.paginate(Bucket=self.bucket, Prefix=self.prefix):
                for obj in page.get("Contents", []):
                    if obj["Key"].lower().endswith(".csv"):
                        objects.append(S3Object(obj["Key"], obj.get("ETag", "").strip('"')))
            return sorted(objects, key=lambda o: o.key)

        return retry_call(
            _list,
            retryable_exceptions=(BotoCoreError, ClientError),
            should_retry=is_transient_s3_error,
            max_attempts=self.max_attempts,
            base_delay_seconds=self.base_delay_seconds,
            backoff_factor=self.backoff_factor,
            operation_name=f"s3.list_objects_v2({self.bucket}/{self.prefix})",
        )

    def read_bytes(self, key: str) -> bytes:
        """Télécharge les octets bruts d'un objet S3 avec retries sur erreur transitoire."""

        def _read() -> bytes:
            return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

        return retry_call(
            _read,
            retryable_exceptions=(BotoCoreError, ClientError),
            should_retry=is_transient_s3_error,
            max_attempts=self.max_attempts,
            base_delay_seconds=self.base_delay_seconds,
            backoff_factor=self.backoff_factor,
            operation_name=f"s3.get_object({self.bucket}/{key})",
        )
