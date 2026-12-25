"""Configuration centralisée du projet ELT.

Toute lecture des variables d'environnement passe exclusivement par :func:`load_settings`.
Aucun autre module de production ne doit accéder directement à ``os.environ``.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

from ingestion.src.utils.exceptions import ConfigurationError

PROJECT_ROOT = Path(__file__).resolve().parents[3]

DEFAULT_S3_PREFIX = "raw/"
DEFAULT_SIM_S3_PREFIX = "sim/"
DEFAULT_ANCHOR_HORIZON_DAYS = 14
DEFAULT_ANCHOR_WEIGHT = 0.5
DEFAULT_AUDIT_TOLERANCE = 2

_REQUIRED = ("DATABASE_URL", "AWS_REGION", "S3_BUCKET_NAME")


def normalize_prefix(prefix: str) -> str:
    """Normalise un préfixe S3 : sans slash initial, avec un slash final (ou vide)."""
    cleaned = prefix.strip().lstrip("/")
    return cleaned.rstrip("/") + "/" if cleaned else ""


@dataclass(frozen=True)
class SourceConfig:
    """Paramètres déclaratifs d'une source S3 issus de ``ingestion/config/sources.yml``."""

    name: str
    file_pattern: str
    encoding: str
    required_columns: tuple[str, ...]
    retry_max_attempts: int
    retry_base_delay_seconds: float
    retry_backoff_factor: float


@dataclass(frozen=True)
class Settings:
    """Paramètres immuables du pipeline ELT."""

    database_url: str
    aws_region: str
    s3_bucket_name: str
    s3_prefix: str = DEFAULT_S3_PREFIX
    sim_s3_prefix: str = DEFAULT_SIM_S3_PREFIX
    anchor_horizon_days: int = DEFAULT_ANCHOR_HORIZON_DAYS
    anchor_weight: float = DEFAULT_ANCHOR_WEIGHT
    audit_tolerance: int = DEFAULT_AUDIT_TOLERANCE

    @property
    def sources_config_path(self) -> Path:
        return PROJECT_ROOT / "ingestion" / "config" / "sources.yml"

    @property
    def init_raw_sql_path(self) -> Path:
        return PROJECT_ROOT / "orchestration" / "scripts" / "init_raw_tables.sql"

    @property
    def dbt_dir(self) -> Path:
        return PROJECT_ROOT / "transformation"


def load_source_config(
    path: Path | None = None, source_name: str = "s3_activity_exports"
) -> SourceConfig:
    """Charge la configuration déclarative d'une source depuis ``sources.yml``."""
    config_path = path or (PROJECT_ROOT / "ingestion" / "config" / "sources.yml")
    if not config_path.exists():
        raise ConfigurationError(f"Fichier sources.yml introuvable : {config_path}")

    raw_data: dict[str, Any] = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    sources = raw_data.get("sources") or {}
    if source_name not in sources:
        raise ConfigurationError(f"Source '{source_name}' absente dans {config_path}")

    cfg = sources[source_name]
    retry_cfg = cfg.get("retry") or {}
    return SourceConfig(
        name=source_name,
        file_pattern=str(cfg["file_pattern"]),
        encoding=str(cfg.get("encoding", "utf-8")),
        required_columns=tuple(cfg.get("required_columns") or ("user_id", "prompt_count")),
        retry_max_attempts=int(retry_cfg.get("max_attempts", 3)),
        retry_base_delay_seconds=float(retry_cfg.get("base_delay_seconds", 1.0)),
        retry_backoff_factor=float(retry_cfg.get("backoff_factor", 2.0)),
    )


def _get(env: Mapping[str, str], name: str) -> str | None:
    value = env.get(name)
    if value is None or not value.strip():
        return None
    return value.strip()


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Construit et valide :class:`Settings` depuis l'environnement et ``.env``.

    Si ``env`` est fourni (ex. en tests unitaires), ``.env`` n'est pas chargé.
    Une variable vide est traitée comme absente.
    """
    if env is None:
        load_dotenv(PROJECT_ROOT / ".env")
        env = os.environ

    problems: list[str] = []
    missing = [name for name in _REQUIRED if _get(env, name) is None]
    if missing:
        problems.append("variables obligatoires absentes ou vides : " + ", ".join(missing))

    def parse(name: str, default: Any, cast: Any, validate: Any, expected: str) -> Any:
        raw = _get(env, name)
        if raw is None:
            return default
        try:
            value = cast(raw)
        except ValueError:
            problems.append(f"{name}={raw!r} invalide (attendu : {expected})")
            return default
        if not validate(value):
            problems.append(f"{name}={raw!r} invalide (attendu : {expected})")
            return default
        return value

    horizon = parse(
        "ANCHOR_HORIZON_DAYS",
        DEFAULT_ANCHOR_HORIZON_DAYS,
        int,
        lambda v: v >= 1,
        "entier >= 1",
    )
    weight = parse(
        "ANCHOR_WEIGHT",
        DEFAULT_ANCHOR_WEIGHT,
        float,
        lambda v: v >= 0,
        "nombre >= 0",
    )
    tolerance = parse(
        "AUDIT_TOLERANCE",
        DEFAULT_AUDIT_TOLERANCE,
        int,
        lambda v: v >= 0,
        "entier >= 0",
    )

    s3_prefix = normalize_prefix(_get(env, "S3_PREFIX") or DEFAULT_S3_PREFIX)
    sim_prefix = normalize_prefix(_get(env, "SIM_S3_PREFIX") or DEFAULT_SIM_S3_PREFIX)
    if not s3_prefix:
        problems.append("S3_PREFIX ne peut pas être la racine du bucket")
    if not sim_prefix:
        problems.append("SIM_S3_PREFIX ne peut pas être la racine du bucket")

    if problems:
        raise ConfigurationError("Configuration invalide :\n  - " + "\n  - ".join(problems))

    return Settings(
        database_url=_get(env, "DATABASE_URL") or "",
        aws_region=_get(env, "AWS_REGION") or "",
        s3_bucket_name=_get(env, "S3_BUCKET_NAME") or "",
        s3_prefix=s3_prefix,
        sim_s3_prefix=sim_prefix,
        anchor_horizon_days=horizon,
        anchor_weight=weight,
        audit_tolerance=tolerance,
    )
