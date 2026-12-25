-- ============================================================================
-- Initialisation idempotente des schémas et tables d'atterrissage (couches RAW
-- et SOLVER). Aucun filtrage métier ni typage des valeurs S3 n'est effectué ici.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS solver;
CREATE SCHEMA IF NOT EXISTS marts;

-- ----------------------------------------------------------------------------
-- Registre technique (ops_) d'idempotence des fichiers ingérés depuis S3 :
-- un fichier est identifié de manière unique par le couple (source_uri, source_etag).
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.ops_ingested_files (
    source_uri      TEXT        NOT NULL,
    source_etag     TEXT        NOT NULL,
    status          TEXT        NOT NULL
                    CHECK (status IN ('loaded', 'empty', 'rejected', 'legacy', 'adopted')),
    rows_loaded     INTEGER     NOT NULL DEFAULT 0,
    file_name       TEXT        NOT NULL,
    raw_header      TEXT,
    error_reason    TEXT,
    _loaded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_uri, source_etag)
);

-- ----------------------------------------------------------------------------
-- Table brute fidèle des exports CSV S3 (toutes les valeurs restent en TEXT).
-- Les contrôles qualité, le typage et la quarantaine sont portés par dbt.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.s3_activity_exports (
    id                  BIGSERIAL   PRIMARY KEY,
    user_id_raw         TEXT,
    prompt_count_raw    TEXT,
    extra_columns       JSONB,
    _raw_header         TEXT,
    _raw_line           TEXT        NOT NULL,
    _line_number        INTEGER     NOT NULL,
    _row_column_count   INTEGER     NOT NULL,
    _file_name          TEXT        NOT NULL,
    _source_uri         TEXT        NOT NULL,
    _source_etag        TEXT        NOT NULL,
    _loaded_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_s3_exports_source_etag
    ON raw.s3_activity_exports (_source_uri, _source_etag);

CREATE INDEX IF NOT EXISTS idx_raw_s3_exports_loaded_at
    ON raw.s3_activity_exports (_loaded_at);

-- ----------------------------------------------------------------------------
-- Référentiel brut du calendrier et des jours fériés français alimenté
-- automatiquement par Python (``holidays``) du 2024-01-01 au 31/12 de l'année
-- en cours.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.calendar (
    calendar_date       DATE        PRIMARY KEY,
    is_public_holiday   BOOLEAN     NOT NULL DEFAULT FALSE,
    holiday_name        TEXT,
    _loaded_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ----------------------------------------------------------------------------
-- Table du schéma dédié ``solver`` recevant la sortie validée
-- (Write-Audit-Publish) du solveur mathématique QP/MILP, lue par marts via dbt.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS solver.daily_reconstructions (
    user_id             TEXT             NOT NULL,
    activity_date       DATE             NOT NULL,
    estimated_activity  INTEGER          NOT NULL CHECK (estimated_activity >= 0),
    continuous_estimate DOUBLE PRECISION,
    is_stable           BOOLEAN          NOT NULL DEFAULT FALSE,
    _loaded_at          TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, activity_date)
);
