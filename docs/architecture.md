# Architecture & Modélisation ELT

Ce document détaille le flux de données, le découpage strict des responsabilités entre couches, la stratégie de matérialisation et la modélisation cible du Data Warehouse.

---

## 1. Flux ELT de bout en bout

Le pipeline reconstruit une série journalière entière d'activité par utilisateur à partir d'exports CSV irréguliers donnant des sommes sur fenêtres glissantes de 7, 15 et 30 jours.

```text
1. S3 (csv_<7|15|30>_<YYYY-MM-DD>.csv)
       │  elt-ingest extract-load (boto3 + psycopg, idempotent par ETag)
       ▼
2. raw.s3_activity_exports & raw.ingested_files  (TEXT brut + _loaded_at)
       │  dbt source freshness -> dbt seed -> dbt build --select staging intermediate
       ▼
3. staging.* (vues 1:1 : nettoyage, typage sûr, parsing date/fenêtre, flags)
       │
       ├──► intermediate.int_activity_exports_rejected   (quarantaine SQL avec raisons)
       ├──► intermediate.int_window_observations_deduplicated (incrémental delete+insert)
       ├──► intermediate.int_calendar_days               (jours ouvrés FR + saisons)
       └──► intermediate.int_users_observed_spans        (first_seen_date / last_seen_date)
       │
       │  elt-solve (verrou consultatif + QP/MILP HiGHS + audit WAP transactionnel)
       ▼
4. raw.solver_daily_reconstructions  ──► stg_solver__daily_estimates
       │  dbt build --select marts
       ▼
5. marts.dim_calendar · marts.dim_users · marts.fct_daily_user_activity
       │
       ▼
6. Outils BI / Analytics (lecture exclusive du schéma marts)
```

---

## 2. Rôle strict de chaque couche

| Couche | Matérialisation | À FAIRE (Responsabilités) | À BANNIR (Anti-patterns) |
| :--- | :--- | :--- | :--- |
| **Ingestion Python** (`ingestion/`) | Écrit dans `raw` | Connexion S3, pagination `list_objects_v2`, retries exponentiels, idempotence `(source_uri, source_etag)`, ajout de `_loaded_at`, copie fidèle en `TEXT`. | Filtrage de lignes invalides, typage entier métier (`int()`), dédoublonnage, renommage métier, jointures. |
| **Schéma `raw`** | Tables PostgreSQL | Copie brute immuable de la source avec métadonnées techniques (`_loaded_at`, `_source_uri`, `_source_etag`, `_line_number`, `_raw_line`). | Requêtes directes par la BI, `UPDATE`/`DELETE` manuels. |
| **dbt `staging`** (`stg_`) | **Vues** (`view`) | Ratio 1:1 avec chaque table `raw`. Renommage `snake_case`, `TRIM`, cast sûr via regex, calcul `window_start_date`, qualification des anomalies. | Jointures (`JOIN`) multi-tables, agrégations (`GROUP BY`), dédoublonnage global. |
| **dbt `intermediate`** (`int_`) | **Vues** ou **Incrémental** | Dédoublonnage (`ROW_NUMBER()`), quarantaine consolidée (`int_activity_exports_rejected`), génération calendrier + jours fériés FR (`fr_public_holidays`), calcul des bornes utilisateurs. | Exposition directe aux tableaux de bord BI. |
| **Solveur + Audit WAP** (`transformation/solver/`) | Transaction PostgreSQL atomique | Verrou consultatif (`pg_advisory_xact_lock`), optimisation continue (`lsq_linear`) avec lissage + ancrage souple (`ANCHOR_WEIGHT`), arrondi MILP (HiGHS), audit pré-publication (`run_audit`) avec rollback en cas d'anomalie. | Accès S3 direct, publication de données violant la tolérance ou la règle des jours non ouvrés. |
| **dbt `marts`** (`dim_`, `fct_`) | **Tables** / **Incrémental** | Modèle en étoile documenté, intégrité référentielle (`relationships`), tests stricts et exposition BI. | Nettoyage technique bas niveau, colonnes brutes non typées. |
| **Orchestration** (`orchestration/`) | DAG Airflow | Ordonnancement des tâches, `max_active_runs=1`, retries, timeouts, alerting. | Logique métier ou manipulation de gros DataFrames en mémoire. |

---

## 3. Décisions d'architecture clés

### 3.1 Quarantaine SQL en `intermediate` plutôt qu'en ingestion Python
Afin de conserver une couche `raw` strictement fidèle à la source tout en préservant 100 % des contrôles de qualité existants :
* L'ingestion Python ne rejette que les fichiers illisibles au niveau binaire (erreur de décodage UTF-8) dans `raw.ingested_files`.
* Toutes les lignes CSV décodables atterrissent brutes dans `raw.s3_activity_exports`.
* `stg_s3__activity_exports` évalue chaque ligne dans un ordre déterministe (`missing_required_columns`, `incomplete_row`, `missing_user_id`, `missing_prompt_count`, `negative_prompt_count`, `non_integer_prompt_count`, `duplicate_user_id_in_file`).
* `int_activity_exports_rejected` rassemble toutes les lignes et fichiers en quarantaine pour le diagnostic d'exploitation.

### 3.2 Intégration du solveur MILP et lignage dbt complet
La reconstruction journalière repose sur un programme quadratique borné (`lsq_linear`) suivi d'un programme linéaire mixte en nombres entiers (`milp` / HiGHS), impossibles à exprimer en SQL PostgreSQL standard.
* Le solveur lit `intermediate.int_window_observations_deduplicated` et `intermediate.int_calendar_days`.
* Il écrit dans la table technique `raw.solver_daily_reconstructions` après audit pré-publication transactionnel (**Write-Audit-Publish**).
* `stg_solver__daily_estimates` puis `marts.fct_daily_user_activity` reprennent le relais dans dbt, restaurant un lignage continu et testable jusqu'aux tables BI.

> Pour la formulation mathématique complète du solveur (relaxation continue + MILP HiGHS) et son évaluation chiffrée face à une baseline naïve, consultez [Modèle mathématique & Évaluation](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/docs/evaluation.md).

### 3.3 Ancrage souple de l'historique (`is_stable`) et Snapshot SCD Type 2
Figer de manière stricte les jours anciens (`max_date - ANCHOR_HORIZON_DAYS`) rendait parfois les nouvelles fenêtres irréalisables. L'ancrage souple ajoute un terme quadratique `anchor_weight * (x_i - valeur_publiee)` pour les jours `is_stable = TRUE`. Le snapshot dbt [snap_fct_daily_user_activity.sql](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/transformation/snapshots/snap_fct_daily_user_activity.sql) permet d'auditer dans le temps la dérive éventuelle de ces jours stables.

---

## 4. Modélisation en étoile (`marts`)

```text
   +----------------------+           +-----------------------------------+
   |   dim_calendar       |           |     fct_daily_user_activity       |
   +----------------------+           +-----------------------------------+
   | PK calendar_date     |<----------| FK activity_date                  |
   | day_of_month         |           | FK user_id                        |---+
   | month_number         |           | PK daily_activity_id              |   |
   | year_number          |           | estimated_activity (INT >= 0)     |   |
   | season_name          |           | continuous_estimate (FLOAT)       |   |
   | is_working_day (BOOL)|           | is_stable (BOOL)                  |   |
   | is_public_holiday    |           | is_working_day (BOOL)             |   |
   | holiday_name         |           | updated_at (TIMESTAMPTZ)          |   |
   +----------------------+           +-----------------------------------+   |
                                                                              |
   +----------------------+                                                   |
   |     dim_users        |                                                   |
   +----------------------+                                                   |
   | PK user_id           |<--------------------------------------------------+
   | first_seen_date      |
   | last_seen_date       |
   | observation_count    |
   | updated_at           |
   +----------------------+
```

---

## 5. Correspondance Médaillon (Bronze / Silver / Gold) & Catalogue des tables

Pour faciliter la lecture depuis une architecture Médaillon classique, voici la correspondance exacte et le rôle de chaque objet en base :

| Couche Médaillon | Schéma ELT cible | Objets (Tables / Vues) | Contenu détaillé |
| :--- | :--- | :--- | :--- |
| **Bronze** | **`raw`** | `raw.ingested_files` | Registre d'idempotence S3 `(source_uri, source_etag)`, statut (`loaded`, `empty`, `rejected`, `legacy`, `adopted`), `rows_loaded`, `raw_header`, `error_reason`, `_loaded_at`. |
| **Bronze** | **`raw`** | `raw.s3_activity_exports` | Copie brute en `TEXT` de toutes les lignes CSV décodables (`user_id_raw`, `prompt_count_raw`, `extra_columns` JSONB, `_raw_header`, `_raw_line`, `_line_number`, `_row_column_count`, `_file_name`, `_source_uri`, `_source_etag`, `_loaded_at`). |
| **Bronze** | **`raw`** | `raw.fr_public_holidays` | Seed dbt versionné des jours fériés en France métropolitaine (2024–2028) : `holiday_date`, `holiday_name`. |
| **Bronze** | **`raw`** | `raw.solver_daily_reconstructions` | Sortie atomique et auditée (WAP) du solveur QP/MILP (`user_id`, `activity_date`, `estimated_activity`, `continuous_estimate`, `is_stable`, `_loaded_at`). |
| **Silver** | **`staging`** | `stg_s3__ingested_files` *(vue)* | Vue 1:1 sur `raw.ingested_files` : extrait `window_days`, `window_end_date` et vérifie `has_required_columns`. |
| **Silver** | **`staging`** | `stg_s3__activity_exports` *(vue)* | Vue 1:1 sur `raw.s3_activity_exports` : `TRIM`, cast sûr en entier, calcul de `window_start_date` et qualification ligne par ligne (`is_valid_row`, `rejection_reason`). |
| **Silver** | **`staging`** | `stg_solver__daily_estimates` *(vue)* | Vue 1:1 sur `raw.solver_daily_reconstructions` exposant la clé `daily_activity_id`. |
| **Silver** | **`intermediate`** | `int_activity_exports_rejected` *(vue)* | Quarantaine SQL regroupant les fichiers illisibles et les lignes CSV invalides avec `rejection_reason`, `raw_line`, `line_number` et `rejected_at`. |
| **Silver** | **`intermediate`** | `int_window_observations_deduplicated` *(incrémental)* | Observations valides (`7`, `15`, `30` jours) dédoublonnées par `(user_id, window_end, window_days)` (la version la plus récente l'emporte) avec clé `observation_id`. |
| **Silver** | **`intermediate`** | `int_calendar_days` *(vue)* | Calendrier continu depuis `2024-01-01` joint à `fr_public_holidays` (`is_working_day`, `season_name`, `is_public_holiday`). |
| **Silver** | **`intermediate`** | `int_users_observed_spans` *(vue)* | Plage temporelle observée par utilisateur (`first_seen_date`, `last_seen_date`, `observation_count`). |
| **Silver** | **`intermediate`** | `snap_fct_daily_user_activity` *(snapshot SCD2)* | Historisation des changements de `estimated_activity` et `is_stable` pour tracer la dérive éventuelle de l'ancrage souple. |
| **Gold** | **`marts`** | `marts.dim_calendar` *(table)* | Dimension calendrier officielle pour la BI (`calendar_date`, `is_working_day`, `season_name`, jours fériés FR). |
| **Gold** | **`marts`** | `marts.dim_users` *(table)* | Référentiel des utilisateurs observés (`user_id`, `first_seen_date`, `last_seen_date`, `observation_count`). |
| **Gold** | **`marts`** | `marts.fct_daily_user_activity` *(incrémental)* | Table de faits finale exposant l'activité journalière entière reconstruite (`estimated_activity`), l'estimation continue et `is_stable`. |

> Le dictionnaire colonne par colonne des tables `marts.*` est disponible dans [docs/runbook.md](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/docs/runbook.md#L66-L110).
