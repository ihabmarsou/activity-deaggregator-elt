# Architecture & Modélisation ELT

Ce document détaille le flux de données, le découpage strict des responsabilités entre couches, la stratégie de matérialisation et la modélisation cible du Data Warehouse.

---

## 1. Flux ELT de bout en bout

Le pipeline reconstruit une série journalière entière d'activité par utilisateur à partir d'exports CSV irréguliers donnant des sommes sur fenêtres glissantes de 7, 15 et 30 jours.

```text
====================================================================================================
                                    0. SOURCES EXTERNES
====================================================================================================
  [AWS S3 — Exports CSV irréguliers]                           [Librairie Python `holidays`]
   • Fichier A : csv_7_2025-03-10.csv                           • Jours calendaires & fériés FR
       - ligne 2 : alice, 12   (valide)                           du 2024-01-01 au 31/12 année N
       - ligne 3 : bob, -5     (invalide : négatif)
   • Fichier B : csv_7_2025-03-11.csv (corrompu UTF-8, 0 ligne)
                     │                                                       │
                     │  PYTHON : `elt-ingest init-raw` & `extract-load`      │
                     │  (Pagination S3 · Retries · Idempotence ETag · _loaded_at · zéro filtrage)
                     ▼                                                       ▼
====================================================================================================
                         1. SCHÉMA `raw` (Bronze — Tables brutes PostgreSQL)
====================================================================================================
  ┌──────────────────────────────┐  ┌───────────────────────────────┐  ┌──────────────────────────┐
  │ raw.ops_ingested_files       │  │ raw.s3_activity_exports       │  │ raw.calendar             │
  │ [TABLE · 1 ligne = 1 FICHIER]│  │ [TABLE · 1 ligne = 1 LIGNE]   │  │ [TABLE · 1 ligne = 1 JOUR│
  │ PK: (source_uri, source_etag)│  │ Valeurs en TEXT (jamais crash)│  │ PK: calendar_date        │
  │ • Fichier A : loaded (2 lig) │  │ • alice | "12" | _file_name   │  │ • 2025-01-01 | férié=OK  │
  │ • Fichier B : rejected (UTF8)│  │ • bob   | "-5" | _file_name   │  │ • 2025-03-10 | férié=NON │
  └──────────────┬───────────────┘  └───────────────┬───────────────┘  └────────────┬─────────────┘
                 │                                  │                               │
                 │       dbt : `dbt source freshness` -> `dbt build --select staging`
                 │       (Vues 1:1 autonomes · Parsing regex · Typage · Zéro JOIN · Zéro suppression)
                 ▼                                  ▼                               ▼
====================================================================================================
                          2. SCHÉMA `staging` (Silver — Vues 1:1 dbt)
====================================================================================================
  ┌──────────────────────────────┐  ┌───────────────────────────────┐  ┌──────────────────────────┐
  │ ops_stg_s3__ingested_files   │  │ stg_s3__activity_exports      │  │ stg_calendar__days       │
  │ [VUE · suivi technique ops_] │  │ [VUE · nettoyage & étiquettes]│  │ [VUE · formatage dates]  │
  │ • Parse window_days & dates  │  │ • Parse _file_name (7/15/30j) │  │ • day_of_month, month,   │
  │ • Vérifie header CSV         │  │ • alice -> 12 (INT), valid=OK │  │   year, holiday_name     │
  │ • Fichier B : status=rejected│  │ • bob   -> NULL, valid=KO     │  │   nettoyé (TRIM/NULLIF)  │
  └──────────────┬───────────────┘  │   (negative_prompt_count)     │  └────────────┬─────────────┘
                 │                  └───────┬───────────────┬───────┘               │
                 │   dbt : `dbt build --select intermediate`                        │
                 │   (Tri valides/rejets · Dédoublonnage · Enrichissement)          │
                 │                          │ valid=KO      │ valid=OK              │
                 ▼                          ▼               ▼                       ▼
====================================================================================================
                        3. SCHÉMA `intermediate` (Silver — Préparation SQL)
====================================================================================================
  ┌─────────────────────────────────────────┐  ┌───────────────────────────┐  ┌────────────────────┐
  │ err_int_activity_exports_rejected       │  │ int_window_observations_  │  │ int_calendar_days  │
  │ [VUE · QUARANTAINE `err_`]              │  │ deduplicated              │  │ [VUE · enrichie]   │
  │ UNION ALL des 2 niveaux d'anomalies :   │  │ [INCRÉMENTAL delete+ins.] │  │ • season_name      │
  │ • Fichier B (line=0, erreur UTF-8)      │  │ • WHERE is_valid_row=TRUE │  │ • is_working_day   │
  │ • bob (line=3, negative_prompt_count)   │  │ • Garde dernier _loaded_at│  │   (hors WE/fériés) │
  └─────────────────────────────────────────┘  │ • alice | 7j | total = 12 │  └─────────┬──────────┘
       └──▶ Diagnostic & correction S3         └─────────────┬─────────────┘            │
            (nouvel ETag => rechargé auto)                   │                          │
                                                             ├──────────────┬───────────┘
                                                             │              │
                  ┌──────────────────────────────────────────┘              │
                  │  PYTHON : `elt-solve` (Verrou pg_advisory_xact_lock)    │
                  │  • Lit int_window_observations + int_calendar_days      │
                  │  • Résout QP (`lsq_linear`) + MILP (`HiGHS`)            │
                  │  • Audit WAP dans la transaction (ROLLBACK si écart > 2)│
                  ▼                                                         │
============================================================================│=======================
                    4. SCHÉMA `solver` (Silver Python — Table auditée WAP)  │
============================================================================│=======================
  ┌─────────────────────────────────────────────────────────────────────┐   │
  │ solver.daily_reconstructions  [TABLE · PK: (user_id, activity_date)]│   │
  │ • alice : 2025-03-04..10 -> entiers journaliers (somme = 12,        │   │
  │   0 les week-ends & fériés, continuous_estimate, is_stable)         │   │
  └──────────────────────────────────┬──────────────────────────────────┘   │
                                     │                                      │
                                     │  dbt : `dbt build --select marts`    │
                                     │  (Modélisation en étoile + tests `unique`, `not_null`,
                                     │   `relationships` + 5 tests SQL singuliers métier)
                                     ▼                                      ▼
====================================================================================================
                          5. SCHÉMA `marts` (Gold — Schéma en étoile BI)
====================================================================================================
  ┌──────────────────────────┐    ┌─────────────────────────────────────┐    ┌────────────────────┐
  │ marts.dim_users [TABLE]  │    │ marts.fct_daily_user_activity       │    │ marts.dim_calendar │
  │ • PK: user_id            │◀───│ [INCRÉMENTAL delete+insert]         │───▶│ [TABLE]            │
  │ • first_seen / last_seen │ FK │ • PK: daily_activity_id (MD5)       │ FK │ • PK: calendar_date│
  │ • observation_count      │    │ • estimated_activity (INT >= 0)     │    │ • is_working_day   │
  │ (lit int_window_obs...)  │    │ • continuous_estimate, is_stable    │    │ • season_name      │
  └──────────────────────────┘    │ • borné sur [first_seen, last_seen] │    │ • holiday_name     │
                                  └──────────────────┬──────────────────┘    └────────────────────┘
                                                     ▼
                                     [BI / Analytics : Metabase, Power BI]
                                        (Lecture seule sur `marts.*`)
```

---

## 2. Rôle strict de chaque couche

| Couche | Matérialisation | À FAIRE (Responsabilités) | À BANNIR (Anti-patterns) |
| :--- | :--- | :--- | :--- |
| **Ingestion Python** (`ingestion/`) | Écrit dans `raw` | Connexion S3, pagination `list_objects_v2`, retries exponentiels, idempotence `(source_uri, source_etag)` dans `raw.ops_ingested_files`, synchro `raw.calendar` (`holidays`), ajout de `_loaded_at`, copie fidèle en `TEXT`. | Filtrage de lignes invalides, typage entier métier (`int()`), dédoublonnage, renommage métier, jointures. |
| **Schéma `raw`** | Tables PostgreSQL | Copie brute immuable de la source avec métadonnées techniques (`_loaded_at`, `_source_uri`, `_source_etag`, `_line_number`, `_raw_line`). | Requêtes directes par la BI, `UPDATE`/`DELETE` manuels. |
| **dbt `staging`** (`stg_`, `ops_stg_`) | **Vues** (`view`) | Ratio 1:1 avec chaque table `raw`. Renommage `snake_case`, `TRIM`, cast sûr via regex, calcul `window_start_date`, extraction jour/mois/année du calendrier, qualification des anomalies. | Jointures (`JOIN`) multi-tables, agrégations (`GROUP BY`), dédoublonnage global. |
| **dbt `intermediate`** (`int_`, `err_int_`) | **Vues** ou **Incrémental** | Dédoublonnage (`ROW_NUMBER()`), quarantaine consolidée (`err_int_activity_exports_rejected`), enrichissement calendrier (`season_name`, `is_working_day` depuis `stg_calendar__days`). | Exposition directe aux tableaux de bord BI. |
| **Schéma `solver` + Audit WAP** (`transformation/solver/`) | Transaction PostgreSQL atomique | Verrou consultatif (`pg_advisory_xact_lock`), optimisation continue (`lsq_linear`) avec lissage + ancrage souple (`ANCHOR_WEIGHT`), arrondi MILP (HiGHS), écriture dans `solver.daily_reconstructions` après audit pré-publication (`run_audit`) avec rollback en cas d'anomalie. | Accès S3 direct, publication de données violant la tolérance ou la règle des jours non ouvrés. |
| **dbt `marts`** (`dim_`, `fct_`) | **Tables** / **Incrémental** | Modèle en étoile documenté, intégrité référentielle (`relationships`), tests stricts et exposition BI. | Nettoyage technique bas niveau, colonnes brutes non typées. |
| **Orchestration** (`orchestration/`) | DAG Airflow | Ordonnancement des tâches, `max_active_runs=1`, retries, timeouts, alerting. | Logique métier ou manipulation de gros DataFrames en mémoire. |

---

## 3. Décisions d'architecture clés

### 3.1 Quarantaine SQL en `intermediate` plutôt qu'en ingestion Python
Afin de conserver une couche `raw` strictement fidèle à la source tout en préservant 100 % des contrôles de qualité existants :
* L'ingestion Python ne rejette que les fichiers illisibles au niveau binaire (erreur de décodage UTF-8) dans `raw.ops_ingested_files`.
* Toutes les lignes CSV décodables atterrissent brutes dans `raw.s3_activity_exports`.
* `stg_s3__activity_exports` évalue chaque ligne dans un ordre déterministe (`missing_required_columns`, `incomplete_row`, `missing_user_id`, `missing_prompt_count`, `negative_prompt_count`, `non_integer_prompt_count`, `duplicate_user_id_in_file`).
* `err_int_activity_exports_rejected` rassemble toutes les lignes et fichiers en quarantaine pour le diagnostic d'exploitation.

### 3.2 Intégration du solveur MILP dans le schéma dédié `solver`
La reconstruction journalière repose sur un programme quadratique borné (`lsq_linear`) suivi d'un programme linéaire mixte en nombres entiers (`milp` / HiGHS), impossibles à exprimer en SQL PostgreSQL standard.
* Le solveur lit `intermediate.int_window_observations_deduplicated` et `intermediate.int_calendar_days`.
* Il écrit dans le schéma dédié **`solver.daily_reconstructions`** après audit pré-publication transactionnel (**Write-Audit-Publish**).
* `marts.fct_daily_user_activity` lit directement `source('solver', 'daily_reconstructions')`, joint `dim_users` et `dim_calendar` et exécute tous les tests BI dbt.

> Pour la formulation mathématique complète du solveur (relaxation continue + MILP HiGHS) et son évaluation chiffrée face à une baseline naïve, consultez [Modèle mathématique & Évaluation](file:///c:/Users/ihabm/GITHUB/activity-deaggregator-elt/docs/evaluation.md).

### 3.3 Ancrage souple de l'historique (`is_stable`)
Figer de manière stricte les jours anciens (`max_date - ANCHOR_HORIZON_DAYS`) rendait parfois les nouvelles fenêtres irréalisables. L'ancrage souple ajoute un terme quadratique `anchor_weight * (x_i - valeur_publiee)` pour les jours `is_stable = TRUE`, garantissant une faible dérive temporelle sans bloquer l'optimisation.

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
| **Bronze** | **`raw`** | `raw.ops_ingested_files` | Registre technique (`ops_`) d'idempotence S3 `(source_uri, source_etag)`, statut (`loaded`, `empty`, `rejected`, `legacy`, `adopted`), `rows_loaded`, `raw_header`, `error_reason`, `_loaded_at`. |
| **Bronze** | **`raw`** | `raw.s3_activity_exports` | Copie brute en `TEXT` de toutes les lignes CSV décodables (`user_id_raw`, `prompt_count_raw`, `extra_columns` JSONB, `_raw_header`, `_raw_line`, `_line_number`, `_row_column_count`, `_file_name`, `_source_uri`, `_source_etag`, `_loaded_at`). |
| **Bronze** | **`raw`** | `raw.calendar` | Calendrier continu et jours fériés en France métropolitaine alimentés automatiquement par Python (`holidays`) du `2024-01-01` au 31/12 de l'année en cours : `calendar_date`, `is_public_holiday`, `holiday_name`, `_loaded_at`. |
| **Silver** | **`staging`** | `ops_stg_s3__ingested_files` *(vue)* | Vue technique (`ops_`) 1:1 sur `raw.ops_ingested_files` : extrait `window_days`, `window_end_date` et vérifie `has_required_columns`. |
| **Silver** | **`staging`** | `stg_s3__activity_exports` *(vue)* | Vue 1:1 sur `raw.s3_activity_exports` : `TRIM`, cast sûr en entier, calcul de `window_start_date` et qualification ligne par ligne (`is_valid_row`, `rejection_reason`). |
| **Silver** | **`staging`** | `stg_calendar__days` *(vue)* | Vue 1:1 sur `raw.calendar` formatant `day_of_month`, `month_number`, `year_number`, `is_public_holiday` et `holiday_name`. |
| **Silver** | **`intermediate`** | `err_int_activity_exports_rejected` *(vue)* | Quarantaine SQL (`err_`) regroupant les fichiers illisibles et les lignes CSV invalides avec `rejection_reason`, `raw_line`, `line_number` et `rejected_at`. |
| **Silver** | **`intermediate`** | `int_window_observations_deduplicated` *(incrémental)* | Observations valides (`7`, `15`, `30` jours) dédoublonnées par `(user_id, window_end, window_days)` (la version la plus récente l'emporte) avec clé `observation_id`. |
| **Silver** | **`intermediate`** | `int_calendar_days` *(vue)* | Enrichissement calendrier depuis `stg_calendar__days` : calcul de `is_working_day` et `season_name`. |
| **Silver (Python)** | **`solver`** | `solver.daily_reconstructions` | Sortie atomique et auditée (WAP) du solveur QP/MILP (`user_id`, `activity_date`, `estimated_activity`, `continuous_estimate`, `is_stable`, `_loaded_at`). |
| **Gold** | **`marts`** | `marts.dim_calendar` *(table)* | Dimension calendrier officielle pour la BI (`calendar_date`, `is_working_day`, `season_name`, jours fériés FR). |
| **Gold** | **`marts`** | `marts.dim_users` *(table)* | Référentiel des utilisateurs observés (`user_id`, `first_seen_date`, `last_seen_date`, `observation_count`), calculé directement depuis `int_window_observations_deduplicated`. |
| **Gold** | **`marts`** | `marts.fct_daily_user_activity` *(incrémental)* | Table de faits finale exposant l'activité journalière entière reconstruite (`estimated_activity`), l'estimation continue et `is_stable`. |

> Le dictionnaire colonne par colonne des tables `marts.*` est disponible dans [docs/runbook.md](file:///c:/Users/ihabm/GITHUB/activity-deaggregator-elt/docs/runbook.md#L66-L110).
