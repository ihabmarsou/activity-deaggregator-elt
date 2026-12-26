# activity-deaggregator-elt

Plateforme de données monorepo suivant le paradigme **ELT moderne** (**Python**, **dbt**, **PostgreSQL**, **Airflow**) pour reconstruire l'activité journalière entière d'utilisateurs à partir d'exports CSV agrégés sur des fenêtres glissantes de 7, 15 et 30 jours.

---

## 1. Présentation du projet

### Objectif métier
Les exports SaaS reçus sur AWS S3 ne fournissent que des cumuls glissants (`prompt_count` sur 7, 15 ou 30 jours) déposés à rythme irrégulier. L'objectif de la plateforme est de transformer ces totaux bruts en une **série journalière entière fiable par utilisateur**, nulle les week-ends et jours fériés français, et auditée transactionnellement avant exposition aux outils BI.

### Stack technique
* **Ingestion (Extract & Load)** : Python 3.12, `uv`, `boto3` (AWS S3), `psycopg` (PostgreSQL), `PyYAML`.
* **Transformation & Qualité** : `dbt-postgres`, `dbt_utils`, SQL PostgreSQL, `SQLFluff`.
* **Solveur mathématique & WAP** : `scipy` (`lsq_linear` + MILP HiGHS), `numpy` avec audit transactionnel **Write-Audit-Publish (WAP)**.
* **Orchestration & CI/CD** : Apache Airflow (TaskFlow), Docker, GitHub Actions (`ruff`, `sqlfluff`, `pytest`, dbt Slim CI).

### Flux de données détaillé (ELT — 5 schémas + exemple concret)

Imaginons que deux fichiers arrivent sur S3 en parallèle de la synchro calendrier :
* **Fichier A (`csv_7_2025-03-10.csv`)** : `alice, 12` *(valide)* et `bob, -5` *(invalide : compteur négatif)*.
* **Fichier B (`csv_7_2025-03-11.csv`)** : fichier corrompu *(non décodable en UTF-8, 0 ligne extraite)*.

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

## 2. Arborescence commentée

```text
.
├── .github/workflows/          # CI (ruff, sqlfluff, pytest, Slim CI) et CD (Docker, dbt prod)
├── ingestion/                  # Brique Python : Extract & Load brut vers raw uniquement
│   ├── config/sources.yml      # Paramètres déclaratifs S3 (pattern, encodage, retries)
│   ├── src/
│   │   ├── connectors/         # Client S3 (pagination, retries, lecture CSV brute)
│   │   ├── loaders/            # Chargement idempotent PostgreSQL (raw.*) + calendrier FR
│   │   ├── utils/              # Configuration centralisée, logging run_id, exceptions
│   │   ├── simulation/         # Simulateur de démo isolé sous SIM_S3_PREFIX
│   │   └── main.py             # CLI `elt-ingest`
│   └── tests/                  # Tests unitaires pytest avec doublures en mémoire (zéro réseau)
├── transformation/             # Projet dbt + solveur d'optimisation
│   ├── models/
│   │   ├── _sources.yml        # Sources raw.* et solver.daily_reconstructions
│   │   ├── staging/            # Vues 1:1 : s3/ (ops_stg_*, stg_*) et calendar/ (stg_calendar__days)
│   │   ├── intermediate/       # Quarantaine (err_int_*), déduplication, enrichissement calendrier
│   │   └── marts/              # Tables BI finales : dim_calendar, dim_users, fct_daily_user_activity
│   ├── solver/                 # Solveur QP/MILP pur + audit WAP vers solver.daily_reconstructions
│   ├── macros/                 # generate_schema_name, is_french_working_day
│   ├── tests/                  # 5 tests SQL singuliers d'intégrité et d'audit métier
│   ├── dbt_project.yml         # Configuration centrale dbt
│   ├── packages.yml            # Dépendances dbt (dbt_utils)
│   └── profiles.yml.example    # Modèle de connexion sans secret
├── orchestration/
│   ├── dags/                   # DAG Airflow principal (elt_daily_activity_dag.py)
│   ├── scripts/                # DDL idempotent d'initialisation des schémas (init_raw_tables.sql)
│   └── Dockerfile              # Image Python 3.12 + uv + dbt + solveur
├── notebooks/                  # Notebook d'évaluation (marts vs vérité terrain simulée)
├── docs/                       # Documentation (architecture, évaluation, conventions, CI/CD, runbook)
├── .env.example                # Variables d'environnement requises
├── .pre-commit-config.yaml     # Hooks locaux Ruff & SQLFluff
├── Makefile                    # Commandes unifiées de développement
└── pyproject.toml              # Dépendances et configuration outillage
```

---

## 3. Démarrage rapide (Quickstart)

### Prérequis
* **Python 3.12+** et **[uv](https://docs.astral.sh/uv/)**
* **PostgreSQL** (ex. Neon serverless ou conteneur local pour le développement)
* **Accès AWS S3** (bucket + identifiants IAM en lecture seule sur `raw/`)
* **Docker** (optionnel, pour exécuter l'image d'orchestration en local)

### Installation locale

```bash
# 1. Configurer les variables d'environnement et le profil dbt (non versionnés)
cp .env.example .env
cp transformation/profiles.yml.example transformation/profiles.yml

# 2. Installer les dépendances Python (prod + dev) et les hooks pre-commit
make install

# 3. Initialiser les tables raw.* / solver.* (+ calendrier FR) et installer les packages dbt
make init-raw
make dbt-deps

# 4. Vérifier la connexion au Data Warehouse et la suite de tests unitaires
make dbt-debug
make test-python
```

> Pour tester le pipeline sans exports réels, définissez `S3_PREFIX=sim/raw/` dans `.env` et lancez `make simulate` avant `make run-elt`.

---

## 4. Commandes principales & Workflow Git

| Commande | Action |
| :--- | :--- |
| `make lint` | Vérifie le formatage Python (`ruff`) et SQL/dbt (`sqlfluff`). |
| `make test-python` | Lance tous les tests unitaires `pytest` (sans réseau ni base). |
| `make ingest` | Exécute uniquement Extract & Load (`S3 -> raw.*`). |
| `make dbt-dev` | Exécute `dbt build --target dev` sur votre schéma personnel. |
| `make solve` | Lance le solveur QP/MILP avec verrou et audit WAP (`elt-solve`). |
| `make evaluate` | Compare `marts` à `sim/ground_truth.csv` et génère `docs/assets/marts_vs_truth.png`. |
| `make run-elt` | Enchaîne le pipeline complet : `init-raw` → `ingest` → `freshness` → `staging/intermediate` → `solve` → `marts`. |
| `make dbt-docs` | Génère la documentation et le lignage dbt (`transformation/target/`). |

### Workflow Git standard
1. Créez une branche depuis `main` : `git checkout -b feat/mon-evolution`.
2. Implémentez vos changements et ajoutez les tests (`pytest` ou tests dbt).
3. Validez localement avant de commiter : `make lint && make test-python && make dbt-dev`.
4. Ouvrez une **Pull Request** vers `main` : la CI vérifie automatiquement Ruff, SQLFluff, Pytest et **dbt Slim CI** (`state:modified+ --defer`).

---

## 5. Documentation détaillée

* [Architecture & flux ELT](file:///c:/Users/ihabm/GITHUB/activity-deaggregator-elt/docs/architecture.md) : détail des 5 schémas (`raw`, `staging`, `intermediate`, `solver`, `marts`), matérialisations et modélisation.
* [Modèle mathématique & Évaluation](file:///c:/Users/ihabm/GITHUB/activity-deaggregator-elt/docs/evaluation.md) : formulation QP/MILP, audit WAP, comparaison face à la baseline naïve et graphique `marts_vs_truth.png`.
* [Conventions & standards](file:///c:/Users/ihabm/GITHUB/activity-deaggregator-elt/docs/conventions.md) : nommage des modèles (`ops_`, `err_`), colonnes et branches Git, règles Ruff/SQLFluff et checklist PR.
* [Tests & CI/CD](file:///c:/Users/ihabm/GITHUB/activity-deaggregator-elt/docs/testing_and_cicd.md) : stratégie `pytest` vs `dbt test` vs WAP, fonctionnement du Slim CI, déploiement CD et gestion des secrets.
* [Runbook d'exploitation](file:///c:/Users/ihabm/GITHUB/activity-deaggregator-elt/docs/runbook.md) : diagnostic des rejets (`err_int_activity_exports_rejected`), relance sur incident, ajout pas à pas d'une nouvelle source et dictionnaire des tables BI.
