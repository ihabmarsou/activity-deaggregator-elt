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

### Flux de données (ELT — 5 schémas)

```text
+-------------------------------------------------------------------------+
|                ORCHESTRATEUR (Apache Airflow — Lundi-Vendredi 06h UTC)   |
|  Planification, dépendances, retries, max_active_runs=1, alerting       |
+------------------------------------+------------------------------------+
                                     |
       +-----------------------------+-----------------------------+
       | 1. Extract & Load brut      | 2. Transform, Solve & Audit |
       v                             v                             |
+--------------------+    +----------------------------------------+------+
| INGESTION (Python) |    | TRANSFORMATION (dbt SQL + Solveur Python)     |
| S3 -> raw.*        |    |                                               |
| Calendrier FR      |    | [staging] -> [intermediate] -> [solver WAP] |
| Idempotence ETag,  |    |                                      |        |
| _loaded_at         |    |                                      v        |
+---------+----------+    |                                  [marts]      |
          |               +------------------+----------------------------+
          v                                  ^                     |
+--------------------------------------------+---------------------+------+
| DATA WAREHOUSE (PostgreSQL / Neon — 5 schémas)                          |
| raw.*  |  staging.* (vues)  |  intermediate.*  |  solver.*  |  marts.*  |
+------------------------------------------------------------------+------+
                                                                   |
                                                                   v
                                                        +-----------------+
                                                        | BI / Analytics  |
                                                        | (lecture marts) |
                                                        +-----------------+
```

### Exemple concret de trajet (Données valides vs Quarantaine `ops_` / `err_`)

Imaginons que deux fichiers arrivent aujourd'hui sur S3 :
* **Fichier A (`csv_7_2025-03-10.csv`)** : `alice, 12` *(valide)* et `bob, -5` *(invalide : compteur négatif)*.
* **Fichier B (`csv_7_2025-03-11.csv`)** : fichier corrompu (non décodable en UTF-8, **0 ligne** extraite).

Voici comment les briques traitent ces deux fichiers sans perdre de données ni bloquer `alice` :
1. **`raw.ops_ingested_files`** *(1 ligne par fichier)* : enregistre le Fichier A (`status='loaded'`, `rows_loaded=2`) et le Fichier B (`status='rejected'`, `error_reason='non décodable en UTF-8'`).
2. **`raw.s3_activity_exports`** *(1 ligne par ligne CSV)* : reçoit `alice, 12` et `bob, -5` bruts en `TEXT` (le Fichier B n'y figure pas car il est illisible).
3. **`staging.ops_stg_s3__ingested_files`** : parse les métadonnées des fichiers et vérifie les colonnes de l'en-tête (`has_required_columns`).
4. **`staging.stg_s3__activity_exports`** : nettoie et étiquette chaque ligne sans rien supprimer : `alice` reçoit `is_valid_row = TRUE` et `bob` reçoit `is_valid_row = FALSE` (`rejection_reason = 'negative_prompt_count'`).
5. **`intermediate` (le tri)** :
   * **`int_window_observations_deduplicated`** ne retient que `is_valid_row = TRUE` → **`alice (12)`** part vers **`solver.daily_reconstructions`** puis **`marts.fct_daily_user_activity`**.
   * **`err_int_activity_exports_rejected`** (quarantaine) regroupe les deux anomalies : le **Fichier B** entier (via `ops_stg_s3__ingested_files`) et la ligne de **`bob`** (via `stg_s3__activity_exports`).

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
