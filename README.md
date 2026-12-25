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

### Flux de données (ELT)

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
| INGESTION (Python) |    | TRANSFORMATION (dbt + Solveur MILP)           |
| S3 -> schéma raw   |    |                                               |
| Idempotence ETag,  |    | [staging] -> [intermediate] -> [Solveur WAP]  |
| métadonnée         |    |                                      |        |
| _loaded_at         |    |                                      v        |
+---------+----------+    |                                  [marts]      |
          |               +------------------+----------------------------+
          v                                  ^                     |
+--------------------------------------------+---------------------+------+
| DATA WAREHOUSE (PostgreSQL / Neon)                                      |
| raw.*  |  staging.* (vues)  |  intermediate.*  |  marts.* (fct_, dim_)  |
+------------------------------------------------------------------+------+
                                                                   |
                                                                   v
                                                        +-----------------+
                                                        | BI / Analytics  |
                                                        | (lecture marts) |
                                                        +-----------------+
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
│   │   ├── loaders/            # Chargement idempotent PostgreSQL (raw.*)
│   │   ├── utils/              # Configuration centralisée, logging run_id, exceptions
│   │   ├── simulation/         # Simulateur de démo isolé sous SIM_S3_PREFIX
│   │   └── main.py             # CLI `elt-ingest`
│   └── tests/                  # Tests unitaires pytest avec doublures en mémoire (zéro réseau)
├── transformation/             # Projet dbt + solveur d'optimisation
│   ├── models/
│   │   ├── _sources.yml        # Sources raw + règles de freshness (_loaded_at)
│   │   ├── staging/            # Vues 1:1 : nettoyage, typage sûr, parsing & qualification
│   │   ├── intermediate/       # Quarantaine SQL, dédoublonnage, calendrier FR, spans users
│   │   └── marts/              # Tables BI finales : dim_calendar, dim_users, fct_daily_user_activity
│   ├── solver/                 # Solveur QP/MILP pur + audit pré-publication WAP (`elt-solve`)
│   ├── macros/                 # generate_schema_name, is_french_working_day
│   ├── seeds/                  # Référentiel versionné des jours fériés français
│   ├── snapshots/              # Historisation SCD Type 2 (snap_fct_daily_user_activity)
│   ├── tests/                  # 5 tests SQL singuliers d'intégrité et d'audit métier
│   ├── dbt_project.yml         # Configuration centrale dbt
│   ├── packages.yml            # Dépendances dbt (dbt_utils)
│   └── profiles.yml.example    # Modèle de connexion sans secret
├── orchestration/
│   ├── dags/                   # DAG Airflow principal (elt_daily_activity_dag.py)
│   ├── scripts/                # DDL idempotent d'initialisation du schéma raw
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

# 3. Initialiser les tables raw.* et installer les packages dbt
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

* [Architecture & flux ELT](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/docs/architecture.md) : détail des couches (`raw`, `staging`, `intermediate`, solveur WAP, `marts`), matérialisations et modélisation.
* [Modèle mathématique & Évaluation](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/docs/evaluation.md) : formulation QP/MILP, audit WAP, comparaison face à la baseline naïve et graphique `marts_vs_truth.png`.
* [Conventions & standards](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/docs/conventions.md) : nommage des modèles, colonnes et branches Git, règles Ruff/SQLFluff et checklist PR.
* [Tests & CI/CD](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/docs/testing_and_cicd.md) : stratégie `pytest` vs `dbt test` vs WAP, fonctionnement du Slim CI, déploiement CD et gestion des secrets.
* [Runbook d'exploitation](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/docs/runbook.md) : diagnostic des rejets, relance sur incident, ajout pas à pas d'une nouvelle source et dictionnaire des tables BI.
