# Stratégie de Tests, CI/CD & Gestion des Secrets

Ce document décrit les différents niveaux de validation de la plateforme (code Python, données SQL, cohérence mathématique) et le fonctionnement des pipelines GitHub Actions.

---

## 1. Pyramide des tests

| Niveau | Outil | Périmètre couvert | Fréquence d'exécution |
| :--- | :--- | :--- | :--- |
| **Tests unitaires Python** | `pytest` (`-m "not integration"`) | Configuration (`load_settings`), connecteur S3 (`FakeS3`, pagination, retries), loader idempotent (`FakeRawPostgres`), solveur QP/MILP (`solve_series`), scénario incrémental, rollback WAP (`FakeSolverConn`), garde-fous d'architecture. | À chaque commit / PR (zéro réseau, zéro base). |
| **Tests génériques dbt** | `dbt test` (YAML) | Contraintes structurelles sur chaque couche : `unique`, `not_null`, `accepted_values`, `relationships` (clés étrangères `fct_daily_user_activity` vers `dim_users` et `dim_calendar`). | À chaque PR (Slim CI) et à chaque run Airflow. |
| **Fraîcheur des sources** | `dbt source freshness` | Vérifie `_loaded_at` sur `raw.ops_ingested_files` et `raw.s3_activity_exports` (warning après 36 h, erreur après 72 h pour tolérer les week-ends). | À chaque run Airflow quotidien. |
| **Tests singuliers dbt** | `dbt test` (SQL) | Règles métier : aucune perte `staging -> intermediate`, bornes de fenêtres exactes, activité nulle les jours non ouvrés, sommes Gold = observations Silver, série bornée à `[first_seen_date, last_seen_date]`. | À chaque PR et après `dbt build --select marts`. |
| **Audit WAP transactionnel** | Python (`audit.py`) | Exécuté **dans la transaction PostgreSQL** avant le commit du solveur : en cas d'écart > `AUDIT_TOLERANCE` ou d'activité un jour non ouvré, lève `ReconstructionInconsistencyError` et déclenche un rollback complet. | À chaque exécution de `elt-solve`. |

---

## 2. Fonctionnement du dbt Slim CI

Le workflow [.github/workflows/ci.yml](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/.github/workflows/ci.yml) exécute deux jobs sur chaque Pull Request :
1. **`python-quality-and-tests`** : installe les dépendances via `uv`, vérifie `ruff check` / `ruff format --check` et lance `pytest -m "not integration"`.
2. **`sql-lint-and-dbt-slim-ci`** :
   * Démarre un conteneur PostgreSQL 16 jetable.
   * Exécute `sqlfluff lint` sur `transformation/models` et `transformation/tests`.
   * Initialise les tables `raw.*`, `solver.*` et les jours fériés FR (`elt-ingest init-raw`).
   * Récupère le dernier `manifest.json` de production (`dbt-prod-manifest`) et exécute :
     ```bash
     dbt build --profiles-dir . --target ci --select "state:modified+" --defer --state ./prod_state
     ```
     Cela ne reconstruit et ne teste **que les modèles modifiés et leurs descendants** tout en résolvant les parents non modifiés via l'état de production (`--defer`).
   * En l'absence de `manifest.json` initial, un `dbt build --target ci` complet est exécuté.
   * Un step `if: always()` nettoie les schémas éphémères en fin de PR.

> **Note de déploiement (`TODO:`)** : pour un Slim CI inter-workflows sur un environnement distribué, stocker `manifest.json` dans un bucket S3/GCS dédié plutôt que de dépendre uniquement de l'artefact GitHub Actions.

---

## 3. Pipeline de déploiement continu (CD)

Défini dans [.github/workflows/cd.yml](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/.github/workflows/cd.yml), déclenché au merge sur `main` (ou manuellement via `workflow_dispatch`) :
1. **`build-orchestration-image`** : construit l'image Docker reproductible [orchestration/Dockerfile](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/orchestration/Dockerfile) et prépare le déploiement des DAGs Airflow (`TODO:` brancher le push vers GHCR/ECR/GAR et la synchro des DAGs).
2. **`deploy-dbt-production`** : installe les dépendances de production (`uv sync --no-dev`), exécute `dbt deps`, `dbt build --target prod`, génère la documentation (`dbt docs generate`) et publie l'artefact `dbt-prod-manifest` pour les futures PR.

---

## 4. Gestion des environnements, secrets et moindre privilège

* **En local** : chaque développeur copie [.env.example](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/.env.example) vers `.env` et [transformation/profiles.yml.example](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/transformation/profiles.yml.example) vers `transformation/profiles.yml` (tous deux ignorés par Git), avec un schéma isolé (`DBT_DEV_SCHEMA=dbt_<prenom>`).
* **En production** : aucune clé en clair dans le dépôt. Les secrets sont injectés par GitHub Secrets / Airflow Connections / coffre-fort (AWS Secrets Manager ou GCP Secret Manager).
* **Principe du moindre privilège recommandé** :
  * **Rôle Ingestion (`elt-ingest`)** : lecture seule S3 (`s3:ListBucket`, `s3:GetObject` sur `raw/*`) + `INSERT/SELECT` sur `raw.*` uniquement.
  * **Rôle Transformation (`dbt` + `elt-solve`)** : `SELECT` sur `raw.*`, écriture sur `staging.*`, `intermediate.*`, `solver.daily_reconstructions` et `marts.*`.
  * **Rôle BI (Metabase / Looker)** : `SELECT` sur `marts.*` uniquement.
