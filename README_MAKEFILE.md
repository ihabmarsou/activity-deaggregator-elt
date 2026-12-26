# Guide des commandes `Makefile`

Ce fichier recense **toutes les commandes disponibles** dans le [Makefile](file:///c:/Users/ihabm/GITHUB/activity-deaggregator-elt/Makefile) du projet `activity-deaggregator-elt`, regroupées par usage, avec la commande exacte exécutée en arrière-plan.

> **Prérequis :** toutes les commandes reposent sur [`uv`](https://docs.astral.sh/uv/) (`uv run`) et doivent être exécutées depuis la racine du dépôt.

---

## 1. Installation & Vérification

| Commande | Ce qu'elle fait | Commande exécutée |
| :--- | :--- | :--- |
| `make help` | Affiche la liste de toutes les commandes disponibles et leur description directement dans le terminal. | Parse les commentaires `##` du `Makefile` |
| `make install` | Installe toutes les dépendances Python (prod + dev) via `uv` et active les hooks Git `pre-commit`. | `uv sync` + `uv run pre-commit install` |
| `make dbt-deps` | Installe les packages dbt déclarés dans `transformation/packages.yml` (ex. `dbt_utils`). | `cd transformation && uv run dbt deps --profiles-dir .` |
| `make dbt-debug` | Vérifie la validité de `transformation/profiles.yml` et la connexion au Data Warehouse PostgreSQL. | `cd transformation && uv run dbt debug --profiles-dir .` |

---

## 2. Exécution du pipeline ELT

| Commande | Ce qu'elle fait | Commande exécutée |
| :--- | :--- | :--- |
| `make init-raw` | Initialise de manière idempotente les schémas/tables `raw.*` et `solver.*` (`init_raw_tables.sql`) et synchronise le calendrier français (`raw.calendar` du `2024-01-01` au 31/12 de l'année en cours). | `uv run elt-ingest init-raw` |
| `make ingest` | Exécute uniquement l'étape **Extract & Load** : synchronise `raw.calendar`, télécharge les nouveaux CSV S3 (ou modifiés via `ETag`) et les charge bruts dans `raw.ops_ingested_files` et `raw.s3_activity_exports`. | `uv run elt-ingest extract-load` |
| `make solve` | Lance uniquement le solveur mathématique QP/MILP avec verrou consultatif PostgreSQL et audit transactionnel **Write-Audit-Publish (WAP)** vers `solver.daily_reconstructions`. | `uv run elt-solve` |
| `make run-elt` | Enchaîne le **pipeline ELT complet** de bout en bout en local :<br>1. `init-raw` *(schémas + `raw.calendar`)*<br>2. `extract-load` *(S3 → `raw.*`)*<br>3. `dbt source freshness` *(fraîcheur `raw.*`)*<br>4. `dbt build --select staging intermediate` *(hors `tag:marts_audit`)*<br>5. `elt-solve` *(solveur QP/MILP + audit WAP → `solver.*`)*<br>6. `dbt build --select marts` *(tables BI + tests métier)* | Enchaînement complet dans `Makefile` |

---

## 3. Développement & Documentation dbt

| Commande | Ce qu'elle fait | Commande exécutée |
| :--- | :--- | :--- |
| `make dbt-dev` | Exécute `dbt build` (modèles + tests) sur votre schéma de développement personnel (`--target dev`). | `cd transformation && uv run dbt build --profiles-dir . --target dev` |
| `make dbt-docs` | Génère la documentation dbt et le graphe de lignage (`transformation/target/catalog.json` et `manifest.json`). | `cd transformation && uv run dbt docs generate --profiles-dir .` |

---

## 4. Simulation & Évaluation (hors production)

| Commande | Ce qu'elle fait | Commande exécutée |
| :--- | :--- | :--- |
| `make simulate` | Génère une vérité terrain synthétique et dépose des exports CSV irréguliers (`7`, `15`, `30` jours) sur S3 sous `SIM_S3_PREFIX` (`sim/`). *(Pour les consommer, définir `S3_PREFIX=sim/raw/` dans `.env`.)* | `uv run elt-ingest simulate feed` |
| `make evaluate` | Compare `marts.fct_daily_user_activity` à la vérité terrain `sim/ground_truth.csv` (et à la baseline naïve), puis génère le graphique `docs/assets/marts_vs_truth.png`. | `uv run elt-evaluate` |

---

## 5. Qualité de code, Formatage & Tests

| Commande | Ce qu'elle fait | Commande exécutée |
| :--- | :--- | :--- |
| `make lint` | Lance **tous les linters** du dépôt (`lint-python` + `lint-sql`). | `make lint-python` + `make lint-sql` |
| `make lint-python` | Vérifie les règles de lint et le formatage Python sans modifier les fichiers. | `uv run ruff check .` + `uv run ruff format --check .` |
| `make lint-sql` | Vérifie le style SQL/dbt sur tous les modèles et tests singuliers avec SQLFluff. | `uv run sqlfluff lint transformation/models transformation/tests` |
| `make format` | Corrige automatiquement les erreurs Ruff corrigeables et reformate tout le code Python. | `uv run ruff check --fix .` + `uv run ruff format .` |
| `make test-python` | Lance tous les **tests unitaires** `pytest` (doublures en mémoire, **zéro appel réseau ni BDD**). | `uv run pytest -m "not integration"` |
| `make test-integration` | Lance toute la suite `pytest`, y compris les tests d'intégration nécessitant `TEST_DATABASE_URL`. | `uv run pytest` |

---

## 6. Maintenance

| Commande | Ce qu'elle fait | Commande exécutée |
| :--- | :--- | :--- |
| `make clean` | Supprime les caches et artefacts locaux (`.pytest_cache`, `.ruff_cache`, `transformation/target`, `transformation/logs`, `transformation/dbt_packages`, `__pycache__`). | `rm -rf ...` + `find ... __pycache__` |

---

## Commandes à lancer à chaque fois pour tester l'outil

### 1. Test rapide du code & du SQL *(sans S3 ni base de données)*
À lancer après chaque modification pour vérifier qu'aucune régression n'a été introduite :
```bash
make lint          # Vérifie le code Python (Ruff) et le SQL/dbt (SQLFluff)
make test-python   # Lance tous les tests unitaires pytest (en mémoire, zéro réseau)
```

### 2. Test complet du pipeline de bout en bout *(avec données simulées)*
Assure-toi que `S3_PREFIX="sim/raw/"` est bien défini dans `.env`, puis lance :
```bash
make simulate      # Génère/ajoute des exports simulés sur S3 (sim/raw/)
make run-elt       # Exécute toute la chaîne : init-raw -> ingest -> dbt stg/int -> solve -> dbt marts
make evaluate      # Compare marts à sim/ground_truth.csv et génère docs/assets/marts_vs_truth.png
```

### 3. Test complet en repartant de zéro *(base + simulation propres)*
Si tu veux vider entièrement la base PostgreSQL avant de relancer un test complet :
```powershell
# 1. Supprimer tous les schémas existants dans PostgreSQL
uv run python -c "import os, psycopg; from dotenv import load_dotenv; load_dotenv(); conn = psycopg.connect(os.environ['DATABASE_URL'], autocommit=True); conn.execute('DROP SCHEMA IF EXISTS raw, staging, intermediate, solver, marts CASCADE'); print('Schémas supprimés.')"

# 2. Réinitialiser la simulation S3 puis relancer le pipeline complet
uv run elt-ingest simulate reset
make run-elt
make evaluate
```

### 4. Tester uniquement dbt ou les tests d'intégration
```bash
make dbt-debug         # Vérifie la connexion au Data Warehouse
make dbt-dev           # Construit et teste tous les modèles dbt sur ton schéma dev
make test-integration  # Lance unitaires + intégration (nécessite TEST_DATABASE_URL)
```

---

## Scénarios rapides

### Premier démarrage sur un nouveau poste
```bash
cp .env.example .env
cp transformation/profiles.yml.example transformation/profiles.yml
make install
make init-raw
make dbt-deps
make dbt-debug
make test-python
```

### Vérifications avant d'ouvrir une Pull Request
```bash
make format
make lint
make test-python
make dbt-dev
```
