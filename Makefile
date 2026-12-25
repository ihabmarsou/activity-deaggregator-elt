.PHONY: help install init-raw ingest simulate evaluate solve dbt-deps dbt-debug dbt-dev dbt-docs lint lint-python lint-sql format test-python test-integration run-elt clean

SHELL := /bin/bash
UV := uv run
DBT_DIR := transformation

help: ## Affiche les commandes disponibles
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

install: ## Installe les dépendances Python (prod + dev) et les hooks pre-commit
	uv sync
	$(UV) pre-commit install || true

init-raw: ## Initialise les schémas et tables brutes (raw.*) dans PostgreSQL
	$(UV) elt-ingest init-raw

ingest: ## Exécute uniquement l'Extract & Load S3 -> schéma raw
	$(UV) elt-ingest extract-load

simulate: ## Alimente S3 sous SIM_S3_PREFIX avec des données de démo
	$(UV) elt-ingest simulate feed

evaluate: ## Compare marts à la vérité terrain simulée et génère docs/assets/marts_vs_truth.png
	$(UV) elt-evaluate

solve: ## Exécute le solveur mathématique QP/MILP avec audit pré-publication (WAP)
	$(UV) elt-solve

dbt-deps: ## Installe les packages dbt définis dans transformation/packages.yml
	cd $(DBT_DIR) && $(UV) dbt deps --profiles-dir .

dbt-debug: ## Vérifie la connexion dbt au Data Warehouse
	cd $(DBT_DIR) && $(UV) dbt debug --profiles-dir .

dbt-dev: ## Exécute dbt build sur votre schéma de développement personnel
	cd $(DBT_DIR) && $(UV) dbt build --profiles-dir . --target dev

dbt-docs: ## Génère la documentation dbt (target/catalog.json)
	cd $(DBT_DIR) && $(UV) dbt docs generate --profiles-dir .

lint-python: ## Vérifie le style et les imports Python avec Ruff
	$(UV) ruff check .
	$(UV) ruff format --check .

lint-sql: ## Vérifie le style SQL/dbt avec SQLFluff
	$(UV) sqlfluff lint $(DBT_DIR)/models $(DBT_DIR)/tests

lint: lint-python lint-sql ## Lance tous les linters (Python + SQL)

format: ## Formate automatiquement le code Python avec Ruff
	$(UV) ruff check --fix .
	$(UV) ruff format .

test-python: ## Lance les tests unitaires pytest (sans appels réseau ni BDD)
	$(UV) pytest -m "not integration"

test-integration: ## Lance tous les tests (unitaires + intégration sur TEST_DATABASE_URL)
	$(UV) pytest

run-elt: ## Exécute la chaîne ELT complète en local (init-raw -> ingest -> dbt seed/stg/int -> solver -> dbt marts)
	$(UV) elt-ingest init-raw
	$(UV) elt-ingest extract-load
	cd $(DBT_DIR) && $(UV) dbt source freshness --profiles-dir . || true
	cd $(DBT_DIR) && $(UV) dbt seed --profiles-dir .
	cd $(DBT_DIR) && $(UV) dbt build --profiles-dir . --select staging intermediate --exclude tag:marts_audit
	$(UV) elt-solve
	cd $(DBT_DIR) && $(UV) dbt build --profiles-dir . --select marts

clean: ## Supprime les artefacts temporaires et caches locaux
	rm -rf .pytest_cache .ruff_cache $(DBT_DIR)/target $(DBT_DIR)/logs $(DBT_DIR)/dbt_packages
	find . -type d -name "__pycache__" -exec rm -rf {} +
