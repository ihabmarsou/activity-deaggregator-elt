# Image reproductible pour l'exécution des pipelines ELT (ingestion, dbt, solveur MILP).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    UV_SYSTEM_PYTHON=1

WORKDIR /app

# Dépendances système minimales (PostgreSQL client libs + git pour dbt packages)
RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
    libpq5 \
    && rm -rf /var/lib/apt/lists/*

# Installation de uv pour une résolution rapide et reproductible des dépendances
COPY --from=ghcr.io/astral-sh/uv:0.6.12 /uv /uvx /bin/

COPY pyproject.toml ./
RUN uv pip install --system --no-cache .

# Copie des briques applicatives du monorepo
COPY ingestion/ ./ingestion/
COPY transformation/ ./transformation/
COPY orchestration/ ./orchestration/

# Préparation du profil exemple pour les commandes dbt en conteneur (secrets injectés à l'exécution)
RUN cp /app/transformation/profiles.yml.example /app/transformation/profiles.yml \
    && cd /app/transformation \
    && DBT_TARGET=ci dbt deps --profiles-dir .

RUN useradd --create-home --shell /bin/bash eltuser \
    && chown -R eltuser:eltuser /app
USER eltuser

CMD ["elt-ingest", "--help"]
