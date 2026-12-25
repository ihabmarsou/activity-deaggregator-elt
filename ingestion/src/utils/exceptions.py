"""Exceptions métier du pipeline ELT.

Elles permettent à l'orchestrateur et au CLI de distinguer une erreur attendue et
explicable (configuration invalide, donnée incohérente lors de l'audit WAP...)
d'une défaillance technique inattendue.
"""

from __future__ import annotations


class PipelineError(Exception):
    """Racine de toutes les erreurs métier du pipeline ELT."""


class ConfigurationError(PipelineError):
    """Variables d'environnement ou fichiers de configuration manquants ou invalides."""


class IngestionError(PipelineError):
    """Échec technique de l'extraction S3 ou du chargement brut dans raw.*."""


class ReconstructionError(PipelineError):
    """Échec de l'étape de reconstruction mathématique."""


class ReconstructionInconsistencyError(ReconstructionError):
    """L'audit pré-publication (WAP) a détecté une incohérence : rollback complet effectué."""


class DbtError(PipelineError):
    """Échec d'une commande dbt."""
