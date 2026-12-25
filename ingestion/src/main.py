"""Point d'entrée CLI de la brique d'ingestion (``elt-ingest``)."""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import date

from ingestion.src.utils.config import load_settings
from ingestion.src.utils.exceptions import ConfigurationError, PipelineError
from ingestion.src.utils.logging import configure_logging

logger = logging.getLogger("ingestion.cli")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="elt-ingest",
        description="Brique Extract & Load : S3 -> schéma raw PostgreSQL.",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Logs détaillés (DEBUG)")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser(
        "init-raw",
        help="Initialise raw.* / solver.* et synchronise le calendrier FR",
    )
    sub.add_parser(
        "extract-load",
        help="Synchronise le calendrier FR, extrait les CSV S3 et les charge bruts dans raw.*",
    )

    sim = sub.add_parser("simulate", help="Outil de démonstration isolé (hors production)")
    sim_sub = sim.add_subparsers(dest="sim_action", required=True)

    feed = sim_sub.add_parser("feed", help="Génère vérité terrain et exports sous SIM_S3_PREFIX")
    feed.add_argument("--as-of", type=date.fromisoformat, help="Date simulée (YYYY-MM-DD)")

    reset = sim_sub.add_parser("reset", help="Réinitialise les données simulées")
    reset.add_argument("--keep-truth", action="store_true", help="Conserve sim/ground_truth.csv")
    reset.add_argument(
        "--database",
        action="store_true",
        help="Vide aussi les tables du pipeline (DESTRUCTIF, requiert --yes)",
    )
    reset.add_argument("--yes", action="store_true", help="Confirme le vidage des tables")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(level=logging.DEBUG if args.verbose else logging.INFO)

    try:
        settings = load_settings()
        if args.command == "init-raw":
            from ingestion.src.loaders.postgres_raw import init_raw_tables

            init_raw_tables(settings)
        elif args.command == "extract-load":
            from ingestion.src.loaders.postgres_raw import ingest_s3_to_raw

            ingest_s3_to_raw(settings)
        elif args.command == "simulate":
            from ingestion.src.loaders.postgres_raw import connect_postgres
            from ingestion.src.simulation.feeder import (
                SimulationPaths,
                clean_s3_simulation,
                reset_pipeline_tables,
                run_daily_simulation_feeder,
            )

            paths = SimulationPaths.from_settings(settings)
            if args.sim_action == "feed":
                run_daily_simulation_feeder(settings, as_of_date=args.as_of)
            else:
                if args.database and not args.yes:
                    logger.error("--database requiert --yes pour confirmer le vidage des tables.")
                    return 2
                clean_s3_simulation(settings, clean_truth=not args.keep_truth)
                if args.database:
                    with connect_postgres(settings.database_url) as conn:
                        reset_pipeline_tables(conn)
                run_daily_simulation_feeder(settings)

            if settings.s3_prefix != paths.raw_prefix:
                logger.warning(
                    "L'ingestion lit s3://%s/%s alors que le simulateur écrit sous %s.",
                    settings.s3_bucket_name,
                    settings.s3_prefix,
                    paths.raw_prefix,
                )
    except ConfigurationError as exc:
        logger.error("%s", exc)
        return 2
    except PipelineError as exc:
        logger.error("Échec de l'ingestion : %s", exc)
        return 1
    except Exception:
        logger.exception("Erreur inattendue dans elt-ingest.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
