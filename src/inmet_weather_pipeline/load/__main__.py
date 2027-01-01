"""Carga dos Parquets já processados no PostgreSQL.

Execução direta, com as variáveis do ``.env``:
``uv run --env-file .env python -m inmet_weather_pipeline.load [ano ...]``.
Sem anos, carrega todos os que têm Parquet.
"""

import argparse
import logging
from dataclasses import asdict
from pathlib import Path

import psycopg

from inmet_weather_pipeline.config import DataPaths, PostgresConfig
from inmet_weather_pipeline.load.loader import PostgresLoader
from inmet_weather_pipeline.logging_config import configure_logging
from inmet_weather_pipeline.monitoring import log_execution


logger = logging.getLogger(__name__)


def find_years(source: Path) -> list[int]:
    """Lista, em ordem, os anos que têm Parquet de observações em ``source``.

    Args:
        source: Pasta raiz dos Parquets.

    Raises:
        FileNotFoundError: Se ``source`` não tiver a pasta ``observations``.
    """
    return sorted(
        int(path.name)
        for path in (source/"observations").iterdir()
        if path.name.isdecimal() and any(path.glob("*.parquet"))
    )


def main() -> None:
    """Carrega os anos da linha de comando ou, sem eles, todos os processados."""
    parser = argparse.ArgumentParser(
        prog="python -m inmet_weather_pipeline.load",
        description="Carrega no PostgreSQL os Parquets já processados do INMET.",
    )
    parser.add_argument(
        "years",
        metavar="ano",
        type=int,
        nargs="*",
        help="anos a carregar; sem nenhum, todos os que têm Parquet",
    )
    years = parser.parse_args().years

    with log_execution("load", years=len(years) or None):
        years = years or find_years(DataPaths.processed)
        if not years:
            logger.warning("Nenhum ano para carregar | origem=%s", DataPaths.processed)
            return

        with psycopg.connect(**asdict(PostgresConfig()), autocommit=True) as conn:
            loader = PostgresLoader(conn)
            for year in years:
                loader.load_year(year)


if __name__ == "__main__":
    configure_logging(name="load")
    main()
