"""Geração da tabela de limites de temperatura usada pela qualidade.

Não faz parte do ``process``: lê as observações já processadas e substitui
``reference/temperature_limits.csv``. Execução direta:
``python -m inmet_weather_pipeline.build_temperature_limits``.

Rode com todos os anos em ``data/processed/``: com poucos anos, a maioria das
estações fica sem limite. O cálculo e o motivo de cada escolha estão em
``planning/04-transform-quality.md`` (Q17).
"""

import logging
from pathlib import Path

import polars as pl

from inmet_weather_pipeline.config import DataPaths
from inmet_weather_pipeline.contracts.columns import OBSERVED_AT, STATION_CODE, Col
from inmet_weather_pipeline.logging_config import configure_logging
from inmet_weather_pipeline.monitoring import log_execution
from inmet_weather_pipeline.transform.quality.rules import (
    TEMPERATURE_MIN_HOURS,
    TEMPERATURE_MIN_YEARS,
)
from inmet_weather_pipeline.transform.quality.temperature_limits import (
    TEMPERATURE_LIMITS_SCHEMA,
)


logger = logging.getLogger(__name__)


def build_temperature_limits(processed: Path = DataPaths.processed) -> pl.DataFrame:
    """Calcula o extremo típico de temperatura de cada estação e mês.

    Para cada ano, pega a menor ``temp_min`` e a maior ``temp_max`` do mês, em
    UTC. O extremo típico é a mediana desses valores entre os anos. Só contam os
    meses com ``TEMPERATURE_MIN_HOURS`` horas de ``temp``, e só têm limite os
    pares de estação e mês com ``TEMPERATURE_MIN_YEARS`` anos.

    Args:
        processed: Pasta das saídas do processamento, com ``observations/``.

    Returns:
        Uma linha por estação e mês, em ordem, no esquema
        ``TEMPERATURE_LIMITS_SCHEMA``.

    Raises:
        FileNotFoundError: Se não houver nenhum Parquet de observações.
    """
    pattern = "observations/*/*.parquet"
    if not any(processed.glob(pattern)):
        raise FileNotFoundError(f"Nenhum Parquet de observações em {processed}")

    observed_at = pl.col(OBSERVED_AT)
    monthly = (
        pl.scan_parquet(processed / pattern)
        .group_by(
            STATION_CODE,
            observed_at.dt.year().alias("year"),
            observed_at.dt.month().alias("month"),
        )
        .agg(
            pl.col(Col.temp).count().alias("hours"),
            pl.col(Col.temp_min).min().alias("low"),
            pl.col(Col.temp_max).max().alias("high"),
        )
        .filter(pl.col("hours") >= TEMPERATURE_MIN_HOURS)
        .drop_nulls(["low", "high"])
    )
    return (
        monthly.group_by(STATION_CODE, "month")
        .agg(
            pl.len().alias("years"),
            pl.col("low").median(),
            pl.col("high").median(),
        )
        .filter(pl.col("years") >= TEMPERATURE_MIN_YEARS)
        .sort(STATION_CODE, "month")
        .cast(dict(TEMPERATURE_LIMITS_SCHEMA))
        .collect(engine="streaming")
    )


def write_temperature_limits(
    limits: pl.DataFrame, path: Path = DataPaths.temperature_limits
) -> None:
    """Grava a tabela em CSV, com duas casas decimais, e cria a pasta se preciso.

    Args:
        limits: Tabela no esquema ``TEMPERATURE_LIMITS_SCHEMA``.
        path: Caminho do CSV, substituído se já existir.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    limits.write_csv(path, float_precision=2)


def main() -> None:
    """Gera a tabela a partir das observações processadas."""
    with log_execution("temperature_limits"):
        limits = build_temperature_limits()
        write_temperature_limits(limits)
        logger.info(
            "Limites de temperatura gerados | estacoes=%d | linhas=%d"
            " | max_anos=%d | destino=%s",
            limits[STATION_CODE].n_unique(),
            limits.height,
            limits["years"].max() or 0,
            DataPaths.temperature_limits,
        )


if __name__ == "__main__":
    configure_logging(name="temperature_limits")
    main()
