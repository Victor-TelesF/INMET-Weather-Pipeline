"""Leitura da tabela de limites de temperatura por estação e mês.

A tabela guarda o extremo típico de cada mês, calculado do histórico da própria
estação. Fica versionada no git, em ``reference/temperature_limits.csv``, para
que todos os anos e todas as máquinas usem os mesmos limites. Quem a gera é o
comando ``build_temperature_limits.py``. O cálculo e o motivo de cada escolha
estão em ``planning/04-transform-quality.md`` (Q17).
"""

from pathlib import Path

import polars as pl

from inmet_weather_pipeline.config import DataPaths
from inmet_weather_pipeline.contracts.columns import STATION_CODE


# Limites de temperatura: extremo típico de cada estação e mês (1 a 12, em UTC) e
# quantos anos de histórico entraram no cálculo.
TEMPERATURE_LIMITS_SCHEMA = pl.Schema({
    STATION_CODE: pl.String,
    "month": pl.Int8,
    "years": pl.Int16,
    "low": pl.Float32,
    "high": pl.Float32,
})


def read_temperature_limits(
    path: Path = DataPaths.temperature_limits,
) -> pl.DataFrame:
    """Lê a tabela e aplica a folga dos meses vizinhos.

    O limite de cada mês passa a ser o mais folgado entre ele, o anterior e o
    seguinte, para não marcar uma frente fria na virada da estação. Dezembro e
    janeiro são vizinhos. Um mês que não está na tabela continua sem limite.

    Args:
        path: Caminho do CSV gerado por ``build_temperature_limits.py``.

    Returns:
        A tabela pronta para o ``QualityChecker``, no mesmo esquema do CSV.

    Raises:
        FileNotFoundError: Se o CSV não existir.
        polars.exceptions.PolarsError: Se faltar coluna ou um valor não converter.
    """
    names = list(TEMPERATURE_LIMITS_SCHEMA)
    limits = pl.read_csv(
        path, schema_overrides=dict(TEMPERATURE_LIMITS_SCHEMA)
    ).select(names)

    # Leva o limite de cada mês para o anterior (11), o próprio (12) e o seguinte.
    spread = pl.concat(
        limits.select(
            STATION_CODE,
            (pl.col("month") - 1 + shift) % 12 + 1,
            "low",
            "high",
        )
        for shift in (11, 12, 13)
    )
    widened = spread.group_by(STATION_CODE, "month").agg(
        pl.col("low").min(), pl.col("high").max()
    )
    return (
        limits.drop("low", "high")
        .join(
            widened,
            on=[STATION_CODE, "month"],
            how="inner",
            validate="1:1",
            maintain_order="left",
        )
        .select(names)
    )
