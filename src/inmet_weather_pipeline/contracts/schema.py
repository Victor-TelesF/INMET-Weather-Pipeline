"""Esquemas das tabelas gravadas e nomes das regras da qualidade."""

from enum import StrEnum

import polars as pl

from inmet_weather_pipeline.contracts.columns import (
    FILE_ID,
    OBSERVED_AT,
    STATION_CODE,
    Col,
)


# Nomes e tipos das colunas de saída da Transform: contrato com o Parquet e o Load.
# ``station_code`` e ``observed_at`` formam a chave natural da observação.
OUTPUT_SCHEMA = pl.Schema({
    STATION_CODE: pl.String,
    FILE_ID: pl.String,
    OBSERVED_AT: pl.Datetime(time_zone="UTC"),
    Col.dew_point_max: pl.Float32,
    Col.dew_point_min: pl.Float32,
    Col.dew_point: pl.Float32,
    Col.humidity_max: pl.Int16,
    Col.humidity_min: pl.Int16,
    Col.humidity: pl.Int16,
    Col.precip: pl.Float32,
    Col.pressure_max: pl.Float32,
    Col.pressure_min: pl.Float32,
    Col.pressure: pl.Float32,
    Col.radiation: pl.Float32,
    Col.temp_max: pl.Float32,
    Col.temp_min: pl.Float32,
    Col.temp: pl.Float32,
    Col.wind_dir: pl.Int16,
    Col.wind_speed: pl.Float32,
    Col.wind_gust: pl.Float32,
    
})

STATION_METADATA_SCHEMA = pl.Schema({
    STATION_CODE: pl.String,
    "region": pl.String,
    "uf": pl.String,
    "name": pl.String,
    "latitude": pl.Float64,
    "longitude": pl.Float64,
    "altitude": pl.Float64,
    "founded_on": pl.Date,
    FILE_ID: pl.String,
    "source_path": pl.String,
})


class Rule(StrEnum):
    """Nomes das regras, gravados na coluna ``rule`` dos registros da qualidade.

    Os limites e margens citados ficam em ``transform/quality/rules.py``.

    Attributes:
        out_of_range: Valor fora da faixa de ``LIMITS`` (quarentena).
        radiation_scale: Radiação em período fora de escala (quarentena).
        gust_isolated_peak: Rajada forte sem chuva e com vizinhas fracas
            (suspeito).
        gust_extreme: Rajada acima de ``GUST_EXTREME`` (suspeito).
        min_above_max: Mínima maior que a máxima na mesma hora (suspeito).
        gust_below_wind: Rajada menor que o vento médio na mesma hora
            (suspeito).
        temp_outlier: Temperatura fora do extremo típico da estação no mês em
            mais de ``TEMPERATURE_MARGIN`` (suspeito).
    """

    out_of_range = "out_of_range"
    radiation_scale = "radiation_scale"
    gust_isolated_peak = "gust_isolated_peak"
    gust_extreme = "gust_extreme"
    min_above_max = "min_above_max"
    gust_below_wind = "gust_below_wind"
    temp_outlier = "temp_outlier"


# Registros da qualidade: o mesmo esquema na quarentena e nos suspeitos, com uma
# linha por valor e regra. ``value`` guarda também as medições Int16.
QUALITY_RECORD_SCHEMA = pl.Schema({
    FILE_ID: pl.String,
    OBSERVED_AT: pl.Datetime(time_zone="UTC"),
    "variable": pl.String,
    "value": pl.Float32,
    "rule": pl.String,
})
