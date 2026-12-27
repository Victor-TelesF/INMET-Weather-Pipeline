"""Esquema de saída da Transform: nomes, tipos e ordem das colunas."""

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
