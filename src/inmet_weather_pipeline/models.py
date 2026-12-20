"""Contratos de dados entre as camadas do pipeline e esquema de saída da Transform."""

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl

from .utils.column_names import Col

@dataclass(slots=True)
class InmetFileRecord:
    """Conteúdo bruto de um CSV anual do INMET aceito pela extração.

    Todos os valores permanecem como texto, na ordem e com as repetições do
    arquivo original. A interpretação de tipos, unidades e valores ausentes é
    responsabilidade da etapa de transformação.

    Attributes:
        file_id: Código da estação e ano final extraídos do nome do arquivo,
            como ``"A620_2024"``. Dois arquivos da mesma estação e ano
            compartilham o mesmo valor; use ``path`` para distingui-los.
        path: Caminho do CSV de origem.
        metadata: Os oito registros de metadados (linhas 1 a 8), na ordem do
            arquivo.
        header: Os 20 campos do cabeçalho das observações (linha 9). O último
            pode ser um rótulo vazio.
        rows: Observações na ordem do arquivo, cada uma com um campo por
            elemento do cabeçalho.
    """

    file_id: str
    path: Path
    metadata: list[list[str]]
    header: list[str]
    rows: list[list[str]]
    

@dataclass(slots=True)
class StationMetadata:
    """Metadados tipados da estação, um registro por arquivo.

    A mesma estação aparece uma vez por arquivo (código + ano), sem
    deduplicação: coordenadas, altitude e nome mudam entre os anos. Um campo
    numérico ou de data que não converte fica ``None`` e é registrado no log
    pela Transform, sem rejeitar o arquivo.

    Attributes:
        station_code: Código da estação tirado do ``file_id``, como ``"A001"``.
            É o mesmo valor da coluna ``station_code`` das observações.
        region: Sigla da região (linha 1), como ``"CO"``.
        uf: Sigla da unidade federativa (linha 2), como ``"DF"``.
        name: Nome da estação (linha 3), como ``"BRASILIA"``.
        latitude: Latitude em graus decimais (linha 5).
        longitude: Longitude em graus decimais (linha 6).
        altitude: Altitude em metros (linha 7).
        founded_on: Data de fundação (linha 8).
    """

    station_code: str
    region: str
    uf: str
    name: str
    latitude: float | None
    longitude: float | None
    altitude: float | None
    founded_on: date | None


@dataclass(slots=True)
class TransformedFile:
    """Resultado da Transform de um CSV aceito.

    Attributes:
        file_id: Identificador copiado do ``InmetFileRecord``, como
            ``"A001_2024"``.
        path: Caminho do CSV de origem.
        metadata: Metadados tipados da estação.
        data: Observações tipadas, no esquema de ``OUTPUT_SCHEMA``.
    """

    file_id: str
    path: Path
    metadata: StationMetadata
    data: pl.DataFrame


# Nomes e tipos das colunas de saída da Transform: contrato com o Parquet e o Load.
# ``station_code`` e ``observed_at`` formam a chave natural da observação.
OUTPUT_SCHEMA = pl.Schema({
    "station_code": pl.String,
    "observed_at": pl.Datetime(time_zone="UTC"),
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
