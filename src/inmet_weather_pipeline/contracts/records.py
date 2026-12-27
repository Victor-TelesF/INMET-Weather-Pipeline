"""Registros que trafegam entre as camadas do pipeline e formato do ``file_id``."""

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl


def build_file_id(station_code: str, year: int) -> str:
    """Monta o ``file_id``: ``"A620"`` e 2024 viram ``"A620_2024"``."""
    return f"{station_code}_{year}"


def file_id_station(file_id: str) -> str:
    """Extrai o código da estação: ``"A620_2024"`` vira ``"A620"``."""
    return file_id.split("_", 1)[0]


def file_id_year(file_id: str) -> str:
    """Extrai o ano, como texto: ``"A620_2024"`` vira ``"2024"``."""
    return file_id.split("_")[1]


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


@dataclass(slots=True)
class CheckedFile:
    """Resultado da qualidade de um arquivo, pronto para a gravação.

    Attributes:
        file_id: Identificador copiado do ``TransformedFile``, como
            ``"A001_2024"``.
        path: Caminho do CSV de origem.
        metadata: Metadados tipados da estação.
        data: Observações com os valores impossíveis anulados, no esquema de
            ``OUTPUT_SCHEMA``.
        quarantine: Valores anulados, no esquema de ``QUALITY_RECORD_SCHEMA``.
        suspects: Valores suspeitos, no esquema de ``QUALITY_RECORD_SCHEMA``.
    """

    file_id: str
    path: Path
    metadata: StationMetadata
    data: pl.DataFrame
    quarantine: pl.DataFrame
    suspects: pl.DataFrame
