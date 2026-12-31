"""Carga dos Parquets de um ano nas tabelas ``core`` do PostgreSQL.

Esqueleto: os métodos ainda não foram implementados.
"""

import logging
from pathlib import Path

import polars as pl
import psycopg

from inmet_weather_pipeline.config import DataPaths


logger = logging.getLogger(__name__)


class PostgresLoader:
    """Carrega os Parquets de ``data/processed/`` no PostgreSQL, um ano por vez.

    Repetir a carga de um ano não duplica linhas. As tabelas precisam existir:
    são criadas pelo ``migrate``.
    """

    def __init__(
        self,
        conn: psycopg.Connection,
        source: Path = DataPaths.processed,
    ) -> None:
        """Guarda a conexão e a origem, sem ler arquivos nem consultar o banco.

        Args:
            conn: Conexão aberta com ``autocommit=True``. Quem cria a conexão
                também a fecha.
            source: Pasta raiz dos Parquets.
        """
        self._conn = conn
        self._source = source

    def load_year(self, year: int) -> int:
        """Carrega um ano: estações, arquivos de origem e observações.

        Cada arquivo de observações tem a própria transação, com a quarentena e
        os suspeitos dele. A primeira falha interrompe a carga: os arquivos
        anteriores continuam no banco e os seguintes não são tentados.

        Args:
            year: Ano a carregar.

        Returns:
            Quantidade de observações carregadas.
        """
        raise NotImplementedError

    def _upsert_stations(self, metadata: pl.DataFrame) -> None:
        """Insere ou atualiza ``core.stations``.

        Uma estação só é atualizada se ``core.source_files`` não tiver um ano
        maior para ela. Precisa rodar antes de ``_upsert_source_files``.

        Args:
            metadata: Metadados do ano, no esquema ``STATION_METADATA_SCHEMA``.
        """

        raise NotImplementedError
    
    def _upsert_source_files(self, metadata: pl.DataFrame) -> None:
        """Insere ou atualiza ``core.source_files``, uma linha por CSV.

        Args:
            metadata: Metadados do ano, no esquema ``STATION_METADATA_SCHEMA``.
                A coluna ``year`` da tabela sai do ``file_id``.
        """
        raise NotImplementedError

    def _replace_file(
        self,
        observations: pl.DataFrame,
        quarantine: pl.DataFrame,
        suspects: pl.DataFrame,
    ) -> None:
        """Troca, numa transação, todas as linhas de um arquivo nas três tabelas.

        Apaga as linhas antigas e copia as novas. Em ``core.observations``, o
        ``DELETE`` filtra por ``station_code`` e ``file_id``, para usar a chave
        primária.

        Args:
            observations: Observações do arquivo, no esquema ``OUTPUT_SCHEMA``.
            quarantine: Valores anulados desse mesmo arquivo.
            suspects: Valores suspeitos desse mesmo arquivo.
        """
        raise NotImplementedError

    def _copy(self, table: str, frame: pl.DataFrame) -> None:
        """Envia um DataFrame a uma tabela com ``COPY``, em CSV.

        O comando lista as colunas de ``frame``, porque a ordem no Parquet é
        diferente da ordem na tabela.

        Args:
            table: Nome da tabela com o schema, como ``"core.observations"``.
            frame: Linhas a enviar.
        """
        raise NotImplementedError
