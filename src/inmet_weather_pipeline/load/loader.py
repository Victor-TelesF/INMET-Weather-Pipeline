"""Carga dos Parquets de um ano nas tabelas ``core`` do PostgreSQL."""

import logging
from pathlib import Path
from time import perf_counter

import polars as pl
import psycopg
from psycopg import sql

from inmet_weather_pipeline.config import DataPaths
from inmet_weather_pipeline.contracts.columns import FILE_ID, STATION_CODE


logger = logging.getLogger(__name__)

SQL_DIR = Path(__file__).parent/"sql"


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
        anteriores continuam no banco e os seguintes não são tentados. Ao fim,
        registra um resumo INFO do ano.

        Args:
            year: Ano a carregar.

        Returns:
            Quantidade de observações carregadas.

        Raises:
            FileNotFoundError: Se faltar algum Parquet do ano.
            ValueError: Se dois Parquets do ano tiverem o mesmo ``file_id``.
            psycopg.Error: Se o banco recusar a carga.
        """
        start = perf_counter()

        paths = self._observation_paths(year)
        metadata = self._read_year_table("station_metadata", year)
        quarantine = self._read_year_table("quarantine", year)
        suspects = self._read_year_table("suspects", year)

        with self._conn.transaction():
            self._upsert_stations(metadata)
            self._upsert_source_files(metadata)

        row_count = 0
        for file_id, path in paths.items():
            try:
                observations = pl.read_parquet(path)
                self._replace_file(
                    observations,
                    quarantine.filter(pl.col(FILE_ID) == file_id),
                    suspects.filter(pl.col(FILE_ID) == file_id),
                )
            except (OSError, pl.exceptions.PolarsError, psycopg.Error) as error:
                logger.error(
                    "Falha na carga | arquivo=%s | erro=%s | motivo=%s",
                    path,
                    type(error).__name__,
                    error,
                )
                raise
            row_count += observations.height

        logger.info(
            "Carga concluída | ano=%d | arquivos=%d | linhas=%d | tempo=%.1fs",
            year,
            len(paths),
            row_count,
            perf_counter() - start,
        )
        return row_count

    def _observation_paths(self, year: int) -> dict[str, Path]:
        """Associa cada ``file_id`` do ano ao seu Parquet de observações.

        Dois Parquets com o mesmo ``file_id`` são recusados antes de qualquer
        gravação, porque o segundo substituiria o primeiro no banco sem aviso.

        Args:
            year: Ano a carregar.

        Raises:
            FileNotFoundError: Se o ano não tiver nenhum Parquet.
            ValueError: Se um ``file_id`` se repetir.
        """
        folder = self._source/"observations"/str(year)
        paths: dict[str, Path] = {}

        # Só ``*.parquet``: uma gravação interrompida pode deixar um ``.tmp``.
        for path in sorted(folder.glob("*.parquet")):
            file_id = pl.read_parquet(path, columns=[FILE_ID], n_rows=1).item()
            if file_id in paths:
                raise ValueError(
                    f"Dois Parquets com o file_id {file_id}: {paths[file_id]} e {path}"
                )
            paths[file_id] = path

        if not paths:
            raise FileNotFoundError(f"Nenhum Parquet de observações em {folder}")
        return paths

    def _read_year_table(self, name: str, year: int) -> pl.DataFrame:
        """Lê uma tabela do ano, como ``quarantine/2024.parquet``."""
        return pl.read_parquet(self._source/name/f"{year}.parquet")

    def _upsert_stations(self, metadata: pl.DataFrame) -> None:
        """Insere ou atualiza ``core.stations``.

        Uma estação só é atualizada se ``core.source_files`` não tiver um ano
        maior para ela. Precisa rodar antes de ``_upsert_source_files``.

        Args:
            metadata: Metadados do ano, no esquema ``STATION_METADATA_SCHEMA``.
        """
        self._upsert("upsert_stations.sql", metadata)

    def _upsert_source_files(self, metadata: pl.DataFrame) -> None:
        """Insere ou atualiza ``core.source_files``, uma linha por CSV.

        Args:
            metadata: Metadados do ano, no esquema ``STATION_METADATA_SCHEMA``.
        """
        self._upsert("upsert_source_files.sql", metadata)

    def _upsert(self, filename: str, metadata: pl.DataFrame) -> None:
        """Executa um arquivo de ``sql/`` uma vez por linha dos metadados.

        Cada coluna vira um parâmetro com o mesmo nome, e ``year`` sai do
        ``file_id``. O psycopg ignora as colunas que o SQL não usa.

        Args:
            filename: Nome do arquivo SQL.
            metadata: Metadados do ano, no esquema ``STATION_METADATA_SCHEMA``.
        """
        rows = metadata.with_columns(
            year=pl.col(FILE_ID).str.split("_").list.get(1).cast(pl.Int16)
        ).to_dicts()

        with self._conn.cursor() as cur:
            cur.executemany((SQL_DIR/filename).read_bytes(), rows)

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
        station_code = observations.item(0, STATION_CODE)
        file_id = observations.item(0, FILE_ID)

        with self._conn.transaction():
            self._conn.execute(
                "DELETE FROM core.observations WHERE station_code = %s AND file_id = %s",
                (station_code, file_id),
            )
            self._conn.execute(
                "DELETE FROM core.quarantine WHERE file_id = %s", (file_id,)
            )
            self._conn.execute(
                "DELETE FROM core.suspects WHERE file_id = %s", (file_id,)
            )

            self._copy("observations", observations)
            self._copy("quarantine", quarantine)
            self._copy("suspects", suspects)

    def _copy(self, table: str, frame: pl.DataFrame) -> None:
        """Envia um DataFrame a uma tabela com ``COPY``, em CSV.

        O comando lista as colunas de ``frame``, porque a ordem no Parquet é
        diferente da ordem na tabela.

        Args:
            table: Nome da tabela, sem o schema ``core``.
            frame: Linhas a enviar. Sem nenhuma linha, nada é copiado.
        """
        query = sql.SQL("COPY {} ({}) FROM STDIN (FORMAT csv)").format(
            sql.Identifier("core", table),
            sql.SQL(", ").join(map(sql.Identifier, frame.columns)),
        )
        with self._conn.cursor() as cur, cur.copy(query) as copy:
            copy.write(frame.write_csv(include_header=False))
