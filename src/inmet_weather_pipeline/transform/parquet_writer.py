"""Gravação das observações, dos metadados e dos registros da qualidade em Parquet.

Fim da etapa Transform e fronteira com o Load. Saídas, dentro da pasta de
destino (``data/processed/`` por padrão):

- ``observations/<ano>/<nome do CSV>.parquet``: observações de um arquivo, no
  esquema ``OUTPUT_SCHEMA``.
- ``station_metadata/<ano>.parquet``: metadados e caminho de origem de todos
  os arquivos do lote, uma linha por arquivo, no esquema
  ``STATION_METADATA_SCHEMA``.
- ``quarantine/<ano>.parquet`` e ``suspects/<ano>.parquet``: valores anulados e
  valores suspeitos do lote, no esquema ``QUALITY_RECORD_SCHEMA``. São gravados
  mesmo sem nenhuma linha, para substituir o resultado anterior do ano.

A coluna ``file_id`` liga as saídas.
"""

import logging
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from time import perf_counter, process_time

import polars as pl

from inmet_weather_pipeline.config import DataPaths
from inmet_weather_pipeline.contracts.columns import FILE_ID
from inmet_weather_pipeline.contracts.records import (
    CheckedFile,
    StationMetadata,
    file_id_year,
)
from inmet_weather_pipeline.contracts.schema import STATION_METADATA_SCHEMA


logger = logging.getLogger(__name__)


@dataclass(slots=True)
class WriteStats:
    """Contagens da gravação, que podem ser somadas entre processos.

    Attributes:
        files: Parquets de observações gravados.
        rows: Observações gravadas.
        elapsed: Segundos da própria gravação.
        cpu: Segundos de CPU da própria gravação.
    """

    files: int = 0
    rows: int = 0
    elapsed: float = 0.0
    cpu: float = 0.0

    def merge(self, other: "WriteStats") -> None:
        """Soma as contagens de outro grupo."""
        self.files += other.files
        self.rows += other.rows
        self.elapsed += other.elapsed
        self.cpu += other.cpu


@dataclass(slots=True)
class YearTables:
    """Partes das tabelas do ano, na ordem dos arquivos.

    Attributes:
        year: Ano dos arquivos; ``None`` enquanto não houver nenhum.
        station_metadata: Uma tabela de uma linha por arquivo.
        quarantine: Valores anulados de cada arquivo.
        suspects: Valores suspeitos de cada arquivo.
    """

    year: str | None = None
    station_metadata: list[pl.DataFrame] = field(default_factory=list)
    quarantine: list[pl.DataFrame] = field(default_factory=list)
    suspects: list[pl.DataFrame] = field(default_factory=list)

    def add(self, file: CheckedFile) -> None:
        """Acrescenta os metadados e os registros da qualidade de um arquivo."""
        self.year = file_id_year(file.file_id)
        self.station_metadata.append(
            _station_metadata_frame(file.file_id, file.metadata, file.path)
        )
        self.quarantine.append(file.quarantine)
        self.suspects.append(file.suspects)

    def merge(self, other: "YearTables") -> None:
        """Acrescenta as partes de outro grupo depois das atuais."""
        self.year = other.year or self.year
        self.station_metadata += other.station_metadata
        self.quarantine += other.quarantine
        self.suspects += other.suspects


def _station_metadata_frame(
    file_id: str, metadata: StationMetadata, source_path: Path
) -> pl.DataFrame:
    """Monta a linha de metadados de um arquivo.

    Args:
        file_id: Identificador do arquivo, como ``"A001_2024"``.
        metadata: Metadados tipados da estação.
        source_path: Caminho do CSV de origem, gravado como recebido.

    Returns:
        DataFrame de uma linha, no esquema ``STATION_METADATA_SCHEMA``.
    """
    row = asdict(metadata) | {
        FILE_ID: file_id,
        "source_path": str(source_path),
    }
    return pl.DataFrame(row, schema=STATION_METADATA_SCHEMA)


class ParquetWriter:
    """Grava em Parquet os arquivos entregues pela qualidade.

    ``write_all`` consome um ``CheckedFile`` por vez. As observações são gravadas
    na hora; os metadados, a quarentena e os suspeitos são acumulados e gravados
    ao fim do lote. Todos os arquivos do lote devem ser do mesmo ano.

    Quando o ano é dividido entre processos, cada um chama só
    ``write_observations``, e o principal chama ``write_year_tables`` uma vez.
    """

    def __init__(
        self,
        files: Iterable[CheckedFile] = (),
        destination: Path = DataPaths.processed,
    ) -> None:
        """Guarda os arquivos e o destino, sem consumir nem criar pastas.

        Args:
            files: Arquivos entregues pela qualidade, usados por ``write_all``.
            destination: Pasta raiz das saídas.
        """
        self._files = files
        self._destination = destination
        self.stats = WriteStats()

    def write_all(self) -> list[Path]:
        """Grava o lote inteiro e registra um resumo INFO ao final.

        Um lote vazio gera só um aviso. Uma falha de gravação interrompe o
        lote: os Parquets já gravados ficam no disco, sem resumo e sem as
        tabelas do ano que ainda não tinham sido gravadas.

        Returns:
            Caminhos dos Parquets de observações, na ordem recebida.

        Raises:
            OSError: Se o sistema impedir a gravação.
            polars.exceptions.PolarsError: Se o Polars falhar ao gravar.
        """
        self.stats = WriteStats()
        written_paths: list[Path] = []
        tables = YearTables()

        for file in self._files:
            written_paths.append(self.write_observations(file))
            tables.add(file)

        self.write_year_tables(tables)
        return written_paths

    def write_observations(self, file: CheckedFile) -> Path:
        """Grava as observações de um arquivo e atualiza ``stats``.

        Args:
            file: Arquivo entregue pela qualidade.

        Returns:
            Caminho do Parquet gravado.

        Raises:
            OSError: Se o sistema impedir a gravação.
            polars.exceptions.PolarsError: Se o Polars falhar ao gravar.
        """
        start = perf_counter()
        cpu_start = process_time()
        path = self._observations_path(file)
        self._write_atomic(file.data, path)

        self.stats.files += 1
        self.stats.rows += file.data.height
        self.stats.elapsed += perf_counter() - start
        self.stats.cpu += process_time() - cpu_start
        return path

    def write_year_tables(self, tables: YearTables) -> None:
        """Grava metadados, quarentena e suspeitos do ano e registra o resumo.

        O resumo INFO usa ``stats`` e traz arquivos, linhas e o tempo e a CPU
        da própria gravação, sem contar as etapas anteriores. A CPU soma todas
        as threads, então pode passar do tempo. Sem nenhum arquivo, gera só um
        aviso.

        Args:
            tables: Partes de todos os arquivos do ano.

        Raises:
            OSError: Se o sistema impedir a gravação.
            polars.exceptions.PolarsError: Se o Polars falhar ao gravar.
        """
        if tables.year is None:
            logger.warning(
                "Nenhum arquivo para gravar | destino=%s", self._destination
            )
            return

        start = perf_counter()
        cpu_start = process_time()
        for name, frames in (
            ("station_metadata", tables.station_metadata),
            ("quarantine", tables.quarantine),
            ("suspects", tables.suspects),
        ):
            self._write_atomic(
                pl.concat(frames), self._year_table_path(name, tables.year)
            )
        self.stats.elapsed += perf_counter() - start
        self.stats.cpu += process_time() - cpu_start

        logger.info(
            "Gravação concluída | arquivos=%d | linhas=%d | tempo=%.1fs | cpu=%.1fs",
            self.stats.files,
            self.stats.rows,
            self.stats.elapsed,
            self.stats.cpu,
        )

    def _observations_path(self, file: CheckedFile) -> Path:
        """Calcula o caminho do Parquet de observações de um arquivo.

        Usa o nome do CSV, e não o ``file_id``, para que dois CSVs da mesma
        estação e ano não se sobrescrevam.
        """
        folder = self._destination / "observations" / file_id_year(file.file_id)
        return folder / f"{file.path.stem}.parquet"

    def _year_table_path(self, name: str, year: str) -> Path:
        """Calcula o caminho de uma tabela do ano, como ``quarantine/2024.parquet``."""
        return self._destination / name / f"{year}.parquet"

    def _write_atomic(self, df: pl.DataFrame, target: Path) -> None:
        """Grava num arquivo temporário e renomeia só no fim.

        Uma falha no meio não deixa Parquet incompleto com o nome final. Cria
        a pasta de destino se preciso. A falha é registrada com o caminho e o
        motivo, e a exceção original é relançada.

        Args:
            df: Dados a gravar.
            target: Caminho final do Parquet.
        """
        temp_path = target.with_suffix(".parquet.tmp")

        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            df.write_parquet(temp_path)
            temp_path.replace(target)
        except (OSError, pl.exceptions.PolarsError) as error:
            logger.error(
                "Falha na gravação | arquivo=%s | erro=%s | motivo=%s",
                target,
                type(error).__name__,
                error,
            )
            raise
