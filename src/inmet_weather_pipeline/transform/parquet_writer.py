"""Gravação das observações e dos metadados da estação em Parquet.

Fim da etapa Transform e fronteira com o Load. Saídas, dentro da pasta de
destino (``data/processed/`` por padrão):

- ``observations/<ano>/<nome do CSV>.parquet``: observações de um arquivo, no
  esquema ``OUTPUT_SCHEMA``.
- ``station_metadata/<ano>.parquet``: metadados e caminho de origem de todos
  os arquivos do lote, uma linha por arquivo, no esquema
  ``STATION_METADATA_SCHEMA``.

A coluna ``file_id`` liga as duas saídas. A quarentena das linhas rejeitadas
depende da etapa de qualidade, que ainda não existe.
"""

import logging
from collections.abc import Iterator
from dataclasses import asdict
from pathlib import Path
from time import perf_counter, process_time

import polars as pl

from inmet_weather_pipeline.config import DataPaths
from inmet_weather_pipeline.contracts.records import StationMetadata, TransformedFile
from inmet_weather_pipeline.contracts.schema import STATION_METADATA_SCHEMA


logger = logging.getLogger(__name__)


class ParquetWriter:
    """Grava em Parquet os arquivos entregues pela Transform.

    Consome um ``TransformedFile`` por vez. As observações são gravadas na
    hora; os metadados são acumulados e gravados juntos ao fim do lote. Todos
    os arquivos do lote devem ser do mesmo ano.
    """

    def __init__(
        self,
        files: Iterator[TransformedFile],
        destination: Path = DataPaths.processed,
    ) -> None:
        """Guarda o iterador e o destino, sem consumir nem criar pastas.

        Args:
            files: Arquivos entregues pela Transform.
            destination: Pasta raiz das saídas.
        """
        self._files = files
        self._destination = destination

    def write_all(self) -> list[Path]:
        """Grava o lote inteiro e registra um resumo INFO ao final.

        O resumo traz arquivos, linhas e o tempo e a CPU da própria gravação,
        sem contar a Transform. A CPU soma todas as threads, então pode passar
        do tempo.

        Um lote vazio gera só um aviso. Uma falha de gravação interrompe o
        lote: os Parquets já gravados ficam no disco, sem a tabela de
        metadados e sem resumo.

        Returns:
            Caminhos dos Parquets de observações, na ordem recebida.

        Raises:
            OSError: Se o sistema impedir a gravação.
            polars.exceptions.PolarsError: Se o Polars falhar ao gravar.
        """
        written_paths: list[Path] = []
        metadata_frames: list[pl.DataFrame] = []
        metadata_path: Path | None = None
        row_count = 0
        elapsed = cpu = 0.0

        for file in self._files:
            start = perf_counter()
            cpu_start = process_time()
            observations_path = self._observations_path(file)
            self._write_atomic(file.data, observations_path)

            written_paths.append(observations_path)
            row_count += file.data.height

            metadata_path = self._station_metadata_path(file)
            metadata_frames.append(
                self._station_metadata_frame(file.file_id, file.metadata, file.path)
            )
            elapsed += perf_counter() - start
            cpu += process_time() - cpu_start

        if metadata_path is None:
            logger.warning(
                "Nenhum arquivo para gravar | destino=%s", self._destination
            )
            return written_paths

        start = perf_counter()
        cpu_start = process_time()
        self._write_atomic(pl.concat(metadata_frames), metadata_path)
        elapsed += perf_counter() - start
        cpu += process_time() - cpu_start

        logger.info(
            "Gravação concluída | arquivos=%d | linhas=%d | tempo=%.1fs | cpu=%.1fs",
            len(written_paths),
            row_count,
            elapsed,
            cpu,
        )
        return written_paths

    def _observations_path(self, file: TransformedFile) -> Path:
        """Calcula o caminho do Parquet de observações de um arquivo.

        Usa o nome do CSV, e não o ``file_id``, para que dois CSVs da mesma
        estação e ano não se sobrescrevam.
        """
        folder = self._destination / "observations" / self._file_year(file)
        return folder / f"{file.path.stem}.parquet"

    def _station_metadata_path(self, file: TransformedFile) -> Path:
        """Calcula o caminho do Parquet de metadados do ano do arquivo."""
        folder = self._destination / "station_metadata"
        return folder / f"{self._file_year(file)}.parquet"

    @staticmethod
    def _file_year(file: TransformedFile) -> str:
        """Extrai o ano do ``file_id``: ``"A001_2024"`` vira ``"2024"``."""
        return file.file_id.split("_")[1]

    def _station_metadata_frame(
        self, file_id: str, metadata: StationMetadata, source_path: Path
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
            "file_id": file_id,
            "source_path": str(source_path),
        }
        return pl.DataFrame(row, schema=STATION_METADATA_SCHEMA)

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
