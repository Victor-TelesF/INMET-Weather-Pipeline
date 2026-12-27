"""Processamento dos CSVs já baixados: Extract, Transform, qualidade e Parquet.

Não acessa a rede. Execução direta:
``python -m inmet_weather_pipeline.process [ano ...]``. Sem anos, processa
todas as pastas de ano existentes.
"""

import argparse
import logging
from pathlib import Path
from time import perf_counter, process_time

from inmet_weather_pipeline.config import DataPaths
from inmet_weather_pipeline.extract.extractor import InmetExtractor
from inmet_weather_pipeline.logging_config import configure_logging
from inmet_weather_pipeline.monitoring import log_execution, peak_ram
from inmet_weather_pipeline.transform.parquet_writer import ParquetWriter
from inmet_weather_pipeline.transform.quality.checker import QualityChecker
from inmet_weather_pipeline.transform.quality.temperature_limits import (
    read_temperature_limits,
)
from inmet_weather_pipeline.transform.transformer import InmetTransformer


logger = logging.getLogger(__name__)


def find_years(source: Path) -> list[int]:
    """Lista, em ordem, os anos que têm pasta em ``source``.

    Args:
        source: Raiz dos CSVs brutos, com uma subpasta por ano.

    Raises:
        FileNotFoundError: Se ``source`` não existir.
    """
    return sorted(
        int(path.name)
        for path in source.iterdir()
        if path.is_dir() and path.name.isdecimal()
    )


def process_year(
    year: int,
    source: Path = DataPaths.inmet,
    destination: Path = DataPaths.processed,
    temperature_limits: Path = DataPaths.temperature_limits,
) -> list[Path]:
    """Processa um ano, do CSV ao Parquet, um arquivo por vez.

    Os Parquets já existentes dos mesmos arquivos são substituídos. Ao fim,
    registra um resumo INFO do ano: arquivos gravados, tempo total, CPU,
    ``uso_cpu`` (100% equivale a um núcleo) e o pico de RAM desde o início do
    processo.

    Args:
        year: Ano a processar.
        source: Raiz dos CSVs brutos, com uma subpasta por ano.
        destination: Pasta raiz das saídas.
        temperature_limits: CSV dos limites de temperatura por estação e mês.

    Returns:
        Caminhos dos Parquets de observações gravados.

    Raises:
        FileNotFoundError: Se a pasta do ano ou o CSV dos limites não existir.
        NoInmetFilesFoundError: Se a pasta do ano não tiver nenhum CSV.
    """
    start = perf_counter()
    cpu_start = process_time()

    records = InmetExtractor(year, source).iter_file_records()
    transformed = InmetTransformer(records).iter_transformed_files()
    checker = QualityChecker(read_temperature_limits(temperature_limits))
    checked = checker.iter_checked_files(transformed)
    paths = ParquetWriter(checked, destination).write_all()

    elapsed = perf_counter() - start
    cpu = process_time() - cpu_start
    logger.info(
        "Ano processado | ano=%d | arquivos=%d | tempo=%.1fs | cpu=%.1fs"
        " | uso_cpu=%.0f%% | pico_ram=%s",
        year,
        len(paths),
        elapsed,
        cpu,
        100 * cpu / elapsed,
        peak_ram(),
    )
    return paths


def main() -> None:
    """Processa os anos da linha de comando ou, sem eles, todos os baixados."""
    parser = argparse.ArgumentParser(
        prog="python -m inmet_weather_pipeline.process",
        description="Processa os CSVs já baixados do INMET e grava em Parquet.",
    )
    parser.add_argument(
        "years",
        metavar="ano",
        type=int,
        nargs="*",
        help="anos a processar; sem nenhum, todos os que têm pasta",
    )
    years = parser.parse_args().years

    with log_execution("process", years=len(years) or None):
        years = years or find_years(DataPaths.inmet)
        if not years:
            logger.warning("Nenhum ano para processar | origem=%s", DataPaths.inmet)

        for year in years:
            process_year(year)


if __name__ == "__main__":
    configure_logging(name="process")
    main()
