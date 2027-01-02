"""Processamento dos CSVs já baixados: Extract, Transform, qualidade e Parquet.

Não acessa a rede. Execução direta:
``python -m inmet_weather_pipeline.process [--workers N] [ano ...]``. Sem anos,
processa todas as pastas de ano existentes.

Cada ano é dividido em grupos de ``BATCH_SIZE`` arquivos, distribuídos entre
processos. Dentro de cada processo, só um arquivo por vez fica na memória. Um
script que chame ``process_year`` precisa de ``if __name__ == "__main__":``,
porque cada processo novo importa o script de novo.
"""

import argparse
import logging
import os
import signal
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from itertools import batched
from logging.handlers import QueueHandler, QueueListener
from multiprocessing import get_context
from multiprocessing.queues import Queue
from pathlib import Path
from time import perf_counter, process_time

import polars as pl

from inmet_weather_pipeline.config import DataPaths, default_workers
from inmet_weather_pipeline.extract.discovery import find_csv_paths
from inmet_weather_pipeline.extract.extractor import ExtractStats, InmetExtractor
from inmet_weather_pipeline.logging_config import configure_logging
from inmet_weather_pipeline.monitoring import children_cpu, log_execution, peak_ram
from inmet_weather_pipeline.transform.parquet_writer import (
    ParquetWriter,
    WriteStats,
    YearTables,
)
from inmet_weather_pipeline.transform.quality.checker import (
    QualityChecker,
    QualityStats,
)
from inmet_weather_pipeline.transform.quality.temperature_limits import (
    read_temperature_limits,
)
from inmet_weather_pipeline.transform.transformer import (
    InmetTransformer,
    TransformStats,
)


logger = logging.getLogger(__name__)

# Processos por padrão e arquivos entregues a um processo de cada vez.
DEFAULT_WORKERS = default_workers()
BATCH_SIZE = 10


@dataclass(slots=True)
class BatchResult:
    """O que um grupo devolve ao processo principal, sem as observações.

    Attributes:
        paths: Parquets de observações gravados, na ordem dos CSVs.
        tables: Metadados, quarentena e suspeitos dos arquivos do grupo.
        extract: Contagens da extração.
        transform: Contagens da Transform.
        quality: Contagens da qualidade.
        write: Contagens da gravação das observações.
    """

    paths: list[Path]
    tables: YearTables
    extract: ExtractStats
    transform: TransformStats
    quality: QualityStats
    write: WriteStats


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


def process_batch(
    year: int,
    paths: Sequence[Path],
    destination: Path,
    temperature_limits: pl.DataFrame,
) -> BatchResult:
    """Processa um grupo de CSVs, um arquivo por vez, e grava as observações.

    Não grava as tabelas do ano nem registra resumos: quem junta os grupos faz
    isso uma vez só.

    Args:
        year: Ano dos arquivos.
        paths: CSVs do grupo.
        destination: Pasta raiz das saídas.
        temperature_limits: Tabela de ``read_temperature_limits``.

    Raises:
        NoInmetFilesFoundError: Se ``paths`` estiver vazio.
        OSError: Se o sistema impedir a gravação.
        polars.exceptions.PolarsError: Se o Polars falhar ao gravar.
    """
    extractor = InmetExtractor(year, paths=paths, log_summary=False)
    transformer = InmetTransformer(extractor.iter_file_records(), log_summary=False)
    checker = QualityChecker(temperature_limits, log_summary=False)
    writer = ParquetWriter(destination=destination)

    written_paths: list[Path] = []
    tables = YearTables()
    for file in checker.iter_checked_files(transformer.iter_transformed_files()):
        written_paths.append(writer.write_observations(file))
        tables.add(file)

    return BatchResult(
        paths=written_paths,
        tables=tables,
        extract=extractor.stats,
        transform=transformer.stats,
        quality=checker.stats,
        write=writer.stats,
    )


def _init_worker(log_queue: Queue, log_level: int) -> None:
    """Prepara um processo filho: logs pela fila e Ctrl+C só no principal."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    # Só a mensagem: o principal acrescenta data, nível e módulo. O formato padrão
    # do ``basicConfig`` os repetiria no texto.
    logging.basicConfig(
        level=log_level,
        format="%(message)s",
        handlers=[QueueHandler(log_queue)],
        force=True,
    )


@contextmanager
def _worker_pool(workers: int) -> Iterator[ProcessPoolExecutor]:
    """Abre os processos filhos e registra os logs deles no principal.

    Só o principal escreve no arquivo de log. Ao sair, todos os processos já
    terminaram e todos os registros deles já foram emitidos.
    """
    context = get_context("spawn")
    log_queue = context.Queue()
    root = logging.getLogger()
    listener = QueueListener(log_queue, *(root.handlers or [logging.lastResort]))

    # O Polars lê a variável ao ser importado, antes do ``initializer``. Por
    # isso ela é definida aqui, para os filhos herdarem.
    previous_threads = os.environ.get("POLARS_MAX_THREADS")
    os.environ["POLARS_MAX_THREADS"] = "1"
    listener.start()
    try:
        with ProcessPoolExecutor(
            workers,
            mp_context=context,
            initializer=_init_worker,
            initargs=(log_queue, root.getEffectiveLevel()),
        ) as pool:
            yield pool
    finally:
        listener.stop()
        if previous_threads is None:
            del os.environ["POLARS_MAX_THREADS"]
        else:
            os.environ["POLARS_MAX_THREADS"] = previous_threads


def _run_batches(
    run: Callable[[Sequence[Path]], BatchResult],
    batches: Sequence[Sequence[Path]],
    workers: int,
) -> list[BatchResult]:
    """Executa os grupos e devolve os resultados na ordem deles.

    Com um processo ou um só grupo, roda aqui mesmo. Uma exceção num grupo
    sobe depois que terminam os que já estavam com os processos; os demais são
    cancelados.
    """
    workers = min(workers, len(batches))
    if workers == 1:
        return [run(batch) for batch in batches]

    with _worker_pool(workers) as pool:
        return list(pool.map(run, batches))


def process_year(
    year: int,
    source: Path = DataPaths.inmet,
    destination: Path = DataPaths.processed,
    temperature_limits: Path = DataPaths.temperature_limits,
    workers: int = DEFAULT_WORKERS,
) -> list[Path]:
    """Processa um ano, do CSV ao Parquet, em grupos divididos entre processos.

    Os Parquets já existentes dos mesmos arquivos são substituídos. O resumo de
    cada etapa soma o trabalho de todos os processos, então o ``tempo`` deles
    pode passar do tempo real. Ao fim, registra um resumo INFO do ano: arquivos
    gravados, tempo real, CPU de todos os processos, ``uso_cpu`` (100% equivale
    a um núcleo) e o pico de RAM desde o início da execução (``peak_ram``).

    Uma falha de gravação interrompe o ano, sem as tabelas dele nem resumos. Os
    Parquets de observações já gravados ficam no disco.

    Args:
        year: Ano a processar.
        source: Raiz dos CSVs brutos, com uma subpasta por ano.
        destination: Pasta raiz das saídas.
        temperature_limits: CSV dos limites de temperatura por estação e mês.
        workers: Quantidade máxima de processos. Com 1, ou com um só grupo de
            arquivos, nenhum processo é criado.

    Returns:
        Caminhos dos Parquets de observações gravados, na ordem dos CSVs.

    Raises:
        ValueError: Se ``workers`` for menor que 1.
        FileNotFoundError: Se a pasta do ano ou o CSV dos limites não existir.
        NoInmetFilesFoundError: Se a pasta do ano não tiver nenhum CSV.
        OSError: Se o sistema impedir a gravação.
        polars.exceptions.PolarsError: Se o Polars falhar ao gravar.
        concurrent.futures.process.BrokenProcessPool: Se um processo morrer,
            como por falta de RAM.
    """
    if workers < 1:
        raise ValueError(f"A quantidade de processos deve ser ao menos 1: {workers}")

    start = perf_counter()
    cpu_start = process_time() + children_cpu()

    csv_paths = find_csv_paths(source, year)
    run = partial(
        process_batch,
        year,
        destination=destination,
        temperature_limits=read_temperature_limits(temperature_limits),
    )
    # A pasta vazia vira um grupo vazio, que o Extract rejeita com a exceção dele.
    batches = list(batched(csv_paths, BATCH_SIZE)) or [()]

    paths: list[Path] = []
    tables = YearTables()
    extract, transform, quality = ExtractStats(), TransformStats(), QualityStats()
    writer = ParquetWriter(destination=destination)
    for result in _run_batches(run, batches, workers):
        paths += result.paths
        tables.merge(result.tables)
        extract.merge(result.extract)
        transform.merge(result.transform)
        quality.merge(result.quality)
        writer.stats.merge(result.write)

    extract.log(year)
    transform.log()
    quality.log()
    writer.write_year_tables(tables)

    elapsed = perf_counter() - start
    cpu = process_time() + children_cpu() - cpu_start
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
    parser.add_argument(
        "--workers",
        metavar="N",
        type=int,
        default=DEFAULT_WORKERS,
        help="quantidade máxima de processos (padrão: %(default)s)",
    )
    arguments = parser.parse_args()
    if arguments.workers < 1:
        parser.error("--workers deve ser ao menos 1")
    years = arguments.years

    with log_execution("process", years=len(years) or None):
        years = years or find_years(DataPaths.inmet)
        if not years:
            logger.warning("Nenhum ano para processar | origem=%s", DataPaths.inmet)

        for year in years:
            process_year(year, workers=arguments.workers)


if __name__ == "__main__":
    configure_logging(name="process")
    main()
