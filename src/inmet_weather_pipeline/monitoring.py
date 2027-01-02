"""Monitoramento de uma execução: início, fim, erro e consumo de recursos."""

import logging
import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from threading import Event, Thread
from time import perf_counter, process_time


logger = logging.getLogger(__name__)

# Identifica as etapas de uma mesma execução do ``run_pipeline.sh``, que a define.
PIPELINE_ID_VARIABLE = "PIPELINE_RUN_ID"

# Intervalo entre as leituras de RAM, em segundos.
RAM_INTERVAL = 0.5

# Maior RAM somada do processo e dos filhos, em KiB, na execução em andamento.
_total_peak_kib = 0


def children_cpu() -> float:
    """Informa os segundos de CPU dos processos filhos que já terminaram.

    ``process_time`` não os inclui. No Windows, é sempre zero.
    """
    times = os.times()
    return times.children_user + times.children_system


def peak_ram() -> str:
    """Informa o pico de memória RAM, como ``"151MB"``, e não o uso atual.

    Dentro de ``log_execution``, soma o processo e todos os filhos, lidos a cada
    ``RAM_INTERVAL`` segundos. Fora dele, considera só o próprio processo. Não
    inclui o PostgreSQL. Fora do Linux, devolve ``"indisponível"``: o módulo
    ``resource`` não existe no Windows, e no macOS a unidade é outra.
    """
    if sys.platform != "linux":
        return "indisponível"

    import resource

    peak_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return f"{max(peak_kib, _total_peak_kib) / 1024:.0f}MB"


def _process_tree() -> list[int]:
    """Lista o processo atual e todos os descendentes, pelo ``/proc``."""
    pending, found = [os.getpid()], []
    while pending:
        pid = pending.pop()
        found.append(pid)
        for children in Path(f"/proc/{pid}/task").glob("*/children"):
            try:
                pending += map(int, children.read_text().split())
            except OSError:
                continue  # A thread terminou durante a leitura.
    return found


def _total_ram_kib() -> int:
    """Soma a RAM do processo e dos filhos neste momento, em KiB.

    Usa o PSS, que divide a memória compartilhada entre os processos. Somar o
    RSS a contaria uma vez para cada um.
    """
    total = 0
    for pid in _process_tree():
        try:
            lines = Path(f"/proc/{pid}/smaps_rollup").read_text().splitlines()
        except OSError:
            continue  # O processo terminou, ou o sistema não permite a leitura.
        total += sum(int(line.split()[1]) for line in lines if line.startswith("Pss:"))
    return total


@contextmanager
def _track_total_ram() -> Iterator[None]:
    """Acompanha, numa thread, a RAM somada que ``peak_ram`` informa."""
    global _total_peak_kib

    if sys.platform != "linux":
        yield
        return

    stop = Event()

    def track() -> None:
        global _total_peak_kib
        while True:
            _total_peak_kib = max(_total_peak_kib, _total_ram_kib())
            if stop.wait(RAM_INTERVAL):
                return

    thread = Thread(target=track, name="ram", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
        _total_peak_kib = 0


@contextmanager
def log_execution(command: str, years: int | None = None) -> Iterator[None]:
    """Registra o início e o desfecho de uma execução.

    O desfecho é INFO se tudo terminou, WARNING se o usuário interrompeu
    (Ctrl+C) e ERROR, com o traceback, se uma exceção escapou. As exceções
    são sempre relançadas. Se o processo for morto, só o início fica no log.
    O início traz ``pipeline`` quando o ``run_pipeline.sh`` chamou o comando.

    Args:
        command: Nome do comando, como ``"process"``.
        years: Quantidade de anos pedidos, quando conhecida.
    """
    with _track_total_ram():
        yield from _logged_execution(command, years)


def _logged_execution(command: str, years: int | None) -> Iterator[None]:
    """Corpo de ``log_execution``, já com a RAM acompanhada."""
    years_field = "" if years is None else f" | anos={years}"
    start = perf_counter()
    cpu_start = process_time() + children_cpu()

    def resources() -> str:
        elapsed = perf_counter() - start
        cpu = process_time() + children_cpu() - cpu_start
        return f"tempo={elapsed:.1f}s | cpu={cpu:.1f}s | pico_ram={peak_ram()}"

    pipeline_id = os.environ.get(PIPELINE_ID_VARIABLE)
    logger.info(
        "Execução iniciada | comando=%s%s%s",
        command,
        years_field,
        f" | pipeline={pipeline_id}" if pipeline_id else "",
    )
    try:
        yield
    except KeyboardInterrupt:
        logger.warning(
            "Execução interrompida pelo usuário | comando=%s%s | %s",
            command,
            years_field,
            resources(),
        )
        raise
    except Exception as error:
        logger.exception(
            "Execução falhou | comando=%s%s | erro=%s | motivo=%s | %s",
            command,
            years_field,
            type(error).__name__,
            error,
            resources(),
        )
        raise

    logger.info(
        "Execução concluída | comando=%s%s | %s", command, years_field, resources()
    )
