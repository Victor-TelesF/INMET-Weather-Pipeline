"""Monitoramento de uma execução: início, fim, erro e consumo de recursos."""

import logging
import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from time import perf_counter, process_time


logger = logging.getLogger(__name__)


def children_cpu() -> float:
    """Informa os segundos de CPU dos processos filhos que já terminaram.

    ``process_time`` não os inclui. No Windows, é sempre zero.
    """
    times = os.times()
    return times.children_user + times.children_system


def peak_ram() -> str:
    """Informa o pico de memória RAM do processo, como ``"151MB"``.

    É o maior valor desde o início do processo, e não o uso atual. Não inclui
    os processos filhos. Fora do Linux, devolve ``"indisponível"``: o módulo
    ``resource`` não existe no Windows, e no macOS a unidade é outra.
    """
    if sys.platform != "linux":
        return "indisponível"

    import resource

    peak_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return f"{peak_kib / 1024:.0f}MB"


@contextmanager
def log_execution(command: str, years: int | None = None) -> Iterator[None]:
    """Registra o início e o desfecho de uma execução.

    O desfecho é INFO se tudo terminou, WARNING se o usuário interrompeu
    (Ctrl+C) e ERROR, com o traceback, se uma exceção escapou. As exceções
    são sempre relançadas. Se o processo for morto, só o início fica no log.

    Args:
        command: Nome do comando, como ``"process"``.
        years: Quantidade de anos pedidos, quando conhecida.
    """
    years_field = "" if years is None else f" | anos={years}"
    start = perf_counter()
    cpu_start = process_time() + children_cpu()

    def resources() -> str:
        elapsed = perf_counter() - start
        cpu = process_time() + children_cpu() - cpu_start
        return f"tempo={elapsed:.1f}s | cpu={cpu:.1f}s | pico_ram={peak_ram()}"

    logger.info("Execução iniciada | comando=%s%s", command, years_field)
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
