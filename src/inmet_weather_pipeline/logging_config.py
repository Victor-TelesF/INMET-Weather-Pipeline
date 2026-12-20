"""Configuração de logging da aplicação."""

import logging
from logging.handlers import RotatingFileHandler

from inmet_weather_pipeline.config import DataPaths


def configure_logging(
    level: int = logging.INFO,
    force: bool = False,
    console: bool = True,
) -> None:
    """Configura o logging da aplicação em arquivo e, opcionalmente, no console.

    Grava em ``inmet_weather_pipeline.log`` na pasta ``DataPaths.logs``
    (``logs/``, relativa ao diretório de trabalho), com rotação a cada 5 MiB
    e até 3 arquivos antigos. A pasta é criada se não existir.

    Args:
        level: Nível mínimo dos registros emitidos.
        force: Se verdadeiro, remove os handlers já instalados no logger raiz
            antes de configurar. Sem isso, a chamada não tem efeito quando o
            logger raiz já possui handlers.
        console: Se verdadeiro, replica os registros no stderr.
    """
    log_dir = DataPaths().logs
    log_dir.mkdir(parents=True, exist_ok=True)

    handlers: list[logging.Handler] = [
        RotatingFileHandler(
            log_dir / "inmet_weather_pipeline.log",
            maxBytes=5 * 1024 * 1024,
            backupCount=3,
            encoding="utf-8",
        ),
    ]

    if console:
        handlers.append(logging.StreamHandler())

    logging.basicConfig(
        level=level,
        format=(
            "%(asctime)s | %(levelname)s | "
            "%(name)s | %(message)s"
        ),
        handlers=handlers,
        force=force,
    )