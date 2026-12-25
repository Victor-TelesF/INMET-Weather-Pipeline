"""Configuração de logging da aplicação."""

import logging
from logging.handlers import RotatingFileHandler

from inmet_weather_pipeline.config import DataPaths


def configure_logging(
    level: int = logging.INFO,
    force: bool = False,
    console: bool = True,
    name: str = "inmet_weather_pipeline",
) -> None:
    """Configura o logging da aplicação em arquivo e, opcionalmente, no console.

    Grava em ``<name>.log`` na pasta ``DataPaths.logs`` (``logs/``, relativa
    ao diretório de trabalho), com rotação a cada 5 MiB e até 3 arquivos
    antigos. A pasta é criada se não existir, e o arquivo, no primeiro
    registro.

    Args:
        level: Nível mínimo dos registros emitidos.
        force: Se verdadeiro, remove os handlers já instalados no logger raiz
            antes de configurar. Sem isso, a chamada não tem efeito quando o
            logger raiz já possui handlers.
        console: Se verdadeiro, replica os registros no stderr.
        name: Nome do arquivo de log, sem extensão. Cada comando usa o seu,
            porque a rotação não é segura com dois processos no mesmo arquivo.
    """
    log_dir = DataPaths().logs
    log_dir.mkdir(parents=True, exist_ok=True)

    handlers: list[logging.Handler] = [
        RotatingFileHandler(
            log_dir / f"{name}.log",
            maxBytes=5 * 1024 * 1024,
            backupCount=3,
            encoding="utf-8",
            delay=True,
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