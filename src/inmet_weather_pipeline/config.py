"""Locais de dados e de logs, limite de paralelismo e conexão com o PostgreSQL."""
import os
from dataclasses import dataclass, field
from pathlib import Path


# Acima disso o ganho medido é pequeno, e cada processo a mais gasta RAM.
MAX_DEFAULT_WORKERS = 8


def default_workers() -> int:
    """Informa quantos arquivos tratar ao mesmo tempo nesta máquina.

    É um por núcleo lógico que o processo pode usar, até ``MAX_DEFAULT_WORKERS``.
    Se o sistema não informar os núcleos, é 1.
    """
    return min(MAX_DEFAULT_WORKERS, os.process_cpu_count() or 1)


@dataclass(frozen=True)
class DataPaths:
    """Locais de dados e de logs do projeto.

    Os caminhos padrão são relativos ao diretório de trabalho, portanto a
    execução deve partir da raiz do repositório.

    Attributes:
        inmet: Raiz dos CSVs brutos, organizados em subpastas por ano.
        processed: Destino previsto para as saídas intermediárias.
        logs: Pasta dos arquivos de log.
        temperature_limits: Limites de temperatura por estação e mês, versionados
            no git.
    """

    inmet: Path = Path("data/raw/inmet")
    processed: Path = Path("data/processed")
    logs: Path = Path("logs")
    temperature_limits: Path = Path("reference/temperature_limits.csv")



@dataclass(frozen=True)
class PostgresConfig:
    """Conexão com o PostgreSQL, lida das variáveis de ambiente.

    O projeto não carrega o ``.env`` sozinho. Copie ``.env.example`` para
    ``.env`` e passe o arquivo na execução, como em
    ``uv run --env-file .env python -m inmet_weather_pipeline.migrate``.

    Attributes:
        host: ``POSTGRES_HOST``; sem ela, ``127.0.0.1``.
        user: ``POSTGRES_USER``, obrigatória.
        password: ``POSTGRES_PASSWORD``, obrigatória. Não aparece no ``repr``.
        dbname: ``POSTGRES_DB``, obrigatória.
        port: ``POSTGRES_PORT``; sem ela, ``5432``.

    Raises:
        KeyError: Ao criar o objeto, se faltar uma variável obrigatória.
    """

    host: str = field(default_factory=lambda: os.environ.get("POSTGRES_HOST", "127.0.0.1"))
    user: str = field(default_factory=lambda: os.environ["POSTGRES_USER"])
    password: str = field(default_factory=lambda: os.environ["POSTGRES_PASSWORD"], repr=False)
    dbname: str = field(default_factory=lambda: os.environ["POSTGRES_DB"])
    port: str = field(default_factory=lambda: os.environ.get("POSTGRES_PORT", "5432"))
