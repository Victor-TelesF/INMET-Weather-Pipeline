"""Locais de dados e de logs do projeto."""

from dataclasses import dataclass
from pathlib import Path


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
