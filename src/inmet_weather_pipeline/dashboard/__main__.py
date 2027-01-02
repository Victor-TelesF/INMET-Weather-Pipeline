"""Geração do painel de monitoramento, a partir dos logs.

Execução direta: ``python -m inmet_weather_pipeline.dashboard``. Só lê os logs e
grava ``reports/pipeline.html``; não usa o banco nem a rede, e pode rodar com o
pipeline em andamento.
"""

from datetime import datetime
from pathlib import Path

from inmet_weather_pipeline.config import DataPaths
from inmet_weather_pipeline.dashboard.log_reader import read_runs
from inmet_weather_pipeline.dashboard.page import render_page


OUTPUT = Path("reports/pipeline.html")


def count_years(folder: Path) -> int:
    """Conta as subpastas com nome de ano; zero se a pasta não existir."""
    if not folder.is_dir():
        return 0
    return sum(path.is_dir() and path.name.isdecimal() for path in folder.iterdir())


def main() -> None:
    """Lê os logs, grava a página e informa onde ela está.

    Raises:
        FileNotFoundError: Se não houver nenhum log.
    """
    now = datetime.now()
    page = render_page(
        read_runs(DataPaths.logs, now),
        now,
        raw_years=count_years(DataPaths.inmet),
        processed_years=count_years(DataPaths.processed/"observations"),
    )
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(page, encoding="utf-8")
    # O print é a saída do comando; um log próprio apareceria no painel.
    print(f"Painel gerado em {OUTPUT.resolve()}")


if __name__ == "__main__":
    main()
