"""Baixa os anos que faltam e processa todos, do CSV ao Parquet."""

from inmet_weather_pipeline.download.downloader import InmetDownloader
from inmet_weather_pipeline.logging_config import configure_logging
from inmet_weather_pipeline.monitoring import log_execution
from inmet_weather_pipeline.process import process_year


# Cada processo do process_year importa este script; sem a proteção, cada um
# começaria a execução de novo.
if __name__ == "__main__":
    configure_logging()

    # Para rodar só alguns anos: InmetDownloader([2005, 2010]).
    with log_execution("main"):
        for year in InmetDownloader().iter_years():
            process_year(year)
