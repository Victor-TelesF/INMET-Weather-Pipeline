"""Execução direta: ``python -m inmet_weather_pipeline.download [ano ...]``."""

import sys

from inmet_weather_pipeline.download.downloader import InmetDownloader
from inmet_weather_pipeline.logging_config import configure_logging
from inmet_weather_pipeline.monitoring import log_execution


if __name__ == "__main__":
    configure_logging(name="download")
    years = [int(argument) for argument in sys.argv[1:]]
    with log_execution("download", years=len(years) or None):
        for _ in InmetDownloader(years or None).iter_years():
            pass
