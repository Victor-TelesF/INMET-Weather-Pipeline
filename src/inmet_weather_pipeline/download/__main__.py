"""Execução direta: ``python -m inmet_weather_pipeline.download [ano ...]``."""

import sys

from inmet_weather_pipeline.download.downloader import InmetDownloader
from inmet_weather_pipeline.logging_config import configure_logging


if __name__ == "__main__":
    configure_logging()
    years = [int(argument) for argument in sys.argv[1:]]
    for _ in InmetDownloader(years or None).iter_years():
        pass
