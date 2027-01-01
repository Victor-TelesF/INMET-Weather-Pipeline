"""PostgreSQL descartável e Parquets sintéticos para os testes da Load.

O banco roda num contêiner próprio, com porta aleatória e dados em memória, e é
apagado ao fim da execução. As variáveis ``POSTGRES_*`` e o banco do
``compose.yaml`` nunca são usados. Sem Docker, os testes com banco são pulados.
"""

import shutil
import subprocess
import time
from datetime import UTC, date, datetime, timedelta

import polars as pl
import psycopg
import pytest

from inmet_weather_pipeline.contracts.schema import (
    OUTPUT_SCHEMA,
    QUALITY_RECORD_SCHEMA,
    STATION_METADATA_SCHEMA,
)
from inmet_weather_pipeline.migrate import migrate


IMAGE = "postgres:18"  # a mesma do compose.yaml
STARTUP_SECONDS = 60


def docker(*arguments):
    return subprocess.run(
        ["docker", *arguments], check=True, capture_output=True, text=True
    ).stdout.strip()


def wait_until_ready(settings):
    deadline = time.monotonic() + STARTUP_SECONDS
    while True:
        try:
            psycopg.connect(**settings, connect_timeout=2).close()
            return
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.2)


@pytest.fixture(scope="session")
def postgres():
    """Sobe o contêiner, aplica as migrações e devolve os dados da conexão."""
    if shutil.which("docker") is None:
        pytest.skip("os testes da Load com banco precisam do Docker")
    if subprocess.run(["docker", "info"], capture_output=True).returncode:
        pytest.skip("o Docker está instalado, mas não está rodando")

    container = docker(
        "run", "--detach", "--rm",
        "--publish", "127.0.0.1::5432",
        "--tmpfs", "/var/lib/postgresql",
        "--env", "POSTGRES_PASSWORD=teste",
        IMAGE, "-c", "fsync=off",
    )
    try:
        port = docker("port", container, "5432/tcp").splitlines()[0].rpartition(":")[2]
        settings = {
            "host": "127.0.0.1",
            "port": port,
            "user": "postgres",
            "password": "teste",
            "dbname": "postgres",
        }
        wait_until_ready(settings)
        with psycopg.connect(**settings, autocommit=True) as conn:
            migrate(conn)
        yield settings
    finally:
        docker("rm", "--force", "--volumes", container)


@pytest.fixture
def conn(postgres):
    """Conexão como a do comando (``autocommit=True``), com as tabelas vazias."""
    with psycopg.connect(**postgres, autocommit=True) as connection:
        connection.execute("TRUNCATE core.stations CASCADE")
        yield connection


@pytest.fixture
def processed(tmp_path):
    folder = tmp_path / "processed"
    folder.mkdir()
    return folder


def metadata_row(station, year, **changes):
    return {
        "station_code": station,
        "region": "CO",
        "uf": "DF",
        "name": "BRASILIA",
        "latitude": -15.5,
        "longitude": -47.5,
        "altitude": 1160.5,
        "founded_on": date(2000, 5, 7),
        "file_id": f"{station}_{year}",
        "source_path": f"{station}_{year}.CSV",
    } | changes


def observation_rows(station, year, temps):
    """Uma hora por temperatura; as colunas que faltam ficam nulas."""
    start = datetime(year, 1, 1, tzinfo=UTC)
    return [
        {
            "station_code": station,
            "file_id": f"{station}_{year}",
            "observed_at": start + timedelta(hours=hour),
            "temp": temp,
        }
        for hour, temp in enumerate(temps)
    ]


@pytest.fixture
def write_year(processed):
    """Grava os Parquets de um ano, no formato do ``ParquetWriter``.

    ``stations`` associa cada estação às suas temperaturas, uma por hora, e
    ``metadata`` traz as mudanças nos metadados de cada estação.
    """

    def write(year, stations, *, metadata=None, quarantine=(), suspects=()):
        folder = processed / "observations" / str(year)
        folder.mkdir(parents=True, exist_ok=True)
        for station, temps in stations.items():
            rows = observation_rows(station, year, temps)
            pl.DataFrame(rows, schema=OUTPUT_SCHEMA).write_parquet(
                folder / f"{station}.parquet"
            )

        changes = metadata or {}
        tables = {
            "station_metadata": (
                [metadata_row(s, year, **changes.get(s, {})) for s in stations],
                STATION_METADATA_SCHEMA,
            ),
            "quarantine": (list(quarantine), QUALITY_RECORD_SCHEMA),
            "suspects": (list(suspects), QUALITY_RECORD_SCHEMA),
        }
        for name, (rows, schema) in tables.items():
            path = processed / name / f"{year}.parquet"
            path.parent.mkdir(exist_ok=True)
            pl.DataFrame(rows, schema=schema).write_parquet(path)
        return folder

    return write
