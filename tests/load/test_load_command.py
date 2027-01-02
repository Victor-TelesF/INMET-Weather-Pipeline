"""Comando da Load: anos escolhidos, conexão pelas variáveis de ambiente e logs."""

import logging
import sys

import psycopg
import pytest

import inmet_weather_pipeline.monitoring as monitoring_module
from inmet_weather_pipeline.load import __main__ as command
from inmet_weather_pipeline.load.__main__ import find_years, main


@pytest.fixture
def run_main(monkeypatch, tmp_path, processed):
    """Executa o comando numa raiz temporária, sem as variáveis do banco."""
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "processed").symlink_to(processed)
    monkeypatch.chdir(tmp_path)
    for name in ("HOST", "PORT", "USER", "PASSWORD", "DB"):
        monkeypatch.delenv(f"POSTGRES_{name}", raising=False)

    def run(*arguments):
        monkeypatch.setattr(sys, "argv", ["load", *arguments])
        main()

    return run


@pytest.fixture
def database_env(run_main, monkeypatch, postgres):
    """Aponta as variáveis ``POSTGRES_*`` para o banco descartável."""
    names = {
        "host": "HOST", "port": "PORT", "user": "USER",
        "password": "PASSWORD", "dbname": "DB",
    }
    for field, name in names.items():
        monkeypatch.setenv(f"POSTGRES_{name}", postgres[field])


def loaded_years(conn):
    rows = conn.execute("SELECT DISTINCT year FROM core.source_files ORDER BY year")
    return [year for (year,) in rows]


# --- find_years --------------------------------------------------------------


def test_find_years_returns_sorted_years_with_parquet(processed, write_year):
    for year in (2024, 2005):
        write_year(year, {"A001": [1.0]})
    observations = processed / "observations"
    (observations / "2010").mkdir()
    (observations / "2011").mkdir()
    (observations / "2011" / "A001.parquet.tmp").touch()
    (observations / "notas").mkdir()
    (observations / "notas" / "A001.parquet").touch()

    assert find_years(processed) == [2005, 2024]


def test_find_years_without_observations_folder_raises(processed):
    with pytest.raises(FileNotFoundError):
        find_years(processed)


# --- linha de comando --------------------------------------------------------


def test_command_loads_only_the_given_years(run_main, database_env, conn, write_year):
    for year in (2005, 2010, 2024):
        write_year(year, {"A001": [1.0]})

    run_main("2005", "2024")

    assert loaded_years(conn) == [2005, 2024]


def test_command_without_years_loads_every_year(
    run_main, database_env, conn, write_year,
):
    for year in (2005, 2024):
        write_year(year, {"A001": [1.0]})

    run_main()

    assert loaded_years(conn) == [2005, 2024]


def test_command_keeps_the_loaded_files_after_a_failure(
    run_main, database_env, conn, write_year,
):
    # Com uma transação só por execução, a falha de 2024 desfaria 2005.
    write_year(2005, {"A001": [1.0]})

    with pytest.raises(FileNotFoundError):
        run_main("2005", "2024")

    assert loaded_years(conn) == [2005]


def test_command_opens_one_connection_per_worker_and_closes_them(
    run_main, database_env, conn, write_year, monkeypatch,
):
    write_year(2024, {"A001": [1.0], "A002": [2.0]})
    opened = []
    connect = psycopg.connect

    def tracked_connect(**settings):
        opened.append(connect(**settings))
        return opened[-1]

    monkeypatch.setattr(psycopg, "connect", tracked_connect)

    run_main("--workers", "3", "2024")

    assert [connection.closed for connection in opened] == [True] * 3
    assert loaded_years(conn) == [2024]


def test_command_rejects_zero_workers(run_main, capsys):
    with pytest.raises(SystemExit) as error:
        run_main("--workers", "0", "2024")

    assert error.value.code == 2
    assert "--workers" in capsys.readouterr().err


def test_command_without_any_year_only_warns(run_main, processed, caplog):
    # Sem as variáveis do banco, uma tentativa de conexão daria KeyError.
    (processed / "observations").mkdir()

    with caplog.at_level(logging.WARNING):
        run_main()

    (record,) = caplog.records
    assert (record.name, record.levelno) == (command.__name__, logging.WARNING)


def test_command_logs_a_missing_database_variable(run_main, write_year, caplog):
    write_year(2024, {"A001": [1.0]})

    with pytest.raises(KeyError, match="POSTGRES_USER"):
        run_main("2024")

    (error,) = [r for r in caplog.records if r.name == monitoring_module.__name__]
    assert error.levelno == logging.ERROR
    assert "erro=KeyError" in error.getMessage()


def test_command_rejects_a_year_that_is_not_a_number(run_main, capsys):
    with pytest.raises(SystemExit) as error:
        run_main("abc")

    assert error.value.code == 2
    assert "abc" in capsys.readouterr().err
