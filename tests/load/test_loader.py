"""PostgresLoader: conteúdo gravado, recarga, ano mais recente, falhas e logs.

Usa um PostgreSQL real, porque ``ON CONFLICT``, ``COPY``, transações e
restrições são o comportamento testado.
"""

import logging
import re
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import UTC, date, datetime, timedelta

import polars as pl
import psycopg
import pytest

from inmet_weather_pipeline.contracts.schema import OUTPUT_SCHEMA
from inmet_weather_pipeline.load.loader import PostgresLoader


LOADER_LOGGER = "inmet_weather_pipeline.load.loader"
TABLES = ("stations", "source_files", "observations", "quarantine", "suspects")


def quality_row(station, year, value, rule="out_of_range"):
    return {
        "file_id": f"{station}_{year}",
        "observed_at": datetime(year, 1, 1, tzinfo=UTC),
        "variable": "temp",
        "value": value,
        "rule": rule,
    }


def counts(conn):
    return {
        table: conn.execute(f"SELECT count(*) FROM core.{table}").fetchone()[0]
        for table in TABLES
    }


def temps(conn, station, year=2024):
    """Temperaturas de um arquivo no banco, em ordem de hora."""
    rows = conn.execute(
        "SELECT temp FROM core.observations WHERE file_id = %s ORDER BY observed_at",
        (f"{station}_{year}",),
    )
    return [temp for (temp,) in rows]


def station_names(conn):
    return dict(conn.execute("SELECT station_code, name FROM core.stations").fetchall())


@pytest.fixture
def load(conn, processed):
    """Carga com uma conexão só: um arquivo por vez, em ordem."""
    return PostgresLoader([conn], processed).load_year


@pytest.fixture
def connect(postgres):
    """Abre conexões extras, fechadas ao fim do teste."""
    with ExitStack() as stack:
        yield lambda **options: stack.enter_context(
            psycopg.connect(**postgres, **options)
        )


# --- conteúdo gravado --------------------------------------------------------


def test_load_year_fills_the_five_tables(conn, load, write_year):
    write_year(
        2024,
        {"A001": [21.5, None], "A702": [0.0]},
        quarantine=[quality_row("A001", 2024, 99.5)],
        suspects=[
            quality_row("A702", 2024, 50.5, "temp_outlier"),
            quality_row("A702", 2024, 50.5, "min_above_max"),
        ],
    )

    assert load(2024) == 3

    assert counts(conn) == {
        "stations": 2, "source_files": 2, "observations": 3,
        "quarantine": 1, "suspects": 2,
    }
    # Ausente continua nulo, e zero continua medição.
    assert temps(conn, "A001") == [21.5, None]
    assert temps(conn, "A702") == [0.0]
    start = datetime(2024, 1, 1, tzinfo=UTC)
    assert conn.execute("SELECT * FROM core.quarantine").fetchall() == [
        ("A001_2024", start, "temp", 99.5, "out_of_range")
    ]


def test_every_observation_column_reaches_its_own_column(
    conn, load, write_year, processed,
):
    # Um valor diferente por coluna revela uma troca: a ordem da tabela não é
    # a do Parquet.
    folder = write_year(2024, {"A001": [0.0]})
    expected = {
        "station_code": "A001",
        "file_id": "A001_2024",
        "observed_at": datetime(2024, 7, 1, 23, tzinfo=UTC),
    }
    for number, column in enumerate(list(OUTPUT_SCHEMA)[3:], start=1):
        is_integer = OUTPUT_SCHEMA[column].is_integer()
        expected[str(column)] = number if is_integer else number + 0.5
    pl.DataFrame([expected], schema=OUTPUT_SCHEMA).write_parquet(
        folder / "A001.parquet"
    )

    load(2024)

    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        assert cur.execute("SELECT * FROM core.observations").fetchall() == [expected]


def test_metadata_goes_to_both_tables(conn, load, write_year):
    name = "D'OESTE, \"SÃO\""
    write_year(
        2024, {"A001": [1.0]}, metadata={"A001": {"name": name, "altitude": None}}
    )

    load(2024)

    assert conn.execute("SELECT * FROM core.stations").fetchall() == [
        ("A001", name, "DF", "CO", -15.5, -47.5, None, date(2000, 5, 7))
    ]
    assert conn.execute("SELECT * FROM core.source_files").fetchall() == [
        ("A001_2024", "A001", 2024, "A001_2024.CSV", name, -15.5, -47.5, None)
    ]


# --- recarga -----------------------------------------------------------------


def test_loading_the_same_year_twice_changes_nothing(conn, load, write_year):
    write_year(
        2024,
        {"A001": [21.5, 22.5]},
        quarantine=[quality_row("A001", 2024, 99.5)],
        suspects=[quality_row("A001", 2024, 50.5)],
    )
    load(2024)
    before = [conn.execute(f"SELECT * FROM core.{t}").fetchall() for t in TABLES]

    assert load(2024) == 2

    after = [conn.execute(f"SELECT * FROM core.{t}").fetchall() for t in TABLES]
    assert after == before


def test_reload_replaces_the_file_and_drops_missing_rows(conn, load, write_year):
    write_year(
        2024,
        {"A001": [1.5, 2.5, 3.5]},
        quarantine=[quality_row("A001", 2024, 99.5)],
        suspects=[quality_row("A001", 2024, 50.5)],
    )
    load(2024)

    write_year(2024, {"A001": [9.5]})
    load(2024)

    assert temps(conn, "A001") == [9.5]
    assert counts(conn) == {
        "stations": 1, "source_files": 1, "observations": 1,
        "quarantine": 0, "suspects": 0,
    }


def test_reload_keeps_the_other_years_of_the_station(conn, load, write_year):
    for year, temp in ((2023, 3.5), (2024, 4.5)):
        write_year(year, {"A001": [temp]}, suspects=[quality_row("A001", year, temp)])
        load(year)

    write_year(2024, {"A001": [8.5]})
    load(2024)

    assert temps(conn, "A001", 2023) == [3.5]
    assert temps(conn, "A001", 2024) == [8.5]
    assert conn.execute("SELECT file_id FROM core.suspects").fetchall() == [
        ("A001_2023",)
    ]


def test_reload_updates_the_source_file(conn, load, write_year):
    # O CSV do ano corrente muda de nome quando o INMET publica mais meses.
    for path in ("A_30-11-2024.CSV", "A_31-12-2024.CSV"):
        write_year(2024, {"A001": [1.0]}, metadata={"A001": {"source_path": path}})
        load(2024)

    assert conn.execute("SELECT source_path FROM core.source_files").fetchall() == [
        ("A_31-12-2024.CSV",)
    ]


# --- estação: vale o ano mais recente ----------------------------------------


@pytest.mark.parametrize(
    ("years", "expected"),
    [
        pytest.param([2023, 2024], "NOME 2024", id="ano novo atualiza"),
        pytest.param([2024, 2023], "NOME 2024", id="ano antigo não sobrescreve"),
        pytest.param([2024, 2023, 2024], "NOME 2024", id="repetir o mais recente"),
    ],
)
def test_station_keeps_the_most_recent_year(conn, load, write_year, years, expected):
    for year in years:
        write_year(
            year, {"A001": [1.0]}, metadata={"A001": {"name": f"NOME {year}"}}
        )
        load(year)

    assert station_names(conn) == {"A001": expected}
    # Cada ano continua com o próprio nome em source_files.
    names = conn.execute("SELECT year, name FROM core.source_files").fetchall()
    assert dict(names) == {year: f"NOME {year}" for year in years}


def test_reloading_the_most_recent_year_applies_a_correction(conn, load, write_year):
    for name in ("ERRADO", "CORRIGIDO"):
        write_year(2024, {"A001": [1.0]}, metadata={"A001": {"name": name}})
        load(2024)

    assert station_names(conn) == {"A001": "CORRIGIDO"}


def test_newer_year_of_another_station_does_not_block_the_update(
    conn, load, write_year,
):
    # A702 parou em 2023; o 2024 da A001 não pode congelar os dados dela.
    write_year(2024, {"A001": [1.0]})
    load(2024)
    for name in ("ERRADO", "CORRIGIDO"):
        write_year(2023, {"A702": [1.0]}, metadata={"A702": {"name": name}})
        load(2023)

    assert station_names(conn) == {"A001": "BRASILIA", "A702": "CORRIGIDO"}


# --- falhas do banco ---------------------------------------------------------


def repeat_last_hour(path):
    frame = pl.read_parquet(path)
    pl.concat([frame, frame.tail(1)]).write_parquet(path)


def test_failure_undoes_only_the_current_file_and_stops(
    conn, load, write_year, caplog,
):
    write_year(2024, {"A001": [1.5], "A002": [2.5], "A003": [3.5]})
    load(2024)
    caplog.clear()

    folder = write_year(2024, {"A001": [10.5], "A002": [20.5], "A003": [30.5]})
    repeat_last_hour(folder / "A002.parquet")
    with caplog.at_level(logging.INFO, logger=LOADER_LOGGER):
        with pytest.raises(psycopg.errors.UniqueViolation):
            load(2024)

    assert temps(conn, "A001") == [10.5]  # anterior: carregado
    assert temps(conn, "A002") == [2.5]  # com erro: a carga antiga continua
    assert temps(conn, "A003") == [3.5]  # seguinte: não tentado
    # Só o erro, com o arquivo; o resumo do ano não sai.
    (record,) = [r for r in caplog.records if r.name == LOADER_LOGGER]
    assert record.levelno == logging.ERROR
    assert str(folder / "A002.parquet") in record.getMessage()
    assert "UniqueViolation" in record.getMessage()


@pytest.mark.parametrize("table", ["quarantine", "suspects"])
def test_quality_failure_undoes_the_observations(conn, load, write_year, table):
    # A coluna ``value`` é NOT NULL.
    write_year(2024, {"A001": [1.5]}, **{table: [quality_row("A001", 2024, None)]})

    with pytest.raises(psycopg.errors.NotNullViolation):
        load(2024)

    assert temps(conn, "A001") == []


def test_source_file_failure_undoes_the_stations(conn, load, write_year):
    write_year(
        2024,
        {"A001": [1.5], "A002": [2.5]},
        metadata={"A002": {"source_path": None}},
    )

    with pytest.raises(psycopg.errors.NotNullViolation):
        load(2024)

    assert counts(conn) == dict.fromkeys(TABLES, 0)


def test_load_can_be_repeated_after_a_failure(conn, load, write_year):
    folder = write_year(2024, {"A001": [1.5], "A002": [2.5]})
    repeat_last_hour(folder / "A002.parquet")
    with pytest.raises(psycopg.errors.UniqueViolation):
        load(2024)

    write_year(2024, {"A001": [1.5], "A002": [2.5]})

    assert load(2024) == 2
    assert temps(conn, "A002") == [2.5]


# --- várias conexões ---------------------------------------------------------


def table_rows(conn):
    return {
        table: sorted(conn.execute(f"SELECT t::text FROM core.{table} AS t").fetchall())
        for table in TABLES
    }


def test_several_connections_load_the_same_as_one(
    conn, connect, load, write_year, processed,
):
    stations = {f"A{number:03}": [number + 0.5, None] for number in range(1, 21)}
    write_year(
        2024,
        stations,
        quarantine=[quality_row(station, 2024, 99.5) for station in stations],
        suspects=[quality_row("A007", 2024, 40.5, rule="station_history")],
    )
    assert load(2024) == 40
    expected = table_rows(conn)
    conn.execute("TRUNCATE core.stations CASCADE")

    loader = PostgresLoader([connect(autocommit=True) for _ in range(4)], processed)

    assert loader.load_year(2024) == 40
    assert table_rows(conn) == expected
    # A recarga também não duplica.
    assert loader.load_year(2024) == 40
    assert table_rows(conn) == expected


def wait_until(condition):
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline, "a condição esperada não aconteceu"
        time.sleep(0.01)


def test_failure_lets_the_running_file_finish_and_starts_no_other(
    conn, connect, load, write_year, processed, caplog,
):
    stations = ("A001", "A002", "A003", "A004")
    write_year(2024, dict.fromkeys(stations, [1.5]))
    load(2024)
    folder = write_year(2024, dict.fromkeys(stations, [10.5]))
    repeat_last_hour(folder / "A001.parquet")
    caplog.clear()

    # Travar as linhas antigas segura a carga de A001 e de A002 no DELETE.
    locks = {}
    for station in ("A001", "A002"):
        locks[station] = connect()
        locks[station].execute(
            "SELECT FROM core.observations WHERE station_code = %s FOR UPDATE",
            (station,),
        )

    def waiting():
        query = "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
        return conn.execute(query).fetchone()[0]

    loader = PostgresLoader([connect(autocommit=True) for _ in range(2)], processed)
    with ThreadPoolExecutor(1) as pool:
        try:
            result = pool.submit(loader.load_year, 2024)
            wait_until(lambda: waiting() == 2)  # os dois ao mesmo tempo
            locks["A001"].rollback()
            wait_until(lambda: "Falha na carga" in caplog.text)
        finally:
            for lock in locks.values():
                lock.rollback()
        with pytest.raises(psycopg.errors.UniqueViolation):
            result.result(timeout=10)

    assert temps(conn, "A001") == [1.5]  # com erro: a carga antiga continua
    assert temps(conn, "A002") == [10.5]  # em andamento: terminou
    assert temps(conn, "A003") == [1.5]  # seguintes: não tentados
    assert temps(conn, "A004") == [1.5]


def test_loader_without_connections_is_refused(processed):
    with pytest.raises(ValueError, match="conexão"):
        PostgresLoader([], processed)


# --- arquivos do ano ---------------------------------------------------------


def test_repeated_file_id_is_refused_before_writing(conn, load, write_year):
    folder = write_year(2024, {"A001": [1.5], "A002": [2.5]})
    (folder / "A002_novo.parquet").write_bytes((folder / "A002.parquet").read_bytes())

    with pytest.raises(ValueError, match="A002_2024") as error:
        load(2024)

    assert str(folder / "A002.parquet") in str(error.value)
    assert str(folder / "A002_novo.parquet") in str(error.value)
    assert counts(conn) == dict.fromkeys(TABLES, 0)


def test_interrupted_write_is_ignored(conn, load, write_year):
    folder = write_year(2024, {"A001": [1.5]})
    (folder / "A002.parquet.tmp").write_bytes(b"incompleto")

    assert load(2024) == 1


def test_year_without_observations_raises(conn, load):
    with pytest.raises(FileNotFoundError, match="2024"):
        load(2024)


@pytest.mark.parametrize("table", ["station_metadata", "quarantine", "suspects"])
def test_missing_year_table_raises_before_writing(
    conn, load, write_year, processed, table,
):
    write_year(2024, {"A001": [1.5]})
    (processed / table / "2024.parquet").unlink()

    with pytest.raises(FileNotFoundError):
        load(2024)

    assert counts(conn) == dict.fromkeys(TABLES, 0)


# --- resumo ------------------------------------------------------------------


def test_year_summary_counts_files_and_rows(load, write_year, caplog):
    write_year(2024, {"A001": [1.5, 2.5], "A002": [3.5]})

    with caplog.at_level(logging.INFO, logger=LOADER_LOGGER):
        load(2024)

    (record,) = [r for r in caplog.records if r.name == LOADER_LOGGER]
    assert record.levelno == logging.INFO
    fields = dict(re.findall(r"(\w+)=([^|\s]+)", record.getMessage()))
    assert re.fullmatch(r"\d+\.\d+s", fields.pop("tempo"))
    assert fields == {"ano": "2024", "arquivos": "2", "linhas": "3"}
