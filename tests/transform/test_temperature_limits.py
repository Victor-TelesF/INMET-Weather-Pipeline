"""Tabela de limites de temperatura (Q17 de ``planning/04-transform-quality.md``):
cálculo do extremo típico, gravação em CSV e folga dos meses vizinhos. Só com
Parquets sintéticos em ``tmp_path``."""

from datetime import UTC, datetime, timedelta

import polars as pl
import pytest

import inmet_weather_pipeline.build_temperature_limits as limits_module
from inmet_weather_pipeline.build_temperature_limits import (
    build_temperature_limits,
    write_temperature_limits,
)
from inmet_weather_pipeline.contracts.schema import OUTPUT_SCHEMA
from inmet_weather_pipeline.transform.quality.temperature_limits import (
    read_temperature_limits,
)

# Esquema escrito à mão, independente de TEMPERATURE_LIMITS_SCHEMA.
EXPECTED_SCHEMA = {
    "station_code": pl.String,
    "month": pl.Int8,
    "years": pl.Int16,
    "low": pl.Float32,
    "high": pl.Float32,
}

# Mínimo de horas com temperatura para o mês contar: 20 dias.
ENOUGH_HOURS = 480


@pytest.fixture
def write_month(tmp_path):
    """Grava um mês de observações: ``low`` e ``high`` em uma hora, 20 °C no resto."""

    def write(year, low, high, *, station="A001", month=1, hours=ENOUGH_HOURS, **extra):
        data = pl.DataFrame(
            [
                {
                    "station_code": station,
                    "file_id": f"{station}_{year}",
                    "observed_at": datetime(year, month, 1, tzinfo=UTC)
                    + timedelta(hours=number),
                    "temp": 20.0,
                    "temp_min": low if number == 5 else 20.0,
                    "temp_max": high if number == 5 else 20.0,
                }
                | extra
                for number in range(hours)
            ],
            schema=OUTPUT_SCHEMA,
        )
        folder = tmp_path / "observations" / str(year)
        folder.mkdir(parents=True, exist_ok=True)
        data.write_parquet(folder / f"{station}_{month}.parquet")

    return write


def table(*rows):
    return pl.DataFrame(rows, schema=EXPECTED_SCHEMA, orient="row")


# --- Cálculo ---------------------------------------------------------------


def test_limit_is_the_median_of_the_yearly_extremes(write_month, tmp_path):
    # O sensor quebrado de 2022 não muda o extremo típico.
    for year, low, high in (
        (2020, 10.0, 30.0), (2021, 12.0, 33.0), (2022, -8.0, 45.0),
        (2023, 11.0, 31.0), (2024, 13.0, 32.0),
    ):
        write_month(year, low, high)

    limits = build_temperature_limits(tmp_path)

    assert dict(limits.schema) == EXPECTED_SCHEMA
    assert limits.rows() == [("A001", 1, 5, 11.0, 32.0)]


def test_station_and_month_need_three_years(write_month, tmp_path):
    for year in (2022, 2023, 2024):
        write_month(year, 10.0, 30.0, station="A001")
    for year in (2023, 2024):
        write_month(year, 10.0, 30.0, station="A002")
        write_month(year, 10.0, 30.0, station="A001", month=2)

    limits = build_temperature_limits(tmp_path)

    assert limits.select("station_code", "month", "years").rows() == [("A001", 1, 3)]


def test_month_with_few_hours_does_not_count_as_a_year(write_month, tmp_path):
    write_month(2022, 10.0, 30.0)
    write_month(2023, 10.0, 30.0)
    write_month(2024, 10.0, 30.0, hours=ENOUGH_HOURS - 1)

    assert build_temperature_limits(tmp_path).is_empty()


def test_hours_without_temperature_are_not_counted(write_month, tmp_path):
    write_month(2022, 10.0, 30.0)
    write_month(2023, 10.0, 30.0)
    write_month(2024, 10.0, 30.0, temp=None)

    assert build_temperature_limits(tmp_path).is_empty()


def test_limits_come_in_station_and_month_order(write_month, tmp_path):
    for year in (2022, 2023, 2024):
        for station, month in (("A002", 1), ("A001", 12), ("A001", 2)):
            write_month(year, 10.0, 30.0, station=station, month=month)

    limits = build_temperature_limits(tmp_path)

    # A ordem fixa evita diferenças falsas no git.
    assert limits.select("station_code", "month").rows() == [
        ("A001", 2), ("A001", 12), ("A002", 1),
    ]


def test_without_observations_the_calculation_fails(tmp_path):
    with pytest.raises(FileNotFoundError):
        build_temperature_limits(tmp_path)


# --- CSV e meses vizinhos --------------------------------------------------


def test_csv_keeps_the_table(tmp_path):
    path = tmp_path / "reference" / "limits.csv"
    limits = table(("A001", 1, 22, 16.25, 30.45), ("A002", 7, 3, -1.5, 25.0))

    write_temperature_limits(limits, path)

    # Meses isolados: não há vizinho para dar folga.
    saved = read_temperature_limits(path)
    assert dict(saved.schema) == EXPECTED_SCHEMA
    assert saved.equals(limits)


def test_each_month_uses_the_widest_limit_among_its_neighbors(tmp_path):
    path = tmp_path / "limits.csv"
    write_temperature_limits(
        table(
            ("A001", 4, 5, 15.0, 33.0),
            ("A001", 5, 5, 10.0, 30.0),
            ("A001", 6, 5, 8.0, 28.0),
            ("A001", 7, 5, 9.0, 29.0),
        ),
        path,
    )

    limits = read_temperature_limits(path).select("month", "low", "high")

    # Março e agosto são vizinhos, mas sem linha própria seguem sem limite.
    assert limits.rows() == [
        (4, 10.0, 33.0), (5, 8.0, 33.0), (6, 8.0, 30.0), (7, 8.0, 29.0),
    ]


def test_december_and_january_are_neighbors(tmp_path):
    path = tmp_path / "limits.csv"
    write_temperature_limits(
        table(("A001", 1, 5, 18.0, 35.0), ("A001", 12, 5, 15.0, 32.0)), path
    )

    limits = read_temperature_limits(path).select("month", "low", "high")

    assert limits.rows() == [(1, 15.0, 35.0), (12, 15.0, 35.0)]


def test_other_stations_do_not_change_the_limit(tmp_path):
    path = tmp_path / "limits.csv"
    limits = table(("A001", 1, 5, 18.0, 35.0), ("A002", 2, 5, 2.0, 40.0))
    write_temperature_limits(limits, path)

    assert read_temperature_limits(path).equals(limits)


def test_repeated_station_and_month_is_rejected(tmp_path):
    # Uma edição errada do CSV registraria o mesmo valor duas vezes.
    path = tmp_path / "limits.csv"
    row = ("A001", 1, 5, 18.0, 35.0)
    write_temperature_limits(table(row, row), path)

    with pytest.raises(pl.exceptions.PolarsError):
        read_temperature_limits(path)


def test_missing_csv_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        read_temperature_limits(tmp_path / "limits.csv")


# --- Comando ---------------------------------------------------------------


@pytest.fixture
def project(tmp_path, monkeypatch):
    """Raiz temporária: os caminhos do comando são relativos a ela."""
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "processed").symlink_to(tmp_path)
    monkeypatch.chdir(tmp_path)
    return tmp_path


def test_command_writes_the_table(write_month, project):
    for year in (2022, 2023, 2024):
        write_month(year, 10.0, 30.0)

    limits_module.main()

    path = project / "reference" / "temperature_limits.csv"
    assert path.read_text().splitlines() == [
        "station_code,month,years,low,high", "A001,1,3,10.00,30.00",
    ]


def test_command_without_observations_keeps_the_previous_table(project):
    path = project / "reference" / "temperature_limits.csv"
    path.parent.mkdir()
    path.write_text("tabela anterior")

    with pytest.raises(FileNotFoundError):
        limits_module.main()

    assert path.read_text() == "tabela anterior"
