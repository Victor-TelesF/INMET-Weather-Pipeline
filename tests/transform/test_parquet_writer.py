"""ParquetWriter (seção 2.1 do PLANNING.md): caminhos, conteúdo gravado, lote
vazio, falhas de gravação e logs. Só com registros em memória e ``tmp_path``."""

import logging
import re
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest

from inmet_weather_pipeline.contracts.records import CheckedFile, StationMetadata
from inmet_weather_pipeline.contracts.schema import OUTPUT_SCHEMA, QUALITY_RECORD_SCHEMA
from inmet_weather_pipeline.transform.parquet_writer import ParquetWriter

WRITER_LOGGER = "inmet_weather_pipeline.transform.parquet_writer"

# Esquema dos metadados escrito à mão, independente de STATION_METADATA_SCHEMA.
EXPECTED_METADATA_SCHEMA = {
    "station_code": pl.String,
    "region": pl.String,
    "uf": pl.String,
    "name": pl.String,
    "latitude": pl.Float64,
    "longitude": pl.Float64,
    "altitude": pl.Float64,
    "founded_on": pl.Date,
    "file_id": pl.String,
    "source_path": pl.String,
}


# Esquema dos registros escrito à mão (Q15), igual nas duas tabelas.
EXPECTED_RECORD_SCHEMA = {
    "file_id": pl.String,
    "observed_at": pl.Datetime("us", "UTC"),
    "variable": pl.String,
    "value": pl.Float32,
    "rule": pl.String,
}

# Atributo do ``CheckedFile`` e pasta de destino têm o mesmo nome.
RECORD_TABLES = ("quarantine", "suspects")


def csv_name(station, year=2024, start="01-01"):
    return f"INMET_CO_DF_{station}_SINTETICA_{start}-{year}_A_31-12-{year}"


def record_frame(file_id, year, records):
    """Registros da qualidade a partir de ``(variável, valor, regra)``."""
    return pl.DataFrame(
        [
            (file_id, datetime(year, 1, 1, tzinfo=UTC), *record)
            for record in records
        ],
        schema=QUALITY_RECORD_SCHEMA,
        orient="row",
    )


@pytest.fixture
def make_file():
    def make(
        station="A001", *, year=2024, start="01-01", rows=2,
        quarantine=(), suspects=(), **metadata,
    ):
        file_id = f"{station}_{year}"
        fields = {
            "station_code": station,
            "region": "CO",
            "uf": "DF",
            "name": "SINTETICA",
            "latitude": -15.789444,
            "longitude": -47.925833,
            "altitude": 1160.96,
            "founded_on": date(2000, 5, 7),
        }
        data = pl.DataFrame(
            [
                {
                    "station_code": station,
                    "file_id": file_id,
                    "observed_at": datetime(year, 1, 1, hour, tzinfo=UTC),
                    "temp": 20.5 + hour,
                    "humidity": 80 + hour,
                    "precip": None,
                }
                for hour in range(rows)
            ],
            schema=OUTPUT_SCHEMA,
        )
        return CheckedFile(
            file_id=file_id,
            path=Path(f"data/raw/inmet/{year}/{csv_name(station, year, start)}.CSV"),
            metadata=StationMetadata(**(fields | metadata)),
            data=data,
            quarantine=record_frame(file_id, year, quarantine),
            suspects=record_frame(file_id, year, suspects),
        )

    return make


@pytest.fixture
def logs(caplog):
    caplog.set_level(logging.INFO, logger=WRITER_LOGGER)
    return caplog


@pytest.fixture
def fail_writing(monkeypatch):
    """Faz a gravação falhar no meio, só para os caminhos que contêm ``text``."""

    def install(text, error):
        real_write = pl.DataFrame.write_parquet

        def write_parquet(df, file, *args, **kwargs):
            if text in str(file):
                Path(file).write_bytes(b"PAR1 incompleto")
                raise error
            return real_write(df, file, *args, **kwargs)

        monkeypatch.setattr(pl.DataFrame, "write_parquet", write_parquet)

    return install


def messages(caplog, minimum, maximum=logging.CRITICAL):
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == WRITER_LOGGER and minimum <= record.levelno <= maximum
    ]


def parquet_files(root):
    return sorted(str(path.relative_to(root)) for path in root.rglob("*.parquet"))


# --- Caminhos e conteúdo ---------------------------------------------------


def test_observations_go_to_one_parquet_per_csv(make_file, tmp_path):
    files = [make_file("A001", rows=2), make_file("A002", rows=3)]

    written = ParquetWriter(iter(files), tmp_path).write_all()

    folder = tmp_path / "observations" / "2024"
    assert written == [
        folder / f"{csv_name('A001')}.parquet",
        folder / f"{csv_name('A002')}.parquet",
    ]
    for file, path in zip(files, written, strict=True):
        saved = pl.read_parquet(path)
        assert saved.schema == file.data.schema
        assert saved.equals(file.data)


def test_metadata_has_one_row_per_file_in_a_single_parquet(make_file, tmp_path):
    files = [make_file("A001", name="BRASILIA"), make_file("A002", name="GOIANIA")]

    ParquetWriter(iter(files), tmp_path).write_all()

    saved = pl.read_parquet(tmp_path / "station_metadata" / "2024.parquet")
    assert saved.columns == list(EXPECTED_METADATA_SCHEMA)
    assert dict(saved.schema) == EXPECTED_METADATA_SCHEMA
    assert saved.rows() == [
        (
            station, "CO", "DF", name, -15.789444, -47.925833, 1160.96,
            date(2000, 5, 7), f"{station}_2024",
            f"data/raw/inmet/2024/{csv_name(station)}.CSV",
        )
        for station, name in (("A001", "BRASILIA"), ("A002", "GOIANIA"))
    ]


def test_missing_metadata_stays_null_with_the_right_type(make_file, tmp_path):
    file = make_file(latitude=None, longitude=None, altitude=None, founded_on=None)

    ParquetWriter(iter([file]), tmp_path).write_all()

    saved = pl.read_parquet(tmp_path / "station_metadata" / "2024.parquet")
    assert dict(saved.schema) == EXPECTED_METADATA_SCHEMA
    assert saved.select("latitude", "longitude", "altitude", "founded_on").row(0) == (
        None, None, None, None,
    )


def test_same_file_id_in_two_csvs_keeps_both(make_file, tmp_path):
    # E5: duplicata de estação e ano não é erro; nenhum arquivo prevalece.
    files = [make_file(start="01-01", rows=1), make_file(start="01-07", rows=2)]

    written = ParquetWriter(iter(files), tmp_path).write_all()

    assert [pl.read_parquet(path).height for path in written] == [1, 2]
    metadata = pl.read_parquet(tmp_path / "station_metadata" / "2024.parquet")
    assert metadata["file_id"].to_list() == ["A001_2024", "A001_2024"]
    assert metadata["source_path"].n_unique() == 2


def test_running_again_replaces_the_same_files(make_file, tmp_path):
    ParquetWriter(iter([make_file(rows=1)]), tmp_path).write_all()
    before = parquet_files(tmp_path)

    (path,) = ParquetWriter(iter([make_file(rows=3)]), tmp_path).write_all()

    assert parquet_files(tmp_path) == before
    assert pl.read_parquet(path).height == 3
    metadata = pl.read_parquet(tmp_path / "station_metadata" / "2024.parquet")
    assert metadata.height == 1
    assert list(tmp_path.rglob("*.tmp")) == []


# --- Quarentena e suspeitos ------------------------------------------------


def test_records_of_all_files_go_to_one_parquet_per_year(make_file, tmp_path):
    files = [
        make_file(
            "A001",
            quarantine=[("humidity", 130.0, "regra-q")],
            suspects=[("temp_min", 25.0, "regra-s"), ("temp_max", 20.0, "regra-s")],
        ),
        make_file("A002"),
        make_file("A003", quarantine=[("wind_gust", 93.5, "regra-q")]),
    ]

    ParquetWriter(iter(files), tmp_path).write_all()

    midnight = datetime(2024, 1, 1, tzinfo=UTC)
    quarantine = pl.read_parquet(tmp_path / "quarantine" / "2024.parquet")
    suspects = pl.read_parquet(tmp_path / "suspects" / "2024.parquet")
    assert dict(quarantine.schema) == EXPECTED_RECORD_SCHEMA
    assert dict(suspects.schema) == EXPECTED_RECORD_SCHEMA
    assert sorted(quarantine.rows()) == [
        ("A001_2024", midnight, "humidity", 130.0, "regra-q"),
        ("A003_2024", midnight, "wind_gust", 93.5, "regra-q"),
    ]
    assert sorted(suspects.rows()) == [
        ("A001_2024", midnight, "temp_max", 20.0, "regra-s"),
        ("A001_2024", midnight, "temp_min", 25.0, "regra-s"),
    ]


@pytest.mark.parametrize("table", RECORD_TABLES)
def test_year_without_records_still_has_an_empty_table(make_file, tmp_path, table):
    ParquetWriter(iter([make_file()]), tmp_path).write_all()

    saved = pl.read_parquet(tmp_path / table / "2024.parquet")
    assert saved.is_empty()
    assert dict(saved.schema) == EXPECTED_RECORD_SCHEMA


@pytest.mark.parametrize("table", RECORD_TABLES)
def test_running_again_clears_the_previous_records(make_file, tmp_path, table):
    before = make_file(**{table: [("humidity", 130.0, "regra")]})
    ParquetWriter(iter([before]), tmp_path).write_all()
    assert pl.read_parquet(tmp_path / table / "2024.parquet").height == 1

    ParquetWriter(iter([make_file()]), tmp_path).write_all()

    assert pl.read_parquet(tmp_path / table / "2024.parquet").is_empty()


@pytest.mark.parametrize("table", RECORD_TABLES)
def test_each_year_has_its_own_records(make_file, tmp_path, table):
    for year in (2023, 2024):
        file = make_file(year=year, **{table: [("humidity", 130.0, "regra")]})
        ParquetWriter(iter([file]), tmp_path).write_all()

    for year in (2023, 2024):
        saved = pl.read_parquet(tmp_path / table / f"{year}.parquet")
        assert saved["file_id"].to_list() == [f"A001_{year}"]


# --- Consumo sob demanda e lote vazio --------------------------------------


def test_constructor_does_not_consume_nor_create_folders(make_file, tmp_path):
    files = iter([make_file()])
    destination = tmp_path / "processed"

    ParquetWriter(files, destination)

    assert not destination.exists()
    assert next(files).file_id == "A001_2024"


def test_each_file_is_written_before_the_next_is_requested(make_file, tmp_path):
    folder = tmp_path / "observations" / "2024"

    def files():
        yield make_file("A001")
        assert (folder / f"{csv_name('A001')}.parquet").exists()
        yield make_file("A002")

    assert len(ParquetWriter(files(), tmp_path).write_all()) == 2


def test_empty_batch_only_warns(tmp_path, logs):
    assert ParquetWriter(iter([]), tmp_path).write_all() == []

    assert len(messages(logs, logging.WARNING, logging.WARNING)) == 1
    assert list(tmp_path.iterdir()) == []


# --- Falhas de gravação ----------------------------------------------------

# Sem permissão, o Polars lança um OSError; com o disco cheio, um ComputeError.
WRITE_ERRORS = [
    pytest.param(PermissionError(13, "Permission denied"), id="os-error"),
    pytest.param(
        pl.exceptions.ComputeError("No space left on device"), id="polars-error"
    ),
]


@pytest.mark.parametrize("error", WRITE_ERRORS)
def test_write_failure_stops_the_batch(make_file, tmp_path, fail_writing, error):
    files = iter([make_file("A001"), make_file("A002"), make_file("A003")])
    fail_writing("A002", error)

    with pytest.raises(type(error)) as raised:
        ParquetWriter(files, tmp_path).write_all()

    assert raised.value is error
    # O primeiro fica no disco; não há Parquet incompleto nem metadados.
    assert parquet_files(tmp_path) == [
        f"observations/2024/{csv_name('A001')}.parquet"
    ]
    assert next(files).file_id == "A003_2024"


@pytest.mark.parametrize("error", WRITE_ERRORS)
def test_write_failure_logs_which_file_failed(
    make_file, tmp_path, fail_writing, logs, error
):
    fail_writing("A002", error)

    with pytest.raises(type(error)):
        ParquetWriter(
            iter([make_file("A001"), make_file("A002")]), tmp_path
        ).write_all()

    failures = messages(logs, logging.WARNING)
    assert len(failures) == 1, "a falha de gravação deve gerar um registro no log"
    assert csv_name("A002") in failures[0]
    assert csv_name("A001") not in failures[0]
    # Lote interrompido não tem resumo.
    assert messages(logs, logging.INFO, logging.INFO) == []


def test_write_failure_keeps_the_previous_parquet(make_file, tmp_path, fail_writing):
    (path,) = ParquetWriter(iter([make_file(rows=2)]), tmp_path).write_all()
    fail_writing("A001", OSError(28, "No space left on device"))

    with pytest.raises(OSError):
        ParquetWriter(iter([make_file(rows=5)]), tmp_path).write_all()

    assert pl.read_parquet(path).height == 2


@pytest.mark.parametrize("table", RECORD_TABLES)
def test_record_table_failure_is_logged_and_stops_without_summary(
    make_file, tmp_path, fail_writing, logs, table
):
    error = OSError(28, "No space left on device")
    target = tmp_path / table / "2024.parquet"
    fail_writing(str(tmp_path / table), error)

    with pytest.raises(OSError) as raised:
        ParquetWriter(iter([make_file()]), tmp_path).write_all()

    assert raised.value is error
    assert not target.exists()
    (failure,) = messages(logs, logging.WARNING)
    assert str(target) in failure
    assert messages(logs, logging.INFO, logging.INFO) == []


# --- Resumo ----------------------------------------------------------------


def test_complete_batch_logs_one_summary_with_files_and_rows(
    make_file, tmp_path, logs
):
    files = [make_file("A001", rows=3), make_file("A002", rows=4)]

    ParquetWriter(iter(files), tmp_path).write_all()

    summaries = messages(logs, logging.INFO, logging.INFO)
    assert len(summaries) == 1, "o lote completo deve gerar um resumo INFO"
    # O caminho temporário pode ter números; só interessam as contagens.
    numbers = re.findall(r"\b\d+\b", summaries[0].replace(str(tmp_path), ""))
    assert {"2", "7"} <= set(numbers)


def test_elapsed_time_excludes_the_transform(make_file, tmp_path, logs, clock):
    def slow_files():
        for station in ("A001", "A002"):
            clock.wait(1000)
            yield make_file(station)

    ParquetWriter(slow_files(), tmp_path).write_all()

    (summary,) = messages(logs, logging.INFO, logging.INFO)
    elapsed = float(re.search(r"tempo=([\d.]+)s", summary)[1])
    # Ao menos 1 s por arquivo e 1 s dos metadados, sem as esperas de 1000 s.
    assert 3 <= elapsed < 1000


def test_cpu_excludes_the_transform(make_file, tmp_path, logs, clock):
    def costly_files():
        for station in ("A001", "A002"):
            clock.cpu.wait(1000)
            yield make_file(station)

    ParquetWriter(costly_files(), tmp_path).write_all()

    (summary,) = messages(logs, logging.INFO, logging.INFO)
    cpu = float(re.search(r"cpu=([\d.]+)s", summary)[1])
    # Ao menos 10 s por arquivo e 10 s dos metadados, sem os 1000 s da Transform.
    assert 30 <= cpu < 1000
