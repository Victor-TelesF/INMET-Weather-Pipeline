"""Transform do INMET (cenários T1 a T11 do PLANNING.md, metadados e cabeçalhos
fora da spec), só com registros em memória."""

import logging
import re
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest

from inmet_weather_pipeline.transform.transformer import InmetTransformer
from inmet_weather_pipeline.contracts.records import (
    InmetFileRecord,
    StationMetadata,
    TransformedFile,
)

TRANSFORM_LOGGER = "inmet_weather_pipeline.transform.transformer"

# Esquema de saída escrito à mão, independente de OUTPUT_SCHEMA e SOURCE_LABELS.
FIRST_COLUMNS = ["station_code", "file_id", "observed_at"]
EXPECTED_SCHEMA = {
    "station_code": pl.String,
    "file_id": pl.String,
    "observed_at": pl.Datetime("us", "UTC"),
    "precip": pl.Float32,
    "pressure": pl.Float32,
    "pressure_max": pl.Float32,
    "pressure_min": pl.Float32,
    "radiation": pl.Float32,
    "temp": pl.Float32,
    "temp_max": pl.Float32,
    "temp_min": pl.Float32,
    "dew_point": pl.Float32,
    "dew_point_max": pl.Float32,
    "dew_point_min": pl.Float32,
    "humidity": pl.Int16,
    "humidity_max": pl.Int16,
    "humidity_min": pl.Int16,
    "wind_dir": pl.Int16,
    "wind_speed": pl.Float32,
    "wind_gust": pl.Float32,
}

# Posição de algumas colunas nas linhas da fixture ``observation_rows``.
PRECIP, PRESSURE, TEMP, HUMIDITY, WIND_DIR, WIND_GUST, WIND_SPEED = 2, 3, 7, 15, 16, 17, 18


@pytest.fixture
def make_record(metadata_rows, columns, observation_rows):
    def make(*, station="A702", year=2024, header=None, rows=None, metadata=None):
        if metadata is None:
            metadata = [row.copy() for row in metadata_rows]
            metadata[3][1] = station
        return InmetFileRecord(
            file_id=f"{station}_{year}",
            path=Path(f"INMET_SE_SP_{station}_SINTETICA_01-01-{year}_A_31-12-{year}.CSV"),
            metadata=[row.copy() for row in metadata],
            header=list(columns if header is None else header),
            rows=[row.copy() for row in (observation_rows if rows is None else rows)],
        )

    return make


@pytest.fixture
def logs(caplog):
    caplog.set_level(logging.WARNING, logger=TRANSFORM_LOGGER)
    return caplog


def warnings(caplog):
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == TRANSFORM_LOGGER and record.levelno == logging.WARNING
    ]


def transform(*records):
    return list(InmetTransformer(iter(records)).iter_transformed_files())


def test_t1_profile_2010_produces_output_schema(
    make_record, metadata_rows, columns, observation_rows, logs,
):
    columns[:2] = ["DATA (YYYY-MM-DD)", "HORA (UTC)"]
    columns[6] = "RADIACAO GLOBAL (KJ/m²)"
    for row in observation_rows:
        row[0] = "2010-01-01"
    observation_rows[0][1] = "00:00"
    observation_rows[1][1] = "01:00"
    record = make_record(year=2010)

    (result,) = transform(record)

    assert isinstance(result, TransformedFile)
    assert (result.file_id, result.path) == (record.file_id, record.path)
    assert result.data.columns[:3] == FIRST_COLUMNS
    assert dict(result.data.schema) == EXPECTED_SCHEMA
    assert result.data.height == 2
    assert result.data["station_code"].to_list() == ["A702", "A702"]
    assert result.data["file_id"].to_list() == [record.file_id, record.file_id]
    assert result.data["observed_at"].to_list() == [
        datetime(2010, 1, 1, 0, 0, tzinfo=UTC),
        datetime(2010, 1, 1, 1, 0, tzinfo=UTC),
    ]
    assert result.data["pressure"][0] == pytest.approx(951.9, rel=1e-6)
    assert warnings(logs) == []


def test_t2_profile_2024_parses_utc_suffix(make_record, logs):
    (result,) = transform(make_record())

    assert result.data.columns[:3] == FIRST_COLUMNS
    assert dict(result.data.schema) == EXPECTED_SCHEMA
    assert result.data["observed_at"].to_list() == [
        datetime(2024, 1, 1, 0, 0, tzinfo=UTC),
        datetime(2024, 1, 1, 1, 0, tzinfo=UTC),
    ]
    assert warnings(logs) == []


def test_t3_sentinel_and_empty_become_null_without_log(
    make_record, observation_rows, logs,
):
    row = observation_rows[0]
    row[PRECIP], row[TEMP] = "-9999", ""
    row[HUMIDITY], row[WIND_DIR] = "-9999", ""

    (result,) = transform(make_record())

    first = result.data.row(0, named=True)
    assert [first[name] for name in ("precip", "temp", "humidity", "wind_dir")] == [
        None, None, None, None,
    ]
    assert warnings(logs) == []


def test_t4_decimal_comma_and_zero(make_record, observation_rows, logs):
    observation_rows[0][PRESSURE] = ",5"
    observation_rows[1][PRESSURE] = "996,3"
    observation_rows[0][PRECIP] = "0"

    (result,) = transform(make_record())

    pressure = result.data["pressure"].to_list()
    assert pressure == [pytest.approx(0.5), pytest.approx(996.3, rel=1e-6)]
    assert result.data["precip"][0] == 0.0
    assert warnings(logs) == []


def test_t5_humidity_rounds_half_to_even(make_record, observation_rows, logs):
    observation_rows[0][HUMIDITY] = "84,5"
    observation_rows[1][HUMIDITY] = "85,5"

    (result,) = transform(make_record())

    assert result.data["humidity"].dtype == pl.Int16
    assert result.data["humidity"].to_list() == [84, 86]
    assert warnings(logs) == []


def test_t6_unconvertible_value_becomes_null_and_is_logged(
    make_record, observation_rows, logs,
):
    observation_rows[0][WIND_SPEED] = "abc"
    record = make_record()

    (result,) = transform(record)

    assert result.data["wind_speed"][0] is None
    assert result.data["wind_speed"][1] == pytest.approx(1.7, rel=1e-6)
    (message,) = warnings(logs)
    assert record.file_id in message
    assert "wind_speed" in message
    assert "abc" in message
    assert re.search(r"falhas\W*1\b", message)


def test_t7_missing_expected_column_skips_file(make_record, columns, observation_rows, logs):
    position = columns.index("VENTO, RAJADA MAXIMA (m/s)")
    del columns[position]
    for row in observation_rows:
        del row[position]
    record = make_record()

    assert transform(record) == []

    (message,) = warnings(logs)
    assert record.file_id in message
    assert "InvalidInmetSchemaError" in message
    assert "wind_gust" in message


def test_t8_extra_column_skips_file(make_record, columns, observation_rows, logs):
    columns.insert(-1, "COLUNA NOVA")
    for row in observation_rows:
        row.insert(-1, "7")
    record = make_record()

    assert transform(record) == []

    (message,) = warnings(logs)
    assert record.file_id in message
    assert "InvalidInmetSchemaError" in message
    assert "COLUNA NOVA" in message


def test_t9_invalid_file_between_valid_ones_does_not_stop_batch(
    make_record, columns, observation_rows, logs,
):
    first = make_record(station="A701")
    invalid = make_record(
        station="A702",
        header=[*columns[:-1], "COLUNA NOVA", ""],
        rows=[[*row[:-1], "7", ""] for row in observation_rows],
    )
    last = make_record(station="A703")

    results = transform(first, invalid, last)

    assert [(result.file_id, result.path) for result in results] == [
        (first.file_id, first.path),
        (last.file_id, last.path),
    ]
    (message,) = warnings(logs)
    assert invalid.file_id in message


def test_t10_generator_is_lazy(make_record):
    consumed = []

    def records():
        for station in ("A701", "A702"):
            consumed.append(station)
            yield make_record(station=station)

    files = InmetTransformer(records()).iter_transformed_files()
    assert consumed == []

    first = next(files)
    assert first.file_id == "A701_2024"
    assert consumed == ["A701"]


def test_t11_empty_iterator_emits_nothing(logs):
    assert transform() == []
    assert warnings(logs) == []


# --- Metadados da estação ---------------------------------------------------

EXPECTED_METADATA = StationMetadata(
    station_code="A702",
    region="SE",
    uf="SP",
    name="SÃO PAULO - MIRANTE",
    latitude=-23.496294,
    longitude=-46.620088,
    altitude=792.06,
    founded_on=date(2000, 5, 7),
)


def test_metadata_profile_2024_is_typed(make_record, logs):
    (result,) = transform(make_record())

    assert result.metadata == EXPECTED_METADATA
    assert warnings(logs) == []


def test_metadata_profile_2000_2015_is_read_by_position(make_record, metadata_rows, logs):
    # Rótulos com acento e data ISO do perfil antigo: só a posição importa.
    metadata_rows[0][0] = "REGIÃO:"
    metadata_rows[2][0] = "ESTAÇÃO:"
    metadata_rows[7] = ["DATA DE FUNDAÇÃO (YYYY-MM-DD):", "2000-05-07"]

    (result,) = transform(make_record())

    assert result.metadata == EXPECTED_METADATA
    assert warnings(logs) == []


def test_unconvertible_metadata_becomes_none_and_keeps_file(
    make_record, metadata_rows, logs,
):
    metadata_rows[4][1] = "abc"          # latitude
    metadata_rows[6] = ["ALTITUDE:"]     # linha sem o campo do valor
    metadata_rows[7][1] = "31/02/19"     # data inexistente
    record = make_record()

    (result,) = transform(record)

    assert result.metadata.latitude is None
    assert result.metadata.altitude is None
    assert result.metadata.founded_on is None
    assert result.metadata.longitude == EXPECTED_METADATA.longitude
    assert result.data.height == 2

    messages = warnings(logs)
    assert len(messages) == 3
    assert all(record.file_id in message for message in messages)
    for field, raw_value in (("latitude", "abc"), ("altitude", ""), ("founded_on", "31/02/19")):
        (message,) = [message for message in messages if field in message]
        assert repr(raw_value) in message


def test_wmo_code_mismatch_warns_and_keeps_file_id_code(
    make_record, metadata_rows, logs,
):
    metadata_rows[3][1] = "A999"
    record = make_record(station="A702", metadata=metadata_rows)

    (result,) = transform(record)

    assert result.metadata.station_code == "A702"
    assert result.data["station_code"].unique().to_list() == ["A702"]
    (message,) = warnings(logs)
    assert record.file_id in message
    assert "A999" in message


# --- Conversões fora do esperado --------------------------------------------

def test_invalid_date_becomes_null_and_is_logged(make_record, observation_rows, logs):
    observation_rows[0][0] = "2024/13/01"
    record = make_record()

    (result,) = transform(record)

    assert result.data["observed_at"].to_list() == [
        None,
        datetime(2024, 1, 1, 1, 0, tzinfo=UTC),
    ]
    (message,) = warnings(logs)
    assert record.file_id in message
    assert "observed_at" in message
    assert "2024/13/01" in message


def test_int16_out_of_range_becomes_null_and_is_logged(
    make_record, observation_rows, logs,
):
    observation_rows[0][WIND_DIR] = "99999"
    record = make_record()

    (result,) = transform(record)

    assert result.data["wind_dir"].to_list() == [None, 120]
    (message,) = warnings(logs)
    assert record.file_id in message
    assert "wind_dir" in message
    assert "99999" in message


# --- Cabeçalhos fora da spec ------------------------------------------------

def _filled_trailing_label(columns):
    columns[-1] = "RÓTULO NO FIM"


def _repeated_label(columns):
    columns[3] = columns[2]


def _two_labels_for_the_same_column(columns):
    columns[2] = "DATA (YYYY-MM-DD)"


@pytest.mark.parametrize(
    "break_header",
    [_filled_trailing_label, _repeated_label, _two_labels_for_the_same_column],
    ids=["ultimo-rotulo-preenchido", "rotulo-repetido", "dois-rotulos-mesma-coluna"],
)
def test_out_of_spec_header_skips_file_and_batch_continues(
    make_record, columns, logs, break_header,
):
    valid_header = list(columns)
    break_header(columns)
    invalid = make_record(station="A701")
    valid = make_record(station="A703", header=valid_header)

    results = transform(invalid, valid)

    assert [result.file_id for result in results] == [valid.file_id]
    (message,) = warnings(logs)
    assert invalid.file_id in message
    assert "InvalidInmetSchemaError" in message


# --- Resumo ------------------------------------------------------------------


@pytest.fixture
def summaries(caplog):
    """Devolve os campos ``chave=valor`` de cada resumo INFO emitido até agora."""
    caplog.set_level(logging.INFO, logger=TRANSFORM_LOGGER)

    def read():
        return [
            dict(re.findall(r"(\w+)=([^|\s]+)", record.getMessage()))
            for record in caplog.records
            if record.name == TRANSFORM_LOGGER and record.levelno == logging.INFO
        ]

    return read


def seconds(summary, field="tempo"):
    return float(summary[field].removesuffix("s"))


def test_summary_counts_only_delivered_files(make_record, columns, summaries):
    invalid = make_record(station="A702", header=[*columns[:-1], "sobra"])

    transform(make_record(station="A701"), invalid, make_record(station="A703"))

    (summary,) = summaries()
    assert summary["arquivos"] == "2"


def test_summary_waits_for_the_iteration_to_finish(make_record, summaries):
    files = InmetTransformer(iter([make_record()])).iter_transformed_files()

    next(files)
    assert summaries() == []

    assert list(files) == []
    assert len(summaries()) == 1


def test_partial_consumption_emits_no_summary(make_record, summaries):
    files = InmetTransformer(iter([make_record()])).iter_transformed_files()

    next(files)
    files.close()

    assert summaries() == []


def test_elapsed_time_excludes_the_other_stages(make_record, summaries, clock):
    def slow_records():
        for station in ("A701", "A702"):
            clock.wait(1000)
            yield make_record(station=station)

    for _ in InmetTransformer(slow_records()).iter_transformed_files():
        clock.wait(1000)

    # Ao menos 1 s de relógio por arquivo, sem as esperas de 1000 s.
    (summary,) = summaries()
    assert 2 <= seconds(summary) < 1000


def test_elapsed_time_includes_skipped_files(make_record, columns, summaries, clock):
    assert transform(make_record(header=[*columns[:-1], "sobra"])) == []

    (summary,) = summaries()
    assert summary["arquivos"] == "0"
    assert seconds(summary) >= 1


def test_cpu_excludes_the_other_stages(make_record, summaries, clock):
    def costly_records():
        for station in ("A701", "A702"):
            clock.cpu.wait(1000)
            yield make_record(station=station)

    for _ in InmetTransformer(costly_records()).iter_transformed_files():
        clock.cpu.wait(1000)

    # Ao menos 10 s de CPU por arquivo, sem os 1000 s das outras etapas.
    (summary,) = summaries()
    assert 20 <= seconds(summary, "cpu") < 1000


def test_cpu_includes_skipped_files(make_record, columns, summaries, clock):
    assert transform(make_record(header=[*columns[:-1], "sobra"])) == []

    (summary,) = summaries()
    assert seconds(summary, "cpu") >= 10
