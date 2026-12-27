"""QualityChecker, passos 1 a 5 de ``planning/04-transform-quality.md``: valores
impossíveis viram nulo e vão para a quarentena; suspeitos ficam e são
registrados. Só com observações em memória.

A tabela de limites de temperatura é testada em ``test_temperature_limits.py``, e a
radiação fora de escala (passo 6), em ``test_radiation.py``.
"""

import logging
import re
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest

from inmet_weather_pipeline.contracts.records import StationMetadata, TransformedFile
from inmet_weather_pipeline.contracts.schema import OUTPUT_SCHEMA, Rule
from inmet_weather_pipeline.transform.quality.checker import QualityChecker
from inmet_weather_pipeline.transform.quality.temperature_limits import (
    TEMPERATURE_LIMITS_SCHEMA,
)

QUALITY_LOGGER = "inmet_weather_pipeline.transform.quality.checker"

FILE_ID = "A001_2024"

# Esquema dos registros escrito à mão (Q15): o mesmo na quarentena e nos suspeitos.
RECORD_SCHEMA = {
    "file_id": pl.String,
    "observed_at": pl.Datetime("us", "UTC"),
    "variable": pl.String,
    "value": pl.Float32,
    "rule": pl.String,
}

# Observação normal: nenhum valor é impossível nem suspeito.
NORMAL = {
    "precip": 0.0,
    "pressure": 885.0,
    "pressure_max": 885.5,
    "pressure_min": 884.5,
    "radiation": 1200.0,
    "temp": 24.0,
    "temp_max": 25.0,
    "temp_min": 23.0,
    "dew_point": 18.0,
    "dew_point_max": 19.0,
    "dew_point_min": 17.0,
    "humidity": 70,
    "humidity_max": 75,
    "humidity_min": 65,
    "wind_dir": 180,
    "wind_speed": 2.0,
    "wind_gust": 5.0,
}

# Faixas válidas escritas à mão (Q6 e Q11), com os extremos incluídos.
HUMIDITY = ("humidity", "humidity_max", "humidity_min")
PRESSURE = ("pressure", "pressure_max", "pressure_min")
TEMPERATURE = (
    "temp", "temp_max", "temp_min", "dew_point", "dew_point_max", "dew_point_min",
)
WIND = ("wind_speed", "wind_gust")

VALID_EXTREMES = [
    *[(name, value) for name in HUMIDITY for value in (0, 100)],
    *[("wind_dir", value) for value in (0, 360)],
    *[(name, 0.0) for name in ("precip", "radiation")],
    *[(name, value) for name in PRESSURE for value in (300.0, 1100.0)],
    *[(name, value) for name in TEMPERATURE for value in (-90.0, 60.0)],
    *[(name, value) for name in WIND for value in (0.0, 75.0)],
]

JUST_OUTSIDE = [
    *[(name, value) for name in HUMIDITY for value in (-1, 101)],
    *[("wind_dir", value) for value in (-1, 361)],
    *[(name, -0.1) for name in ("precip", "radiation")],
    *[(name, value) for name in PRESSURE for value in (299.9, 1100.1)],
    *[(name, value) for name in TEMPERATURE for value in (-90.1, 60.1)],
    *[(name, value) for name in WIND for value in (-0.1, 75.1)],
]


def hour(number):
    return datetime(2024, 1, 1, number, tzinfo=UTC)


def observations(*changes, file_id=FILE_ID):
    """Uma observação por item, de hora em hora: ``NORMAL`` com as trocas dadas."""
    return pl.DataFrame(
        [
            {
                "station_code": file_id.split("_")[0],
                "file_id": file_id,
                "observed_at": hour(number),
            }
            | NORMAL
            | change
            for number, change in enumerate(changes)
        ],
        schema=OUTPUT_SCHEMA,
    )


def quarantined(result):
    """Registros da quarentena sem a regra, em ordem fixa.

    A ordem das linhas não faz parte do contrato.
    """
    return [
        (row["file_id"], row["observed_at"], row["variable"], row["value"])
        for row in result.quarantine.sort("observed_at", "variable").to_dicts()
    ]


# Passo 1: umidade (Q2, Q3, Q5 e Q6)


def test_impossible_humidity_becomes_null_and_goes_to_quarantine():
    data = observations({}, {"humidity": 130}, {})

    result = QualityChecker().check(data)

    assert result.data["humidity"].to_list() == [70, None, 70]
    assert quarantined(result) == [(FILE_ID, hour(1), "humidity", 130.0)]


def test_only_the_impossible_value_changes():
    data = observations({}, {"humidity": 130}, {})

    result = QualityChecker().check(data)

    # A linha continua, com as outras medições da mesma hora intactas.
    assert result.data.drop("humidity").equals(data.drop("humidity"))


def test_two_impossible_values_in_the_same_hour_make_two_records():
    data = observations({"humidity": 130, "humidity_min": -5}, {})

    result = QualityChecker().check(data)

    assert result.data.height == 2
    assert result.data["humidity"].to_list() == [None, 70]
    assert result.data["humidity_min"].to_list() == [None, 65]
    assert quarantined(result) == [
        (FILE_ID, hour(0), "humidity", 130.0),
        (FILE_ID, hour(0), "humidity_min", -5.0),
    ]


def test_same_variable_in_different_hours_keeps_each_original_value():
    data = observations({"humidity": 130}, {}, {"humidity": -5})

    result = QualityChecker().check(data)

    assert quarantined(result) == [
        (FILE_ID, hour(0), "humidity", 130.0),
        (FILE_ID, hour(2), "humidity", -5.0),
    ]


def test_missing_values_stay_null_without_record():
    data = observations(dict.fromkeys(NORMAL), {"humidity": None})

    result = QualityChecker().check(data)

    assert result.data.equals(data)
    assert result.quarantine.is_empty()


def test_normal_observations_pass_unchanged():
    data = observations({}, {})

    result = QualityChecker().check(data)

    assert result.data.equals(data)
    assert result.quarantine.is_empty()
    assert result.suspects.is_empty()


def test_empty_records_keep_columns_and_types():
    result = QualityChecker().check(observations({}))

    # Sem isso, o Parquet de um ano sem casos sairia com outro esquema.
    assert dict(result.quarantine.schema) == RECORD_SCHEMA
    assert dict(result.suspects.schema) == RECORD_SCHEMA


def test_each_check_returns_only_its_own_file():
    checker = QualityChecker()

    first = checker.check(observations({"humidity": 130}))
    second = checker.check(observations({"humidity": 120}, file_id="A002_2024"))

    assert quarantined(first) == [(FILE_ID, hour(0), "humidity", 130.0)]
    assert quarantined(second) == [("A002_2024", hour(0), "humidity", 120.0)]


# Passos 1 e 2: faixa de cada variável (Q6 e Q11)


@pytest.mark.parametrize(("variable", "value"), VALID_EXTREMES)
def test_value_at_the_limit_is_valid(variable, value):
    data = observations({variable: value})

    result = QualityChecker().check(data)

    assert result.data.equals(data)
    assert result.quarantine.is_empty()


@pytest.mark.parametrize(("variable", "value"), JUST_OUTSIDE)
def test_value_just_outside_the_limit_is_impossible(variable, value):
    data = observations({}, {variable: value})

    result = QualityChecker().check(data)

    assert result.data[variable].to_list() == [data[variable][0], None]
    assert result.data.drop(variable).equals(data.drop(variable))
    # O valor é o que estava nas observações, já em Float32.
    assert quarantined(result) == [
        (FILE_ID, hour(1), variable, pytest.approx(value, rel=1e-6))
    ]


def test_mixed_variables_keep_schema_and_row_count():
    # Umidade e direção são Int16; temperatura e rajada, Float32.
    data = observations(
        {"humidity": 130, "temp": 99.5}, {}, {"wind_dir": 400, "wind_gust": 93.5},
    )

    result = QualityChecker().check(data)

    assert result.data.schema == data.schema
    assert result.data.height == data.height
    assert dict(result.quarantine.schema) == RECORD_SCHEMA
    assert quarantined(result) == [
        (FILE_ID, hour(0), "humidity", 130.0),
        (FILE_ID, hour(0), "temp", 99.5),
        (FILE_ID, hour(2), "wind_dir", 400.0),
        (FILE_ID, hour(2), "wind_gust", 93.5),
    ]


def test_every_record_names_its_rule():
    data = observations({"humidity": 130, "pressure": 0.0})

    result = QualityChecker().check(data)

    # O nome exato da regra ainda não foi confirmado.
    rules = result.quarantine["rule"].to_list()
    assert len(rules) == 2
    assert all(rules)


def test_impossible_gust_is_not_also_a_suspect():
    data = observations({}, {"wind_gust": 93.5, "wind_speed": 0.2}, {})

    result = QualityChecker().check(data)

    assert result.data["wind_gust"].to_list() == [5.0, None, 5.0]
    assert quarantined(result) == [(FILE_ID, hour(1), "wind_gust", 93.5)]
    assert result.suspects.is_empty()


@pytest.mark.parametrize(
    "extreme",
    [
        pytest.param(
            {
                "temp": -51.4, "temp_max": -51.2, "temp_min": -51.6,
                "dew_point": -59.0, "dew_point_max": -58.7, "dew_point_min": -59.1,
            },
            id="antartida-C891",
        ),
        pytest.param(
            {"pressure": 720.1, "pressure_max": 720.3, "pressure_min": 720.0},
            id="altitude-A635",
        ),
        pytest.param({"precip": 145.4}, id="chuva-Aimores"),
    ],
)
def test_real_extremes_are_not_impossible(extreme):
    data = observations(extreme)

    result = QualityChecker().check(data)

    assert result.data.equals(data)
    assert result.quarantine.is_empty()


# Passo 3: suspeitos (Q4, Q12, Q13 e Q15)


def suspected(result):
    """Registros de suspeitos em ordem fixa; repetições aparecem na lista."""
    return [
        (row["observed_at"], row["variable"], row["value"], row["rule"])
        for row in result.suspects.sort("observed_at", "variable", "rule").to_dicts()
    ]


def gusts(*values):
    return observations(*({"wind_gust": value} for value in values))


def test_isolated_peak_stays_and_is_registered_once():
    data = gusts(3.3, 48.6, 8.5)

    result = QualityChecker().check(data)

    assert result.data.equals(data)
    assert result.quarantine.is_empty()
    assert dict(result.suspects.schema) == RECORD_SCHEMA
    assert result.suspects["file_id"].to_list() == [FILE_ID]
    assert suspected(result) == [
        (hour(1), "wind_gust", pytest.approx(48.6), Rule.gust_isolated_peak)
    ]


@pytest.mark.parametrize(
    "values",
    [
        pytest.param((20.0, 30.0, 5.0), id="vizinha-forte-antes"),
        pytest.param((5.0, 30.0, 20.0), id="vizinha-forte-depois"),
        pytest.param((10.0, 30.0, 5.0), id="vizinha-no-limite"),
        pytest.param((5.0, 24.9, 5.0), id="abaixo-de-25"),
    ],
)
def test_gust_that_is_not_an_isolated_peak_has_no_record(values):
    result = QualityChecker().check(gusts(*values))

    assert suspected(result) == []


def test_isolated_peak_starts_at_the_limit():
    # 25 já é pico; a vizinha precisa ficar abaixo de 10.
    result = QualityChecker().check(gusts(9.9, 25.0, 9.9))

    assert suspected(result) == [
        (hour(1), "wind_gust", 25.0, Rule.gust_isolated_peak)
    ]


@pytest.mark.parametrize("rainy", [1, 2, 3])
def test_rain_up_to_one_hour_away_explains_the_peak(rainy):
    changes = [{"wind_gust": 30.0 if number == 2 else 5.0} for number in range(5)]
    changes[rainy]["precip"] = 0.2

    result = QualityChecker().check(observations(*changes))

    assert suspected(result) == []


@pytest.mark.parametrize("rainy", [0, 4])
def test_rain_two_hours_away_does_not_explain_the_peak(rainy):
    changes = [{"wind_gust": 30.0 if number == 2 else 5.0} for number in range(5)]
    changes[rainy]["precip"] = 0.2

    result = QualityChecker().check(observations(*changes))

    assert suspected(result) == [
        (hour(2), "wind_gust", 30.0, Rule.gust_isolated_peak)
    ]


# Dado ausente no pico isolado (Q16): chuva nula conta como sem chuva registrada,
# e basta uma rajada vizinha conhecida.


@pytest.mark.parametrize("missing", [[0], [1], [2], [0, 1, 2]])
def test_missing_rain_does_not_explain_the_peak(missing):
    changes = [{"wind_gust": value} for value in (5.0, 30.0, 5.0)]
    for number in missing:
        changes[number]["precip"] = None

    result = QualityChecker().check(observations(*changes))

    assert suspected(result) == [
        (hour(1), "wind_gust", 30.0, Rule.gust_isolated_peak)
    ]


def test_known_rain_explains_the_peak_even_with_missing_hours():
    result = QualityChecker().check(
        observations(
            {"wind_gust": 5.0, "precip": 0.2},
            {"wind_gust": 30.0, "precip": None},
            {"wind_gust": 5.0, "precip": None},
        )
    )

    assert suspected(result) == []


@pytest.mark.parametrize(
    ("values", "peak"),
    [
        pytest.param((None, 30.0, 5.0), 1, id="anterior-ausente"),
        pytest.param((5.0, 30.0, None), 1, id="seguinte-ausente"),
        # A outra vizinha está no arquivo de outro ano.
        pytest.param((30.0, 5.0), 0, id="primeira-hora-do-arquivo"),
        pytest.param((5.0, 30.0), 1, id="ultima-hora-do-arquivo"),
    ],
)
def test_one_known_weak_neighbor_is_enough(values, peak):
    result = QualityChecker().check(gusts(*values))

    assert suspected(result) == [
        (hour(peak), "wind_gust", 30.0, Rule.gust_isolated_peak)
    ]


@pytest.mark.parametrize(
    "values",
    [
        pytest.param((None, 30.0, None), id="nenhuma-vizinha-conhecida"),
        pytest.param((None, 30.0, 20.0), id="a-conhecida-e-forte"),
        pytest.param((30.0,), id="arquivo-de-uma-hora"),
    ],
)
def test_peak_needs_a_known_weak_neighbor(values):
    result = QualityChecker().check(gusts(*values))

    assert suspected(result) == []


def test_extreme_gust_is_registered_only_above_the_limit():
    data = gusts(20.0, 50.0, 20.0, 60.0, 20.0)

    result = QualityChecker().check(data)

    assert result.data.equals(data)
    assert suspected(result) == [(hour(3), "wind_gust", 60.0, Rule.gust_extreme)]


def test_gust_that_meets_two_rules_makes_two_records():
    result = QualityChecker().check(gusts(5.0, 60.0, 5.0))

    assert suspected(result) == [
        (hour(1), "wind_gust", 60.0, Rule.gust_extreme),
        (hour(1), "wind_gust", 60.0, Rule.gust_isolated_peak),
    ]


# (variável que deveria ser menor, a maior, regra), escrito à mão a partir da Q13.
PAIRS = [
    ("temp_min", "temp_max", Rule.min_above_max),
    ("dew_point_min", "dew_point_max", Rule.min_above_max),
    ("humidity_min", "humidity_max", Rule.min_above_max),
    ("pressure_min", "pressure_max", Rule.min_above_max),
    ("wind_speed", "wind_gust", Rule.gust_below_wind),
]


@pytest.mark.parametrize(("lower", "upper", "rule"), PAIRS)
def test_incoherent_pair_registers_both_values(lower, upper, rule):
    # Os dois valores da hora normal, trocados de lugar.
    data = observations({}, {lower: NORMAL[upper], upper: NORMAL[lower]}, {})

    result = QualityChecker().check(data)

    assert result.data.equals(data)
    assert result.quarantine.is_empty()
    assert suspected(result) == sorted(
        [(hour(1), lower, NORMAL[upper], rule), (hour(1), upper, NORMAL[lower], rule)]
    )


@pytest.mark.parametrize(("lower", "upper", "rule"), PAIRS)
def test_equal_pair_is_coherent(lower, upper, rule):
    result = QualityChecker().check(observations({lower: NORMAL[upper]}))

    assert suspected(result) == []


@pytest.mark.parametrize(("lower", "upper", "rule"), PAIRS)
@pytest.mark.parametrize("missing", ["lower", "upper"])
def test_pair_with_a_missing_value_is_not_compared(lower, upper, rule, missing):
    name = lower if missing == "lower" else upper

    result = QualityChecker().check(observations({name: None}))

    assert suspected(result) == []


def test_impossible_value_is_not_compared_with_its_pair():
    # Antes da limpeza, a mínima 130 passaria da máxima 75.
    result = QualityChecker().check(observations({"humidity_min": 130}))

    assert quarantined(result) == [(FILE_ID, hour(0), "humidity_min", 130.0)]
    assert suspected(result) == []


# Passo 5: temperatura por estação e mês (Q8, Q9 e Q17)

# Extremo típico de 20 a 30 °C em janeiro: com 7 °C de margem, vale de 13 a 37.
JANUARY_LIMITS = pl.DataFrame(
    [("A001", 1, 5, 20.0, 30.0)], schema=TEMPERATURE_LIMITS_SCHEMA, orient="row"
)


def outliers(data, limits=JANUARY_LIMITS):
    """Suspeitos de temperatura; os da outra regra (mínima > máxima) ficam de fora."""
    result = QualityChecker(limits).check(data)
    assert result.data.equals(data)
    return [
        record[:3] for record in suspected(result) if record[3] == Rule.temp_outlier
    ]


@pytest.mark.parametrize("variable", ["temp", "temp_max", "temp_min"])
@pytest.mark.parametrize("value", [12.9, 37.1])
def test_temperature_beyond_the_margin_is_suspect(variable, value):
    data = observations({}, {variable: value}, {})

    assert outliers(data) == [(hour(1), variable, pytest.approx(value, rel=1e-6))]


@pytest.mark.parametrize("variable", ["temp", "temp_max", "temp_min"])
@pytest.mark.parametrize("value", [13.0, 37.0, None])
def test_temperature_up_to_the_margin_or_missing_is_not_suspect(variable, value):
    assert outliers(observations({variable: value})) == []


def test_dew_point_is_not_compared_with_the_temperature_limits():
    assert outliers(observations({"dew_point": 5.0, "dew_point_min": 4.0})) == []


def test_station_without_limits_has_no_suspect_temperature():
    # Q9: a C891, na Antártida, não tem histórico para calcular o limite.
    data = observations({"temp": -51.4}, file_id="C891_2024")

    assert outliers(data) == []


def test_month_without_limits_has_no_suspect_temperature():
    february = JANUARY_LIMITS.with_columns(month=pl.lit(2, dtype=pl.Int8))

    assert outliers(observations({"temp": 45.0}), february) == []


def test_each_observation_uses_the_limit_of_its_month():
    limits = pl.concat(
        [JANUARY_LIMITS, JANUARY_LIMITS.with_columns(
            pl.lit(2, dtype=pl.Int8).alias("month"),
            pl.lit(40.0, dtype=pl.Float32).alias("high"),
        )]
    )
    last_hour, first_hour = (
        datetime(2024, 1, 31, 23, tzinfo=UTC), datetime(2024, 2, 1, 0, tzinfo=UTC),
    )
    data = observations({"temp": 40.0}, {"temp": 40.0}).with_columns(
        pl.Series("observed_at", [last_hour, first_hour], OUTPUT_SCHEMA["observed_at"])
    )

    assert outliers(data, limits) == [(last_hour, "temp", 40.0)]


def test_impossible_temperature_is_not_also_a_suspect():
    result = QualityChecker(JANUARY_LIMITS).check(observations({"temp": 99.5}))

    assert quarantined(result) == [(FILE_ID, hour(0), "temp", 99.5)]
    assert suspected(result) == []


def test_temperature_limits_do_not_disturb_the_other_rules():
    result = QualityChecker(JANUARY_LIMITS).check(gusts(5.0, 60.0, 5.0))

    assert [record[3] for record in suspected(result)] == [
        Rule.gust_extreme, Rule.gust_isolated_peak,
    ]


# Passo 4: um arquivo por vez, do TransformedFile ao CheckedFile


def transformed(station, *changes):
    file_id = f"{station}_2024"
    return TransformedFile(
        file_id=file_id,
        path=Path(f"data/raw/inmet/2024/{station}.CSV"),
        metadata=StationMetadata(
            station, "CO", "DF", "SINTETICA", -15.8, -47.9, 1160.96, date(2000, 5, 7),
        ),
        data=observations(*changes, file_id=file_id),
    )


def test_checked_file_keeps_the_origin_and_its_own_records():
    files = [
        transformed("A001", {"humidity": 130}, {}),
        transformed("A002", {"temp_min": 25.0, "temp_max": 20.0}),
    ]

    first, second = QualityChecker().iter_checked_files(iter(files))

    for file, checked in zip(files, (first, second), strict=True):
        assert (checked.file_id, checked.path, checked.metadata) == (
            file.file_id, file.path, file.metadata,
        )
    assert first.data["humidity"].to_list() == [None, 70]
    assert quarantined(first) == [("A001_2024", hour(0), "humidity", 130.0)]
    assert first.suspects.is_empty()
    assert second.data.equals(files[1].data)
    assert second.quarantine.is_empty()
    assert second.suspects["file_id"].to_list() == ["A002_2024"] * 2


def test_files_are_checked_on_demand():
    files = iter([transformed("A001", {}), transformed("A002", {})])

    checked = QualityChecker().iter_checked_files(files)
    assert next(checked).file_id == "A001_2024"

    # O segundo arquivo ainda não foi pedido à Transform.
    assert next(files).file_id == "A002_2024"


def test_empty_batch_has_no_checked_file():
    assert list(QualityChecker().iter_checked_files(iter([]))) == []


# Resumo do lote no log


@pytest.fixture
def summaries(caplog):
    """Devolve os campos ``chave=valor`` de cada resumo INFO emitido até agora."""
    caplog.set_level(logging.INFO, logger=QUALITY_LOGGER)

    def read():
        return [
            dict(re.findall(r"(\w+)=([^|\s]+)", record.getMessage()))
            for record in caplog.records
            if record.name == QUALITY_LOGGER and record.levelno == logging.INFO
        ]

    return read


def seconds(summary, field="tempo"):
    return float(summary[field].removesuffix("s"))


def counts(summary):
    """Campos do resumo sem as medidas de tempo."""
    return {
        name: value for name, value in summary.items() if name not in ("tempo", "cpu")
    }


def test_summary_adds_up_the_records_of_all_files(summaries):
    files = [
        transformed("A001", {"humidity": 130, "pressure": 0.0}, {}),
        transformed("A002", {"temp_min": 25.0, "temp_max": 20.0}, {"humidity": 120}),
        transformed("A003", {"wind_gust": 5.0}, {"wind_gust": 60.0}, {}),
    ]

    list(QualityChecker().iter_checked_files(iter(files)))

    # O par incoerente e a rajada que atende a duas regras valem dois registros.
    (summary,) = summaries()
    assert counts(summary) == {
        "arquivos": "3",
        "anulados": "3",
        "suspeitos": "4",
        Rule.out_of_range: "3",
        Rule.min_above_max: "2",
        Rule.gust_extreme: "1",
        Rule.gust_isolated_peak: "1",
    }


def test_summary_without_records_names_no_rule(summaries):
    list(QualityChecker().iter_checked_files(iter([transformed("A001", {})])))

    (summary,) = summaries()
    assert counts(summary) == {"arquivos": "1", "anulados": "0", "suspeitos": "0"}


def test_each_batch_has_its_own_counts(summaries):
    checker = QualityChecker()

    for station in ("A001", "A002"):
        list(checker.iter_checked_files(iter([transformed(station, {"humidity": 130})])))

    assert [summary["anulados"] for summary in summaries()] == ["1", "1"]


def test_summary_waits_for_the_iteration_to_finish(summaries):
    checked = QualityChecker().iter_checked_files(iter([transformed("A001", {})]))

    next(checked)
    assert summaries() == []

    assert list(checked) == []
    assert len(summaries()) == 1


def test_partial_consumption_emits_no_summary(summaries):
    checked = QualityChecker().iter_checked_files(iter([transformed("A001", {})]))

    next(checked)
    checked.close()

    assert summaries() == []


def test_elapsed_time_excludes_the_other_stages(summaries, clock):
    def slow_files():
        for station in ("A001", "A002"):
            clock.wait(1000)
            yield transformed(station, {})

    for _ in QualityChecker().iter_checked_files(slow_files()):
        clock.wait(1000)

    # Ao menos 1 s de relógio por arquivo, sem as esperas de 1000 s.
    (summary,) = summaries()
    assert 2 <= seconds(summary) < 1000


def test_cpu_excludes_the_other_stages(summaries, clock):
    def costly_files():
        for station in ("A001", "A002"):
            clock.cpu.wait(1000)
            yield transformed(station, {})

    for _ in QualityChecker().iter_checked_files(costly_files()):
        clock.cpu.wait(1000)

    # Ao menos 10 s de CPU por arquivo, sem os 1000 s das outras etapas.
    (summary,) = summaries()
    assert 20 <= seconds(summary, "cpu") < 1000
