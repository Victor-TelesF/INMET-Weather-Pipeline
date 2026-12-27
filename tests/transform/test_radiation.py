"""Radiação fora de escala, passo 6 de ``planning/04-transform-quality.md`` (Q7 e
Q18, casos QT22 a QT27): o período inteiro vira nulo e vai para a quarentena.

As séries são sintéticas, com uma curva diária normal de Brasília escrita à mão.
"""

import logging
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

from inmet_weather_pipeline.contracts.records import StationMetadata, TransformedFile
from inmet_weather_pipeline.contracts.schema import OUTPUT_SCHEMA, Rule
from inmet_weather_pipeline.transform.quality.checker import QualityChecker
from inmet_weather_pipeline.transform.quality.radiation import (
    find_scaled_periods,
    theoretical_radiation,
)

FILE_ID = "A001_2005"
BRASILIA = (-15.8, -47.9)

# Radiação (kJ/m²) de um dia limpo de março ou abril, por hora UTC. As outras
# horas são noite. A soma fica perto de 66% do máximo teórico.
CLEAR_DAY = {
    10: 100.0, 11: 800.0, 12: 1600.0, 13: 2300.0, 14: 2800.0, 15: 3100.0,
    16: 3100.0, 17: 2800.0, 18: 2300.0, 19: 1600.0, 20: 800.0, 21: 100.0,
}


def day(factor=1.0, night=0.0):
    """Radiação das 24 horas de um dia: a curva normal vezes ``factor``."""
    return [
        CLEAR_DAY[hour] * factor if hour in CLEAR_DAY else night
        for hour in range(24)
    ]


def dawn_and_dusk(morning, evening, noon=None):
    """Dia da fase escondida: só as horas 11 e 20 com valor, e o meio com ``noon``."""
    values = [0.0] * 24
    for hour in range(10, 22):
        values[hour] = noon
    values[11], values[20] = morning, evening
    return values


def series(*days, start=date(2005, 4, 1)):
    """Observações de hora em hora, com um item de 24 valores por dia."""
    first = datetime(start.year, start.month, start.day, tzinfo=UTC)
    values = [value for one_day in days for value in one_day]
    size = len(values)
    fixed = {"station_code": "A001", "file_id": FILE_ID, "temp": 24.0, "humidity": 70}
    return pl.DataFrame(
        {
            name: [first + timedelta(hours=number) for number in range(size)]
            if name == "observed_at"
            else values
            if name == "radiation"
            else [fixed.get(name)] * size
            for name in OUTPUT_SCHEMA
        },
        schema=OUTPUT_SCHEMA,
    )


def nullified_days(data, coordinates=BRASILIA):
    """Dias anulados, conferindo que tudo o que saiu está na quarentena."""
    result = QualityChecker().check(data, *coordinates)

    gone = data.filter(
        data["radiation"].is_not_null() & result.data["radiation"].is_null()
    )
    records = result.quarantine.sort("observed_at")
    assert records["observed_at"].to_list() == gone["observed_at"].to_list()
    assert records["value"].to_list() == gone["radiation"].to_list()
    assert set(records["rule"]) <= {Rule.radiation_scale}
    # O resto não muda: nem as outras medições, nem a radiação que ficou.
    assert result.data.drop("radiation").equals(data.drop("radiation"))
    kept = result.data["radiation"].is_not_null()
    assert result.data.filter(kept).equals(data.filter(kept))
    assert result.suspects.is_empty()

    days = gone["observed_at"].dt.date().unique().sort().to_list()
    # Um dia anulado sai inteiro, com a noite.
    assert result.data.filter(
        pl.col("observed_at").dt.date().is_in(days)
    )["radiation"].null_count() == 24 * len(days)
    return days


def dates(first, last):
    return [
        first + timedelta(days=number) for number in range((last - first).days + 1)
    ]


APRIL = dates(date(2005, 4, 1), date(2005, 4, 30))


# Máximo teórico


def test_theoretical_radiation_matches_the_published_daily_total():
    # FAO-56, exemplo 8: 32,2 MJ/m² por dia em 3 de setembro, a 20° S. A FAO usa
    # uma declinação simplificada e constante solar 0,4% maior; daí a tolerância.
    data = series(day(), start=date(2005, 9, 3))

    total = data.select(theoretical_radiation(-20.0, 0.0)).to_series().sum()

    assert total / 1000 == pytest.approx(32.2, rel=0.025)


@pytest.mark.parametrize(
    ("longitude", "noon_hours"),
    [(0.0, {12, 13}), (-45.0, {15, 16}), (-67.5, {16, 17, 18})],
)
def test_longitude_places_the_solar_noon_in_utc(longitude, noon_hours):
    # Radiação da hora que termina em ``observed_at``: o pico fica junto do meio-dia.
    data = series(day(), start=date(2005, 3, 21))

    values = data.select(theoretical_radiation(-15.0, longitude)).to_series()

    assert values.arg_max() in noon_hours
    assert values.min() == 0


# Fase visível


def test_month_out_of_scale_is_nullified_with_the_originals_in_quarantine():
    # QT22
    data = series(*[day(12)] * 30)

    assert nullified_days(data) == APRIL


def test_normal_month_does_not_change():
    assert nullified_days(series(*[day()] * 30)) == []


def test_cloudy_day_inside_the_period_is_also_nullified():
    # QT23: 10% da radiação normal, vezes 12, parece um dia comum.
    days = [day(12)] * 30
    days[14] = day(1.2)

    assert nullified_days(series(*days)) == APRIL


def test_only_the_wrong_stretch_of_the_month_is_nullified():
    # QT25
    data = series(*[day()] * 5, *[day(12)] * 15, *[day()] * 10)

    assert nullified_days(data) == APRIL[5:20]


def test_missing_values_in_the_period_have_no_record():
    hours = day(12)
    hours[13] = None
    result = QualityChecker().check(series(*[hours] * 30), *BRASILIA)

    assert result.data["radiation"].null_count() == 30 * 24
    assert result.quarantine.height == 30 * 23


@pytest.mark.parametrize(("measured", "expected"), [(9, []), (10, APRIL[:1])])
def test_month_needs_ten_hours_of_sun(measured, expected):
    hours = day(12)
    # Sem as duas pontas do dia, sobram dez horas de sol, das 11 às 20.
    for hour in (10, 21, *([11] if measured == 9 else [])):
        hours[hour] = None
    data = series(hours, *[[None] * 24] * 29)

    result = QualityChecker().check(data, *BRASILIA)

    days = result.quarantine["observed_at"].dt.date().unique().to_list()
    assert days == expected


# O que não é escala


def test_isolated_peak_in_a_normal_month_is_not_scale():
    # QT26
    days = [day()] * 30
    days[10] = day(12)

    assert nullified_days(series(*days)) == []


def test_high_night_in_a_normal_month_is_not_scale():
    # QT26
    assert nullified_days(series(*[day(night=500.0)] * 30)) == []


@pytest.mark.parametrize(
    ("factor", "night", "expected"),
    [
        pytest.param(2.5, 0.0, APRIL, id="acima-de-1,5-com-noite-baixa"),
        pytest.param(2.5, 500.0, [], id="acima-de-1,5-com-noite-alta"),
        pytest.param(12, 500.0, APRIL, id="acima-de-2-com-noite-alta"),
    ],
)
def test_high_night_only_matters_below_twice_the_theoretical(factor, night, expected):
    # QT27: 2,5 vezes a curva normal dá cerca de 1,7 vez o máximo teórico.
    assert nullified_days(series(*[day(factor, night)] * 30)) == expected


# Fase escondida


def test_only_dawn_and_dusk_above_the_theoretical_are_nullified():
    # QT24
    data = series(*[dawn_and_dusk(5000.0, 5000.0)] * 30)

    assert QualityChecker().check(data, *BRASILIA).quarantine.height == 30 * 14
    hidden = QualityChecker().check(data, *BRASILIA).data["radiation"]
    assert hidden.null_count() == hidden.len()


def test_hidden_phase_needs_the_noon_missing():
    # Razão perto de 2 sem nenhum valor acima de 6.000 e com o meio do dia medido.
    hours = dawn_and_dusk(5900.0, 5900.0, noon=5900.0)

    assert nullified_days(series(*[hours] * 30)) == []


def mixed_month(night=0.0, noon=None):
    """Mês com razão entre 1 e 1,5: dias altos do dia 6 ao 25, outros normais."""
    high = dawn_and_dusk(4500.0, 4500.0, noon)
    low = dawn_and_dusk(500.0, 500.0, noon)
    days = [low] * 5 + [high, low] * 10 + [low] * 5
    return series(*[[night if h < 9 else v for h, v in enumerate(d)] for d in days])


def test_month_slightly_above_the_theoretical_needs_the_noon_missing():
    result = QualityChecker().check(mixed_month(), *BRASILIA)

    days = result.quarantine["observed_at"].dt.date().unique().sort().to_list()
    # Do primeiro ao último dia alto; o dia 25 já é normal.
    assert days == APRIL[5:24]
    assert set(result.quarantine["rule"]) == {Rule.radiation_scale}


@pytest.mark.parametrize(
    "month",
    [
        pytest.param(mixed_month(night=500.0), id="noite-alta"),
        pytest.param(mixed_month(noon=4000.0), id="meio-do-dia-medido"),
    ],
)
def test_month_slightly_above_the_theoretical_without_the_other_signs(month):
    result = QualityChecker().check(month, *BRASILIA)

    assert result.quarantine.is_empty()
    assert result.data.equals(month)


# Bordas entre meses


def test_period_across_months_is_one_stretch():
    data = series(*[day()] * 20, *[day(12)] * 30, *[day()] * 11)

    assert nullified_days(data) == dates(date(2005, 4, 21), date(2005, 5, 20))


def test_period_extends_into_a_mostly_normal_month():
    # Abril inteiro errado; em 1º de maio e 31 de março há dias ainda errados.
    march = [day()] * 28 + [day(12)] * 3
    may = [day(12)] * 2 + [day()] * 29
    data = series(*march, *[day(12)] * 30, *may, start=date(2005, 3, 1))

    assert nullified_days(data) == dates(date(2005, 3, 29), date(2005, 5, 2))


def test_period_does_not_jump_to_a_later_peak_in_the_next_month():
    may = [day()] * 31
    may[19] = day(12)

    assert nullified_days(series(*[day(12)] * 30, *may)) == APRIL


def test_separate_periods_keep_the_normal_months_between_them():
    # Abril e junho errados; maio, normal, fica.
    data = series(*[day(12)] * 30, *[day()] * 31, *[day(12)] * 30)

    assert nullified_days(data) == APRIL + dates(date(2005, 6, 1), date(2005, 6, 30))


def test_periods_that_meet_become_one():
    # Maio tem só 5 horas medidas, pouco para avaliar o mês, mas todas altas: o
    # período de abril se estende por elas até encontrar o de junho.
    almost_empty = [None] * 24
    almost_empty[15] = 12 * CLEAR_DAY[15]
    may = [almost_empty] * 5 + [[None] * 24] * 26
    data = series(*[day(12)] * 30, *may, *[day(12)] * 30)

    assert find_scaled_periods(data, *BRASILIA) == [
        (date(2005, 4, 1), date(2005, 6, 30))
    ]


# Coordenadas e integração com as outras regras


@pytest.mark.parametrize("coordinates", [(None, -47.9), (-15.8, None), (None, None)])
def test_without_coordinates_the_scale_is_not_checked(coordinates):
    assert nullified_days(series(*[day(12)] * 30), coordinates) == []


def test_zero_is_a_valid_coordinate():
    # O sol de Brasília não é o de lá, mas a escala de 12 vezes continua evidente.
    result = QualityChecker().check(series(*[day(12)] * 30), 0.0, 0.0)

    assert not result.quarantine.is_empty()


def test_negative_radiation_in_the_period_has_a_single_record():
    hours = day(12)
    hours[3] = -5.0
    result = QualityChecker().check(series(*[hours] * 30), *BRASILIA)

    assert result.quarantine.height == 30 * 24
    assert set(result.quarantine["rule"]) == {Rule.radiation_scale}


def test_negative_radiation_outside_the_period_is_still_impossible():
    normal = day()
    normal[3] = -5.0
    result = QualityChecker().check(
        series(*[day(12)] * 30, *[normal] * 31), *BRASILIA
    )

    rules = result.quarantine["rule"].value_counts().rows()
    assert sorted(rules) == [(Rule.out_of_range, 31), (Rule.radiation_scale, 30 * 24)]


def test_each_file_uses_the_coordinates_of_its_metadata(caplog):
    def file(station, latitude, longitude):
        return TransformedFile(
            file_id=FILE_ID,
            path=Path(f"{station}.CSV"),
            metadata=StationMetadata(
                station, "CO", "DF", "SINTETICA", latitude, longitude, 1160.96,
                date(2000, 5, 7),
            ),
            data=series(*[day(12)] * 30),
        )

    caplog.set_level(logging.INFO)
    files = [file("A001", *BRASILIA), file("A002", None, None)]

    first, second = QualityChecker().iter_checked_files(iter(files))

    assert first.quarantine.height == 30 * 24
    assert second.quarantine.is_empty()
    assert f"{Rule.radiation_scale}={30 * 24}" in caplog.text
