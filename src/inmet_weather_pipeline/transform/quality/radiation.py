"""Detecção dos períodos de radiação fora de escala, pela posição do sol.

Compara a radiação medida com a que chegaria ao topo da atmosfera na mesma hora e
no mesmo lugar, que nenhuma medição normal ultrapassa. O horário é o UTC de
``observed_at``, e a longitude da estação dá a hora solar; não há hora local.

O mês diz se há erro de escala, porque um dia nublado sozinho o esconderia. O dia
diz onde o período começa e termina. Os limites ficam em ``rules.py``.
"""

import math
from datetime import date

import polars as pl

from inmet_weather_pipeline.contracts.columns import OBSERVED_AT, Col
from inmet_weather_pipeline.transform.quality.rules import (
    DAYLIGHT,
    RADIATION_MIN_HOURS,
    RADIATION_NIGHT,
    RADIATION_NOON_MISSING,
    RADIATION_RATIO,
    RADIATION_RATIO_HIDDEN,
    RADIATION_RATIO_SURE,
    RADIATION_VISIBLE,
    STRONG_SUN,
)


# Radiação solar no topo da atmosfera (W/m²).
SOLAR_CONSTANT = 1361.0

# Pontos por hora na média da radiação teórica: o sol muda rápido perto do
# nascer e do pôr.
POINTS_PER_HOUR = 6


def theoretical_radiation(latitude: float, longitude: float) -> pl.Expr:
    """Energia no topo da atmosfera na hora que termina em ``observed_at``.

    Usa as séries de Spencer (1971) para a declinação, a equação do tempo e a
    distância da Terra ao Sol.

    Args:
        latitude: Latitude da estação, em graus decimais.
        longitude: Longitude da estação, em graus decimais.

    Returns:
        Expressão em kJ/m², com ``0`` à noite.
    """
    observed_at = pl.col(OBSERVED_AT)
    angle = 2 * math.pi * (observed_at.dt.ordinal_day() - 1) / 365
    distance = (
        1.00011
        + 0.034221 * angle.cos() + 0.00128 * angle.sin()
        + 0.000719 * (2 * angle).cos() + 0.000077 * (2 * angle).sin()
    )
    declination = (
        0.006918
        - 0.399912 * angle.cos() + 0.070257 * angle.sin()
        - 0.006758 * (2 * angle).cos() + 0.000907 * (2 * angle).sin()
        - 0.002697 * (3 * angle).cos() + 0.00148 * (3 * angle).sin()
    )
    # Diferença, em minutos, entre o sol real e o relógio.
    equation_of_time = 229.18 * (
        0.000075
        + 0.001868 * angle.cos() - 0.032077 * angle.sin()
        - 0.014615 * (2 * angle).cos() - 0.040849 * (2 * angle).sin()
    )
    solar_hour = (
        observed_at.dt.hour() - 1 + longitude / 15 + equation_of_time / 60
    )

    lat = math.radians(latitude)
    power = pl.lit(0.0)
    for point in range(POINTS_PER_HOUR):
        hour_angle = (
            solar_hour + (point + 0.5) / POINTS_PER_HOUR - 12
        ) * math.radians(15)
        height = (
            math.sin(lat) * declination.sin()
            + math.cos(lat) * declination.cos() * hour_angle.cos()
        )
        power += height.clip(lower_bound=0)

    # W/m² durante uma hora são 3,6 kJ/m².
    return SOLAR_CONSTANT * distance * power / POINTS_PER_HOUR * 3.6


def find_scaled_periods(
    data: pl.DataFrame, latitude: float | None, longitude: float | None
) -> list[tuple[date, date]]:
    """Acha os períodos em que a radiação de um arquivo está fora de escala.

    Args:
        data: Observações de uma estação, no esquema de ``OUTPUT_SCHEMA``.
        latitude: Latitude da estação; sem ela, não há como comparar.
        longitude: Longitude da estação; sem ela, não há como comparar.

    Returns:
        Primeiro e último dia (UTC) de cada período, em ordem. Vazio sem erro de
        escala ou sem coordenadas.
    """
    if latitude is None or longitude is None:
        return []

    # O modo lazy calcula uma só vez os termos repetidos da radiação teórica.
    hours = data.lazy().select(
        pl.col(OBSERVED_AT).dt.date().alias("day"),
        pl.col(Col.radiation).cast(pl.Float64).alias("measured"),
        theoretical_radiation(latitude, longitude).alias("theoretical"),
    ).collect()
    months = _scaled_months(hours)
    if not months:
        return []

    return _periods(_daily_ratios(hours), months)


def _ratio() -> pl.Expr:
    """Radiação medida dividida pelo máximo teórico das mesmas horas de sol."""
    used = _used_hours()
    return (
        pl.col("measured").filter(used).sum()
        / pl.col("theoretical").filter(used).sum()
    )


def _used_hours() -> pl.Expr:
    """Horas de sol com medição, as únicas que entram na razão."""
    return (pl.col("theoretical") > DAYLIGHT) & pl.col("measured").is_not_null()


def _scaled_months(hours: pl.DataFrame) -> list[int]:
    """Lista os meses (1 a 12) com a radiação fora de escala, em ordem."""
    measured = pl.col("measured")
    theoretical = pl.col("theoretical")
    ratio = pl.col("ratio")

    # Sem nenhuma hora de sol forte no mês, ``noon_missing`` fica nulo e não conta.
    low_night = pl.col("night").fill_null(0) <= RADIATION_NIGHT
    noon_missing = (pl.col("noon_missing") >= RADIATION_NOON_MISSING).fill_null(False)
    visible = pl.col("highest") > RADIATION_VISIBLE

    scaled = (
        (ratio > RADIATION_RATIO)
        & (low_night | (ratio > RADIATION_RATIO_SURE))
        & (visible | noon_missing)
    )
    hidden = (ratio > RADIATION_RATIO_HIDDEN) & low_night & noon_missing

    return (
        hours.group_by(pl.col("day").dt.month().alias("month"))
        .agg(
            _used_hours().sum().alias("used"),
            _ratio().alias("ratio"),
            measured.filter(theoretical > DAYLIGHT).max().alias("highest"),
            measured.filter(theoretical == 0).median().alias("night"),
            measured.filter(theoretical > STRONG_SUN)
            .is_null()
            .mean()
            .alias("noon_missing"),
        )
        .filter(pl.col("used") >= RADIATION_MIN_HOURS, scaled | hidden)
        .sort("month")["month"]
        .to_list()
    )


def _daily_ratios(hours: pl.DataFrame) -> list[tuple[date, float]]:
    """Razão de cada dia com alguma hora de sol medida, em ordem."""
    return (
        hours.filter(_used_hours())
        .group_by("day")
        .agg(_ratio().alias("ratio"))
        .sort("day")
        .rows()
    )


def _periods(
    days: list[tuple[date, float]], months: list[int]
) -> list[tuple[date, date]]:
    """Ajusta por dia o início e o fim de cada sequência de meses fora de escala.

    O período vai do primeiro ao último dia acima de ``RADIATION_RATIO``; os dias
    nublados no meio entram junto. Se os dias medidos seguintes, já no mês vizinho,
    continuam acima do limite, o período se estende até o primeiro dia normal.
    Períodos que se encontram viram um só.
    """
    periods: list[tuple[date, date]] = []
    for block in _consecutive(months):
        high = [
            index
            for index, (day, ratio) in enumerate(days)
            if day.month in block and ratio > RADIATION_RATIO
        ]
        if not high:
            continue

        first, last = high[0], high[-1]
        while first > 0 and days[first - 1][1] > RADIATION_RATIO:
            first -= 1
        while last < len(days) - 1 and days[last + 1][1] > RADIATION_RATIO:
            last += 1

        start, end = days[first][0], days[last][0]
        if periods and start <= periods[-1][1]:
            start = periods[-1][0]
            end = max(end, periods.pop()[1])
        periods.append((start, end))

    return periods


def _consecutive(months: list[int]) -> list[list[int]]:
    """Agrupa meses seguidos: ``[1, 2, 5]`` vira ``[[1, 2], [5]]``."""
    blocks: list[list[int]] = []
    for month in months:
        if blocks and month == blocks[-1][-1] + 1:
            blocks[-1].append(month)
        else:
            blocks.append([month])
    return blocks
