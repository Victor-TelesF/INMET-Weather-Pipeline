"""Regras da qualidade: limites e pares comparados pelo ``QualityChecker``.

Só declara valores; quem aplica as regras é ``checker.py``, e os nomes delas ficam
em ``contracts/schema.py``. As decisões e o motivo de cada limite estão em
``planning/04-transform-quality.md``.
"""

from inmet_weather_pipeline.contracts.columns import Col
from inmet_weather_pipeline.contracts.schema import Rule


# Valores impossíveis

# Faixa válida de cada variável, como (mínimo, máximo), com os extremos
# incluídos. Fora dela o valor é impossível. ``inf`` indica que não há teto.
LIMITS: dict[Col, tuple[float, float]] = {
    # Umidade (%)
    Col.humidity: (0, 100),
    Col.humidity_max: (0, 100),
    Col.humidity_min: (0, 100),
    # Direção do vento (°)
    Col.wind_dir: (0, 360),
    # Vento e rajada (m/s)
    Col.wind_speed: (0, 75),
    Col.wind_gust: (0, 75),
    # Precipitação (mm) e radiação (kJ/m²)
    Col.precip: (0, float("inf")),
    Col.radiation: (0, float("inf")),
    # Pressão (hPa)
    Col.pressure: (300, 1100),
    Col.pressure_max: (300, 1100),
    Col.pressure_min: (300, 1100),
    # Temperatura do ar (°C)
    Col.temp: (-90, 60),
    Col.temp_max: (-90, 60),
    Col.temp_min: (-90, 60),
    # Ponto de orvalho (°C)
    Col.dew_point: (-90, 60),
    Col.dew_point_max: (-90, 60),
    Col.dew_point_min: (-90, 60),
}


# Valores suspeitos

# Pares da mesma hora, como (menor, maior, regra). É suspeito quando o primeiro
# valor é maior que o segundo; iguais são coerentes.
ORDERED_PAIRS: tuple[tuple[Col, Col, Rule], ...] = (
    (Col.temp_min, Col.temp_max, Rule.min_above_max),
    (Col.dew_point_min, Col.dew_point_max, Rule.min_above_max),
    (Col.humidity_min, Col.humidity_max, Rule.min_above_max),
    (Col.pressure_min, Col.pressure_max, Rule.min_above_max),
    (Col.wind_speed, Col.wind_gust, Rule.gust_below_wind),
)

# Rajada (m/s). O pico isolado vale a partir de ``GUST_PEAK``, com as rajadas
# vizinhas abaixo de ``GUST_NEIGHBOR``; a extrema, só acima de ``GUST_EXTREME``.
GUST_PEAK = 25.0
GUST_NEIGHBOR = 10.0
GUST_EXTREME = 50.0

# Temperatura (°C). ``TEMPERATURE_MARGIN`` é quanto o valor precisa passar do
# extremo típico; os mínimos dizem quando há histórico para calcular o extremo.
TEMPERATURES: tuple[Col, ...] = (Col.temp, Col.temp_max, Col.temp_min)
TEMPERATURE_MARGIN = 7.0
TEMPERATURE_MIN_YEARS = 3
TEMPERATURE_MIN_HOURS = 480
