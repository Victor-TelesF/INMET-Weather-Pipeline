"""Nomes canônicos das colunas, chaves do pipeline e rótulos originais do INMET."""

from enum import StrEnum


# Colunas criadas pelo pipeline, que não existem no CSV. Ficam fora de ``Col``,
# porque a Transform exige que o CSV tenha exatamente as colunas de ``Col``.
STATION_CODE = "station_code"
FILE_ID = "file_id"
OBSERVED_AT = "observed_at"


class Col(StrEnum):
    """Nomes canônicos das colunas de observação do INMET.

    Cada membro guarda o nome padronizado da coluna, em inglês e snake_case,
    usado em todo o pipeline depois da padronização da Transform. Os rótulos
    originais dos CSVs, que variam entre os perfis históricos, ficam em
    ``SOURCE_LABELS``. Os membros são ``str`` e podem ser usados diretamente
    para selecionar colunas.

    ``date`` e ``time_utc`` são colunas intermediárias: existem entre a
    padronização e a conversão de tipos, quando viram ``observed_at``.

    Os sufixos ``_max`` e ``_min`` indicam o extremo da hora anterior
    (estações automáticas), e não do dia.

    Attributes:
        date: Data da observação.
        time_utc: Hora da observação, em UTC.
        precip: Precipitação total horária (mm).
        pressure: Pressão atmosférica ao nível da estação (mB).
        pressure_max: Pressão máxima da hora anterior (mB).
        pressure_min: Pressão mínima da hora anterior (mB).
        radiation: Radiação global (Kj/m²).
        temp: Temperatura do ar, bulbo seco (°C).
        temp_max: Temperatura máxima da hora anterior (°C).
        temp_min: Temperatura mínima da hora anterior (°C).
        dew_point: Temperatura do ponto de orvalho (°C).
        dew_point_max: Temperatura de orvalho máxima da hora anterior (°C).
        dew_point_min: Temperatura de orvalho mínima da hora anterior (°C).
        humidity: Umidade relativa do ar (%).
        humidity_max: Umidade relativa máxima da hora anterior (%).
        humidity_min: Umidade relativa mínima da hora anterior (%).
        wind_dir: Direção do vento (°).
        wind_speed: Velocidade do vento (m/s).
        wind_gust: Rajada máxima do vento (m/s).
    """

    date = "date"
    time_utc = "time_utc"
    precip = "precip"
    pressure = "pressure"
    pressure_max = "pressure_max"
    pressure_min = "pressure_min"
    radiation = "radiation"
    temp = "temp"
    temp_max = "temp_max"
    temp_min = "temp_min"
    dew_point = "dew_point"
    dew_point_max = "dew_point_max"
    dew_point_min = "dew_point_min"
    humidity = "humidity"
    humidity_max = "humidity_max"
    humidity_min = "humidity_min"
    wind_dir = "wind_dir"
    wind_speed = "wind_speed"
    wind_gust = "wind_gust"


# Rótulos originais do INMET para cada coluna, em todos os perfis. O texto é o
# do cabeçalho do CSV, com acentuação, caixa e unidade. Quando há mais de um
# rótulo, o primeiro é o do perfil de 2020 e 2024 e o segundo o de 2000 a 2015.
# Usado só na padronização da Transform.
SOURCE_LABELS: dict[Col, tuple[str, ...]] = {
    Col.date: ("Data", "DATA (YYYY-MM-DD)"),
    Col.time_utc: ("Hora UTC", "HORA (UTC)"),
    Col.precip: ("PRECIPITAÇÃO TOTAL, HORÁRIO (mm)",),
    Col.pressure: ("PRESSAO ATMOSFERICA AO NIVEL DA ESTACAO, HORARIA (mB)",),
    Col.pressure_max: ("PRESSÃO ATMOSFERICA MAX.NA HORA ANT. (AUT) (mB)",),
    Col.pressure_min: ("PRESSÃO ATMOSFERICA MIN. NA HORA ANT. (AUT) (mB)",),
    Col.radiation: ("RADIACAO GLOBAL (Kj/m²)", "RADIACAO GLOBAL (KJ/m²)"),
    Col.temp: ("TEMPERATURA DO AR - BULBO SECO, HORARIA (°C)",),
    Col.temp_max: ("TEMPERATURA MÁXIMA NA HORA ANT. (AUT) (°C)",),
    Col.temp_min: ("TEMPERATURA MÍNIMA NA HORA ANT. (AUT) (°C)",),
    Col.dew_point: ("TEMPERATURA DO PONTO DE ORVALHO (°C)",),
    Col.dew_point_max: ("TEMPERATURA ORVALHO MAX. NA HORA ANT. (AUT) (°C)",),
    Col.dew_point_min: ("TEMPERATURA ORVALHO MIN. NA HORA ANT. (AUT) (°C)",),
    Col.humidity: ("UMIDADE RELATIVA DO AR, HORARIA (%)",),
    Col.humidity_max: ("UMIDADE REL. MAX. NA HORA ANT. (AUT) (%)",),
    Col.humidity_min: ("UMIDADE REL. MIN. NA HORA ANT. (AUT) (%)",),
    Col.wind_dir: ("VENTO, DIREÇÃO HORARIA (gr) (° (gr))",),
    Col.wind_speed: ("VENTO, VELOCIDADE HORARIA (m/s)",),
    Col.wind_gust: ("VENTO, RAJADA MAXIMA (m/s)",),
}
