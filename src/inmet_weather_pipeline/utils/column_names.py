from enum import StrEnum


class Col(StrEnum):
    """Rótulos de colunas do perfil de 2024 dos CSVs do INMET.

    Cada membro guarda o texto original do rótulo, com acentuação, caixa e
    unidade, como aparece no cabeçalho do arquivo. Os valores não são
    normalizados e variam entre os perfis históricos. Os membros são ``str``
    e podem ser usados diretamente para selecionar colunas.

    Os sufixos ``_max`` e ``_min`` indicam o extremo da hora anterior
    (estações automáticas), e não do dia.

    Attributes:
        date: Rótulo da data da observação.
        time_utc: Rótulo da hora da observação, em UTC.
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

    date = "Data"
    time_utc = "Hora UTC"
    precip = "PRECIPITAÇÃO TOTAL, HORÁRIO (mm)"
    pressure = "PRESSAO ATMOSFERICA AO NIVEL DA ESTACAO, HORARIA (mB)"
    pressure_max = "PRESSÃO ATMOSFERICA MAX.NA HORA ANT. (AUT) (mB)"
    pressure_min = "PRESSÃO ATMOSFERICA MIN. NA HORA ANT. (AUT) (mB)"
    radiation = "RADIACAO GLOBAL (Kj/m²)"
    temp = "TEMPERATURA DO AR - BULBO SECO, HORARIA (°C)"
    temp_max = "TEMPERATURA MÁXIMA NA HORA ANT. (AUT) (°C)"
    temp_min = "TEMPERATURA MÍNIMA NA HORA ANT. (AUT) (°C)"
    dew_point = "TEMPERATURA DO PONTO DE ORVALHO (°C)"
    dew_point_max = "TEMPERATURA ORVALHO MAX. NA HORA ANT. (AUT) (°C)"
    dew_point_min = "TEMPERATURA ORVALHO MIN. NA HORA ANT. (AUT) (°C)"
    humidity = "UMIDADE RELATIVA DO AR, HORARIA (%)"
    humidity_max = "UMIDADE REL. MAX. NA HORA ANT. (AUT) (%)"
    humidity_min = "UMIDADE REL. MIN. NA HORA ANT. (AUT) (%)"
    wind_dir = "VENTO, DIREÇÃO HORARIA (gr) (° (gr))"
    wind_speed = "VENTO, VELOCIDADE HORARIA (m/s)"
    wind_gust = "VENTO, RAJADA MAXIMA (m/s)"
