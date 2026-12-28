"""Qualidade das observações: anula o impossível e registra o suspeito.

Fica entre ``InmetTransformer`` e ``ParquetWriter`` e trabalha só em memória.

- Valor impossível: vira nulo nas observações, e o original vai para a
  quarentena. A linha continua.
- Valor suspeito: fica nas observações e ganha um registro à parte.
- Valor ausente (já nulo): não é registrado. O ``0`` é medição válida.
- Radiação em período fora de escala: tratada como impossível, com o período
  inteiro anulado. A detecção fica em ``radiation.py``.

Os limites ficam em ``rules.py``, e os nomes das regras, em
``contracts/schema.py``. Os limites de temperatura, por estação e mês, vêm da
tabela de ``temperature_limits.py``.
"""

import logging
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from time import perf_counter, process_time

import polars as pl

from inmet_weather_pipeline.contracts.columns import (
    FILE_ID,
    OBSERVED_AT,
    STATION_CODE,
    Col,
)
from inmet_weather_pipeline.contracts.records import CheckedFile, TransformedFile
from inmet_weather_pipeline.contracts.schema import Rule
from inmet_weather_pipeline.transform.quality.radiation import find_scaled_periods
from inmet_weather_pipeline.transform.quality.rules import (
    GUST_EXTREME,
    GUST_NEIGHBOR,
    GUST_PEAK,
    LIMITS,
    ORDERED_PAIRS,
    TEMPERATURE_MARGIN,
    TEMPERATURES,
)
from inmet_weather_pipeline.transform.quality.temperature_limits import (
    TEMPERATURE_LIMITS_SCHEMA,
)


logger = logging.getLogger(__name__)


def _is_impossible(name: Col) -> pl.Expr:
    """Condição verdadeira para valor fora da faixa de ``LIMITS``."""
    low, high = LIMITS[name]
    return ~pl.col(name).is_between(low, high)


def _is_isolated_peak() -> pl.Expr:
    """Condição verdadeira para rajada forte, sem chuva e com vizinhas fracas.

    Compara cada linha com a anterior e a seguinte, então depende de linhas em
    ordem e de hora em hora. Chuva nula conta como sem chuva registrada, e basta
    uma rajada vizinha conhecida.
    """
    gust = pl.col(Col.wind_gust)
    rain = pl.col(Col.precip)
    neighbors = pl.max_horizontal(gust.shift(1), gust.shift(-1))
    rain_around = pl.max_horizontal(
        rain.shift(1), rain, rain.shift(-1)
    ).fill_null(0)
    return (
        (gust >= GUST_PEAK) & (neighbors < GUST_NEIGHBOR) & (rain_around == 0)
    )


def _is_temperature_outlier(name: Col) -> pl.Expr:
    """Condição verdadeira para valor longe do extremo típico, em ``low`` e ``high``."""
    temperature = pl.col(name)
    return (temperature < pl.col("low") - TEMPERATURE_MARGIN) | (
        temperature > pl.col("high") + TEMPERATURE_MARGIN
    )


def _records(
    lazy: pl.LazyFrame, name: Col, condition: pl.Expr, rule: Rule
) -> pl.LazyFrame:
    """Monta os registros de uma variável, no esquema da quarentena.

    Args:
        lazy: Observações tipadas.
        name: Variável registrada.
        condition: Condição verdadeira para os valores a registrar.
        rule: Regra que pegou os valores.

    Returns:
        Uma linha por valor, no esquema de ``QUALITY_RECORD_SCHEMA``.
    """
    return lazy.filter(condition).select(
        FILE_ID,
        OBSERVED_AT,
        pl.lit(name).alias("variable"),
        pl.col(name).cast(pl.Float32).alias("value"),
        pl.lit(rule).alias("rule"),
    )


@dataclass(slots=True)
class QualityResult:
    """Resultado da qualidade para um arquivo.

    Attributes:
        data: Observações com os valores impossíveis anulados, no esquema de
            ``OUTPUT_SCHEMA`` e com o mesmo número de linhas da entrada.
        quarantine: Uma linha por valor anulado, com arquivo, data e hora,
            coluna, valor original e regra.
        suspects: Valores suspeitos e a regra de cada um.
    """

    data: pl.DataFrame
    quarantine: pl.DataFrame
    suspects: pl.DataFrame


@dataclass(slots=True)
class QualityStats:
    """Contagens da qualidade, que podem ser somadas entre processos.

    Attributes:
        files: Arquivos verificados.
        nullified: Valores anulados.
        suspected: Registros de valores suspeitos.
        elapsed: Segundos da própria qualidade.
        cpu: Segundos de CPU da própria qualidade.
        rules: Registros por regra.
    """

    files: int = 0
    nullified: int = 0
    suspected: int = 0
    elapsed: float = 0.0
    cpu: float = 0.0
    rules: Counter[str] = field(default_factory=Counter)

    def merge(self, other: "QualityStats") -> None:
        """Soma as contagens de outro grupo."""
        self.files += other.files
        self.nullified += other.nullified
        self.suspected += other.suspected
        self.elapsed += other.elapsed
        self.cpu += other.cpu
        self.rules.update(other.rules)

    def log(self) -> None:
        """Registra o resumo INFO da qualidade."""
        rule_fields = "".join(
            f" | {rule}={count}" for rule, count in sorted(self.rules.items())
        )
        logger.info(
            "Qualidade concluída | arquivos=%d | anulados=%d | suspeitos=%d%s"
            " | tempo=%.1fs | cpu=%.1fs",
            self.files,
            self.nullified,
            self.suspected,
            rule_fields,
            self.elapsed,
            self.cpu,
        )


class QualityChecker:
    """Aplica as regras de qualidade às observações de um arquivo."""

    def __init__(
        self,
        temperature_limits: pl.DataFrame | None = None,
        log_summary: bool = True,
    ) -> None:
        """Guarda os limites de temperatura.

        Args:
            temperature_limits: Tabela de ``read_temperature_limits``. Estação ou
                mês que não está nela não tem temperatura suspeita; sem a tabela,
                nenhuma estação tem.
            log_summary: Se falso, não registra o resumo INFO; as contagens
                continuam em ``stats``.
        """
        if temperature_limits is None:
            temperature_limits = TEMPERATURE_LIMITS_SCHEMA.to_frame()
        self._temperature_limits = temperature_limits
        self._log_summary = log_summary
        self.stats = QualityStats()

    def iter_checked_files(
        self, files: Iterator[TransformedFile]
    ) -> Iterator[CheckedFile]:
        """Aplica a qualidade a um arquivo por vez, sob demanda.

        Ao fim de uma iteração completa, registra um resumo INFO com os
        arquivos, os valores anulados, os suspeitos e a contagem de cada regra
        que ocorreu. As contagens são de registros: um par incoerente conta como
        dois. O tempo e a CPU são só da qualidade, sem contar as outras etapas.
        A CPU soma todas as threads, então pode passar do tempo.

        Args:
            files: Arquivos entregues pela Transform.

        Yields:
            Cada arquivo com as observações limpas e os seus registros.
        """
        stats = self.stats = QualityStats()

        for file in files:
            start = perf_counter()
            cpu_start = process_time()
            result = self.check(
                file.data, file.metadata.latitude, file.metadata.longitude
            )

            stats.files += 1
            stats.nullified += result.quarantine.height
            stats.suspected += result.suspects.height
            stats.rules.update(result.quarantine["rule"])
            stats.rules.update(result.suspects["rule"])
            stats.elapsed += perf_counter() - start
            stats.cpu += process_time() - cpu_start

            yield CheckedFile(
                file_id=file.file_id,
                path=file.path,
                metadata=file.metadata,
                data=result.data,
                quarantine=result.quarantine,
                suspects=result.suspects,
            )

        # Só chega aqui quando o laço termina: consumo parcial não emite resumo.
        if self._log_summary:
            stats.log()

    def check(
        self,
        data: pl.DataFrame,
        latitude: float | None = None,
        longitude: float | None = None,
    ) -> QualityResult:
        """Aplica todas as regras e reúne as três saídas.

        A escala da radiação vem primeiro: um valor negativo dentro do período é
        registrado só como ``radiation_scale``.

        Args:
            data: Observações tipadas, no esquema de ``OUTPUT_SCHEMA``.
            latitude: Latitude da estação, em graus decimais.
            longitude: Longitude da estação, em graus decimais. Sem as duas
                coordenadas, a escala da radiação não é verificada.

        Returns:
            Observações limpas, quarentena e suspeitos.
        """
        in_scale, scale_records = self._remove_scaled_radiation(
            data, latitude, longitude
        )
        quarantine = pl.concat([scale_records, self._find_impossible(in_scale)])
        cleaned = self._nullify_impossible(in_scale)
        suspects = self._find_suspects(cleaned)

        return QualityResult(
            data=cleaned,
            quarantine=quarantine,
            suspects=suspects
        )

    def _remove_scaled_radiation(
        self,
        data: pl.DataFrame,
        latitude: float | None,
        longitude: float | None,
    ) -> tuple[pl.DataFrame, pl.DataFrame]:
        """Anula a radiação dos períodos fora de escala e guarda os originais.

        Args:
            data: Observações antes de qualquer anulação.
            latitude: Latitude da estação, se conhecida.
            longitude: Longitude da estação, se conhecida.

        Returns:
            Observações com a radiação dos períodos nula e os registros da
            quarentena, vazios se não houver período fora de escala.
        """
        day = pl.col(OBSERVED_AT).dt.date()
        in_period = pl.lit(False)
        for start, end in find_scaled_periods(data, latitude, longitude):
            in_period |= day.is_between(start, end)

        measured = pl.col(Col.radiation).is_not_null()
        records = _records(
            data.lazy(), Col.radiation, in_period & measured, Rule.radiation_scale
        ).collect()
        cleaned = data.with_columns(
            pl.when(~in_period).then(pl.col(Col.radiation)).alias(Col.radiation)
        )
        return cleaned, records

    def _find_impossible(self, data: pl.DataFrame) -> pl.DataFrame:
        """Separa os valores impossíveis, uma linha por valor.

        Args:
            data: Observações antes de qualquer anulação.

        Returns:
            Tabela da quarentena, vazia se não houver valor impossível.
        """
        lazy = data.lazy()
        records = []

        for name in LIMITS:
            records.append(
                _records(lazy, name, _is_impossible(name), Rule.out_of_range)
            )

        return pl.concat(records).collect()

    def _nullify_impossible(self, data: pl.DataFrame) -> pl.DataFrame:
        """Troca os valores impossíveis por nulo, sem remover linhas.

        Args:
            data: Observações antes da anulação.

        Returns:
            Observações com o mesmo esquema e número de linhas da entrada.
        """
        cleaned = []
        for name in LIMITS:
            cleaned.append(
                pl.when(_is_impossible(name))
                .then(None)
                .otherwise(pl.col(name))
                .alias(name)
            )

        return data.with_columns(cleaned)

    def _find_suspects(self, data: pl.DataFrame) -> pl.DataFrame:
        """Separa os valores suspeitos, sem alterar as observações.

        Args:
            data: Observações já sem os valores impossíveis.

        Returns:
            Registro de suspeitos, vazio se não houver valor suspeito.
        """
        lazy = data.lazy()
        records = []

        for lower, upper, rule in ORDERED_PAIRS:
            incoherent = pl.col(lower) > pl.col(upper)
            records.append(_records(lazy, lower, incoherent, rule))
            records.append(_records(lazy, upper, incoherent, rule))

        extreme = pl.col(Col.wind_gust) > GUST_EXTREME
        records.append(_records(lazy, Col.wind_gust, extreme, Rule.gust_extreme))
        records.append(
            _records(
                lazy, Col.wind_gust, _is_isolated_peak(), Rule.gust_isolated_peak
            )
        )

        with_limits = lazy.with_columns(
            pl.col(OBSERVED_AT).dt.month().alias("month")
        ).join(
            self._temperature_limits.lazy(),
            on=[STATION_CODE, "month"],
            how="inner",
            validate="m:1",
        )
        for name in TEMPERATURES:
            outlier = _is_temperature_outlier(name)
            records.append(_records(with_limits, name, outlier, Rule.temp_outlier))

        return pl.concat(records).collect()
