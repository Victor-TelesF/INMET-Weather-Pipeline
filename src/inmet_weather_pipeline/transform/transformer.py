"""Transformação dos registros do INMET em observações tipadas e metadados da estação."""

import logging
import math
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime
from time import perf_counter, process_time

import polars as pl

from inmet_weather_pipeline.contracts.columns import (
    FILE_ID,
    OBSERVED_AT,
    SOURCE_LABELS,
    STATION_CODE,
    Col,
)
from inmet_weather_pipeline.contracts.records import (
    InmetFileRecord,
    StationMetadata,
    TransformedFile,
    file_id_station,
)
from inmet_weather_pipeline.contracts.schema import OUTPUT_SCHEMA
from inmet_weather_pipeline.exceptions import InvalidInmetSchemaError


logger = logging.getLogger(__name__)

OBSERVED_AT_SOURCES = (Col.date, Col.time_utc)

# Sentinela de dado ausente do INMET nas medições.
MISSING_VALUE = -9999.0
# Quantidade máxima de exemplos por coluna no log de falhas de conversão.
MAX_EXAMPLES = 5
# Data de fundação: perfil de 2000 a 2015 e perfil de 2020 e 2024 (ano com 2 dígitos).
FOUNDED_ON_FORMATS = ("%Y-%m-%d", "%d/%m/%y")


@dataclass(slots=True)
class TransformStats:
    """Contagens de uma Transform, que podem ser somadas entre processos.

    Attributes:
        files: Arquivos entregues.
        elapsed: Segundos da própria Transform.
        cpu: Segundos de CPU da própria Transform.
    """

    files: int = 0
    elapsed: float = 0.0
    cpu: float = 0.0

    def merge(self, other: "TransformStats") -> None:
        """Soma as contagens de outro grupo."""
        self.files += other.files
        self.elapsed += other.elapsed
        self.cpu += other.cpu

    def log(self) -> None:
        """Registra o resumo INFO da Transform."""
        logger.info(
            "Transformação concluída | arquivos=%d | tempo=%.1fs | cpu=%.1fs",
            self.files,
            self.elapsed,
            self.cpu,
        )


class InmetTransformer:
    """Converte os registros brutos do INMET em tabelas tipadas.

    Recebe os ``InmetFileRecord`` da extração e entrega um ``TransformedFile``
    por arquivo, com as colunas de ``OUTPUT_SCHEMA`` e os metadados da estação
    tipados. Processa um arquivo por vez, conforme o consumo.

    Arquivos com cabeçalho fora da spec geram um aviso no log e não
    interrompem o lote. Valores e metadados que não convertem viram nulo e são
    registrados no log, sem rejeitar o arquivo.
    """

    def __init__(
        self, records: Iterator[InmetFileRecord], log_summary: bool = True
    ) -> None:
        """Guarda o iterador de registros, sem consumi-lo.

        Args:
            records: Registros entregues por ``InmetExtractor.iter_file_records``.
            log_summary: Se falso, não registra o resumo INFO; as contagens
                continuam em ``stats``.
        """
        self._records = records
        self._log_summary = log_summary
        self.stats = TransformStats()

    def iter_transformed_files(self) -> Iterator[TransformedFile]:
        """Transforma os registros sob demanda, um arquivo por vez.

        Para cada registro, monta o DataFrame, padroniza e valida as colunas,
        tipa os metadados, converte os tipos e registra as falhas de
        conversão. Arquivos com cabeçalho fora da spec geram um aviso com
        arquivo, tipo da exceção e motivo, e o lote segue para o próximo.

        Ao fim de uma iteração completa, registra um resumo INFO com os
        arquivos entregues e o tempo e a CPU da própria Transform, sem contar a
        extração nem quem consome o iterador. A CPU soma todas as threads,
        então pode passar do tempo.

        Yields:
            Um ``TransformedFile`` por arquivo aceito, na ordem recebida.
        """
        stats = self.stats = TransformStats()

        for record in self._records:
            start = perf_counter()
            cpu_start = process_time()
            try:
                file = self._transform_record(record)
            except InvalidInmetSchemaError as error:
                logger.warning(
                    "Arquivo ignorado | arquivo=%s | id=%s | erro=%s | motivo=%s",
                    record.path.name,
                    record.file_id,
                    type(error).__name__,
                    error,
                )
                continue
            finally:
                stats.elapsed += perf_counter() - start
                stats.cpu += process_time() - cpu_start

            stats.files += 1
            yield file

        if self._log_summary:
            stats.log()

    def _transform_record(self, record: InmetFileRecord) -> TransformedFile:
        """Transforma um registro e registra as falhas de conversão.

        Args:
            record: Registro bruto de um CSV.

        Raises:
            InvalidInmetSchemaError: Se o cabeçalho estiver fora da spec.
        """
        raw = self._standardize_columns(self._to_dataframe(record))
        self._validate_schema(raw)

        metadata = self._parse_metadata(record)
        typed = self._cast_types(raw, metadata.station_code, record.file_id)
        self._log_cast_failures(record, raw, typed)

        return TransformedFile(
            file_id=record.file_id,
            path=record.path,
            metadata=metadata,
            data=typed,
        )

    def _to_dataframe(self, record: InmetFileRecord) -> pl.DataFrame:
        """Monta o DataFrame bruto de um registro.

        Todas as colunas ficam como texto, com os rótulos originais. A coluna
        vazia do fim do cabeçalho é descartada.

        Args:
            record: Registro bruto de um CSV.

        Returns:
            DataFrame com uma linha por observação e uma coluna por rótulo.

        Raises:
            InvalidInmetSchemaError: Se o último rótulo do cabeçalho não for
                vazio ou se houver rótulos repetidos.
        """
        *labels, trailing = record.header
        if trailing != "":
            raise InvalidInmetSchemaError(
                f"Cabeçalho sem a coluna vazia final: último rótulo {trailing!r}"
            )

        repeated = sorted({label for label in labels if labels.count(label) > 1})
        if repeated:
            raise InvalidInmetSchemaError(f"Rótulos repetidos no cabeçalho: {repeated}")

        # O rótulo vazio ganha um nome provisório só para ser descartado.
        schema = {label: pl.String for label in labels} | {"__trailing__": pl.String}
        return pl.DataFrame(record.rows, schema=schema, orient="row").drop("__trailing__")

    def _standardize_columns(self, df: pl.DataFrame) -> pl.DataFrame:
        """Renomeia os rótulos do INMET para os nomes canônicos de ``Col``.

        Rótulos desconhecidos passam intactos e são barrados em
        ``_validate_schema``.

        Args:
            df: DataFrame bruto.

        Returns:
            DataFrame com as colunas conhecidas nomeadas pelos membros de
            ``Col``, via ``SOURCE_LABELS``.

        Raises:
            InvalidInmetSchemaError: Se dois rótulos do cabeçalho apontarem
                para a mesma coluna de ``Col``.
        """
        rename_map = {
            label: col
            for col, labels in SOURCE_LABELS.items()
            for label in labels
            if label in df.columns
        }
        if len(set(rename_map.values())) < len(rename_map):
            raise InvalidInmetSchemaError(
                f"Mais de um rótulo para a mesma coluna: {sorted(rename_map)}"
            )
        return df.rename(rename_map)

    def _validate_schema(self, df: pl.DataFrame) -> None:
        """Confere se as colunas são exatamente as de ``Col``.

        Args:
            df: DataFrame com as colunas já padronizadas.

        Raises:
            InvalidInmetSchemaError: Se faltar ou sobrar alguma coluna. A
                mensagem lista as ausentes e as excedentes.
        """
        expected = {str(col) for col in Col}
        actual = set(df.columns)
        missing = sorted(expected - actual)
        extra = sorted(actual - expected)
        if missing or extra:
            raise InvalidInmetSchemaError(
                f"Colunas fora da spec: ausentes={missing} excedentes={extra}"
            )

    def _parse_metadata(self, record: InmetFileRecord) -> StationMetadata:
        """Tipa os oito metadados do arquivo, lidos pela posição da linha.

        Usa o segundo campo de cada linha e ignora os rótulos, que variam
        entre os perfis. O código da estação vem do ``file_id`` e é comparado
        com o ``CODIGO (WMO)``: a divergência gera um aviso, sem rejeitar o
        arquivo. Como a extração já rejeita essa divergência (E4), a
        comparação aqui é uma defesa para registros montados fora do Extract. Latitude, longitude, altitude ou data de fundação que não
        convertem ficam ``None`` e geram um aviso cada.

        Args:
            record: Registro bruto, com as 8 linhas de metadados garantidas
                pela extração.

        Returns:
            Metadados tipados da estação.
        """
        region, uf, name, wmo_code, latitude, longitude, altitude, founded_on = (
            row[1].strip() if len(row) > 1 else "" for row in record.metadata
        )

        station_code = file_id_station(record.file_id)
        if wmo_code != station_code:
            logger.warning(
                "Código WMO divergente | arquivo=%s | id=%s | wmo=%r",
                record.path.name,
                record.file_id,
                wmo_code,
            )

        metadata = StationMetadata(
            station_code=station_code,
            region=region,
            uf=uf,
            name=name,
            latitude=_parse_decimal(latitude),
            longitude=_parse_decimal(longitude),
            altitude=_parse_decimal(altitude),
            founded_on=_parse_founded_on(founded_on),
        )

        raw_values = {
            "latitude": latitude,
            "longitude": longitude,
            "altitude": altitude,
            "founded_on": founded_on,
        }
        for field, raw_value in raw_values.items():
            if getattr(metadata, field) is None:
                logger.warning(
                    "Metadado não convertido | arquivo=%s | id=%s | campo=%s | valor=%r",
                    record.path.name,
                    record.file_id,
                    field,
                    raw_value,
                )

        return metadata

    def _cast_types(
        self, df: pl.DataFrame, station_code: str, file_id: str
    ) -> pl.DataFrame:
        """Monta as colunas de ``OUTPUT_SCHEMA``, na ordem do esquema.

        ``station_code`` e ``file_id`` são repetidos em todas as linhas,
        ``observed_at`` junta data e hora, e as medições recebem Float32 ou
        Int16.

        Args:
            df: DataFrame validado, ainda em texto.
            station_code: Código da estação do arquivo, como ``"A001"``.
            file_id: Identificador do arquivo, como ``"A001_2024"``.

        Returns:
            DataFrame tipado, com o mesmo número de linhas da entrada.
        """
        return df.select(
            self._output_column(name, dtype, station_code, file_id)
            for name, dtype in OUTPUT_SCHEMA.items()
        )

    def _output_column(
        self, name: str, dtype: pl.DataType, station_code: str, file_id: str
    ) -> pl.Expr:
        """Escolhe a expressão que produz uma coluna de ``OUTPUT_SCHEMA``.

        Args:
            name: Nome da coluna de saída.
            dtype: Tipo da coluna em ``OUTPUT_SCHEMA``.
            station_code: Código da estação do arquivo.
            file_id: Identificador do arquivo.

        Returns:
            Expressão que gera a coluna, já com o nome de saída.

        Raises:
            TypeError: Se o esquema tiver um tipo sem conversor.
        """
        if name == STATION_CODE:
            return pl.lit(station_code, dtype=pl.String).alias(STATION_CODE)
        if name == FILE_ID:
            return pl.lit(file_id, dtype=pl.String).alias(FILE_ID)
        if name == OBSERVED_AT:
            return self._parse_observed_at()
        if dtype == pl.Float32:
            return self._to_float32(name)
        if dtype == pl.Int16:
            return self._to_int16(name)
        raise TypeError(f"Sem conversor para {name}: {dtype}")

    def _parse_observed_at(self) -> pl.Expr:
        """Combina ``Col.date`` e ``Col.time_utc`` em um ``Datetime`` UTC.

        Aceita ``2010-01-01`` com ``00:00`` (2000–2015) e ``2024/01/01`` com
        ``0000 UTC`` (2020 e 2024): os dois viram ``20100101 0000`` depois de
        remover o que não é dígito. O horário já está em UTC. Valor que não
        converte vira nulo.

        Returns:
            Expressão da coluna ``observed_at``.
        """
        digits = [pl.col(col).str.replace_all(r"\D", "") for col in OBSERVED_AT_SOURCES]
        return (
            pl.concat_str(digits, separator=" ")
            .str.to_datetime("%Y%m%d %H%M", time_zone="UTC", strict=False)
            .alias(OBSERVED_AT)
        )

    def _to_float32(self, column: str) -> pl.Expr:
        """Converte uma medição decimal para Float32.

        A vírgula decimal vira ponto. Vazio, ``-9999`` e texto que não
        converte viram nulo.

        Args:
            column: Coluna de ``Col``.

        Returns:
            Expressão da coluna convertida.
        """
        return (
            pl.col(column)
            .str.replace(",", ".", literal=True)
            .cast(pl.Float32, strict=False)
            .replace(MISSING_VALUE, None)
        )

    def _to_int16(self, column: str) -> pl.Expr:
        """Converte uma medição inteira para Int16, arredondando.

        Passa por ``_to_float32`` e arredonda com ``half_to_even``
        (``84,5`` → 84; ``85,5`` → 86). Valor fora da faixa do Int16 vira nulo.

        Args:
            column: Coluna de ``Col``.

        Returns:
            Expressão da coluna convertida.
        """
        return self._to_float32(column).round(0).cast(pl.Int16, strict=False)

    def _log_cast_failures(
        self, record: InmetFileRecord, raw: pl.DataFrame, typed: pl.DataFrame
    ) -> None:
        """Registra os valores que não puderam ser convertidos.

        Falha é um valor preenchido e diferente de ``-9999`` que ficou nulo
        após a conversão. Emite um ``warning`` por coluna com falhas, com o
        arquivo, a contagem e até ``MAX_EXAMPLES`` exemplos distintos. Para
        ``observed_at``, o exemplo junta data e hora.

        Args:
            record: Registro de origem, para identificar o arquivo.
            raw: DataFrame padronizado, antes da conversão.
            typed: DataFrame depois da conversão.
        """
        for name in typed.columns:
            if name in (STATION_CODE, FILE_ID):
                continue

            sources = OBSERVED_AT_SOURCES if name == OBSERVED_AT else (name,)
            raw_text = raw.select(
                pl.concat_str(sources, separator=" ").str.strip_chars()
            ).to_series()
            failures = raw_text.filter(typed[name].is_null() & ~_is_missing(raw_text))

            if failures.is_empty():
                continue

            logger.warning(
                "Valores não convertidos | arquivo=%s | id=%s | coluna=%s"
                " | falhas=%d | exemplos=%s",
                record.path.name,
                record.file_id,
                name,
                failures.len(),
                failures.unique(maintain_order=True).head(MAX_EXAMPLES).to_list(),
            )


def _is_missing(values: pl.Series) -> pl.Series:
    """Marca os valores brutos que representam dado ausente: vazio ou ``-9999``."""
    as_number = values.str.replace(",", ".", literal=True).cast(pl.Float64, strict=False)
    return (values == "") | (as_number == MISSING_VALUE).fill_null(False)


def _parse_decimal(text: str) -> float | None:
    """Converte um decimal com vírgula; ``None`` se não for um número finito."""
    try:
        value = float(text.replace(",", "."))
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def _parse_founded_on(text: str) -> date | None:
    """Converte a data de fundação em qualquer formato de ``FOUNDED_ON_FORMATS``."""
    for date_format in FOUNDED_ON_FORMATS:
        try:
            return datetime.strptime(text, date_format).date()
        except ValueError:
            continue
    return None
