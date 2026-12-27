"""Extração dos CSVs anuais do INMET: descoberta, validação e leitura bruta."""

import csv
import logging
import re
from collections import Counter
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from time import perf_counter, process_time

from inmet_weather_pipeline.exceptions import (
    EmptyInmetFileError,
    InmetStationCodeMismatchError,
    InmetYearMismatchError,
    InvalidInmetCsvStructureError,
    InvalidInmetDateError,
    InvalidInmetDateRangeError,
    InvalidInmetFilenameError,
    NoInmetFilesFoundError,
)
from inmet_weather_pipeline.config import DataPaths
from inmet_weather_pipeline.contracts.records import (
    InmetFileRecord,
    build_file_id,
    file_id_station,
)
from inmet_weather_pipeline.extract.discovery import find_csv_paths


logger = logging.getLogger(__name__)


class InmetExtractor:
    """Extrai os CSVs anuais das estações automáticas do INMET.

    A classe descobre os arquivos de um ano, valida o nome e a estrutura de
    cada um e entrega o conteúdo bruto, sem interpretar tipos nem valores.
    Arquivos rejeitados por motivos recuperáveis geram um aviso no log e não
    interrompem a leitura em lote. Ao fim de uma iteração completa, um
    resumo da execução é registrado em nível INFO.
    """

    def __init__(self, year: int, source: Path | None = None) -> None:
        """Descobre os CSVs da pasta do ano solicitado.

        A lista de caminhos é fixada aqui. Para incluir arquivos adicionados
        depois, crie uma nova instância. Nenhum arquivo é aberto.

        Args:
            year: Ano esperado como ano final no nome de cada arquivo.
            source: Raiz dos CSVs brutos, com uma subpasta por ano. Por
                padrão, ``DataPaths().inmet``.

        Raises:
            FileNotFoundError: Se a pasta do ano não existir.
            NotADirectoryError: Se o caminho do ano não for uma pasta.
        """
        self._year = year
        if source is None:
            source = DataPaths().inmet
        self._paths = find_csv_paths(source, year)


    def _validate_filename(self, file: Path) -> str:
        """Valida o nome do arquivo e devolve seu identificador.

        O nome deve seguir o padrão oficial, como
        ``INMET_SE_RJ_A620_NOME DA ESTACAO_01-01-2024_A_31-12-2024.CSV``.
        O nome da estação pode conter espaços, acentos e ``_``.

        Args:
            file: Caminho do CSV.

        Returns:
            Código da estação e ano final, como ``"A620_2024"``.

        Raises:
            InvalidInmetFilenameError: Se o nome não seguir o padrão.
            InvalidInmetDateError: Se alguma das datas não existir.
            InvalidInmetDateRangeError: Se a data inicial for posterior à
                final.
            InmetYearMismatchError: Se o ano final diferir do solicitado.
        """
        pattern = re.compile(
            r"INMET_[A-Z]{1,2}_[A-Z]{2}_"
            r"(?P<station_code>[A-Z][0-9]{3})_.+_"
            r"(?P<start_date>[0-9]{2}-[0-9]{2}-[0-9]{4})_A_"
            r"(?P<end_date>[0-9]{2}-[0-9]{2}-[0-9]{4})"
        )
        match = pattern.fullmatch(file.stem)
        if not match:
            raise InvalidInmetFilenameError(
                f"Nome de arquivo não segue o padrão esperado: {file.name}"
            )

        date_format = "%d-%m-%Y"
        try:
            start_date = datetime.strptime(match["start_date"], date_format)
            end_date = datetime.strptime(match["end_date"], date_format)
        except ValueError as error:
            raise InvalidInmetDateError(
                f"Data inválida no nome do arquivo: {file.name}"
            ) from error

        if start_date > end_date:
            raise InvalidInmetDateRangeError(
                f"Data inicial maior que a final: {file.name}"
            )

        file_year = end_date.year
        if file_year != self._year:
            raise InmetYearMismatchError(
                f"Ano do arquivo ({file_year}) diferente do solicitado "
                f"({self._year}): {file.name}"
            )

        return build_file_id(match["station_code"], file_year)

    def _inmet_paths(self, rejections: Counter[str]) -> Iterator[tuple[str, Path]]:
        """Gera os arquivos com nome válido, na ordem de descoberta.

        É um gerador: a validação ocorre durante o consumo. Arquivos com nome
        rejeitado são registrados como aviso, contados em ``rejections`` pelo
        tipo da exceção e ignorados.

        Args:
            rejections: Contador de rejeições da iteração atual, atualizado
                no lugar.

        Yields:
            Tuplas ``(file_id, caminho)`` de cada arquivo com nome válido.

        Raises:
            NoInmetFilesFoundError: No primeiro avanço, se a pasta do ano não
                tiver nenhum CSV.
        """
        if not self._paths:
            raise NoInmetFilesFoundError(
                f"Nenhum CSV disponível para {self._year}"
            )

        for file in self._paths:
            try:
                identifier = self._validate_filename(file)
            except (
                InvalidInmetFilenameError,
                InvalidInmetDateRangeError,
                InvalidInmetDateError,
                InmetYearMismatchError,
            ) as error:
                self._log_rejection(file, error, rejections)
                continue
            yield identifier, file

    def _log_rejection(
        self, file: Path, error: Exception, rejections: Counter[str]
    ) -> None:
        """Registra o aviso de arquivo ignorado e conta a rejeição pelo tipo."""
        rejections[type(error).__name__] += 1
        logger.warning(
            "Arquivo ignorado | arquivo=%s | erro=%s | motivo=%s",
            file.name,
            type(error).__name__,
            error,
        )

    def _validate_station_code(
        self, identifier: str, file: Path, metadata: list[list[str]]
    ) -> None:
        """Confere o código da estação do nome com o ``CODIGO (WMO)``.

        Compara só o código: UF e nome da estação podem divergir sem
        rejeição. O código dos metadados é o segundo campo da quarta linha.

        Args:
            identifier: Identificador do arquivo, como ``"A620_2024"``.
            file: Caminho do CSV, para a mensagem.
            metadata: Os oito registros de metadados já lidos.

        Raises:
            InmetStationCodeMismatchError: Se os códigos forem diferentes.
        """
        station_code = file_id_station(identifier)
        wmo_row = metadata[3]
        wmo_code = wmo_row[1].strip() if len(wmo_row) > 1 else ""
        if wmo_code != station_code:
            raise InmetStationCodeMismatchError(
                f"Código da estação no nome ({station_code}) diferente do "
                f"CODIGO (WMO) dos metadados ({wmo_code!r}): {file.name}"
            )

    def _read_inmet_csv(
            self, file: Path
        ) -> tuple[list[list[str]], list[str], list[list[str]]]:
            """Lê o CSV e valida sua estrutura.

            Usa Latin-1, delimitador ``;`` e ``strict=True``. Os oito primeiros
            registros são metadados, o seguinte é o cabeçalho de 20 campos e o
            restante são as observações. Todos os valores permanecem como texto.

            Args:
                file: Caminho do CSV.

            Returns:
                Tupla ``(metadados, cabeçalho, observações)``.

            Raises:
                EmptyInmetFileError: Se faltar algum registro de metadados ou
                    o cabeçalho, ou se não houver observações.
                InvalidInmetCsvStructureError: Se a sintaxe CSV for inválida,
                    se o cabeçalho não tiver 20 campos ou não começar por um
                    par de rótulos temporais conhecido, ou se alguma
                    observação tiver largura diferente da do cabeçalho.
                FileNotFoundError: Se o arquivo não puder ser aberto por
                    ausência.
                IsADirectoryError: Se o caminho for uma pasta.
                PermissionError: Se não houver permissão de leitura.
            """
            with file.open(encoding="latin1", newline="") as stream:
                reader = csv.reader(stream, delimiter=";", strict=True)
                try:
                    metadata = []
                    for _ in range(8):
                        row = next(reader, None)
                        if not row:
                            raise EmptyInmetFileError(
                                f"Metadados incompletos: {file.name}"
                            )
                        metadata.append(row)
    
                    header = next(reader, None)
                    if not header:
                        raise EmptyInmetFileError(f"Cabeçalho vazio: {file.name}")
                    if len(header) != 20:
                        raise InvalidInmetCsvStructureError(
                            f"Quantidade inesperada de colunas: {file.name}"
                        )
    
                    time_headers = {
                        ("Data", "Hora UTC"),
                        ("DATA (YYYY-MM-DD)", "HORA (UTC)"),
                    }
                    if tuple(header[:2]) not in time_headers:
                        raise InvalidInmetCsvStructureError(
                            f"Cabeçalho desconhecido: {file.name}"
                        )
    
                    observations = list(reader)
                except csv.Error as error:
                    raise InvalidInmetCsvStructureError(
                        f"Estrutura CSV inválida: {file.name}"
                    ) from error
    
            if not observations:
                raise EmptyInmetFileError(f"Arquivo sem observações: {file.name}")
    
            invalid_widths = [
                (record_number, len(row))
                for record_number, row in enumerate(observations, start=10)
                if len(row) != len(header)
            ]
            if invalid_widths:
                raise InvalidInmetCsvStructureError(
                    f"Arquivo {file.name} contém {len(invalid_widths)} "
                    f"observações com quantidade incorreta de campos. "
                    f"Registros: {invalid_widths[:5]}"
                )
    
            return metadata, header, observations
    
    def iter_file_records(
        self,
    ) -> Iterator[InmetFileRecord]:
        """Gera um registro para cada CSV aceito, sob demanda.

        Abre um arquivo por vez, conforme o consumo, e mantém em memória todas
        as observações do arquivo atual. Rejeições recuperáveis (nome inválido,
        estrutura inválida, arquivo vazio, falha ao abrir ou código da estação
        diferente do ``CODIGO (WMO)``) são registradas como aviso, com
        arquivo, tipo da exceção e motivo, e a leitura segue para o próximo
        arquivo. Se todos forem rejeitados, o gerador termina sem emitir
        registros.

        Um segundo arquivo aceito com o mesmo ``file_id`` é mantido e gera um
        aviso com os dois nomes. Arquivos rejeitados não contam como
        duplicata.

        Ao fim de uma iteração completa, registra um único resumo INFO com
        ano, arquivos descobertos, aceitos, rejeitados, duplicatas, linhas,
        tempo e CPU de leitura e validação dos arquivos e a contagem de
        rejeições por tipo de exceção. Os dois não incluem o trabalho de quem
        consome o iterador. Os contadores reiniciam a cada chamada. Consumo
        parcial (``close`` ou abandono do gerador) não emite resumo.

        Yields:
            Um ``InmetFileRecord`` por arquivo aceito, na ordem de descoberta.

        Raises:
            NoInmetFilesFoundError: No primeiro avanço, se a pasta do ano não
                tiver nenhum CSV.
        """
        rejections: Counter[str] = Counter()
        first_path_by_id: dict[str, Path] = {}
        accepted = duplicates = rows = 0
        elapsed = cpu = 0.0

        for identifier, file in self._inmet_paths(rejections):
            start = perf_counter()
            cpu_start = process_time()
            try:
                metadata, header, observations = self._read_inmet_csv(file)
                self._validate_station_code(identifier, file, metadata)
            except (
                EmptyInmetFileError,
                InvalidInmetCsvStructureError,
                InmetStationCodeMismatchError,
                FileNotFoundError,
                IsADirectoryError,
                PermissionError,
            ) as error:
                self._log_rejection(file, error, rejections)
                continue
            finally:
                elapsed += perf_counter() - start
                cpu += process_time() - cpu_start

            if identifier in first_path_by_id:
                duplicates += 1
                logger.warning(
                    "Estação e ano duplicados | id=%s | arquivo=%s | anterior=%s",
                    identifier,
                    file.name,
                    first_path_by_id[identifier].name,
                )
            else:
                first_path_by_id[identifier] = file

            accepted += 1
            rows += len(observations)
            logger.debug(
                "Arquivo extraído | id=%s | linhas=%d",
                identifier,
                len(observations),
            )

            yield InmetFileRecord(file_id=identifier,
                                    path=file,
                                    metadata=metadata,
                                    header=header,
                                    rows=observations)

        # Só chega aqui quando o laço termina: consumo parcial não emite resumo.
        rejection_fields = "".join(
            f" | {error_name}={count}" for error_name, count in sorted(rejections.items())
        )
        logger.info(
            "Extração concluída | ano=%d | arquivos=%d | aceitos=%d | rejeitados=%d"
            " | duplicatas=%d | linhas=%d | tempo=%.1fs | cpu=%.1fs%s",
            self._year,
            len(self._paths),
            accepted,
            rejections.total(),
            duplicates,
            rows,
            elapsed,
            cpu,
            rejection_fields,
        )
