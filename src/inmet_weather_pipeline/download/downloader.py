"""Download dos ZIPs anuais do INMET e extração dos CSVs na pasta de cada ano.

Tudo o que está incompleto fica em ``<destino>/.download/``:

- ``<ano>.zip.part``: ZIP ainda em download.
- ``<ano>.etag``: versão do ZIP no servidor, para retomar com segurança.
- ``<ano>.zip``: ZIP completo, aguardando extração.
- ``<ano>/``: CSVs em extração.

A pasta final ``<destino>/<ano>/`` só surge por renomeação, com todos os CSVs
já conferidos. Por isso, uma pasta de ano com CSVs é um ano completo, e parar
o processo em qualquer ponto não impede a próxima execução.
"""

import logging
import shutil
import time
import zipfile
import zlib
from collections.abc import Iterable, Iterator
from datetime import date
from http.client import HTTPException, HTTPResponse
from pathlib import Path, PurePosixPath
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from inmet_weather_pipeline.config import DataPaths
from inmet_weather_pipeline.exceptions import (
    InmetDownloadError,
    InmetYearNotPublishedError,
)


logger = logging.getLogger(__name__)

BASE_URL = "https://portal.inmet.gov.br/uploads/dadoshistoricos"
FIRST_YEAR = 2000

# O portal derruba a conexão dos identificadores padrão do urllib e do curl.
USER_AGENT = "open-data-downloader/1.0"

TIMEOUT_SECONDS = 60
MAX_ATTEMPTS = 5
RETRY_WAIT_SECONDS = 5
CHUNK_BYTES = 256 * 1024
PROGRESS_BYTES = 20 * 1024 * 1024


class InmetDownloader:
    """Baixa os dados históricos do INMET, um ano por vez.

    Anos que já têm CSVs no destino não são baixados nem alterados. Para
    atualizar um ano, como o corrente, apague a pasta dele antes.
    """

    def __init__(
        self,
        years: Iterable[int] | None = None,
        destination: Path = DataPaths.inmet,
    ) -> None:
        """Guarda os anos e o destino, sem acessar a rede nem o disco.

        Args:
            years: Anos desejados. Por padrão, de 2000 até o ano atual.
            destination: Raiz dos CSVs brutos, com uma subpasta por ano.
        """
        if years is None:
            years = range(FIRST_YEAR, date.today().year + 1)
        self._years = list(years)
        self._destination = destination
        self._temp = destination / ".download"

    def iter_years(self) -> Iterator[int]:
        """Gera cada ano disponível no destino, baixando os que faltam.

        O download de um ano só começa quando ele é pedido ao iterador. A
        falha de um ano é registrada como aviso e o lote segue; o ano não é
        gerado e será tentado de novo na próxima execução. Ao fim de uma
        iteração completa, registra um resumo INFO.

        Yields:
            Os anos já existentes ou recém-baixados, na ordem solicitada.

        Raises:
            OSError: Se o disco impedir a gravação, por exemplo por falta de
                espaço.
        """
        existing = downloaded = 0
        failed: list[int] = []

        for year in self._years:
            if self._has_csvs(year):
                logger.info("Ano já disponível | ano=%d", year)
                existing += 1
            else:
                try:
                    self._fetch_year(year)
                except InmetDownloadError as error:
                    logger.warning(
                        "Ano não baixado | ano=%d | erro=%s | motivo=%s",
                        year,
                        type(error).__name__,
                        error,
                    )
                    failed.append(year)
                    continue
                downloaded += 1

            self._clear_temp(year)
            yield year

        logger.info(
            "Download concluído | existentes=%d | baixados=%d | falhas=%d%s",
            existing,
            downloaded,
            len(failed),
            f" | anos com falha={failed}" if failed else "",
        )

    def _has_csvs(self, year: int) -> bool:
        """Indica se a pasta final do ano existe e tem ao menos um CSV."""
        folder = self._destination / str(year)
        return folder.is_dir() and any(
            path.suffix.lower() == ".csv" for path in folder.iterdir()
        )

    def _fetch_year(self, year: int) -> None:
        """Baixa e extrai um ano, repetindo após falhas temporárias.

        Cada nova tentativa continua do ponto em que a anterior parou.

        Raises:
            InmetYearNotPublishedError: Se o INMET não publicar o ano.
            InmetDownloadError: Se todas as tentativas falharem.
        """
        self._temp.mkdir(parents=True, exist_ok=True)

        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                self._download_zip(year)
                self._extract_zip(year)
                return
            except InmetYearNotPublishedError:
                raise
            except InmetDownloadError as error:
                if attempt == MAX_ATTEMPTS:
                    raise
                logger.warning(
                    "Tentativa falhou | ano=%d | tentativa=%d/%d | motivo=%s",
                    year,
                    attempt,
                    MAX_ATTEMPTS,
                    error,
                )
                time.sleep(RETRY_WAIT_SECONDS * attempt)

    def _download_zip(self, year: int) -> None:
        """Baixa o ZIP do ano para a pasta temporária, retomando se possível.

        O ``If-Range`` faz o servidor reenviar o arquivo inteiro se a versão
        publicada mudou, para nunca juntar pedaços de versões diferentes.
        """
        zip_path = self._temp / f"{year}.zip"
        part_path = self._temp / f"{year}.zip.part"
        etag_path = self._temp / f"{year}.etag"

        if zip_path.exists():
            return

        headers = {"User-Agent": USER_AGENT}
        offset = part_path.stat().st_size if part_path.exists() else 0
        etag = etag_path.read_text("utf-8") if etag_path.exists() else ""
        if offset and etag:
            headers |= {"Range": f"bytes={offset}-", "If-Range": etag}

        with self._open(year, headers) as response:
            resumed = response.status == 206
            if not resumed:
                offset = 0

            length = response.headers.get("Content-Length")
            total = offset + int(length) if length else None
            logger.info(
                "Baixando | ano=%d | tamanho=%s | início=%.1f MB",
                year,
                f"{total / 1024**2:.1f} MB" if total else "desconhecido",
                offset / 1024**2,
            )

            with part_path.open("ab" if resumed else "wb") as stream:
                if not resumed:
                    # Só depois de esvaziar o .part: a ordem inversa poderia
                    # associar a versão nova a bytes da antiga.
                    etag_path.write_text(response.headers.get("ETag", ""), "utf-8")
                size = self._copy_body(year, response, stream, offset)

        if total is not None and size != total:
            raise InmetDownloadError(
                f"Conexão encerrada antes do fim: {size} de {total} bytes"
            )

        part_path.replace(zip_path)

    def _open(self, year: int, headers: dict[str, str]) -> HTTPResponse:
        """Abre a requisição e converte falhas de rede em erros de domínio."""
        url = f"{BASE_URL}/{year}.zip"
        try:
            return urlopen(Request(url, headers=headers), timeout=TIMEOUT_SECONDS)
        except HTTPError as error:
            error.close()
            if error.code == 404:
                raise InmetYearNotPublishedError(
                    f"Ano não publicado pelo INMET: {url}"
                ) from error
            if error.code == 416:
                # O .part não corresponde a nenhum trecho válido: recomeça.
                (self._temp / f"{year}.zip.part").unlink(missing_ok=True)
            raise InmetDownloadError(f"HTTP {error.code}: {url}") from error
        except (OSError, HTTPException) as error:
            raise InmetDownloadError(f"Falha de conexão: {error}") from error

    @staticmethod
    def _copy_body(year: int, response: HTTPResponse, stream, size: int) -> int:
        """Copia a resposta para o disco e devolve o tamanho final do arquivo.

        Só a leitura da rede vira ``InmetDownloadError``; erros de gravação
        em disco são propagados.
        """
        next_progress = size + PROGRESS_BYTES
        while True:
            try:
                chunk = response.read(CHUNK_BYTES)
            except (OSError, HTTPException) as error:
                raise InmetDownloadError(f"Download interrompido: {error}") from error
            if not chunk:
                return size

            stream.write(chunk)
            size += len(chunk)
            if size >= next_progress:
                logger.info("Baixando | ano=%d | %.0f MB", year, size / 1024**2)
                next_progress += PROGRESS_BYTES

    def _extract_zip(self, year: int) -> None:
        """Extrai os CSVs numa pasta temporária e a renomeia só no fim.

        Alguns ZIPs trazem os CSVs numa subpasta e outros na raiz; aqui todos
        ficam direto na pasta do ano, com o conteúdo original. A leitura
        confere o CRC de cada arquivo. Um ZIP inválido é apagado, para ser
        baixado de novo.
        """
        zip_path = self._temp / f"{year}.zip"
        folder = self._temp / str(year)
        if folder.exists():
            shutil.rmtree(folder)
        folder.mkdir()

        count = 0
        try:
            with zipfile.ZipFile(zip_path) as archive:
                for member in archive.infolist():
                    name = PurePosixPath(member.filename).name
                    if member.is_dir() or not name.lower().endswith(".csv"):
                        continue
                    # "xb" falha em vez de sobrescrever um nome repetido.
                    with (
                        archive.open(member) as source,
                        (folder / name).open("xb") as target,
                    ):
                        shutil.copyfileobj(source, target)
                    count += 1
        except (zipfile.BadZipFile, zlib.error, EOFError) as error:
            zip_path.unlink()
            raise InmetDownloadError(f"ZIP corrompido: {error}") from error

        if not count:
            zip_path.unlink()
            raise InmetDownloadError("ZIP sem nenhum CSV")

        folder.replace(self._destination / str(year))
        logger.info("Ano baixado | ano=%d | arquivos=%d", year, count)

    def _clear_temp(self, year: int) -> None:
        """Remove as sobras temporárias de um ano já disponível."""
        for suffix in (".zip", ".zip.part", ".etag"):
            (self._temp / f"{year}{suffix}").unlink(missing_ok=True)
        shutil.rmtree(self._temp / str(year), ignore_errors=True)
        if self._temp.is_dir() and not any(self._temp.iterdir()):
            self._temp.rmdir()
