"""Download dos ZIPs anuais: iteração, retomada, falhas e arquivos temporários.

Um servidor HTTP local faz o papel do portal do INMET, com suporte a
``Range`` e ``If-Range``. O cliente HTTP e a leitura do ZIP são os reais, e
nenhum teste acessa a internet.
"""

import errno
import io
import logging
import re
import shutil
import threading
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import inmet_weather_pipeline.download.downloader as download_module
from inmet_weather_pipeline.download.downloader import InmetDownloader

ATTEMPTS = 3
CUT = 1000


def csv_content(tag, index):
    return f"{tag}-{index};".encode() * 500


def build_zip(tag="v1", *, folder="", count=3):
    """Monta um ZIP sem compressão, para o tamanho ser previsível."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for index in range(count):
            archive.writestr(f"{folder}E{index}.CSV", csv_content(tag, index))
    return buffer.getvalue()


class FakePortal:
    """Respostas e registro de pedidos do servidor local."""

    def __init__(self):
        self.body = build_zip()
        self.etag = '"v1"'
        self.status_by_year = {}
        self.cuts = []  # bytes enviados antes de cada queda, em ordem
        self.requests = []  # (ano, cabeçalho Range)
        self.user_agents = []

    def years(self):
        return [year for year, _ in self.requests]

    def ranges(self):
        return [range_header for _, range_header in self.requests]


@pytest.fixture
def portal(monkeypatch):
    state = FakePortal()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, status, body=b"", length=None):
            self.send_response(status)
            self.send_header("Content-Length", str(length or len(body)))
            self.send_header("ETag", state.etag)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            year = int(self.path.removeprefix("/").removesuffix(".zip"))
            range_header = self.headers.get("Range")
            state.requests.append((year, range_header))
            state.user_agents.append(self.headers.get("User-Agent"))

            if year in state.status_by_year:
                self.reply(state.status_by_year[year])
                return

            offset = 0
            if range_header and self.headers.get("If-Range") == state.etag:
                offset = int(re.fullmatch(r"bytes=(\d+)-", range_header)[1])
            if offset >= len(state.body):
                self.reply(416)
                return

            body = state.body[offset:]
            sent = body[: state.cuts.pop(0)] if state.cuts else body
            self.reply(206 if offset else 200, sent, length=len(body))

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, args=(0.01,))
    thread.start()

    monkeypatch.setenv("no_proxy", "127.0.0.1")
    monkeypatch.setattr(
        download_module, "BASE_URL", f"http://127.0.0.1:{server.server_port}"
    )
    monkeypatch.setattr(download_module, "MAX_ATTEMPTS", ATTEMPTS)
    monkeypatch.setattr(download_module, "RETRY_WAIT_SECONDS", 0)

    yield state

    server.shutdown()
    thread.join()
    server.server_close()


@pytest.fixture
def logs(caplog):
    caplog.set_level(logging.INFO, logger=download_module.__name__)
    return caplog


def download(root, *years):
    return list(InmetDownloader(years, root).iter_years())


def assert_complete(root, year, tag="v1", count=3):
    """Confere nomes e conteúdo do ano, sem sobras temporárias."""
    found = {path.name: path.read_bytes() for path in (root / str(year)).iterdir()}
    assert found == {f"E{index}.CSV": csv_content(tag, index) for index in range(count)}
    assert not (root / ".download").exists()


# --- iteração ----------------------------------------------------------------


def test_nothing_happens_before_the_first_next(portal, inmet_root):
    InmetDownloader([2001], inmet_root).iter_years()

    assert portal.requests == []
    assert list(inmet_root.iterdir()) == []


def test_each_next_downloads_a_single_year(portal, inmet_root):
    years = InmetDownloader([2001, 2002], inmet_root).iter_years()

    assert next(years) == 2001
    assert_complete(inmet_root, 2001)
    assert portal.years() == [2001]


def test_new_run_continues_after_an_abandoned_iteration(portal, inmet_root):
    years = InmetDownloader([2001, 2002], inmet_root).iter_years()
    next(years)
    years.close()

    assert download(inmet_root, 2001, 2002) == [2001, 2002]
    assert portal.years() == [2001, 2002]
    assert_complete(inmet_root, 2002)


def test_default_years_go_from_2000_to_the_current_one(
    portal, inmet_root, monkeypatch,
):
    class FixedDate(download_module.date):
        @classmethod
        def today(cls):
            return cls(2003, 6, 1)

    monkeypatch.setattr(download_module, "date", FixedDate)

    years = list(InmetDownloader(destination=inmet_root).iter_years())

    assert years == [2000, 2001, 2002, 2003]


def test_does_not_use_the_default_user_agent(portal, inmet_root):
    # O portal do INMET derruba a conexão do identificador padrão do urllib.
    download(inmet_root, 2001)

    assert not portal.user_agents[0].startswith("Python-urllib")


# --- anos já existentes ------------------------------------------------------


def test_existing_year_is_yielded_without_being_touched(portal, inmet_root):
    (inmet_root / "2001").mkdir()
    existing = inmet_root / "2001" / "original.csv"
    existing.write_text("original")

    assert download(inmet_root, 2001) == [2001]
    assert portal.requests == []
    assert list((inmet_root / "2001").iterdir()) == [existing]
    assert existing.read_text() == "original"


def test_empty_year_folder_does_not_block_the_download(portal, inmet_root):
    (inmet_root / "2001").mkdir()

    assert download(inmet_root, 2001) == [2001]
    assert_complete(inmet_root, 2001)


# --- retomada ----------------------------------------------------------------


def test_dropped_connection_resumes_from_the_last_byte(portal, inmet_root):
    portal.cuts = [CUT, CUT]

    assert download(inmet_root, 2001) == [2001]
    assert portal.ranges() == [None, f"bytes={CUT}-", f"bytes={2 * CUT}-"]
    assert_complete(inmet_root, 2001)


def test_next_run_resumes_a_partial_download(portal, inmet_root):
    portal.cuts = [CUT] * ATTEMPTS
    assert download(inmet_root, 2001) == []
    assert not (inmet_root / "2001").exists()
    portal.requests.clear()

    assert download(inmet_root, 2001) == [2001]
    assert portal.ranges() == [f"bytes={ATTEMPTS * CUT}-"]
    assert_complete(inmet_root, 2001)


def test_new_published_version_discards_the_partial_download(portal, inmet_root):
    portal.cuts = [CUT] * ATTEMPTS
    download(inmet_root, 2001)
    portal.body, portal.etag = build_zip("v2"), '"v2"'

    assert download(inmet_root, 2001) == [2001]
    assert_complete(inmet_root, 2001, tag="v2")


def test_partial_file_with_every_byte_does_not_block_the_year(portal, inmet_root):
    # Parada entre o último byte gravado e a renomeação: o servidor responde 416.
    temp = inmet_root / ".download"
    temp.mkdir()
    (temp / "2001.zip.part").write_bytes(portal.body)
    (temp / "2001.etag").write_text(portal.etag)

    assert download(inmet_root, 2001) == [2001]
    assert_complete(inmet_root, 2001)


def test_interrupted_extraction_does_not_download_again(
    portal, inmet_root, monkeypatch,
):
    real_copy = shutil.copyfileobj
    copies = []

    def interrupt_second_copy(source, target):
        copies.append(target.name)
        if len(copies) == 2:
            raise KeyboardInterrupt
        real_copy(source, target)

    monkeypatch.setattr(shutil, "copyfileobj", interrupt_second_copy)
    with pytest.raises(KeyboardInterrupt):
        download(inmet_root, 2001)
    assert not (inmet_root / "2001").exists()
    monkeypatch.setattr(shutil, "copyfileobj", real_copy)

    assert download(inmet_root, 2001) == [2001]
    assert portal.years() == [2001]
    assert_complete(inmet_root, 2001)


# --- extração do ZIP ---------------------------------------------------------


def test_csvs_inside_a_subfolder_go_straight_to_the_year(portal, inmet_root):
    portal.body = build_zip(folder="2001/")

    download(inmet_root, 2001)

    assert_complete(inmet_root, 2001)


def test_corrupted_zip_never_becomes_a_year_folder(portal, inmet_root):
    good = portal.body
    damaged = bytearray(good)
    damaged[len(good) // 2] ^= 0xFF
    portal.body = bytes(damaged)

    assert download(inmet_root, 2001) == []
    assert not (inmet_root / "2001").exists()

    portal.body = good
    assert download(inmet_root, 2001) == [2001]
    assert_complete(inmet_root, 2001)


@pytest.mark.parametrize(
    "body", [b"<html>erro</html>", build_zip(count=0)], ids=["html", "sem-csv"]
)
def test_response_without_csvs_is_a_failure(portal, inmet_root, body):
    portal.body = body

    assert download(inmet_root, 2001) == []
    assert not (inmet_root / "2001").exists()


# --- falhas e lote -----------------------------------------------------------


@pytest.mark.parametrize(
    ("status", "requests", "error"),
    [
        (404, 1, "InmetYearNotPublishedError"),
        (503, ATTEMPTS, "InmetDownloadError"),
    ],
)
def test_failed_year_is_logged_and_the_batch_continues(
    portal, inmet_root, logs, status, requests, error,
):
    portal.status_by_year = {2002: status}

    assert download(inmet_root, 2001, 2002, 2003) == [2001, 2003]
    assert portal.years().count(2002) == requests
    warning = [r for r in logs.records if r.levelno == logging.WARNING][-1].getMessage()
    assert "ano=2002" in warning
    assert f"erro={error}" in warning


def test_unreachable_portal_does_not_raise(portal, inmet_root, monkeypatch):
    # Porta 9 local: conexão recusada.
    monkeypatch.setattr(download_module, "BASE_URL", "http://127.0.0.1:9")

    assert download(inmet_root, 2001) == []


def test_disk_error_stops_the_batch(portal, inmet_root, monkeypatch):
    def disk_full(source, target):
        raise OSError(errno.ENOSPC, "sem espaço")

    monkeypatch.setattr(shutil, "copyfileobj", disk_full)

    with pytest.raises(OSError) as error:
        download(inmet_root, 2001, 2002)

    assert error.value.errno == errno.ENOSPC
    assert portal.years() == [2001]
    assert not (inmet_root / "2001").exists()


def test_summary_counts_existing_downloaded_and_failed(portal, inmet_root, logs):
    (inmet_root / "2001").mkdir()
    (inmet_root / "2001" / "original.csv").write_text("original")
    portal.status_by_year = {2003: 404}

    download(inmet_root, 2001, 2002, 2003)

    summary = logs.records[-1]
    assert summary.levelno == logging.INFO
    fields = dict(re.findall(r"(\w+)=(\d+)", summary.getMessage()))
    assert fields == {"existentes": "1", "baixados": "1", "falhas": "1"}
