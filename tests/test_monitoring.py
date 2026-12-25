"""Monitoramento da execução: início, desfecho, tempo, CPU e pico de RAM.

Os relógios são falsos e só avançam quando o teste manda.
"""

import logging
import re
import sys

import pytest

import inmet_weather_pipeline.monitoring as monitoring
from inmet_weather_pipeline.monitoring import log_execution, peak_ram


class ManualClock:
    def __init__(self):
        self.now = 50.0

    def __call__(self):
        return self.now


@pytest.fixture
def wall(monkeypatch):
    clock = ManualClock()
    monkeypatch.setattr(monitoring, "perf_counter", clock)
    return clock


@pytest.fixture
def cpu(monkeypatch):
    clock = ManualClock()
    monkeypatch.setattr(monitoring, "process_time", clock)
    return clock


@pytest.fixture
def records(caplog):
    """Devolve os registros do monitoramento emitidos até agora."""
    caplog.set_level(logging.INFO, logger=monitoring.__name__)

    def read():
        return [r for r in caplog.records if r.name == monitoring.__name__]

    return read


def fields(record):
    return dict(re.findall(r"(\w+)=([^|\s]+)", record.getMessage()))


# --- log_execution -----------------------------------------------------------


def test_start_is_logged_before_the_work(records):
    with log_execution("process", years=3):
        (start,) = records()

    assert start.levelno == logging.INFO
    assert "iniciada" in start.getMessage()
    assert fields(start) == {"comando": "process", "anos": "3"}


def test_success_logs_time_cpu_and_peak_ram(records, wall, cpu, monkeypatch):
    monkeypatch.setattr(monitoring, "peak_ram", lambda: "151MB")

    with log_execution("process", years=2):
        wall.now += 10
        cpu.now += 17.5

    _, end = records()
    assert end.levelno == logging.INFO
    assert "concluída" in end.getMessage()
    assert fields(end) == {
        "comando": "process",
        "anos": "2",
        "tempo": "10.0s",
        "cpu": "17.5s",
        "pico_ram": "151MB",
    }


def test_unknown_number_of_years_is_omitted(records):
    with log_execution("main"):
        pass

    assert len(records()) == 2
    assert all("anos" not in fields(record) for record in records())


def test_error_is_logged_with_traceback_and_raised_again(records, wall, cpu):
    error = ValueError("disco cheio")

    with pytest.raises(ValueError) as caught:
        with log_execution("process", years=1):
            wall.now += 4
            cpu.now += 6
            raise error

    assert caught.value is error
    _, end = records()
    assert end.levelno == logging.ERROR
    assert "motivo=disco cheio" in end.getMessage()
    assert end.exc_info[1] is error
    logged = fields(end)
    assert logged["erro"] == "ValueError"
    assert (logged["tempo"], logged["cpu"]) == ("4.0s", "6.0s")


def test_ctrl_c_is_a_warning_without_traceback(records, wall, cpu):
    with pytest.raises(KeyboardInterrupt):
        with log_execution("process"):
            wall.now += 4
            cpu.now += 6
            raise KeyboardInterrupt

    _, end = records()
    assert end.levelno == logging.WARNING
    assert "interrompida" in end.getMessage()
    assert not end.exc_info
    logged = fields(end)
    assert (logged["tempo"], logged["cpu"]) == ("4.0s", "6.0s")


# --- peak_ram ----------------------------------------------------------------


@pytest.mark.skipif(sys.platform != "linux", reason="a unidade em KiB é do Linux")
def test_peak_ram_converts_kib_to_mb(monkeypatch):
    import resource
    from types import SimpleNamespace

    monkeypatch.setattr(
        resource, "getrusage", lambda who: SimpleNamespace(ru_maxrss=151 * 1024)
    )

    assert peak_ram() == "151MB"


@pytest.mark.parametrize("platform", ["win32", "darwin"])
def test_peak_ram_is_unavailable_outside_linux(monkeypatch, platform):
    monkeypatch.setattr(monitoring.sys, "platform", platform)

    assert peak_ram() == "indisponível"
