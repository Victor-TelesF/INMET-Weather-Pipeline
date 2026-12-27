"""Arquivo de log de cada comando. O logger raiz é restaurado após cada teste."""

import logging
import os
import subprocess
import sys

import pytest

from inmet_weather_pipeline.logging_config import configure_logging


@pytest.fixture
def configure(monkeypatch, tmp_path):
    """Configura o log na pasta temporária, só em arquivo.

    Os handlers do pytest saem durante o teste: com eles no logger raiz,
    ``configure_logging`` não teria efeito.
    """
    monkeypatch.chdir(tmp_path)
    root = logging.getLogger()
    level = root.level
    saved, created = [], []

    def run(**arguments):
        saved.extend(root.handlers)
        root.handlers[:] = []
        configure_logging(console=False, **arguments)
        created.extend(root.handlers)

    yield run
    for handler in created:
        handler.close()
    root.handlers[:] = saved
    root.setLevel(level)


def log_files(folder):
    return sorted(path.name for path in (folder / "logs").iterdir())


@pytest.mark.parametrize(
    ("arguments", "expected"),
    [({"name": "process"}, "process.log"), ({}, "inmet_weather_pipeline.log")],
)
def test_each_name_has_its_own_file(configure, tmp_path, arguments, expected):
    configure(**arguments)
    logging.getLogger("teste").info("Medição concluída")

    assert log_files(tmp_path) == [expected]
    text = (tmp_path / "logs" / expected).read_text(encoding="utf-8")
    assert "INFO | teste | Medição concluída" in text


def test_file_is_created_only_by_the_first_record(configure, tmp_path):
    configure(name="process")
    assert log_files(tmp_path) == []

    logging.getLogger("teste").info("primeiro")
    assert log_files(tmp_path) == ["process.log"]


@pytest.mark.parametrize("command", ["process", "download"])
def test_command_logs_the_execution_in_its_own_file(
    command, tmp_path, inmet_root, write_inmet
):
    # O ano já tem CSV, então o download não acessa a rede.
    write_inmet(year=2024)
    (tmp_path / "data" / "raw").mkdir(parents=True)
    (tmp_path / "data" / "raw" / "inmet").symlink_to(inmet_root)
    # O process lê os limites de temperatura da raiz de execução.
    (tmp_path / "reference").mkdir()
    (tmp_path / "reference" / "temperature_limits.csv").write_text(
        "station_code,month,years,low,high\nA999,1,5,20.00,30.00\n"
    )

    subprocess.run(
        [sys.executable, "-B", "-m", f"inmet_weather_pipeline.{command}", "2024"],
        cwd=tmp_path,
        env=os.environ | {"PYTHONUTF8": "1"},
        check=True,
        capture_output=True,
        timeout=60,
    )

    assert log_files(tmp_path) == [f"{command}.log"]
    lines = (tmp_path / "logs" / f"{command}.log").read_text("utf-8").splitlines()
    assert f"Execução iniciada | comando={command} | anos=1" in lines[0]
    assert f"Execução concluída | comando={command} | anos=1" in lines[-1]
