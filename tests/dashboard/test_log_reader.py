"""Leitura dos logs do painel: execuções, anos, desfechos e arquivos rotacionados."""

import logging
from datetime import datetime, timedelta

import pytest

from inmet_weather_pipeline.dashboard.log_reader import (
    Status,
    latest_pipeline,
    read_runs,
)
from inmet_weather_pipeline.monitoring import log_execution


NOW = datetime(2027, 1, 1, 21, 5)

YEAR_2022 = """\
Extração concluída | ano=2022 | arquivos=568 | aceitos=567 | rejeitados=1 | duplicatas=0 | linhas=4966920 | tempo=6.1s | cpu=9.0s | InvalidInmetFilenameError=1
Transformação concluída | arquivos=567 | tempo=24.7s | cpu=45.0s
Qualidade concluída | arquivos=567 | anulados=72 | suspeitos=173 | radiation_scale=72 | temp_outlier=173 | tempo=21.1s | cpu=68.5s
Gravação concluída | arquivos=567 | linhas=4966920 | tempo=1.7s | cpu=5.9s
Ano processado | ano=2022 | arquivos=567 | tempo=54.4s | cpu=125.4s | uso_cpu=231% | pico_ram=202MB"""


def log_text(messages, start=datetime(2027, 1, 1, 21), level="INFO"):
    """Dá às mensagens o formato do ``configure_logging``, uma por segundo."""
    return "".join(
        f"{start + timedelta(seconds=i):%Y-%m-%d %H:%M:%S},000 | {level} | modulo | {text}\n"
        for i, text in enumerate(messages.splitlines())
    )


@pytest.fixture
def read(tmp_path):
    """Grava os textos como logs e devolve as execuções lidas."""

    def run(now=NOW, **files):
        for name, text in files.items():
            (tmp_path / f"{name}.log").write_text(text, encoding="utf-8")
        return read_runs(tmp_path, now)

    return run


def test_processed_year_joins_the_lines_of_every_stage(read):
    (run,) = read(process=log_text(
        f"Execução iniciada | comando=process | anos=1\n{YEAR_2022}\n"
        "Execução concluída | comando=process | anos=1 | tempo=54.5s | cpu=125.5s | pico_ram=203MB"
    ))

    assert (run.command, run.status, run.requested_years) == ("process", Status.done, 1)
    assert (run.duration_s, run.cpu_s, run.peak_ram) == (54.5, 125.5, "203MB")
    (year,) = run.processed
    assert (year.year, year.files, year.rejected, year.rows) == (2022, 567, 1, 4966920)
    assert (year.extract_s, year.types_s, year.quality_s, year.write_s, year.total_s) == (
        6.1, 24.7, 21.1, 1.7, 54.4
    )
    assert (year.nullified, year.suspects) == (72, 173)
    assert year.rules == {"radiation_scale": 72, "temp_outlier": 173}


def test_loaded_year(read):
    (run,) = read(load=log_text(
        "Execução iniciada | comando=load | anos=1\n"
        "Carga concluída | ano=2016 | arquivos=529 | linhas=4372128 | tempo=67.3s"
    ))

    (year,) = run.loaded
    assert (year.year, year.files, year.rows, year.total_s) == (2016, 529, 4372128, 67.3)


def test_unfinished_year_is_left_out(read):
    lines = YEAR_2022.splitlines()[:-1]

    (run,) = read(process=log_text(
        "Execução iniciada | comando=process\n" + "\n".join(lines)
    ))

    assert run.processed == []


def test_run_without_outcome_is_running_only_while_the_log_moves(read):
    text = log_text("Execução iniciada | comando=process")

    assert read(process=text, now=NOW)[0].status is Status.running
    assert read(process=text, now=NOW + timedelta(hours=1))[0].status is Status.unknown


def test_run_killed_before_another_start_has_no_outcome(read):
    newer, older = read(process=log_text(
        "Execução iniciada | comando=process\nExecução iniciada | comando=process"
    ))

    assert (newer.status, older.status) == (Status.running, Status.unknown)


def test_runs_of_all_logs_come_newest_first(read):
    runs = read(
        load=log_text("Execução iniciada | comando=load", datetime(2027, 1, 1, 20)),
        process=log_text("Execução iniciada | comando=process", datetime(2027, 1, 1, 21)),
    )

    assert [run.command for run in runs] == ["process", "load"]


def test_rotated_logs_are_read_from_the_oldest(read, tmp_path):
    (tmp_path / "process.log.2").write_text(
        log_text("Execução iniciada | comando=process | anos=1"), encoding="utf-8"
    )
    (tmp_path / "process.log.1").write_text(log_text(YEAR_2022), encoding="utf-8")

    (run,) = read(process=log_text(
        "Execução concluída | comando=process | anos=1 | tempo=54.5s | pico_ram=203MB"
    ))

    assert run.status is Status.done
    assert [year.year for year in run.processed] == [2022]


def test_warnings_are_counted(read):
    text = log_text("Execução iniciada | comando=process") + log_text(
        "Arquivo ignorado | arquivo=x.CSV | erro=E | motivo=m\nArquivo ignorado | arquivo=y.CSV",
        datetime(2027, 1, 1, 21, 1), "WARNING",
    )

    assert read(process=text)[0].warnings == 2


@pytest.mark.parametrize(
    ("error", "status"),
    [(ValueError("ano inválido"), Status.failed), (KeyboardInterrupt(), Status.interrupted)],
)
def test_outcome_written_by_log_execution_is_recognized(tmp_path, error, status):
    """Usa o ``log_execution`` real: se a mensagem dele mudar, este teste falha."""
    handler = logging.FileHandler(tmp_path / "process.log", encoding="utf-8")
    handler.setFormatter(
        logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s")
    )
    logger = logging.getLogger("inmet_weather_pipeline")
    level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        with pytest.raises(type(error)), log_execution("process", years=3):
            raise error
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)
        handler.close()

    (run,) = read_runs(tmp_path, datetime.now())
    assert (run.command, run.requested_years, run.status) == ("process", 3, status)
    assert run.duration_s is not None
    assert run.warnings == 0
    if status is Status.failed:
        assert run.error == "ValueError: ano inválido"


# --- pipeline completo -------------------------------------------------------


def started(command, pipeline=None):
    field = f" | pipeline={pipeline}" if pipeline else ""
    return f"Execução iniciada | comando={command}{field}"


def done(command):
    return f"Execução concluída | comando={command} | tempo=1.0s | cpu=1.0s | pico_ram=1MB"


def at(second):
    return datetime(2027, 1, 1, 21, 0, second)


def test_pipeline_has_only_the_stages_of_the_latest_run(read):
    runs = read(
        download=log_text(f"{started('download', 'a')}\n{done('download')}", at(0))
        + log_text(f"{started('download', 'b')}\n{done('download')}", at(20)),
        load=log_text(f"{started('load', 'a')}\n{done('load')}", at(10))
        + log_text(f"{started('load', 'b')}\n{done('load')}", at(30))
        + log_text(f"{started('load')}\n{done('load')}", at(40)),  # avulso
    )

    pipeline = latest_pipeline(runs)

    assert [(run.command, run.started_at) for run in pipeline.stages] == [
        ("download", at(20)), ("load", at(30)),
    ]
    assert pipeline.status is Status.done
    assert pipeline.duration_s == 11  # inclui o intervalo entre as etapas


def test_commands_run_alone_are_not_a_pipeline(read):
    assert latest_pipeline(read(load=log_text(started("load")))) is None


@pytest.mark.parametrize(
    ("last_lines", "status"),
    [
        (started("process", "a"), Status.running),
        (f"{started('process', 'a')}\nExecução falhou | comando=process | erro=E"
         " | motivo=m | tempo=1.0s", Status.failed),
        # Terminou o processamento, mas a carga não começou.
        (f"{started('process', 'a')}\n{done('process')}", Status.unknown),
    ],
)
def test_pipeline_that_did_not_reach_the_end(read, last_lines, status):
    runs = read(
        download=log_text(f"{started('download', 'a')}\n{done('download')}", at(0)),
        process=log_text(last_lines, at(10)),
    )

    assert latest_pipeline(runs).status is status


def test_folder_without_logs(tmp_path):
    with pytest.raises(FileNotFoundError):
        read_runs(tmp_path, NOW)
