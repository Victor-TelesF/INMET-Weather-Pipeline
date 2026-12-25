"""Processamento dos anos já baixados: do CSV ao Parquet, sem rede.

As etapas são as reais. Só a linha de comando, a pasta de trabalho e a
configuração de log são substituídas.
"""

import logging
import re
import sys

import polars as pl
import pytest

import inmet_weather_pipeline.monitoring as monitoring_module
import inmet_weather_pipeline.process as process_module
from inmet_weather_pipeline.exceptions import NoInmetFilesFoundError
from inmet_weather_pipeline.process import find_years, main, process_year
from inmet_weather_pipeline.transform.parquet_writer import ParquetWriter


@pytest.fixture
def run_main(monkeypatch, tmp_path, inmet_root):
    """Executa o comando numa raiz temporária e devolve a pasta das saídas."""
    (tmp_path / "data" / "raw").mkdir(parents=True)
    (tmp_path / "data" / "raw" / "inmet").symlink_to(inmet_root)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(process_module, "configure_logging", lambda: None)

    def run(*arguments):
        monkeypatch.setattr(sys, "argv", ["process", *arguments])
        main()
        return tmp_path / "data" / "processed"

    return run


def written_years(processed):
    folder = processed / "observations"
    return sorted(path.name for path in folder.iterdir()) if folder.exists() else []


# --- find_years --------------------------------------------------------------


def test_find_years_returns_sorted_year_folders_only(inmet_root):
    for name in ("2024", "2005", ".download", "notas"):
        (inmet_root / name).mkdir()
    (inmet_root / "2010").write_text("arquivo, não pasta")

    assert find_years(inmet_root) == [2005, 2024]


def test_find_years_with_missing_source_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        find_years(tmp_path / "missing")


# --- process_year ------------------------------------------------------------


def test_process_year_writes_observations_and_metadata(
    inmet_root, write_inmet, tmp_path,
):
    sources = [write_inmet(station="A001"), write_inmet(station="A702")]
    destination = tmp_path / "processed"

    paths = process_year(2024, inmet_root, destination)

    assert paths == [
        destination / "observations" / "2024" / f"{source.stem}.parquet"
        for source in sources
    ]
    observations = pl.read_parquet(paths[1])
    assert observations["file_id"].to_list() == ["A702_2024"] * 2
    assert observations["temp"].to_list() == pytest.approx([23.6, -2.5])
    metadata = pl.read_parquet(destination / "station_metadata" / "2024.parquet")
    assert metadata["source_path"].to_list() == [str(source) for source in sources]


def test_process_year_keeps_going_after_a_rejected_file(
    inmet_root, write_inmet, tmp_path,
):
    write_inmet(name="fora-do-padrao.CSV")
    valid = write_inmet()

    paths = process_year(2024, inmet_root, tmp_path / "processed")

    assert [path.stem for path in paths] == [valid.stem]


def test_process_year_with_missing_folder_raises(inmet_root, tmp_path):
    with pytest.raises(FileNotFoundError):
        process_year(2024, inmet_root, tmp_path / "processed")


def test_process_year_with_empty_folder_raises(inmet_root, tmp_path):
    (inmet_root / "2024").mkdir()
    with pytest.raises(NoInmetFilesFoundError):
        process_year(2024, inmet_root, tmp_path / "processed")


# --- resumo do ano -----------------------------------------------------------


def year_summaries(caplog):
    return [
        dict(re.findall(r"(\w+)=([^|\s]+)", record.getMessage()))
        for record in caplog.records
        if record.name == process_module.__name__ and record.levelno == logging.INFO
    ]


def test_year_summary_has_files_time_cpu_usage_and_ram(
    inmet_root, write_inmet, tmp_path, monkeypatch, caplog,
):
    clocks = {"perf_counter": 50.0, "process_time": 50.0}

    class CostlyWriter(ParquetWriter):
        def write_all(self):
            clocks["perf_counter"] += 10
            clocks["process_time"] += 17
            return super().write_all()

    monkeypatch.setattr(process_module, "ParquetWriter", CostlyWriter)
    monkeypatch.setattr(process_module, "peak_ram", lambda: "151MB")
    for name in clocks:
        monkeypatch.setattr(process_module, name, lambda name=name: clocks[name])
    caplog.set_level(logging.INFO, logger=process_module.__name__)
    write_inmet(name="fora-do-padrao.CSV")
    write_inmet(station="A001")
    write_inmet(station="A702")

    process_year(2024, inmet_root, tmp_path / "processed")

    # 17 s de CPU em 10 s: 1,7 núcleo. Só os arquivos gravados são contados.
    assert year_summaries(caplog) == [
        {
            "ano": "2024",
            "arquivos": "2",
            "tempo": "10.0s",
            "cpu": "17.0s",
            "uso_cpu": "170%",
            "pico_ram": "151MB",
        }
    ]


def test_failed_year_has_no_summary(inmet_root, tmp_path, caplog):
    caplog.set_level(logging.INFO, logger=process_module.__name__)
    (inmet_root / "2024").mkdir()

    with pytest.raises(NoInmetFilesFoundError):
        process_year(2024, inmet_root, tmp_path / "processed")

    assert year_summaries(caplog) == []


# --- linha de comando --------------------------------------------------------


def test_command_processes_only_the_given_years(run_main, write_inmet):
    for year in (2005, 2010, 2024):
        write_inmet(year=year)

    assert written_years(run_main("2005", "2024")) == ["2005", "2024"]


def test_command_without_years_processes_every_folder(run_main, write_inmet):
    for year in (2005, 2024):
        write_inmet(year=year)

    assert written_years(run_main()) == ["2005", "2024"]


def test_command_without_any_downloaded_year_only_warns(run_main, caplog):
    with caplog.at_level(logging.WARNING, logger=process_module.__name__):
        processed = run_main()

    assert written_years(processed) == []
    assert [record.levelno for record in caplog.records] == [logging.WARNING]


def test_command_rejects_a_year_that_is_not_a_number(run_main, capsys):
    with pytest.raises(SystemExit) as error:
        run_main("abc")

    assert error.value.code == 2
    assert "abc" in capsys.readouterr().err


def test_command_logs_the_error_that_stops_it(run_main, inmet_root, caplog):
    (inmet_root / "2024").mkdir()

    with pytest.raises(NoInmetFilesFoundError):
        run_main("2024")

    (error,) = [r for r in caplog.records if r.name == monitoring_module.__name__]
    assert error.levelno == logging.ERROR
    assert "erro=NoInmetFilesFoundError" in error.getMessage()


def test_command_logs_a_missing_data_folder(run_main, inmet_root, caplog):
    inmet_root.rmdir()

    with pytest.raises(FileNotFoundError):
        run_main()

    (error,) = [r for r in caplog.records if r.name == monitoring_module.__name__]
    assert error.levelno == logging.ERROR
    assert "erro=FileNotFoundError" in error.getMessage()
