"""Processamento dos anos já baixados: do CSV ao Parquet, sem rede.

As etapas são as reais. Só a linha de comando, a pasta de trabalho e a
configuração de log são substituídas.
"""

import logging
import sys

import polars as pl
import pytest

import inmet_weather_pipeline.process as process_module
from inmet_weather_pipeline.exceptions import NoInmetFilesFoundError
from inmet_weather_pipeline.process import find_years, main, process_year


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
