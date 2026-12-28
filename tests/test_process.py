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


LIMITS_HEADER = "station_code,month,years,low,high\n"


@pytest.fixture(autouse=True)
def limits_path(monkeypatch, tmp_path):
    """Limites de temperatura sintéticos na raiz temporária, e não os do projeto."""
    path = tmp_path / "reference" / "temperature_limits.csv"
    path.parent.mkdir()
    path.write_text(LIMITS_HEADER + "A999,1,5,20.00,30.00\n")
    monkeypatch.chdir(tmp_path)
    return path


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


def test_process_year_applies_the_quality_before_writing(
    inmet_root, write_inmet, observation_rows, tmp_path,
):
    # Umidade impossível na primeira hora; rajada menor que o vento na segunda.
    observation_rows[0][15] = "130"
    observation_rows[1][17:19] = ["1,5", "4,5"]
    write_inmet(rows=observation_rows)
    destination = tmp_path / "processed"

    (path,) = process_year(2024, inmet_root, destination)

    observations = pl.read_parquet(path)
    assert observations["humidity"].to_list() == [None, 89]
    assert observations["wind_gust"].to_list()[1] == 1.5
    records = {
        table: sorted(
            pl.read_parquet(destination / table / "2024.parquet")
            .select("file_id", "variable", "value")
            .rows()
        )
        for table in ("quarantine", "suspects")
    }
    assert records == {
        "quarantine": [("A702_2024", "humidity", 130.0)],
        "suspects": [
            ("A702_2024", "wind_gust", 1.5),
            ("A702_2024", "wind_speed", 4.5),
        ],
    }


def test_process_year_uses_the_temperature_limits(
    inmet_root, write_inmet, tmp_path, limits_path,
):
    limits_path.write_text(LIMITS_HEADER + "A702,1,5,18.00,30.00\n")
    write_inmet()
    destination = tmp_path / "processed"

    process_year(2024, inmet_root, destination)

    # A segunda hora do CSV sintético tem -2,5, -2 e -4 °C.
    suspects = pl.read_parquet(destination / "suspects" / "2024.parquet")
    assert sorted(suspects.select("variable", "value").rows()) == [
        ("temp", -2.5), ("temp_max", -2.0), ("temp_min", -4.0),
    ]


def test_process_year_without_the_temperature_limits_writes_nothing(
    inmet_root, write_inmet, tmp_path, limits_path,
):
    limits_path.unlink()
    write_inmet()
    destination = tmp_path / "processed"

    with pytest.raises(FileNotFoundError):
        process_year(2024, inmet_root, destination)

    assert not destination.exists()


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


# --- grupos divididos entre processos ----------------------------------------
#
# Só há mais de um processo com mais de um grupo de 10 arquivos. Os processos
# são reais, então um ``monkeypatch`` feito aqui não chega até eles.


def output_tables(destination):
    """Conteúdo de todos os Parquets gravados, pelo caminho relativo."""
    return {
        str(path.relative_to(destination)): pl.read_parquet(path)
        for path in destination.rglob("*.parquet")
    }


def stage_summaries(caplog):
    """Campos do resumo INFO de cada etapa, sem as medidas de tempo e de RAM."""
    measures = {"tempo", "cpu", "uso_cpu", "pico_ram"}
    return [
        {
            key: value
            for key, value in re.findall(r"(\w+)=([^|\s]+)", record.getMessage())
            if key not in measures
        }
        for record in caplog.records
        if record.levelno == logging.INFO
    ]


def test_eight_workers_write_the_same_as_one(
    inmet_root, write_inmet, observation_rows, tmp_path, caplog,
):
    caplog.set_level(logging.INFO)
    observation_rows[0][15] = "130"  # Umidade impossível: vai para a quarentena.
    observation_rows[1][17:19] = ["1,5", "4,5"]  # Rajada menor que o vento.
    sources = [
        write_inmet(station=f"A{number:03}", rows=observation_rows)
        for number in range(1, 26)
    ]

    results = {}
    for workers in (1, 8):
        caplog.clear()
        destination = tmp_path / f"processed_{workers}"
        paths = process_year(2024, inmet_root, destination, workers=workers)
        results[workers] = (
            [path.relative_to(destination) for path in paths],
            output_tables(destination),
            stage_summaries(caplog),
        )

    one, eight = results[1], results[8]
    assert [path.stem for path in eight[0]] == [source.stem for source in sources]
    assert eight[0] == one[0]
    assert eight[1].keys() == one[1].keys()
    for name, table in eight[1].items():
        assert table.equals(one[1][name]), name
        assert table.schema == one[1][name].schema, name
    assert len(eight[2]) == 5, "um resumo por etapa e um do ano"
    assert eight[2] == one[2]


def test_year_tables_have_the_files_of_every_batch(
    inmet_root, write_inmet, tmp_path,
):
    sources = [write_inmet(station=f"A{number:03}") for number in range(1, 13)]
    destination = tmp_path / "processed"

    process_year(2024, inmet_root, destination, workers=2)

    metadata = pl.read_parquet(destination / "station_metadata" / "2024.parquet")
    assert metadata["source_path"].to_list() == [str(source) for source in sources]


def test_duplicate_in_another_batch_is_kept_and_warned_once(
    inmet_root, write_inmet, tmp_path, caplog,
):
    caplog.set_level(logging.INFO)
    # Em ordem de nome, os dois CSVs da A010 são o 10º e o 11º.
    for number in range(1, 11):
        write_inmet(station=f"A{number:03}")
    name = "INMET_SE_SP_A010_SAO PAULO - MIRANTE_{}-01-2024_A_31-12-2024.CSV"
    second = write_inmet(station="A010", name=name.format("02"))

    paths = process_year(2024, inmet_root, tmp_path / "processed", workers=2)

    assert len(paths) == 11
    assert paths[-1].stem == second.stem
    (warning,) = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert "A010_2024" in warning.getMessage()
    assert name.format("01") in warning.getMessage()
    assert second.name in warning.getMessage()
    extraction = stage_summaries(caplog)[0]
    assert (extraction["aceitos"], extraction["duplicatas"]) == ("11", "1")


def test_fully_rejected_batch_only_warns_about_its_files(
    inmet_root, write_inmet, tmp_path, caplog,
):
    for number in range(1, 11):
        write_inmet(station=f"A{number:03}")
    # Ordenados depois de ``INMET_``, formam sozinhos o segundo grupo.
    rejected = [write_inmet(name=f"fora-{number}.CSV") for number in range(3)]

    paths = process_year(2024, inmet_root, tmp_path / "processed", workers=2)

    assert len(paths) == 10
    warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == len(rejected)
    for source, warning in zip(rejected, warnings, strict=True):
        assert source.name in warning


def test_warnings_from_workers_are_the_same_as_in_one_process(
    inmet_root, write_inmet, metadata_rows, tmp_path, caplog,
):
    for number in range(1, 12):
        write_inmet(station=f"A{number:03}")
    metadata_rows[3][1] = "A012"
    metadata_rows[6][1] = "NULL"  # Altitude que não converte: aviso da Transform.
    write_inmet(station="A012", metadata=metadata_rows)
    write_inmet(name="fora-do-padrao.CSV")  # Aviso do Extract.

    warnings = {}
    for workers in (1, 8):
        caplog.clear()
        process_year(2024, inmet_root, tmp_path / str(workers), workers=workers)
        warnings[workers] = [
            (r.name, r.levelname, r.getMessage())
            for r in caplog.records
            if r.levelno >= logging.WARNING
        ]

    assert len(warnings[1]) == 2
    # Os processos rodam ao mesmo tempo, então a ordem pode mudar.
    assert sorted(warnings[8]) == sorted(warnings[1])


def test_write_failure_in_a_worker_stops_the_year_without_tables(
    inmet_root, write_inmet, tmp_path, caplog,
):
    caplog.set_level(logging.INFO)
    sources = [write_inmet(station=f"A{number:03}") for number in range(1, 13)]
    destination = tmp_path / "processed"
    # Uma pasta no lugar do arquivo temporário impede a gravação do último CSV.
    folder = destination / "observations" / "2024"
    (folder / f"{sources[-1].stem}.parquet.tmp").mkdir(parents=True)

    with pytest.raises(OSError):
        process_year(2024, inmet_root, destination, workers=2)

    assert [path.name for path in destination.iterdir()] == ["observations"]
    assert stage_summaries(caplog) == []
    (failure,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert sources[-1].stem in failure.getMessage()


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
        def write_year_tables(self, tables):
            clocks["perf_counter"] += 10
            clocks["process_time"] += 17
            return super().write_year_tables(tables)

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
