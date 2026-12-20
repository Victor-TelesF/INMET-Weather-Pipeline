"""Nomes de arquivos, leitura direta e coordenação do lote."""

import csv
import logging
from pathlib import Path
from unittest.mock import patch

import pytest

import inmet_weather_pipeline.extract.extractor as extract_module
from inmet_weather_pipeline.exceptions import (
    EmptyInmetFileError,
    InvalidInmetCsvStructureError,
    InvalidInmetDateError,
    InvalidInmetDateRangeError,
    InvalidInmetFilenameError,
    InmetYearMismatchError,
)
from inmet_weather_pipeline.contracts.records import InmetFileRecord


@pytest.mark.parametrize("station_name", ["SAO PAULO - MIRANTE", "SAO_PAULO_MIRANTE", "SÃO PAULO"])
@pytest.mark.parametrize("region", ["N", "SE"])
def test_filename_accepts_station_names_and_regions(extractor, station_name, region):
    path = Path(f"INMET_{region}_SP_A702_{station_name}_01-01-2024_A_31-12-2024.CSV")
    assert extractor._validate_filename(path) == "A702_2024"


@pytest.mark.parametrize(
    "name",
    [
        "A002.CSV",
        "INMET_SE_SP__TEST_01-01-2024_A_31-12-2024.CSV",
        "INMET_SE_SP_702_TEST_01-01-2024_A_31-12-2024.CSV",
        "INMET_SE_SP_A70_TEST_01-01-2024_A_31-12-2024.CSV",
        "INMET_SE_SP_a702_TEST_01-01-2024_A_31-12-2024.CSV",
        "INMET_SE_SP_A702__01-01-2024_A_31-12-2024.CSV",
        "INMET_SE_SP_A702_TEST.CSV",
        "INMET_SE_SP_A702_TEST_01-01-2024_A_invalid.CSV",
        "OTHER_SE_SP_A702_TEST_01-01-2024_A_31-12-2024.CSV",
        "INMET_SE_SP_A702_TEST_01-01-2024_A_31-12-2024_extra.CSV",
    ],
)
def test_filename_rejects_malformed_names(extractor, name):
    with pytest.raises(InvalidInmetFilenameError, match="Nome"):
        extractor._validate_filename(Path(name))


@pytest.mark.parametrize(
    ("start", "end", "error"),
    [
        ("31-02-2024", "31-12-2024", InvalidInmetDateError),
        ("01-01-2024", "31-04-2024", InvalidInmetDateError),
        ("29-02-2023", "31-12-2024", InvalidInmetDateError),
        ("01-01-2024", "31-13-2024", InvalidInmetDateError),
        ("31-12-2024", "01-01-2024", InvalidInmetDateRangeError),
        ("01-01-2023", "31-12-2023", InmetYearMismatchError),
        ("01-01-2024", "01-01-2025", InmetYearMismatchError),
    ],
)
def test_filename_rejects_dates_and_wrong_end_year(extractor, start, end, error):
    path = Path(f"INMET_SE_SP_A702_TEST_{start}_A_{end}.CSV")
    with pytest.raises(error) as caught:
        extractor._validate_filename(path)
    assert path.name in str(caught.value)
    if error is InvalidInmetDateError:
        assert isinstance(caught.value.__cause__, ValueError)


@pytest.mark.parametrize(
    ("start", "end"),
    [("29-02-2024", "29-02-2024"), ("31-12-2023", "01-01-2024")],
)
def test_filename_accepts_leap_day_and_uses_end_year(extractor, start, end):
    # O contrato fornecido usa o ano final, sem exigir que os dois anos coincidam.
    path = Path(f"INMET_SE_SP_A702_TEST_{start}_A_{end}.CSV")
    assert extractor._validate_filename(path) == "A702_2024"


def test_batch_skips_each_name_error_and_continues_in_order(
    extractor_factory, write_inmet, caplog,
):
    first = write_inmet(station="A001")
    bad_names = [
        ("INMET_SE_SP_A002_BAD.CSV", InvalidInmetFilenameError),
        ("INMET_SE_SP_A003_TEST_31-02-2024_A_31-12-2024.CSV", InvalidInmetDateError),
        ("INMET_SE_SP_A004_TEST_31-12-2024_A_01-01-2024.CSV", InvalidInmetDateRangeError),
        ("INMET_SE_SP_A005_TEST_01-01-2023_A_31-12-2023.CSV", InmetYearMismatchError),
    ]
    for name, _ in bad_names:
        write_inmet(name=name)
    last = write_inmet(station="A006")
    caplog.set_level(logging.WARNING, logger=extract_module.__name__)
    extractor = extractor_factory(2024)
    with patch.object(Path, "open", autospec=True, side_effect=Path.open) as open_file:
        results = list(extractor.iter_file_records())
        assert [(record.file_id, record.path) for record in results] == [
            ("A001_2024", first), ("A006_2024", last),
        ]
        assert [entry.args[0] for entry in open_file.call_args_list] == [first, last]
    assert len(caplog.records) == 4
    for (name, error), record in zip(bad_names, caplog.records, strict=True):
        message = record.getMessage()
        assert name in message and error.__name__ in message
        assert record.levelno == logging.WARNING


def test_only_rejected_names_end_without_no_files_error(extractor_factory, write_inmet, caplog):
    write_inmet(name="bad.CSV")
    write_inmet(name="also_bad.CSV")
    extractor = extractor_factory(2024)
    with patch.object(Path, "open", autospec=True, side_effect=Path.open) as open_file:
        assert list(extractor.iter_file_records()) == []
        open_file.assert_not_called()
    assert len(caplog.records) == 2


@pytest.mark.parametrize(
    ("error_type", "reason"),
    [
        (EmptyInmetFileError, "Metadados incompletos"),
        (InvalidInmetCsvStructureError, "Quantidade inesperada de colunas"),
    ],
)
def test_batch_coordination_is_lazy_and_keeps_return_order(
    extractor_factory, write_inmet, metadata_rows, columns, observation_rows,
    caplog, error_type, reason,
):
    first = write_inmet(station="A001")
    bad = write_inmet(station="A002", delimiter=",")
    if error_type is EmptyInmetFileError:
        bad.write_bytes(b"")
    last = write_inmet(rows=observation_rows[:1])
    extractor = extractor_factory(2024)
    first_metadata = [row.copy() for row in metadata_rows]
    first_metadata[3][1] = "A001"

    with patch.object(Path, "open", autospec=True, side_effect=Path.open) as open_file:
        iterator = extractor.iter_file_records()
        open_file.assert_not_called()
        assert next(iterator) == InmetFileRecord(
            file_id="A001_2024", path=first, metadata=first_metadata,
            header=columns, rows=observation_rows,
        )
        assert [entry.args[0] for entry in open_file.call_args_list] == [first]
        assert next(iterator) == InmetFileRecord(
            file_id="A702_2024", path=last, metadata=metadata_rows,
            header=columns, rows=observation_rows[:1],
        )
        assert [entry.args[0] for entry in open_file.call_args_list] == [first, bad, last]
        with pytest.raises(StopIteration):
            next(iterator)
    assert len(caplog.records) == 1
    message = caplog.records[0].getMessage()
    assert caplog.records[0].levelno == logging.WARNING
    assert bad.name in message and error_type.__name__ in message and reason in message


def test_all_csv_read_failures_end_with_one_warning_each(extractor_factory, write_inmet, caplog):
    empty = write_inmet(station="A001")
    empty.write_bytes(b"")
    malformed = write_inmet(station="A002", delimiter=",")
    extractor = extractor_factory(2024)
    with patch.object(Path, "open", autospec=True, side_effect=Path.open) as open_file:
        assert list(extractor.iter_file_records()) == []
        assert [entry.args[0] for entry in open_file.call_args_list] == [empty, malformed]
    assert len(caplog.records) == 2
    expected = [
        (empty, EmptyInmetFileError),
        (malformed, InvalidInmetCsvStructureError),
    ]
    for (path, error_type), record in zip(expected, caplog.records, strict=True):
        message = record.getMessage()
        assert path.name in message and error_type.__name__ in message
        assert record.levelno == logging.WARNING


def test_csv_syntax_error_is_translated_with_its_cause(extractor, write_inmet):
    path = write_inmet()
    with path.open("a", encoding="latin1", newline="") as stream:
        stream.write("value;" * 19 + '"unterminated')
    with pytest.raises(InvalidInmetCsvStructureError) as caught:
        extractor._read_inmet_csv(path)
    assert path.name in str(caught.value)
    assert isinstance(caught.value.__cause__, csv.Error)


def test_batch_continues_if_discovered_file_disappears(extractor_factory, write_inmet, caplog):
    missing = write_inmet(station="A001")
    valid = write_inmet(station="A002")
    extractor = extractor_factory(2024)
    missing.unlink()

    (record,) = extractor.iter_file_records()
    assert (record.file_id, record.path) == ("A002_2024", valid)
    assert len(caplog.records) == 1
    warning = caplog.records[0]
    assert warning.levelno == logging.WARNING
    assert missing.name in warning.getMessage()
    assert "FileNotFoundError" in warning.getMessage()


@pytest.mark.parametrize(
    ("error_type", "reason"),
    [(IsADirectoryError, "o caminho agora é um diretório"), (PermissionError, "acesso negado")],
)
def test_batch_continues_after_file_open_error(
    extractor_factory, write_inmet, caplog, monkeypatch, error_type, reason,
):
    unreadable = write_inmet(station="A001")
    valid = write_inmet(station="A002")
    extractor = extractor_factory(2024)
    open_file = Path.open

    def open_with_unreadable_file(path, *args, **kwargs):
        if path == unreadable:
            raise error_type(reason)
        return open_file(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", open_with_unreadable_file)
    (record,) = extractor.iter_file_records()
    assert (record.file_id, record.path) == ("A002_2024", valid)
    assert len(caplog.records) == 1
    warning = caplog.records[0]
    assert warning.levelno == logging.WARNING
    message = warning.getMessage()
    assert unreadable.name in message and error_type.__name__ in message and reason in message


def test_batch_does_not_hide_programming_errors(extractor_factory, write_inmet):
    write_inmet()
    extractor = extractor_factory(2024)
    error = RuntimeError("unexpected programming error")
    with patch.object(Path, "open", autospec=True, side_effect=error):
        with pytest.raises(RuntimeError) as caught:
            next(extractor.iter_file_records())
    assert caught.value is error
