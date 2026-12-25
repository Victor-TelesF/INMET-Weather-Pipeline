"""Monitoramento da extração: resumo da execução (E1), duplicatas (E5) e
conferência do código da estação (E4).

Os nomes dos campos do resumo ficam concentrados nas constantes abaixo: o
formato exato da mensagem ainda é uma proposta. Os testes não dependem da
pontuação, só de pares ``chave=valor`` em um único registro INFO emitido ao
fim de uma iteração completa.
"""

import logging
import re

import pytest

import inmet_weather_pipeline.extract.extractor as extract_module
from inmet_weather_pipeline.exceptions import (
    InvalidInmetCsvStructureError,
    InvalidInmetFilenameError,
)

DISCOVERED = "arquivos"
ACCEPTED = "aceitos"
REJECTED = "rejeitados"
DUPLICATES = "duplicatas"
ROWS = "linhas"
ELAPSED = "tempo"
CPU = "cpu"


@pytest.fixture
def logs(caplog):
    caplog.set_level(logging.DEBUG, logger=extract_module.__name__)
    return caplog


def summaries(log):
    return [
        record
        for record in log.records
        if record.name == extract_module.__name__ and record.levelno == logging.INFO
    ]


def fields(record):
    return dict(re.findall(r"(\w+)=([^|\s]+)", record.getMessage()))


def warnings(log):
    return [
        record.getMessage()
        for record in log.records
        if record.name == extract_module.__name__ and record.levelno == logging.WARNING
    ]


def only_summary(log):
    found = summaries(log)
    assert len(found) == 1, log.text
    return fields(found[0])


def bad_width_rows(observation_rows):
    return [observation_rows[0][:-1]]


# --- E1: resumo da execução -------------------------------------------------


def test_complete_run_emits_one_summary_with_totals(
    extractor_factory, write_inmet, logs,
):
    for station in ("A001", "A002", "A003"):
        write_inmet(station=station)

    records = list(extractor_factory(2024).iter_file_records())

    assert len(records) == 3
    summary = only_summary(logs)
    assert summary[DISCOVERED] == "3"
    assert summary[ACCEPTED] == "3"
    assert summary[REJECTED] == "0"
    assert summary[DUPLICATES] == "0"
    assert summary[ROWS] == "6"
    assert warnings(logs) == []


def test_summary_waits_for_the_iteration_to_finish(
    extractor_factory, write_inmet, logs,
):
    write_inmet(station="A001")
    write_inmet(station="A002")

    iterator = extractor_factory(2024).iter_file_records()
    next(iterator)
    next(iterator)
    # Todos os registros foram entregues, mas o laço ainda não terminou.
    assert summaries(logs) == []

    assert list(iterator) == []
    assert only_summary(logs)[ACCEPTED] == "2"


def test_partial_consumption_emits_no_summary(
    extractor_factory, write_inmet, logs,
):
    write_inmet(station="A001")
    write_inmet(station="A002")

    iterator = extractor_factory(2024).iter_file_records()
    next(iterator)
    iterator.close()

    assert summaries(logs) == []


def test_mixed_batch_counts_each_rejection_by_exception_type(
    extractor_factory, write_inmet, observation_rows, logs,
):
    write_inmet(station="A001")
    write_inmet(name="relatorio_qualquer.CSV")
    write_inmet(station="A003", rows=bad_width_rows(observation_rows))
    write_inmet(station="A004")

    records = list(extractor_factory(2024).iter_file_records())

    assert [record.file_id for record in records] == ["A001_2024", "A004_2024"]
    summary = only_summary(logs)
    assert summary[DISCOVERED] == "4"
    assert summary[ACCEPTED] == "2"
    assert summary[REJECTED] == "2"
    assert summary[ROWS] == "4"
    assert summary[InvalidInmetFilenameError.__name__] == "1"
    assert summary[InvalidInmetCsvStructureError.__name__] == "1"


def test_batch_with_only_rejected_files_still_emits_summary(
    extractor_factory, write_inmet, logs,
):
    write_inmet(name="invalido_um.CSV")
    write_inmet(name="invalido_dois.CSV")

    assert list(extractor_factory(2024).iter_file_records()) == []

    summary = only_summary(logs)
    assert summary[DISCOVERED] == "2"
    assert summary[ACCEPTED] == "0"
    assert summary[REJECTED] == "2"
    assert summary[ROWS] == "0"


def test_counters_restart_on_each_iteration(
    extractor_factory, write_inmet, logs, clock,
):
    write_inmet(station="A001")
    write_inmet(name="relatorio_qualquer.CSV")
    extractor = extractor_factory(2024)

    list(extractor.iter_file_records())
    list(extractor.iter_file_records())

    first, second = (fields(record) for record in summaries(logs))
    assert first == second
    assert second[ACCEPTED] == "1"
    assert second[REJECTED] == "1"


def test_elapsed_time_excludes_the_consumer(
    extractor_factory, write_inmet, logs, clock,
):
    write_inmet(station="A001")
    write_inmet(station="A002")

    for _ in extractor_factory(2024).iter_file_records():
        clock.wait(1000)

    # Ao menos 1 s de relógio por arquivo, sem as esperas de 1000 s.
    assert 2 <= float(only_summary(logs)[ELAPSED].removesuffix("s")) < 1000


def test_elapsed_time_includes_rejected_files(
    extractor_factory, write_inmet, observation_rows, logs, clock,
):
    write_inmet(rows=bad_width_rows(observation_rows))

    assert list(extractor_factory(2024).iter_file_records()) == []

    assert float(only_summary(logs)[ELAPSED].removesuffix("s")) >= 1


def test_cpu_excludes_the_consumer(extractor_factory, write_inmet, logs, clock):
    write_inmet(station="A001")
    write_inmet(station="A002")

    for _ in extractor_factory(2024).iter_file_records():
        clock.cpu.wait(1000)

    # Ao menos 10 s de CPU por arquivo, sem os 1000 s de quem consome.
    assert 20 <= float(only_summary(logs)[CPU].removesuffix("s")) < 1000


def test_cpu_includes_rejected_files(
    extractor_factory, write_inmet, observation_rows, logs, clock,
):
    write_inmet(rows=bad_width_rows(observation_rows))

    assert list(extractor_factory(2024).iter_file_records()) == []

    assert float(only_summary(logs)[CPU].removesuffix("s")) >= 10


# --- E5: duplicata de estação e ano ----------------------------------------


def write_same_station_twice(write_inmet, **second):
    first = write_inmet(
        station="A702",
        name="INMET_SE_SP_A702_MIRANTE_01-01-2024_A_31-12-2024.CSV",
    )
    other = write_inmet(
        station="A702",
        name="INMET_SE_SP_A702_MIRANTE (COPIA)_01-01-2024_A_31-12-2024.CSV",
        **second,
    )
    return first, other


def test_duplicate_station_year_keeps_both_records_and_warns(
    extractor_factory, write_inmet, logs,
):
    first, other = write_same_station_twice(write_inmet)

    records = list(extractor_factory(2024).iter_file_records())

    assert sorted(record.path for record in records) == sorted([first, other])
    assert {record.file_id for record in records} == {"A702_2024"}
    duplicate_warnings = [
        message for message in warnings(logs)
        if first.name in message and other.name in message
    ]
    assert len(duplicate_warnings) == 1, logs.text


def test_duplicates_have_their_own_summary_field(
    extractor_factory, write_inmet, logs,
):
    write_same_station_twice(write_inmet)
    write_inmet(station="A001")

    list(extractor_factory(2024).iter_file_records())

    summary = only_summary(logs)
    assert summary[ACCEPTED] == "3"
    assert summary[REJECTED] == "0"
    assert summary[DUPLICATES] == "1"


def test_rejected_file_is_not_counted_as_duplicate(
    extractor_factory, write_inmet, observation_rows, logs,
):
    first, other = write_same_station_twice(
        write_inmet, rows=bad_width_rows(observation_rows),
    )

    records = list(extractor_factory(2024).iter_file_records())

    assert [record.path for record in records] == [first]
    assert len([m for m in warnings(logs) if other.name in m]) == 1
    assert not any(first.name in m and other.name in m for m in warnings(logs))
    summary = only_summary(logs)
    assert summary[ACCEPTED] == "1"
    assert summary[REJECTED] == "1"
    assert summary[DUPLICATES] == "0"


# --- E4: código da estação no nome versus metadados ------------------------


def metadata_with_code(metadata_rows, code):
    rows = [row.copy() for row in metadata_rows]
    rows[3][1] = code
    return rows


def test_station_code_mismatch_rejects_file_with_warning(
    extractor_factory, write_inmet, metadata_rows, logs,
):
    path = write_inmet(
        station="A702", metadata=metadata_with_code(metadata_rows, "A999"),
    )

    assert list(extractor_factory(2024).iter_file_records()) == []

    mismatch = [message for message in warnings(logs) if path.name in message]
    assert len(mismatch) == 1, logs.text
    # O nome do arquivo já traz A702; o diagnóstico deve revelar o código divergente.
    assert "A999" in mismatch[0]


def test_station_code_mismatch_does_not_stop_the_batch(
    extractor_factory, write_inmet, metadata_rows, logs,
):
    write_inmet(station="A701", metadata=metadata_with_code(metadata_rows, "A999"))
    valid = write_inmet(station="A702")

    records = list(extractor_factory(2024).iter_file_records())

    assert [(record.file_id, record.path) for record in records] == [
        ("A702_2024", valid),
    ]
    summary = only_summary(logs)
    assert summary[ACCEPTED] == "1"
    assert summary[REJECTED] == "1"


def test_only_the_station_code_is_compared(
    extractor_factory, write_inmet, metadata_rows, logs,
):
    # Nome do arquivo diz SP / MIRANTE; os metadados divergem em UF e estação.
    metadata = metadata_with_code(metadata_rows, "A702")
    metadata[1][1] = "RJ"
    metadata[2][1] = "OUTRO NOME"
    write_inmet(station="A702", metadata=metadata)

    (record,) = extractor_factory(2024).iter_file_records()

    assert record.file_id == "A702_2024"
    assert warnings(logs) == []
