"""Pasta de origem configurável no ``InmetExtractor`` (parâmetro ``source``)."""

import pytest

from inmet_weather_pipeline.extract.extractor import InmetExtractor


def test_reads_from_the_given_source(inmet_root, write_inmet):
    path = write_inmet()

    records = list(InmetExtractor(2024, inmet_root).iter_file_records())

    assert [record.path for record in records] == [path]


def test_given_source_replaces_the_default(
    extractor_factory, inmet_root, write_inmet, tmp_path,
):
    # extractor_factory aponta o padrão para inmet_root, que tem o ano.
    write_inmet()
    other = tmp_path / "other"
    (other / "2024").mkdir(parents=True)
    path = write_inmet(station="A001").rename(
        other / "2024" / "INMET_SE_SP_A001_OUTRA_01-01-2024_A_31-12-2024.CSV"
    )

    records = list(extractor_factory(2024, other).iter_file_records())

    assert [record.path for record in records] == [path]


def test_missing_year_in_source_fails_in_constructor(inmet_root):
    with pytest.raises(FileNotFoundError):
        InmetExtractor(2024, inmet_root)
