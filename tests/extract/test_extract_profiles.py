"""Perfis históricos do INMET reproduzidos com CSVs sintéticos."""

import pytest

from inmet_weather_pipeline.contracts.records import InmetFileRecord


@pytest.mark.parametrize(
    ("year", "date", "time"),
    [
        (2000, "2000-05-07", "00:00"),
        (2010, "2010-01-01", "00:00"),
        (2024, "2024/01/01", "0000 UTC"),
    ],
)
def test_batch_reads_historical_profiles(
    extractor_factory, write_inmet, metadata_rows, columns, observation_rows,
    year, date, time,
):
    if year in (2000, 2010):
        columns[:2] = ["DATA (YYYY-MM-DD)", "HORA (UTC)"]
        columns[6] = "RADIACAO GLOBAL (KJ/m²)"
        metadata_rows[0][0] = "REGIÃO:"
        metadata_rows[2][0] = "ESTAÇÃO:"
        metadata_rows[7] = ["DATA DE FUNDAÇÃO (YYYY-MM-DD):", "2000-05-07"]
    row = observation_rows[0]
    row[:2] = [date, time]
    path = write_inmet(
        year=year, metadata=metadata_rows, header=columns, rows=[row],
    )

    assert list(extractor_factory(year).iter_file_records()) == [
        InmetFileRecord(
            file_id=f"A702_{year}", path=path, metadata=metadata_rows,
            header=columns, rows=[row],
        ),
    ]
