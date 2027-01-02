"""Configuração: quantidade padrão de arquivos tratados ao mesmo tempo."""

import os

import pytest

from inmet_weather_pipeline.config import default_workers


@pytest.mark.parametrize(
    ("cores", "expected"),
    [(1, 1), (2, 2), (8, 8), (16, 8), (None, 1)],
)
def test_default_workers_follows_the_cores_up_to_eight(monkeypatch, cores, expected):
    monkeypatch.setattr(os, "process_cpu_count", lambda: cores)

    assert default_workers() == expected
