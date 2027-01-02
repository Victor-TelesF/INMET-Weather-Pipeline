"""Página do painel: números mostrados, texto escapado e comando."""

import re
from datetime import datetime

import pytest

from inmet_weather_pipeline.dashboard import __main__ as command
from inmet_weather_pipeline.dashboard.log_reader import (
    LoadedYear,
    ProcessedYear,
    Run,
    Status,
)
from inmet_weather_pipeline.dashboard.page import (
    axis_step,
    compact,
    render_page,
    seconds,
)


NOW = datetime(2027, 1, 1, 21, 5)


def process_run(**changes):
    values = {
        "command": "process",
        "started_at": NOW,
        "status": Status.running,
        "processed": [
            ProcessedYear(2021, files=588, rows=5_150_880, total_s=50.0, nullified=7),
            ProcessedYear(2022, files=567, rows=4_966_920, total_s=50.0, suspects=173),
        ],
    }
    return Run(**(values | changes))


@pytest.mark.parametrize(
    ("value", "text"),
    [(0, "0,0 s"), (59.94, "59,9 s"), (59.96, "1min 00s"), (67.3, "1min 07s"),
     (3725, "1h 02min")],
)
def test_seconds(value, text):
    assert seconds(value) == text


@pytest.mark.parametrize(
    ("value", "text"),
    [(0, "0"), (9999, "9.999"), (76952, "77,0 mil"), (60_014_160, "60,0 mi")],
)
def test_compact(value, text):
    assert compact(value) == text


@pytest.mark.parametrize(
    ("top", "step"), [(0, 1), (5, 1), (58.9, 20), (76952, 20000)]
)
def test_axis_step_is_round(top, step):
    assert axis_step(top) == step


def test_page_shows_the_totals_of_the_latest_processing():
    page = render_page([process_run()], NOW, raw_years=27)

    assert "<span>Anos processados</span><b>2 de 27</b>" in page
    assert "<span>Linhas</span><b>10,1 mi</b>" in page
    assert "<span>Linhas por segundo</span><b>101,2 mil</b>" in page
    assert "Nenhum ano carregado nos logs." in page


@pytest.mark.parametrize(
    "work",
    [
        # 8 processos: a soma das etapas (40 s) passa do tempo real.
        {"extract_s": 4.0, "types_s": 20.0, "quality_s": 12.0, "write_s": 4.0},
        # 1 processo: a soma (8 s) fica abaixo, pela sobra fora das etapas.
        {"extract_s": 0.8, "types_s": 4.0, "quality_s": 2.4, "write_s": 0.8},
    ],
)
def test_stage_chart_adds_up_to_the_real_time(work):
    year = ProcessedYear(2024, files=565, rows=100, total_s=10.0, **work)

    page = render_page([process_run(processed=[year])], NOW)

    tip = re.search(r'data-tip="(2024\nExtract[^"]*)"', page).group(1)
    assert tip.splitlines() == [
        "2024", "Extract: 1,0 s", "Tipos: 5,0 s", "Qualidade: 3,0 s",
        "Gravação: 1,0 s", "Total: 10,0 s",
    ]
    assert "</i>Tipos: 5,0 s</span>" in page  # legenda


def test_year_table_keeps_the_work_of_every_process():
    year = ProcessedYear(
        2024, total_s=10.0, extract_s=4.0, types_s=20.0, quality_s=12.0, write_s=4.5,
    )

    page = render_page([process_run(processed=[year])], NOW)

    assert "<th>Gravação</th><th>Tempo real</th>" in page
    assert (
        "<td>4,0 s</td><td>20,0 s</td><td>12,0 s</td><td>4,5 s</td><td>10,0 s</td>"
        in page
    )


def test_finished_run_shows_only_the_years_done():
    page = render_page([process_run(status=Status.done)], NOW, raw_years=27)

    assert "<span>Anos processados</span><b>2</b>" in page


def test_year_loaded_twice_in_a_run_counts_once():
    run = Run("load", NOW, loaded=[LoadedYear(2016, 1, 100, 1.0), LoadedYear(2016, 1, 100, 2.0)])

    page = render_page([run], NOW, processed_years=1)

    assert "<span>Anos carregados</span><b>1 de 1</b>" in page
    assert "<span>Linhas</span><b>100</b>" in page


def test_text_from_the_logs_is_escaped():
    page = render_page([process_run(error="<script>alert(1)</script>")], NOW)

    assert "<script>alert(1)" not in page
    assert "&lt;script&gt;alert(1)" in page


def test_command_writes_the_page(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "logs").mkdir()
    (tmp_path / "logs" / "load.log").write_text(
        "2027-01-01 21:00:00,000 | INFO | m | Execução iniciada | comando=load\n"
        "2027-01-01 21:00:09,000 | INFO | m | Carga concluída | ano=2002 | arquivos=33"
        " | linhas=162432 | tempo=2.2s\n",
        encoding="utf-8",
    )
    for year in ("2002", "2003"):
        (tmp_path / "data/processed/observations" / year).mkdir(parents=True)

    command.main()

    page = (tmp_path / "reports" / "pipeline.html").read_text("utf-8")
    assert "<b>1 de 2</b>" in page
    assert "pipeline.html" in capsys.readouterr().out
