"""Montagem da página do painel, a partir das execuções lidas dos logs.

O visual (cores, tamanhos e a estrutura da página) fica em ``template.html``.
Aqui, cada função devolve um pedaço pronto, que entra no lugar do ``$nome``
correspondente do modelo. A página não usa internet nem bibliotecas.
"""

from collections.abc import Callable, Sequence
from datetime import datetime
from html import escape
from pathlib import Path
from string import Template

from inmet_weather_pipeline.dashboard.log_reader import (
    Pipeline,
    ProcessedYear,
    Run,
    Status,
    latest_pipeline,
)


TEMPLATE = Path(__file__).parent/"template.html"

# Quantas execuções a tabela mostra.
MAX_RUNS = 20

# Nome de cada comando no quadro do pipeline.
STAGE_NAMES = {
    "migrate": "Migrações",
    "download": "Download",
    "process": "Processamento",
    "load": "Carga",
}

# Medidas do gráfico, em unidades do desenho (ele se ajusta à largura da tela).
WIDTH, HEIGHT = 960, 240
LEFT, TOP, BOTTOM = 56, 20, 24
MAX_BAR = 22

# Uma série do gráfico: nome e um valor por ano. A cor segue a posição.
Series = tuple[str, Sequence[float]]


def number(value: float, digits: int = 0) -> str:
    """Formata no padrão brasileiro: ``1234.5`` → ``"1.234,5"``."""
    text = f"{value:,.{digits}f}"
    return text.translate(str.maketrans(",.", ".,"))


def compact(value: float) -> str:
    """Encurta números grandes: ``60014160`` → ``"60,0 mi"``."""
    if value >= 1_000_000:
        return f"{number(value / 1_000_000, 1)} mi"
    if value >= 10_000:
        return f"{number(value / 1_000, 1)} mil"
    return number(value)


def seconds(value: float) -> str:
    """Formata um tempo: ``67.3`` → ``"1min 07s"``; abaixo de 1 min, ``"5,1 s"``."""
    if value < 59.95:
        return f"{number(value, 1)} s"
    minutes, rest = divmod(round(value), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes:02}min" if hours else f"{minutes}min {rest:02}s"


def axis_step(top: float) -> float:
    """Escolhe um intervalo redondo para até 5 linhas no eixo."""
    step = 1.0
    while True:
        for factor in (1, 2, 5):
            if top <= step * factor * 5:
                return step * factor
        step *= 10


def tiles(items: Sequence[tuple[str, str]]) -> str:
    """Monta os quadros de números, como pares de rótulo e valor."""
    return "".join(
        f'<div class="tile"><span>{escape(label)}</span><b>{escape(value)}</b></div>'
        for label, value in items
    )


def table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    """Monta uma tabela. O texto é escapado: um log pode conter qualquer coisa."""
    head = "".join(f"<th>{escape(text)}</th>" for text in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(text)}</td>" for text in row) + "</tr>"
        for row in rows
    )
    return (
        f'<div class="scroll"><table><thead><tr>{head}</tr></thead>'
        f"<tbody>{body}</tbody></table></div>"
    )


def column_chart(
    title: str,
    years: Sequence[int],
    series: Sequence[Series],
    label: Callable[[float], str],
) -> str:
    """Desenha colunas por ano, empilhadas quando há mais de uma série.

    Args:
        title: Descrição lida por leitores de tela.
        years: Anos, na ordem do eixo.
        series: Séries, de baixo para cima na pilha.
        label: Formata um valor para o texto que aparece ao passar o mouse.
    """
    totals = [sum(values) for values in zip(*(data for _, data in series))]
    step = axis_step(max(totals, default=0))
    top = max(step, step * -(-max(totals, default=0) // step))
    plot = HEIGHT - TOP - BOTTOM
    base = HEIGHT - BOTTOM
    slot = (WIDTH - LEFT) / max(len(years), 1)
    bar = min(MAX_BAR, slot * 0.7)

    parts = []
    for index in range(round(top / step) + 1):
        y = base - plot * index * step / top
        parts.append(
            f'<line class="grid" x1="{LEFT}" x2="{WIDTH}" y1="{y:.1f}" y2="{y:.1f}"/>'
            f'<text x="{LEFT - 8}" y="{y + 4:.1f}" text-anchor="end">'
            f"{compact(index * step).replace(',0 ', ' ')}</text>"
        )

    for position, year in enumerate(years):
        x = LEFT + slot * position
        tip = [str(year)]
        rects = []
        y = base
        for color, (name, values) in enumerate(series, start=1):
            value = values[position]
            tip.append(f"{name}: {label(value)}")
            height = plot * value / top
            y -= height
            if height > 0:
                # O vão de 2 entre as partes da pilha vem da altura descontada.
                gap = 2 if color > 1 and height > 3 else 0
                rects.append(
                    f'<rect class="s{color}" x="{x + (slot - bar) / 2:.1f}"'
                    f' y="{y:.1f}" width="{bar:.1f}" height="{height - gap:.1f}"/>'
                )
        if len(series) > 1:
            tip.append(f"Total: {label(totals[position])}")
        parts.append(
            f'<g class="year" data-tip="{escape(chr(10).join(tip))}">'
            f'<rect class="hit" x="{x:.1f}" y="{TOP}" width="{slot:.1f}"'
            f' height="{plot}"/>{"".join(rects)}'
            f'<text x="{x + slot / 2:.1f}" y="{HEIGHT - 6}" text-anchor="middle">'
            f"{year}</text></g>"
        )

    legend = ""
    if len(series) > 1:
        legend = '<div class="legend">' + "".join(
            f'<span><i class="s{color}"></i>{escape(name)}: {label(sum(values))}</span>'
            for color, (name, values) in enumerate(series, start=1)
        ) + "</div>"
    return (
        f'{legend}<svg viewBox="0 0 {WIDTH} {HEIGHT}" role="img"'
        f' aria-label="{escape(title)}">{"".join(parts)}</svg>'
    )


def progress(done: int, run: Run, available: int) -> str:
    """Informa os anos prontos e, se a execução não terminou, de quantos."""
    expected = run.requested_years or available
    if run.status is Status.done or expected < done:
        return str(done)
    return f"{done} de {expected}"


def run_line(run: Run) -> str:
    """Resume a execução: situação, início, duração e, se houver, o erro."""
    parts = [str(run.status), f"início em {run.started_at:%d/%m/%Y às %H:%M}"]
    if run.duration_s is not None:
        parts.append(f"durou {seconds(run.duration_s)}")
    if run.error:
        parts.append(run.error)
    return f'<p class="note">{escape(" · ".join(parts))}</p>'


def cores(cpu_s: float | None, elapsed_s: float | None) -> str:
    """Informa quantos núcleos foram usados, em média: ``"7,6"``."""
    if cpu_s is None or not elapsed_s:
        return "–"
    return number(cpu_s / elapsed_s, 1)


def highest_ram(runs: Sequence[Run]) -> str:
    """Escolhe o maior pico de RAM. As etapas não rodam juntas, então não soma."""
    peaks = [run.peak_ram for run in runs if run.peak_ram[:1].isdecimal()]
    return max(peaks, key=lambda text: int(text.removesuffix("MB")), default="–")


def pipeline_section(pipeline: Pipeline | None) -> str:
    """Monta o quadro com o total do pipeline e o de cada etapa."""
    if pipeline is None:
        return (
            '<p class="note">Aparece depois da próxima execução do'
            " run_pipeline.sh ou do contêiner.</p>"
        )

    stages = pipeline.stages
    cpu = sum(run.cpu_s or 0.0 for run in stages)
    numbers = tiles([
        ("Situação", str(pipeline.status)),
        ("Tempo total", seconds(pipeline.duration_s)),
        ("Tempo de CPU", seconds(cpu)),
        ("Núcleos em uso (média)", cores(cpu, pipeline.duration_s)),
        ("Pico de RAM", highest_ram(stages)),
    ])
    details = table(
        ("Etapa", "Situação", "Tempo", "Tempo de CPU", "Núcleos (média)",
         "Pico de RAM"),
        [
            (
                STAGE_NAMES.get(run.command, run.command), str(run.status),
                "–" if run.duration_s is None else seconds(run.duration_s),
                "–" if run.cpu_s is None else seconds(run.cpu_s),
                cores(run.cpu_s, run.duration_s), run.peak_ram or "–",
            )
            for run in stages
        ],
    )
    return (
        f'<p class="note">Início em {stages[0].started_at:%d/%m/%Y às %H:%M}.'
        " CPU e RAM somam todos os processos do pipeline, sem o PostgreSQL.</p>"
        + numbers + details
    )


def stage_shares(year: ProcessedYear) -> list[float]:
    """Divide o tempo real do ano entre as etapas, conforme o trabalho de cada uma.

    No log, o tempo de uma etapa soma todos os processos e pode passar do tempo
    real. Aqui, a soma das etapas é sempre o tempo real.

    Returns:
        Segundos de Extract, tipos, qualidade e gravação, nessa ordem.
    """
    work = [year.extract_s, year.types_s, year.quality_s, year.write_s]
    total = sum(work)
    return [year.total_s * part / total if total else 0.0 for part in work]


def processing_section(run: Run | None, available: int) -> str:
    """Monta a parte do processamento, com a execução mais recente."""
    if run is None:
        return '<p class="note">Nenhum ano processado nos logs.</p>'

    done = sorted(run.processed, key=lambda item: item.year)
    years = [item.year for item in done]
    rows = sum(item.rows for item in done)
    elapsed = sum(item.total_s for item in done)
    rejected = sum(item.rejected for item in done)
    names = ("Extract", "Tipos", "Qualidade", "Gravação")
    stages = list(zip(names, zip(*(stage_shares(item) for item in done))))
    numbers = tiles([
        ("Anos processados", progress(len(done), run, available)),
        ("Linhas", compact(rows)),
        ("Linhas por segundo", compact(rows / elapsed) if elapsed else "–"),
        ("Arquivos gravados", number(sum(item.files for item in done))),
        ("Arquivos rejeitados", number(rejected)),
        ("Avisos", number(run.warnings)),
        ("Pico de RAM", run.peak_ram or "–"),
    ])
    details = table(
        ("Ano", "Arquivos", "Rejeitados", "Linhas", *names, "Tempo real", "Anulados", "Suspeitos", "Regras"),
        [
            (
                str(item.year), number(item.files), number(item.rejected),
                number(item.rows), seconds(item.extract_s), seconds(item.types_s),
                seconds(item.quality_s), seconds(item.write_s), seconds(item.total_s),
                number(item.nullified), number(item.suspects),
                ", ".join(f"{name} {number(n)}" for name, n in item.rules.items()),
            )
            for item in done
        ],
    )
    return (
        run_line(run) + numbers
        + "<h3>Onde o tempo é gasto</h3>"
        '<p class="note">Tempo real de cada ano, dividido conforme o trabalho'
        " de cada etapa.</p>"
        + column_chart("Tempo de processamento por ano e etapa", years, stages, seconds)
        + "<h3>Valores anulados</h3>"
        '<p class="note">Impossíveis ou de radiação fora de escala.'
        " O original fica na quarentena.</p>"
        + column_chart(
            "Valores anulados por ano", years,
            [("Anulados", [item.nullified for item in done])], number,
        )
        + "<h3>Valores suspeitos</h3>"
        '<p class="note">Estranhos, mas possíveis. Continuam nos dados.</p>'
        + column_chart(
            "Valores suspeitos por ano", years,
            [("Suspeitos", [item.suspects for item in done])], number,
        )
        + "<details><summary>Ver os números de cada ano</summary>"
        '<p class="note">O tempo de cada etapa soma todos os processos e pode passar'
        f" do tempo real do ano.</p>{details}</details>"
    )


def loading_section(run: Run | None, available: int) -> str:
    """Monta a parte da carga no PostgreSQL, com a execução mais recente."""
    if run is None:
        return '<p class="note">Nenhum ano carregado nos logs.</p>'

    # O mesmo ano pode ser pedido duas vezes na mesma execução; vale a última.
    done = sorted({item.year: item for item in run.loaded}.values(),
                  key=lambda item: item.year)
    rows = sum(item.rows for item in done)
    elapsed = sum(item.total_s for item in done)
    numbers = tiles([
        ("Anos carregados", progress(len(done), run, available)),
        ("Linhas", compact(rows)),
        ("Linhas por segundo", compact(rows / elapsed) if elapsed else "–"),
        ("Pico de RAM", run.peak_ram or "–"),
    ])
    details = table(
        ("Ano", "Arquivos", "Linhas", "Tempo"),
        [
            (str(item.year), number(item.files), number(item.rows),
             seconds(item.total_s))
            for item in done
        ],
    )
    return (
        run_line(run) + numbers
        + "<h3>Tempo de carga</h3>"
        '<p class="note">Segundos por ano.</p>'
        + column_chart(
            "Tempo de carga por ano", [item.year for item in done],
            [("Carga", [item.total_s for item in done])], seconds,
        )
        + f"<details><summary>Ver os números de cada ano</summary>{details}</details>"
    )


def runs_table(runs: Sequence[Run]) -> str:
    """Monta a tabela das execuções mais recentes, de todos os comandos."""
    return table(
        ("Início", "Comando", "Situação", "Duração", "Anos", "Avisos", "RAM", "Erro"),
        [
            (
                f"{run.started_at:%d/%m/%Y %H:%M}", run.command, str(run.status),
                "–" if run.duration_s is None else seconds(run.duration_s),
                str(len(run.processed) or len(run.loaded) or "–"),
                number(run.warnings), run.peak_ram or "–", run.error,
            )
            for run in runs[:MAX_RUNS]
        ],
    )


def render_page(
    runs: Sequence[Run],
    now: datetime,
    raw_years: int = 0,
    processed_years: int = 0,
) -> str:
    """Monta a página inteira.

    Args:
        runs: Execuções, da mais nova à mais antiga.
        now: Momento da leitura dos logs, mostrado no topo.
        raw_years: Anos baixados: o total esperado do processamento quando a
            execução não informou os anos.
        processed_years: O mesmo para a carga: anos com Parquet.
    """
    processing = next((run for run in runs if run.processed), None)
    loading = next((run for run in runs if run.loaded), None)
    return Template(TEMPLATE.read_text("utf-8")).substitute(
        generated_at=f"{now:%d/%m/%Y às %H:%M}",
        pipeline=pipeline_section(latest_pipeline(runs)),
        processing=processing_section(processing, raw_years),
        loading=loading_section(loading, processed_years),
        runs=runs_table(runs),
    )
