"""Leitura dos logs: transforma as linhas de texto em execuções e anos.

Só lê arquivos. Depende do texto das mensagens gravadas pelas etapas: se uma
delas mudar, ajuste as constantes abaixo.
"""

import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path


# Mensagens que o painel reconhece, como aparecem no log.
RUN_STARTED = "Execução iniciada"
RUN_DONE = "Execução concluída"
RUN_FAILED = "Execução falhou"
RUN_INTERRUPTED = "Execução interrompida pelo usuário"
EXTRACTED = "Extração concluída"
TYPED = "Transformação concluída"
CHECKED = "Qualidade concluída"
WRITTEN = "Gravação concluída"
YEAR_PROCESSED = "Ano processado"
YEAR_LOADED = "Carga concluída"

# Comando que encerra o pipeline completo.
LAST_STAGE = "load"

# Campos do resumo da qualidade que não são contagem de uma regra.
NOT_RULES = {"arquivos", "anulados", "suspeitos", "tempo", "cpu"}

# Sem nenhuma linha nova por este tempo, uma execução sem fim registrado deixa de
# contar como em andamento: o processo provavelmente foi morto.
SILENCE_LIMIT = timedelta(minutes=10)

LINE = re.compile(
    r"(?P<time>\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}) \| (?P<level>[A-Z]+) \| "
    r"\S+ \| (?P<text>.*)"
)


class Status(StrEnum):
    """Situação de uma execução."""

    running = "Em andamento"
    done = "Concluída"
    failed = "Falhou"
    interrupted = "Interrompida"
    unknown = "Sem desfecho"


OUTCOMES = {
    RUN_DONE: Status.done,
    RUN_FAILED: Status.failed,
    RUN_INTERRUPTED: Status.interrupted,
}


@dataclass(frozen=True)
class LogEvent:
    """Uma linha do log: a mensagem e os campos ``nome=valor`` depois dela."""

    time: datetime
    level: str
    message: str
    fields: dict[str, str]

    def number(self, name: str) -> float:
        """Lê um campo numérico, sem a unidade (``"19.2s"`` → 19.2).

        Campo ausente vale zero: logs antigos não têm todos os campos.
        """
        match = re.match(r"\d+(\.\d+)?", self.fields.get(name, ""))
        return float(match.group()) if match else 0.0


@dataclass
class ProcessedYear:
    """Um ano processado: volume, tempo de cada etapa (s) e qualidade."""

    year: int
    files: int = 0
    rejected: int = 0
    rows: int = 0
    extract_s: float = 0.0
    types_s: float = 0.0
    quality_s: float = 0.0
    write_s: float = 0.0
    total_s: float = 0.0
    nullified: int = 0
    suspects: int = 0
    rules: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class LoadedYear:
    """Um ano carregado no PostgreSQL."""

    year: int
    files: int
    rows: int
    total_s: float


@dataclass
class Run:
    """Uma execução de um comando, do início ao desfecho."""

    command: str
    started_at: datetime
    requested_years: int | None = None
    status: Status = Status.unknown
    last_event_at: datetime | None = None
    duration_s: float | None = None
    cpu_s: float | None = None
    peak_ram: str = ""
    pipeline_id: str = ""
    warnings: int = 0
    error: str = ""
    processed: list[ProcessedYear] = field(default_factory=list)
    loaded: list[LoadedYear] = field(default_factory=list)


@dataclass(frozen=True)
class Pipeline:
    """As etapas de uma mesma execução do ``run_pipeline.sh``, em ordem."""

    stages: list[Run]

    @property
    def status(self) -> Status:
        """Situação da última etapa, a única que pode não ter terminado bem.

        Se ela terminou, mas não é a carga, o pipeline parou no meio ou está
        entre duas etapas; sem o desfecho, não dá para saber qual.
        """
        last = self.stages[-1]
        if last.status is Status.done and last.command != LAST_STAGE:
            return Status.unknown
        return last.status

    @property
    def duration_s(self) -> float:
        """Segundos do início da primeira etapa ao último registro da última."""
        last = self.stages[-1]
        end = last.last_event_at or last.started_at
        return (end - self.stages[0].started_at).total_seconds()


def parse_line(line: str) -> LogEvent | None:
    """Interpreta uma linha; devolve ``None`` se ela não abre um registro.

    É o caso das linhas de um traceback.
    """
    match = LINE.match(line)
    if match is None:
        return None

    message, *parts = match["text"].rstrip().split(" | ")
    fields = dict(part.split("=", 1) for part in parts if "=" in part)
    return LogEvent(
        time=datetime.strptime(match["time"], "%Y-%m-%d %H:%M:%S,%f"),
        level=match["level"],
        message=message,
        fields=fields,
    )


def read_events(path: Path) -> Iterator[LogEvent]:
    """Lê um log e seus arquivos rotacionados, do mais antigo ao atual.

    Args:
        path: Arquivo atual, como ``logs/process.log``. Os antigos têm um número
            no fim, e o maior é o mais antigo (``process.log.3``).
    """
    rotated = [
        old
        for old in path.parent.glob(f"{path.name}.*")
        if old.suffix[1:].isdecimal()
    ]
    rotated.sort(key=lambda old: int(old.suffix[1:]), reverse=True)

    for file in (*rotated, path):
        with file.open(encoding="utf-8", errors="replace") as lines:
            for line in lines:
                event = parse_line(line)
                if event is not None:
                    yield event


def build_runs(events: Iterator[LogEvent], now: datetime) -> list[Run]:
    """Agrupa os registros de um log em execuções.

    O que vem antes do primeiro início é ignorado. As etapas de um ano não
    trazem o ano em todas as linhas; elas são juntadas pela ordem, até o
    ``Ano processado``. Um ano que não chegou ao fim não entra.

    Args:
        events: Registros de um único log, em ordem.
        now: Momento da leitura, para saber se a última execução continua.
    """
    runs: list[Run] = []
    current: ProcessedYear | None = None

    for event in events:
        if event.message == RUN_STARTED:
            years = event.fields.get("anos")
            runs.append(
                Run(
                    command=event.fields.get("comando", "?"),
                    started_at=event.time,
                    requested_years=int(years) if years else None,
                    pipeline_id=event.fields.get("pipeline", ""),
                )
            )
            current = None
        if not runs:
            continue

        run = runs[-1]
        run.last_event_at = event.time
        if event.level == "WARNING" and event.message != RUN_INTERRUPTED:
            run.warnings += 1

        if event.message in OUTCOMES:
            run.status = OUTCOMES[event.message]
            run.duration_s = event.number("tempo")
            run.cpu_s = event.number("cpu")
            run.peak_ram = event.fields.get("pico_ram", "")
            if "erro" in event.fields:
                run.error = f"{event.fields['erro']}: {event.fields.get('motivo', '')}"
        elif event.message == EXTRACTED:
            current = ProcessedYear(
                year=int(event.number("ano")),
                rejected=int(event.number("rejeitados")),
                rows=int(event.number("linhas")),
                extract_s=event.number("tempo"),
            )
        elif event.message == YEAR_LOADED:
            run.loaded.append(
                LoadedYear(
                    year=int(event.number("ano")),
                    files=int(event.number("arquivos")),
                    rows=int(event.number("linhas")),
                    total_s=event.number("tempo"),
                )
            )
        elif current is not None:
            if event.message == TYPED:
                current.types_s = event.number("tempo")
            elif event.message == CHECKED:
                current.quality_s = event.number("tempo")
                current.nullified = int(event.number("anulados"))
                current.suspects = int(event.number("suspeitos"))
                current.rules = {
                    name: int(event.number(name))
                    for name in event.fields
                    if name not in NOT_RULES
                }
            elif event.message == WRITTEN:
                current.write_s = event.number("tempo")
            elif event.message == YEAR_PROCESSED:
                current.files = int(event.number("arquivos"))
                current.total_s = event.number("tempo")
                run.peak_ram = event.fields.get("pico_ram", "")
                run.processed.append(current)
                current = None

    if runs and runs[-1].status is Status.unknown:
        if now - runs[-1].last_event_at <= SILENCE_LIMIT:
            runs[-1].status = Status.running
    return runs


def read_runs(log_dir: Path, now: datetime) -> list[Run]:
    """Lê todos os logs da pasta e devolve as execuções, da mais nova à mais antiga.

    Args:
        log_dir: Pasta dos logs, com um arquivo ``.log`` por comando.
        now: Momento da leitura.

    Raises:
        FileNotFoundError: Se a pasta não existir ou não tiver nenhum ``.log``.
    """
    paths = sorted(log_dir.glob("*.log"))
    if not paths:
        raise FileNotFoundError(f"Nenhum log encontrado em {log_dir}")

    runs = [run for path in paths for run in build_runs(read_events(path), now)]
    return sorted(runs, key=lambda run: run.started_at, reverse=True)


def latest_pipeline(runs: Iterable[Run]) -> Pipeline | None:
    """Junta as etapas do pipeline mais recente; ``None`` se não houver nenhum.

    Comandos executados sozinhos, fora do ``run_pipeline.sh``, não entram.
    """
    stages = sorted(
        (run for run in runs if run.pipeline_id), key=lambda run: run.started_at
    )
    if not stages:
        return None
    return Pipeline(
        [run for run in stages if run.pipeline_id == stages[-1].pipeline_id]
    )
