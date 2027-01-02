"""Script do pipeline completo: ordem das etapas e código da execução.

O ``python`` é falso: só anota o que recebeu. Nada é baixado nem gravado.
"""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

from inmet_weather_pipeline.monitoring import PIPELINE_ID_VARIABLE


SCRIPT = Path(__file__).parents[1] / "run_pipeline.sh"

pytestmark = pytest.mark.skipif(
    os.name != "posix" or shutil.which("bash") is None, reason="o script precisa do bash"
)


@pytest.fixture
def run_script(tmp_path):
    """Executa uma cópia do script e devolve pares de código e etapa."""
    script = tmp_path / "run_pipeline.sh"
    shutil.copy(SCRIPT, script)
    calls = tmp_path / "calls"
    fake = tmp_path / "bin" / "python"
    fake.parent.mkdir()
    fake.write_text(
        "#!/usr/bin/env bash\n"
        f'echo "${PIPELINE_ID_VARIABLE} ${{2##*.}}" >> "{calls}"\n'
        '[[ "$2" != *."$FAIL" ]]\n'
    )
    fake.chmod(0o755)

    def run(fail=""):
        calls.unlink(missing_ok=True)
        # No modo do contêiner, o script não sobe o banco nem exige o .env.
        environment = os.environ | {
            "PATH": f"{fake.parent}:{os.environ['PATH']}",
            "PIPELINE_IN_CONTAINER": "1",
            "FAIL": fail,
        }
        result = subprocess.run(
            ["bash", script, "2024"], env=environment, capture_output=True, timeout=30
        )
        return result.returncode, [
            tuple(line.split()) for line in calls.read_text().splitlines()
        ]

    return run


def test_every_stage_gets_the_same_id_and_each_run_a_new_one(run_script):
    code, first = run_script()
    _, second = run_script()

    assert code == 0
    assert [stage for _, stage in first] == [
        "migrate", "download", "process", "load", "dashboard",
    ]
    first_ids, second_ids = ({run_id for run_id, _ in run} for run in (first, second))
    assert len(first_ids) == len(second_ids) == 1
    assert first_ids != second_ids


def test_failure_stops_the_stages_but_still_builds_the_dashboard(run_script):
    code, calls = run_script(fail="process")

    assert code != 0
    assert [stage for _, stage in calls] == [
        "migrate", "download", "process", "dashboard",
    ]
