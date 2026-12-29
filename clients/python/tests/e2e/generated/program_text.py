"""Reading the program text of a run and turning case values into palette inputs (pure; no Perennial call)."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Final

from tests.e2e.generated.case import (
    Behaviour,
    Durable,
    Graph,
    Run,
    ScriptDeclaredError,
    ScriptOk,
    ScriptRaises,
    StepKindName,
    Work,
    canonical_json,
    decode_value,
)
from tests.e2e.generated.palette_types import RunIn, ScriptStep, WorkIn

TIME_UNIT: Final = timedelta(hours=1)
"""Design 3.2: every duration of a program is a whole number of hours."""


def units(count: int) -> timedelta:
    """`count` time units."""
    return TIME_UNIT * count


def run_input(run: Run) -> RunIn:
    """The input of a run: the canonical text of its subtree."""
    return RunIn(text=canonical_json(run))


def parse_run(text: str) -> Run:
    """The run that an input text holds."""
    run = decode_value(Run, json.loads(text), 'run input')
    assert isinstance(run, (Durable, Graph)), f'run input text is a {type(run).__name__}'
    return run


def parse_durable(text: str) -> Durable:
    run = parse_run(text)
    assert isinstance(run, Durable), f'expected a durable run, found {type(run).__name__}'
    return run


def parse_graph(text: str) -> Graph:
    run = parse_run(text)
    assert isinstance(run, Graph), f'expected a graph run, found {type(run).__name__}'
    return run


def script_step(behaviour: Behaviour) -> ScriptStep:
    match behaviour:
        case ScriptOk():
            return ScriptStep(behaviour='ok', error_code=None)
        case ScriptDeclaredError(code=code):
            return ScriptStep(behaviour='declared', error_code=code)
        case ScriptRaises():
            return ScriptStep(behaviour='raises', error_code=None)


def work_input(work: Work, step_kind: StepKindName) -> WorkIn:
    """The input of a plain step: no bound inputs."""
    return WorkIn(
        path=work.path,
        script=tuple(script_step(entry) for entry in work.script),
        step_kind=step_kind,
        bind=(),
        values=(),
        outcomes=(),
    )


def entry_text(entry: dict[str, object]) -> str:  # SAFETY: a JSON object of the model forms: text keys, values of any JSON type
    """The canonical text of a summary entry."""
    return json.dumps(entry, sort_keys=True, separators=(',', ':'), ensure_ascii=True)
