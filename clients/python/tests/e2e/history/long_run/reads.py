"""The end reads of a long run: every run of the database through the public reads, the ledger, and the value of each
completed flow.

The recorder of the scenario histories reads every task run and workflow run that the database holds, with its
attempts, its history, its steps, `wait` and `state`, and the whole ledger (`history.recorder.capture_database`); its
adapter makes the records (`history.adapter.adapt_scenario`). Read here: the task of each task run (`TaskRunNamed`, from
its `state` read), so the checker knows the retry policy of a run that never started its body; and a flow's value
through its typed ref, so its completed steps and its taken signals are records too (`FlowResult`). A read that gives
no answer raises: the history then has no closing record, and the checker refuses it as incomplete.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.history.adapter import adapt_scenario
from tests.e2e.history.form import Answer, FlowResult, Record, Source, TaskRunNamed, is_raw_record
from tests.e2e.history.long_run.program import Program
from tests.e2e.history.recorder import capture_database

NO_WAIT: Final = timedelta(0)


async def flow_results(app: perennial.AsyncPerennial, program: Program, run_ids: list[str], scenario: str) -> list[Record]:
    """A `FlowResult` for each flow of `run_ids` that completed; a flow that ended otherwise has no value."""
    records: list[Record] = []
    for order, text in enumerate(sorted(run_ids)):
        parsed = perennial.WorkflowRunId.parse(text)
        assert isinstance(parsed, perennial.Ok), parsed
        outcome = await app.wait(program.flow.ref(parsed.value), max_wait=NO_WAIT)
        match outcome:
            case perennial.Completed(value=value):
                detail = FlowResult(text, value.label, value.steps_completed, value.signals_consumed)
                records.append(Answer(scenario, Source.ENGINE_RESULT, order, detail))
            case perennial.NotCompleted() | perennial.StillOpen():
                pass
            case perennial.NotRead():
                raise RuntimeError(f'the wait read of flow {text} gave no answer: {outcome!r}')
    return records


async def task_names(app: perennial.AsyncPerennial, run_ids: list[str], scenario: str) -> list[Record]:
    """A `TaskRunNamed` for each task run of `run_ids`, from its `state` read."""
    records: list[Record] = []
    for order, text in enumerate(sorted(run_ids)):
        parsed = perennial.TaskRunId.parse(text)
        assert isinstance(parsed, perennial.Ok), parsed
        outcome = await app.state(perennial.TaskRunRef.of_id(parsed.value))
        match outcome:
            case perennial.Found(value=facts):
                records.append(Answer(scenario, Source.ENGINE_STATE, order, TaskRunNamed(text, facts.task_name)))
            case perennial.NotRead():
                raise RuntimeError(f'the state read of task run {text} gave no answer: {outcome!r}')
    return records


async def end_reads(app: perennial.AsyncPerennial, direct_url: str, program: Program, scenario: str) -> list[Record]:
    """Every record that the database holds about the runs of the long run."""
    raw = await capture_database(direct_url, program.definitions, None, [])
    raw['scenario'] = scenario
    records = adapt_scenario(raw)
    workflow_runs, task_runs = raw['workflow_runs'], raw['task_runs']
    assert is_raw_record(workflow_runs) and is_raw_record(task_runs), (workflow_runs, task_runs)
    records.extend(await flow_results(app, program, list(workflow_runs), scenario))
    records.extend(await task_names(app, list(task_runs), scenario))
    return records
