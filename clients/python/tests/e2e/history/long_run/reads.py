"""The end reads of a long run: every run of the database through the public reads, the ledger, and the value of each
completed flow.

The recorder of the scenario histories reads every task run and workflow run that the database holds, with its
attempts, its history, its steps, `wait` and `state`, and the whole ledger (`history.recorder.capture_database`); its
adapter makes the records (`history.adapter.adapt_scenario`). A flow's value is read here through its typed ref, so its
completed steps and its taken signals are records too (`FlowResult`).
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.history.adapter import adapt_scenario
from tests.e2e.history.form import Answer, FlowResult, Record, Source, is_raw_record
from tests.e2e.history.long_run.program import FlowOut, Program
from tests.e2e.history.recorder import capture_database

NO_WAIT: Final = timedelta(0)


async def flow_results(app: perennial.AsyncPerennial, program: Program, run_ids: list[str], scenario: str) -> list[Record]:
    """A `FlowResult` for each flow of `run_ids` that completed."""
    records: list[Record] = []
    for order, text in enumerate(sorted(run_ids)):
        parsed = perennial.WorkflowRunId.parse(text)
        assert isinstance(parsed, perennial.Ok), parsed
        outcome = await app.wait(program.flow.ref(parsed.value), max_wait=NO_WAIT)
        match outcome:
            case perennial.Completed(value=FlowOut() as value):
                detail = FlowResult(text, value.label, value.steps_completed, value.signals_consumed)
                records.append(Answer(scenario, Source.ENGINE_RESULT, order, detail))
            case _:
                pass
    return records


async def end_reads(app: perennial.AsyncPerennial, direct_url: str, program: Program, scenario: str) -> list[Record]:
    """Every record that the database holds about the runs of the long run."""
    raw = await capture_database(direct_url, program.definitions, None, [])
    raw['scenario'] = scenario
    records = adapt_scenario(raw)
    workflow_runs = raw['workflow_runs']
    assert is_raw_record(workflow_runs), workflow_runs
    records.extend(await flow_results(app, program, list(workflow_runs), scenario))
    return records
