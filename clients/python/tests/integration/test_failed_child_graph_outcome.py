# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""A later task reads the outcome of a failed child graph: the real `not_completed` and `total` of its unmet end join."""

from __future__ import annotations

from datetime import timedelta

import pytest

import horsies
from tests.flow_support import FLOW_TASKS, ErrorText, Num, end_of, fail_task, open_runtime, run_idle, start_graph


@horsies.task(
    'fc_outcome_text',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _outcome_text(attempt: horsies.AsyncAttempt, value: ErrorText) -> horsies.TaskResult[str]:
    _ = attempt
    match value.outcome:
        case horsies.NotCompleted(reason=horsies.EndJoinNotMet(not_completed=unmet, total=total)):
            return horsies.Ok(f'unmet={list(unmet)} total={total}')
        case _:
            return horsies.Ok(f'other:{type(value.outcome).__name__}')


@horsies.graph(
    'fc_child',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=30),
    retention=horsies.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _child(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    only = g.task('only', fail_task, data)
    return g.end(output=only, completes_when=horsies.AllOf(only))


@horsies.graph(
    'fc_parent',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=30),
    retention=horsies.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _parent(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[str]:
    bad = g.child('bad', _child, data)
    reader = g.task('reader', _outcome_text, ErrorText(outcome=bad.outcome()), waits_for=horsies.AllOf(bad.ended()))
    return g.end(output=reader, completes_when=horsies.AllOf(reader, bad.ended()))


DEFINITIONS = horsies.Definitions(tasks=(*FLOW_TASKS, _outcome_text), workflows=(_child, _parent))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_task_reads_which_node_of_a_failed_child_graph_did_not_complete_and_how_many(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    try:
        run = await start_graph(runtime, _parent, Num(n=1))
        await run_idle(runtime)
        end = await end_of(runtime, run)
    finally:
        await runtime.close()
    assert isinstance(end, horsies.Completed), end
    assert end.value == "unmet=['only'] total=1", end.value
