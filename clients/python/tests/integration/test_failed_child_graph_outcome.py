# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""A later task reads the outcome of a failed child graph: the real `not_completed` and `total` of its unmet end join."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
from tests.flow_support import FLOW_TASKS, ErrorText, Num, end_of, fail_task, open_runtime, run_idle, start_graph


@perennial.task(
    'fc_outcome_text',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _outcome_text(attempt: perennial.AsyncAttempt, value: ErrorText) -> perennial.TaskResult[str]:
    _ = attempt
    match value.outcome:
        case perennial.NotCompleted(reason=perennial.EndJoinNotMet(not_completed=unmet, total=total)):
            return perennial.Ok(f'unmet={list(unmet)} total={total}')
        case _:
            return perennial.Ok(f'other:{type(value.outcome).__name__}')


@perennial.graph(
    'fc_child',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', fail_task, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@perennial.graph(
    'fc_parent',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _parent(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[str]:
    bad = g.child('bad', _child, data)
    reader = g.task('reader', _outcome_text, ErrorText(outcome=bad.outcome()), waits_for=perennial.AllOf(bad.ended()))
    return g.end(output=reader, completes_when=perennial.AllOf(reader, bad.ended()))


DEFINITIONS = perennial.Definitions(tasks=(*FLOW_TASKS, _outcome_text), workflows=(_child, _parent))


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
    assert isinstance(end, perennial.Completed), end
    assert end.value == "unmet=['only'] total=1", end.value
