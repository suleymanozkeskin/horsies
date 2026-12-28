# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-07: an org-chart walk that reaches the tree depth limit and unwinds typed, a walk within the limit that
completes, and a chain of end hooks that stops at the same limit."""

from __future__ import annotations

from datetime import timedelta
from typing import Final, cast

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until, when_range_open
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.org_chart import (
    LAST_LEVEL,
    SHALLOW_START_LEVEL,
    TREE_DEPTH_LIMIT,
    Depth,
    Done,
    Level,
    Walk,
    program,
)

MODE: Final = Mode.SHARED_ASYNC
END_BOUND: Final = timedelta(seconds=120)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_cmp_07_a_recursive_family_unwinds_typed_at_the_depth_limit_and_an_end_hook_chain_stops_there(
    scenario: Scenario,
) -> None:
    prog = program(MODE)
    scenario.workers.start(f'tests.e2e.scenarios.programs.org_chart:app_{MODE.value}', name='w1')
    url = scenario.url
    async with open_app(prog.definitions, url) as app:
        await wait_for_workers(app, 1)
        started = await when_range_open(lambda: app.start(prog.walk, Walk(label='deep', level=0)))
        # guarantee: W5
        assert isinstance(started, perennial.Started), started
        deep = started.run
        await wait_ended(app, deep)

        # The walk from level 0: the run at depth 32 (level 32) cannot start the child of level 33. Follow the child of
        # step 2 of each run down the tree.
        walk_runs = [deep]
        for _ in range(TREE_DEPTH_LIMIT):
            child = await inv.step_run_id(app, walk_runs[-1], 2, prog.walk)
            # guarantee: R28p
            assert child is not None, f'level {len(walk_runs) - 1} made no child'
            walk_runs.append(prog.walk.ref(child))
        assert len(walk_runs) == TREE_DEPTH_LIMIT + 1
        assert await inv.step_run_id(app, walk_runs[-1], 2, prog.walk) is None, 'the run at the depth limit made a child'
        refused = await app.step(walk_runs[-1], 2, prog.walk)
        assert isinstance(refused, perennial.Found), refused
        assert isinstance(refused.value.outcome, perennial.NotCompleted), refused
        assert isinstance(refused.value.outcome.reason, perennial.BuiltInFailure), refused
        assert refused.value.outcome.reason.code is perennial.BuiltInCode.CHILD_DEPTH_LIMIT_REACHED, refused

        # Every run of the tree ended FAILED: the run at the limit, with the cause of its step; every level above, with the
        # failed outcome that it returned (FAILED_OUTCOME_RETURNED), and the root says the same.
        for level, run in enumerate(walk_runs):
            waited = await app.wait(run, max_wait=timedelta(0))
            assert isinstance(waited, perennial.NotCompleted), (level, waited)
            assert isinstance(waited.reason, perennial.FailedOutcomeReturned), (level, waited)
            assert waited.reason.code is perennial.BuiltInCode.FAILED_OUTCOME_RETURNED, (level, waited)
            await inv.check_workflow_end(app, run, perennial.RunEndKind.FAILED, waited)
            detail = waited.reason.detail
            assert detail is not None, (level, waited.reason)
            if level == TREE_DEPTH_LIMIT:
                assert perennial.BuiltInCode.CHILD_DEPTH_LIMIT_REACHED.value in detail, detail
            else:
                assert perennial.BuiltInCode.FAILED_OUTCOME_RETURNED.value in detail, (level, detail)
            if level > 0:
                await inv.check_origin(app, run, perennial.SentByRun(run_id=walk_runs[level - 1].id, step=2))

        # A walk that starts at level 30 stays within the limit (ten levels below it) and completes at level 40.
        started = await when_range_open(lambda: app.start(prog.walk, Walk(label='shallow', level=SHALLOW_START_LEVEL)))
        assert isinstance(started, perennial.Started), started
        shallow = started.run
        shallow_end = await wait_ended(app, shallow)
        assert shallow_end == perennial.Completed(Depth(level=SHALLOW_START_LEVEL, deepest=LAST_LEVEL)), shallow_end
        await inv.check_workflow_end(app, shallow, perennial.RunEndKind.COMPLETED, shallow_end)

        # The chain of end hooks: chain_<k> runs at depth k, its hook chain_<k + 1> at depth k + 1. The run at depth 32
        # ends, and its hook (depth 33) is not started.
        # SAFETY: `prog.chains[0]` is the durable function chain_0; the tuple loses its type, and every chain takes Level
        first_chain = cast('perennial.DurableFunction[Level, Done, object]', prog.chains[0])
        started = await when_range_open(lambda: app.start(first_chain, Level(level=0)))
        assert isinstance(started, perennial.Started), started
        chain_runs = [started.run]
        for level in range(1, TREE_DEPTH_LIMIT + 1):
            hooked = await wait_hook_runs(app, chain_runs[-1], count=1, what=f'the hook run of chain_{level - 1}')
            chain_runs.append(prog.chains[level].ref(hooked[0]))
        await wait_until(lambda: no_open_workflow_run(app), bound=END_BOUND, what='no open workflow run')
        last_hooks = await app.end_hooks(chain_runs[-1])
        assert isinstance(last_hooks, perennial.Found) and last_hooks.value.runs == (), last_hooks
        not_started = inv.events_of(await inv.history(app, chain_runs[-1]), perennial.EndHookNotStartedEvent)
        assert [(e.run_id, e.step, e.code) for e in not_started] == [(chain_runs[-1].id, None, 'DEPTH_LIMIT_REACHED')], not_started
        for level, run in enumerate(chain_runs):
            end = await app.wait(run, max_wait=timedelta(0))
            assert end == perennial.Completed(Done(level=level)), (level, end)
            await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
            if level < TREE_DEPTH_LIMIT:
                assert inv.events_of(await inv.history(app, run), perennial.EndHookNotStartedEvent) == [], level
            if level > 0:
                await inv.check_origin(app, run, perennial.EndHookOf(run_id=chain_runs[level - 1].id, step=None))
        await inv.check_origin(app, chain_runs[0], perennial.SentByCaller())

        # effects_once and bodies_bounded: every walk level and every chain level stamped once.
        visits = {f'deep:{n}' for n in range(TREE_DEPTH_LIMIT + 1)} | {
            f'shallow:{n}' for n in range(SHALLOW_START_LEVEL, LAST_LEVEL + 1)
        }
        stamps = {str(n) for n in range(TREE_DEPTH_LIMIT + 1)}
        inv.check_effects_once(url, {'visit': visits, 'stamp': stamps})
        inv.check_body_starts(url, {**{('visit', key): 1 for key in visits}, **{('stamp', key): 1 for key in stamps}})
        await inv.check_no_stuck_run(app)


async def wait_hook_runs(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, *, count: int, what: str
) -> tuple[perennial.TaskRunId | perennial.WorkflowRunId, ...]:
    """The runs that the end hooks of `run` started, once there are `count` of them."""

    async def read() -> tuple[perennial.TaskRunId | perennial.WorkflowRunId, ...] | None:
        found = await app.end_hooks(run)
        if not isinstance(found, perennial.Found):
            return None
        return found.value.runs if len(found.value.runs) == count else None

    return await wait_until(read, bound=END_BOUND, what=what)


async def no_open_workflow_run(app: perennial.AsyncPerennial) -> bool | None:
    """True once no workflow run is active or ending."""
    not_stopped = perennial.RunFilter.open_workflow_runs(
        states=frozenset({perennial.WorkflowRunStateCode.ACTIVE, perennial.WorkflowRunStateCode.ENDING})
    )
    found = await app.ops.list_runs(not_stopped, page_size=inv.PAGE_SIZE)
    assert isinstance(found, perennial.Found), found
    return None if found.value.items else True


async def wait_ended(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> inv.WorkflowWaitOutcome:
    """The end of `run`, once it has one."""
    end = await app.wait(run, max_wait=END_BOUND)
    assert not isinstance(end, perennial.StillOpen), end
    return end
