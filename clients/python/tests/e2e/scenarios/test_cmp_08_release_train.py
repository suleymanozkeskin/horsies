# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-08 (composition): a graph with child graphs and child durable functions under joins and skips, through a
worker kill. Any-of and quorum joins over children, a skip chain across tasks, a child graph and a child durable, a
nested child that fails at depth 2, and an end join that decides."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    describe_run,
    live_worker_id,
    open_step_of_kind,
)
from tests.e2e.scenarios.helpers_e import STEP_BOUND, child_run, wait_body_keys, wait_effect_keys
from tests.e2e.scenarios.mix import effect_time, end_event_time
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.release_train import (
    TRAIN_GATE,
    TRAIN_ID,
    Audit,
    Go,
    Note,
    LintFailed,
    Program,
    QuorumValue,
    SuiteFailed,
    Train,
    program,
)

MODES: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]
END_BOUND: Final = RECOVERY_BOUND + timedelta(seconds=60)
"""From the kill to the end of the run: recovery, the retries of two gated bodies, two child graphs, the end join."""

# The specification of CMP-08, written out from the scenario (never read from the program).
EXPECTED_END: Final = perennial.Completed(
    QuorumValue(train_id=TRAIN_ID, ends=(('x', 'COMPLETED'), ('y', 'COMPLETED'), ('z', 'DECLARED TEST_FAILED')))
)
# first_build starts when build_a completes, while build_b waits for its signal and build_c waits at its gate.
EXPECTED_NOTE: Final = (('a', 'COMPLETED'),)
EXPECTED_AUDIT: Final = Audit(train_id=TRAIN_ID, lint='DECLARED LINT_FAILED', docs='SKIPPED')


def node_definitions(prog: Program) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """The definition that each child node of the train runs."""
    return {
        'build_a': prog.build_ok, 'build_b': prog.build_hold, 'build_c': prog.build_fail, 'test_x': prog.run_test,
        'test_y': prog.run_test, 'test_z': prog.run_test, 'docs': prog.docs_graph, 'announce_docs': prog.announce_docs,
        'deep': prog.deep_graph,
    }


def text_of(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The end text of a child outcome as a reader of `app.step` or `app.wait` states it."""
    match outcome:
        case perennial.Completed():
            return 'COMPLETED'
        case perennial.NotCompleted(perennial.EndJoinNotMet()):
            return 'FAILED EndJoinNotMet'
        case perennial.NotCompleted(perennial.NodeSkipped()):
            return 'SKIPPED'
        case SuiteFailed():
            return 'DECLARED TEST_FAILED'
        case LintFailed():
            return 'DECLARED LINT_FAILED'
        case _:
            raise AssertionError(f'an outcome that no node of the train has: {outcome!r}')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_08_release_train_joins_skips_and_nested_failures_through_a_worker_kill(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    definitions = node_definitions(prog)
    locator = f'tests.e2e.scenarios.programs.release_train:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        started = await when_range_open(lambda: app.start(prog.release_train, Train(train_id=TRAIN_ID)))
        # guarantee: W6
        assert isinstance(started, perennial.Started), started
        root = started.run
        children: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for node in ('build_a', 'build_b', 'build_c', 'test_x', 'test_y', 'test_z', 'deep'):
            children[node] = await child_run(app, root, node, definitions[node], what=f'the run of node {node}')

        # Deterministic kill place: first_build has run (build_a completed, the other builds open), build_b waits for its
        # signal, the step of test_x and the task of build_c stand at their gate.
        try:
            await wait_effect_keys(scenario.url, 'note', {TRAIN_ID})
        except AssertionError as error:
            raise AssertionError(f'{error}; the train: {await describe_run(app, root)}') from error
        await wait_body_keys(scenario.url, 'test', {'x'})
        await wait_body_keys(scenario.url, 'break', {'c'})

        async def hold_open() -> bool | None:
            run = children['build_b']
            return True if await open_step_of_kind(app, run, perennial.StepKind.SIGNAL_WAIT) else None

        try:
            await wait_until(hold_open, bound=STEP_BOUND, what='build_b waiting for its signal')
        except AssertionError as error:
            raise AssertionError(
                f'{error}; build_b: {await describe_run(app, children["build_b"])}; the train: {await describe_run(app, root)}'
            ) from error
        first.kill_tree()

        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        ledger.open_gate(scenario.url, TRAIN_GATE)
        sent = await app.signal(children['build_b'], Go(build='b'))
        # guarantee: W7
        assert isinstance(sent, perennial.Signaled), sent
        end = await app.wait(root, max_wait=END_BOUND)
        # guarantee: W9
        assert end == EXPECTED_END, end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)

        # The nodes that never ran: the skip chain made no run and no body; the child that is skipped reads SKIPPED.
        skipped = ('docs', 'announce_docs')
        for node in skipped:
            read = await app.step(root, node, definitions[node])
            # guarantee: G1
            assert isinstance(read, perennial.Found), read
            # guarantee: G2
            assert text_of(read.value.outcome) == 'SKIPPED', f'{node}: {read.value.outcome}'
            # guarantee: G3
            assert isinstance(read.value.facts, perennial.StepSkipped), read.value.facts
            # guarantee: G11
            assert await inv.step_run_id(app, root, node, definitions[node]) is None
        publish = await app.step(root, 'publish_docs', prog.publish_task)
        # guarantee: B12
        assert isinstance(publish, perennial.Found) and isinstance(publish.value.facts, perennial.StepSkipped), publish

        # outcome_everywhere: each child through wait, state, end event and the parent's node.
        spec = {
            'build_a': (perennial.RunEndKind.COMPLETED, 'COMPLETED'),
            'build_b': (perennial.RunEndKind.COMPLETED, 'COMPLETED'),
            'build_c': (perennial.RunEndKind.FAILED, 'FAILED EndJoinNotMet'),
            'test_x': (perennial.RunEndKind.COMPLETED, 'COMPLETED'),
            'test_y': (perennial.RunEndKind.COMPLETED, 'COMPLETED'),
            'test_z': (perennial.RunEndKind.FAILED, 'DECLARED TEST_FAILED'),
            'deep': (perennial.RunEndKind.FAILED, 'FAILED EndJoinNotMet'),
        }
        reads: list[tuple[Any, object]] = [(root, end)]
        for node, (kind, text) in spec.items():
            waited = await app.wait(children[node], max_wait=timedelta(0))
            # guarantee: W8
            assert text_of(waited) == text, f'{node}: wait read {waited}'
            state = await app.state(children[node])
            assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(end=kind), f'{node}: {state}'
            event = await inv.end_event(app, children[node])
            assert event.end is kind, f'{node}: end event {event}'
            step = await app.step(root, node, definitions[node])
            assert isinstance(step, perennial.Found) and text_of(step.value.outcome) == text, f'{node}: {step}'
            reads.append((children[node], waited))
        await check_fresh_app_reads(prog.definitions, scenario.url, reads)

        # The nested failure: deep's own child graph failed first, at depth 2.
        inner = await child_run(app, children['deep'], 'inner', prog.inner_graph, what='the run of the inner graph')
        inner_end = await app.wait(inner, max_wait=timedelta(0))
        assert text_of(inner_end) == 'FAILED EndJoinNotMet', inner_end
        await inv.check_origin(app, inner, perennial.SentByRun(run_id=children['deep'].id, step=1))

        # first_build began before build_b ended.
        first_build = await app.step(root, 'first_build', prog.note_task)
        assert isinstance(first_build, perennial.Found), first_build
        assert first_build.value.outcome.value.ends == EXPECTED_NOTE, first_build.value.outcome
        b_events = await inv.history(app, children['build_b'])
        assert effect_time(scenario.url, 'note', TRAIN_ID) < end_event_time(b_events)
        audit = await app.step(root, 'audit', prog.audit_task)
        assert isinstance(audit, perennial.Found) and audit.value.outcome == perennial.Completed(EXPECTED_AUDIT), audit
        lint = await app.step(root, 'lint', prog.lint_task)
        assert isinstance(lint, perennial.Found) and text_of(lint.value.outcome) == 'DECLARED LINT_FAILED', lint

        # effects_once and bodies_bounded: the two gated bodies started twice (the kill ended the first attempt); the
        # skipped nodes started nothing.
        inv.check_effects_once(
            scenario.url,
            {
                'build': {'a', 'b'}, 'note': {TRAIN_ID}, 'test': {'x', 'y'}, 'quorum': {TRAIN_ID},
                'lint_attempts': {TRAIN_ID}, 'audit': {TRAIN_ID},
            },
        )
        inv.check_body_starts(
            scenario.url,
            {
                ('build', 'a'): 1, ('build', 'b'): 1, ('break', 'c'): 2, ('inner_break', 'deep-inner'): 1,
                ('note', TRAIN_ID): 1, ('test', 'x'): 2, ('test', 'y'): 1, ('quorum', TRAIN_ID): 1,
                ('lint_attempts', TRAIN_ID): 1, ('audit', TRAIN_ID): 1,
            },
        )
        # history_matches_effects: every task run of the train has its attempts, its origin and its effect.
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_origins: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        def _task_ref[In, T, E](
            key: tuple[str, str], definition: perennial.Task[In, T, E], run_id: perennial.TaskRunId | perennial.WorkflowRunId, origin: object
        ) -> perennial.TaskRunRef[In, T, E]:  # SAFETY: `origin` is the origin of a run, of any origin class; the function stores it with the ref of the run
            assert isinstance(run_id, perennial.TaskRunId), run_id
            ref = definition.ref(run_id)
            task_runs[key] = ref
            task_origins[key] = origin
            return ref
        for child_name, graph, node_id, task, key in (
            ('build_a', children['build_a'], 'work', prog.build_task, ('build', 'a')),
            ('build_b', children['build_b'], 'work', prog.build_task, ('build', 'b')),
        ):
            step = await app.step(graph, node_id, task)
            assert isinstance(step, perennial.Found) and isinstance(step.value.facts, perennial.StepEnded), (child_name, step)
            assert isinstance(step.value.facts.run, perennial.StepHasRun), step.value.facts
            _task_ref(key, task, step.value.facts.run.run_id, perennial.SentByRun(run_id=graph.id, step=step.value.facts.number))
        break_step = await app.step(children['build_c'], 'broken', prog.break_task)
        assert isinstance(break_step, perennial.Found) and isinstance(break_step.value.facts.run, perennial.StepHasRun), break_step
        break_run = _task_ref(
            ('break', 'c'), prog.break_task, break_step.value.facts.run.run_id,
            perennial.SentByRun(run_id=children['build_c'].id, step=break_step.value.facts.number),
        )
        inner = await child_run(app, children['deep'], 'inner', prog.inner_graph, what='the run of the inner graph')
        inner_step = await app.step(inner, 'broken', prog.inner_break_task)
        assert isinstance(inner_step, perennial.Found) and isinstance(inner_step.value.facts.run, perennial.StepHasRun), inner_step
        _task_ref(
            ('inner_break', 'deep-inner'), prog.inner_break_task, inner_step.value.facts.run.run_id,
            perennial.SentByRun(run_id=inner.id, step=inner_step.value.facts.number),
        )
        for node_id, task, key in (
            ('first_build', prog.note_task, ('note', TRAIN_ID)),
            ('quorum', prog.quorum_task, ('quorum', TRAIN_ID)),
            ('audit', prog.audit_task, ('audit', TRAIN_ID)),
        ):
            step = await app.step(root, node_id, task)
            assert isinstance(step, perennial.Found) and isinstance(step.value.facts.run, perennial.StepHasRun), (node_id, step)
            _task_ref(key, task, step.value.facts.run.run_id, perennial.SentByRun(run_id=root.id, step=step.value.facts.number))
        lint_step = await app.step(root, 'lint', prog.lint_task)
        assert isinstance(lint_step, perennial.Found) and isinstance(lint_step.value.facts.run, perennial.StepHasRun), lint_step
        lint_run = prog.lint_task.ref(lint_step.value.facts.run.run_id)
        lint_attempts = await inv.attempts(app, lint_run)
        assert len(lint_attempts) == 1 and isinstance(lint_attempts[0], perennial.AttemptEnded), lint_attempts
        assert isinstance(lint_attempts[0].end, perennial.AttemptFailed), lint_attempts[0]
        assert lint_attempts[0].end.error.code == 'LINT_FAILED', lint_attempts[0]
        await inv.check_origin(app, lint_run, perennial.SentByRun(run_id=root.id, step=lint_step.value.facts.number))
        x_step = await child_run(app, children['test_x'], 1, prog.test_gated_step, what='the step of test_x')
        task_runs[('test', 'x')] = x_step
        x_step_facts = await app.step(children['test_x'], 1, prog.test_gated_step)
        assert isinstance(x_step_facts, perennial.Found), x_step_facts
        task_origins[('test', 'x')] = perennial.SentByRun(run_id=children['test_x'].id, step=x_step_facts.value.facts.number)
        y_step = await child_run(app, children['test_y'], 1, prog.test_ok_step, what='the step of test_y')
        task_runs[('test', 'y')] = y_step
        y_step_facts = await app.step(children['test_y'], 1, prog.test_ok_step)
        assert isinstance(y_step_facts, perennial.Found), y_step_facts
        task_origins[('test', 'y')] = perennial.SentByRun(run_id=children['test_y'].id, step=y_step_facts.value.facts.number)
        await check_attempts_match_ledger(app, scenario.url, task_runs)
        for key, task_run in task_runs.items():
            await inv.check_origin(app, task_run, task_origins[key])
        inv.check_tokens_grow(
            scenario.url, 'break', attempts_by_key={'c': tuple(await inv.attempts(app, break_run))},
        )
        inv.check_tokens_grow(
            scenario.url, 'test', attempts_by_key={'x': tuple(await inv.attempts(app, x_step))},
        )

        # crash_traceable: the two gated tasks lost one attempt on the killed worker; no wake-up read a loss elsewhere.
        lost = inv.check_lost_then_retried(
            await inv.attempts(app, break_run), worker=killed_worker, subject='build_c broken', last_completed=False
        )
        assert lost == 1
        lost = inv.check_lost_then_retried(await inv.attempts(app, x_step), worker=killed_worker, subject='test_x step')
        assert lost == 1
        for run in (root, *children.values()):
            await inv.check_lost_wake_ups(app, run, killed_worker, require_loss=False)

        # signals_once, lineage, no_stuck_run.
        await inv.check_signals_once(
            app, children['build_b'], [(perennial.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)]
        )
        await inv.check_origin(app, root, perennial.SentByCaller())
        for node, child in children.items():
            number = (await app.step(root, node, definitions[node])).value.facts.number
            await inv.check_origin(app, child, perennial.SentByRun(run_id=root.id, step=number))
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_cmp_08_bug_a_node_behind_an_any_of_join_reads_a_member_that_has_not_ended(scenario: Scenario) -> None:
    """Smallest reproduction of the cell `x:any_of_not_ended_member`: `fast` completes, `held` waits for a signal, and
    the node `first` (AnyOf(fast, held)) starts and reads `held` as not ended."""
    prog = program(Mode.ISOLATED)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.release_train:app_isolated', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.any_probe, Train(train_id=TRAIN_ID)))
        assert isinstance(started, perennial.Started), started
        root = started.run

        async def first_ended() -> object | None:
            read = await app.step(root, 'first', prog.probe_note_task)
            if isinstance(read, perennial.Found) and isinstance(read.value.facts, perennial.StepEnded):
                return read.value.outcome
            return None

        outcome = await wait_until(first_ended, bound=STEP_BOUND, what='the node first ended')
        assert outcome == perennial.Completed(Note(train_id=TRAIN_ID, ends=(('fast', 'COMPLETED'), ('held', 'NOT_ENDED')))), outcome
        held = await child_run(app, root, 'held', prog.build_hold, what='the run of held')
        sent = await app.signal(held, Go(build='held'))
        assert isinstance(sent, perennial.Signaled), sent
        assert isinstance(await app.wait(root, max_wait=STEP_BOUND), perennial.Completed)
