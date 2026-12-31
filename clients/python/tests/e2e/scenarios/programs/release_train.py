# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-08: release train.

Graph `release_train` runs, in one graph:
- three child graphs: `build_a` (completes at once), `build_b` (waits for a signal) and `build_c` (starts after `build_a`;
  its task stands at the gate `train` and then fails, so its end join cannot hold);
- the node `first_build`, a task that waits for any of the three builds (`AnyOf`): it starts when `build_a` completes,
  while `build_b` and `build_c` are open, and reports how each build ended;
- three child durable functions: `test_x` (its step stands at the gate `train`, then completes), `test_y` (completes)
  and `test_z` (returns a declared error), and the node `quorum` that waits for two of them (`QuorumOf`);
- a skip chain: the task `lint` fails; the child graph `docs` waits for `lint` and is skipped; the task `publish_docs`
  waits for `docs` and is skipped; the child durable `announce_docs` waits for `publish_docs` and is skipped;
  the node `audit` waits for the end of `lint` and of `docs` and reports them;
- a nested child graph `deep` whose own child graph fails (EndJoinNotMet at depth 2).
The end is the output of `quorum`; the run completes when `quorum`, `audit` and `first_build` complete.

`program(mode)` builds the definitions (async bodies: isolated and shared_async); `app_<mode>` is the worker app.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import perennial

import perennial.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_e import GATED_TIMEOUT, effect_core, sync_task
from tests.e2e.scenarios.programs.common import LOSS_CODES, RETRY_DELAY, Mode, mixed_worker, worker_app

TRAIN_GATE: Final = 'train'
"""The gate that the failing task of `build_c` and the step of `test_x` stand at."""
HOLD_WINDOW: Final = timedelta(minutes=5)
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEATS_PER_SHARED_PROCESS: Final = 8
ISOLATED_PROCESSES: Final = 4
TRAIN_ID: Final = 't1'
NOTED_BUILDS: Final = ('a',)
"""The builds that `first_build` reads: the one that completed. Reading a member that has not ended needs `NodeNotEnded`
(see the probe `any_probe`)."""
TESTS: Final = ('x', 'y', 'z')
PROBE_MEMBERS: Final = ('fast', 'held')


class BuildBroken(perennial.Error, code='BUILD_BROKEN'):
    name: str


class SuiteFailed(perennial.Error, code='TEST_FAILED'):
    name: str


class LintFailed(perennial.Error, code='LINT_FAILED'):
    train_id: str


@dataclass(frozen=True)
class Train:
    train_id: str


@dataclass(frozen=True)
class BuildIn:
    name: str


@dataclass(frozen=True)
class Built:
    name: str


@dataclass(frozen=True)
class TestIn:
    name: str


@dataclass(frozen=True)
class Tested:
    name: str


@dataclass(frozen=True)
class NoteIn:
    train_id: str
    outcomes: tuple[perennial.sets.GraphChildNodeOutcome[Built], ...]


@dataclass(frozen=True)
class Note:
    """How each build had ended when `first_build` started: (build, end text)."""

    train_id: str
    ends: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class ProbeNoteIn:
    train_id: str
    outcomes: tuple[perennial.sets.GraphChildNodeOutcome[Built], ...]


@dataclass(frozen=True)
class QuorumIn:
    train_id: str
    outcomes: tuple[perennial.sets.NodeOutcome[Tested, SuiteFailed], ...]


@dataclass(frozen=True)
class QuorumValue:
    """The tests that had completed and the tests that had failed when `quorum` started, in the order x, y, z."""

    train_id: str
    ends: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class LintIn:
    train_id: str


@dataclass(frozen=True)
class Linted:
    train_id: str


@dataclass(frozen=True)
class DocsIn:
    train_id: str


@dataclass(frozen=True)
class AuditIn:
    train_id: str
    lint: perennial.sets.NodeOutcome[Linted, LintFailed]
    docs: perennial.sets.GraphChildNodeOutcome[Built]


@dataclass(frozen=True)
class Audit:
    train_id: str
    lint: str
    docs: str


@perennial.signal('cmp08_go', buffer_limit=1)
@dataclass(frozen=True)
class Go(perennial.Signal[Never]):
    build: str


def describe(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The end text of one node outcome: its kind and exact code. A member that has not ended reads as `NOT_ENDED`
    (the type `NodeNotEnded`, matched by name)."""
    if type(outcome).__name__ == 'NodeNotEnded':
        return 'NOT_ENDED'
    match outcome:
        case perennial.Completed():
            return 'COMPLETED'
        case BuildBroken():
            return 'DECLARED BUILD_BROKEN'
        case SuiteFailed():
            return 'DECLARED TEST_FAILED'
        case LintFailed():
            return 'DECLARED LINT_FAILED'
        case perennial.NotCompleted(perennial.EndJoinNotMet()):
            return 'FAILED EndJoinNotMet'
        case perennial.NotCompleted(perennial.NodeSkipped()):
            return 'SKIPPED'
        case perennial.NotCompleted(perennial.BuiltInFailure() as reason):
            return f'FAILED {reason.code.value}'
        case perennial.NotCompleted(perennial.Cancelled() as reason):
            return f'CANCELLED {reason.code.value}'
        case perennial.NotCompleted(perennial.DeadlinePassed() as reason):
            return f'DEADLINE_PASSED {reason.code.value}'
        case _:
            return f'OTHER {outcome!r}'


def _gated_break_core(facts: ledger.AttemptFacts, value: BuildIn) -> perennial.TaskResult[Built, BuildBroken]:
    """The task of `build_c`: stands at the gate, then fails with its declared error (no effect)."""
    ledger.record_start('break', value.name, facts)
    closed = ledger.wait_gate(TRAIN_GATE)
    if closed is not None:
        raise RuntimeError(f'break {value.name}: the gate {closed.gate} was never opened')
    return perennial.Err(BuildBroken(name=value.name))


def _lint_core(facts: ledger.AttemptFacts, value: LintIn) -> perennial.TaskResult[Linted, LintFailed]:
    ledger.record_start('lint_attempts', value.train_id, facts)
    ledger.apply_effect('lint_attempts', value.train_id, facts)
    return perennial.Err(LintFailed(train_id=value.train_id))


def _inner_break_core(facts: ledger.AttemptFacts, value: BuildIn) -> perennial.TaskResult[Built, BuildBroken]:
    ledger.record_start('inner_break', value.name, facts)
    return perennial.Err(BuildBroken(name=value.name))


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    release_train: perennial.Graph[Train, QuorumValue]
    build_ok: perennial.Graph[BuildIn, Built]
    build_hold: perennial.Graph[BuildIn, Built]
    build_fail: perennial.Graph[BuildIn, Built]
    run_test: perennial.DurableFunction[TestIn, Tested, SuiteFailed]
    docs_graph: perennial.Graph[DocsIn, Built]
    announce_docs: perennial.DurableFunction[DocsIn, Built, Never]
    deep_graph: perennial.Graph[BuildIn, Built]
    inner_graph: perennial.Graph[BuildIn, Built]
    build_task: Any
    break_task: Any
    inner_break_task: Any
    note_task: Any
    test_ok_step: Any
    test_gated_step: Any
    quorum_task: Any
    lint_task: Any
    publish_task: Any
    audit_task: Any
    any_probe: perennial.Graph[Train, Note]
    probe_note_task: Any


@functools.cache
def program(mode: Mode) -> Program:
    assert not mode.blocking, 'CMP-08 runs on async bodies (isolated and shared_async)'
    execution = mode.execution
    loss_retry = perennial.Retry.fixed(max_attempts=3, delay=RETRY_DELAY, on=LOSS_CODES)

    build_task = sync_task(
        'cmp08_build', mode, effect_core('build', lambda v: v.name, lambda v: Built(name=v.name)),
        input_type=BuildIn, ok_type=Built,
    )
    break_task = sync_task(
        'cmp08_break', mode, _gated_break_core, input_type=BuildIn, ok_type=Built, error_type=BuildBroken,
        retry=loss_retry, timeout=GATED_TIMEOUT,
    )
    inner_break_task = sync_task(
        'cmp08_inner_break', mode, _inner_break_core, input_type=BuildIn, ok_type=Built, error_type=BuildBroken,
    )
    note_task = sync_task(
        'cmp08_note', mode,
        effect_core(
            'note', lambda v: v.train_id,
            lambda v: Note(train_id=v.train_id, ends=tuple(zip(NOTED_BUILDS, (describe(o) for o in v.outcomes), strict=True))),
        ),
        input_type=NoteIn, ok_type=Note,
    )
    test_ok_step = sync_task(
        'cmp08_test_ok', mode, effect_core('test', lambda v: v.name, lambda v: Tested(name=v.name)),
        input_type=TestIn, ok_type=Tested,
    )
    test_gated_step = sync_task(
        'cmp08_test_gated', mode,
        effect_core('test', lambda v: v.name, lambda v: Tested(name=v.name), gate=TRAIN_GATE),
        input_type=TestIn, ok_type=Tested, retry=loss_retry, timeout=GATED_TIMEOUT,
    )
    quorum_task = sync_task(
        'cmp08_quorum', mode,
        effect_core(
            'quorum', lambda v: v.train_id,
            lambda v: QuorumValue(train_id=v.train_id, ends=tuple(zip(TESTS, (describe(o) for o in v.outcomes), strict=True))),
        ),
        input_type=QuorumIn, ok_type=QuorumValue,
    )
    lint_task = sync_task(
        'cmp08_lint', mode, _lint_core, input_type=LintIn, ok_type=Linted, error_type=LintFailed,
    )
    publish_task = sync_task(
        'cmp08_publish_docs', mode, effect_core('publish_docs', lambda v: v.train_id, lambda v: Built(name='docs')),
        input_type=DocsIn, ok_type=Built,
    )
    docs_task = sync_task(
        'cmp08_docs_task', mode, effect_core('docs', lambda v: v.train_id, lambda v: Built(name='docs')),
        input_type=DocsIn, ok_type=Built,
    )
    announce_task = sync_task(
        'cmp08_announce', mode, effect_core('announce', lambda v: v.train_id, lambda v: Built(name='announce')),
        input_type=DocsIn, ok_type=Built,
    )
    audit_task = sync_task(
        'cmp08_audit', mode,
        effect_core(
            'audit', lambda v: v.train_id,
            lambda v: Audit(train_id=v.train_id, lint=describe(v.lint), docs=describe(v.docs)),
        ),
        input_type=AuditIn, ok_type=Audit,
    )

    probe_note_task = sync_task(
        'cmp08_probe_note', mode,
        effect_core(
            'probe_note', lambda v: v.train_id,
            lambda v: Note(train_id=v.train_id, ends=tuple(zip(PROBE_MEMBERS, (describe(o) for o in v.outcomes), strict=True))),
        ),
        input_type=ProbeNoteIn, ok_type=Note,
    )

    check = (BuildIn(name='check'),)

    @perennial.graph('cmp08_build_ok', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=check)
    def build_ok(g: perennial.GraphBuilder, value: BuildIn) -> perennial.GraphEnd[Built]:
        work = g.task('work', build_task, value)
        return g.end(output=work, completes_when=perennial.AllOf(work))

    @perennial.graph(
        'cmp08_build_hold', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=check, signals=(Go,)
    )
    def build_hold(g: perennial.GraphBuilder, value: BuildIn) -> perennial.GraphEnd[Built]:
        hold = g.signal_wait('hold', Go, until=HOLD_WINDOW)
        work = g.task('work', build_task, value, waits_for=perennial.AllOf(hold))
        return g.end(output=work, completes_when=perennial.AllOf(work))

    @perennial.graph('cmp08_build_fail', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=check)
    def build_fail(g: perennial.GraphBuilder, value: BuildIn) -> perennial.GraphEnd[Built]:
        broken = g.task('broken', break_task, value)
        seal = g.task('seal', build_task, value, waits_for=perennial.AllOf(broken))
        return g.end(output=seal, completes_when=perennial.AllOf(seal))

    @perennial.graph('cmp08_inner_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=check)
    def inner_graph(g: perennial.GraphBuilder, value: BuildIn) -> perennial.GraphEnd[Built]:
        broken = g.task('broken', inner_break_task, value)
        seal = g.task('seal', build_task, value, waits_for=perennial.AllOf(broken))
        return g.end(output=seal, completes_when=perennial.AllOf(seal))

    @perennial.graph('cmp08_deep_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=check)
    def deep_graph(g: perennial.GraphBuilder, value: BuildIn) -> perennial.GraphEnd[Built]:
        inner = g.child('inner', inner_graph, BuildIn(name=f'{value.name}-inner'))
        return g.end(output=inner, completes_when=perennial.AllOf(inner))

    @perennial.graph(
        'cmp08_docs_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(DocsIn(train_id='check'),)
    )
    def docs_graph(g: perennial.GraphBuilder, value: DocsIn) -> perennial.GraphEnd[Built]:
        work = g.task('work', docs_task, value)
        return g.end(output=work, completes_when=perennial.AllOf(work))

    @perennial.durable_function('cmp08_run_test', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def run_test(ctx: perennial.AsyncWorkflowContext, value: TestIn) -> perennial.WorkflowResult[Tested, SuiteFailed]:
        match value.name:
            case 'x':
                match await ctx.run_step(test_gated_step, value):
                    case perennial.Completed(done):
                        return perennial.Ok(done)
                    case perennial.NotCompleted() as failure:
                        return failure
            case 'y':
                match await ctx.run_step(test_ok_step, value):
                    case perennial.Completed(done):
                        return perennial.Ok(done)
                    case perennial.NotCompleted() as failure:
                        return failure
            case _:
                return perennial.Err(SuiteFailed(name=value.name))

    @perennial.durable_function('cmp08_announce_docs', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def announce_docs(ctx: perennial.AsyncWorkflowContext, value: DocsIn) -> perennial.WorkflowResult[Built]:
        match await ctx.run_step(announce_task, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.graph(
        'cmp08_any_probe', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(Train(train_id='check'),)
    )
    def any_probe(g: perennial.GraphBuilder, value: Train) -> perennial.GraphEnd[Note]:
        fast = g.child('fast', build_ok, BuildIn(name='fast'))
        held = g.child('held', build_hold, BuildIn(name='held'))
        first = g.task(
            'first', probe_note_task,
            ProbeNoteIn(train_id=value.train_id, outcomes=perennial.outcomes_of([fast, held])),  # pyright: ignore[reportArgumentType]  # SAFETY: the placeholder of `values_of`, `outcomes_of` or `outcome()` stands for the values that the core binds before the task runs; the input record declares the type of those values, which the checker cannot relate to the placeholder
            waits_for=perennial.AnyOf(fast, held),
        )
        return g.end(output=first, completes_when=perennial.AllOf(first, held.ended()))

    @perennial.graph(
        'cmp08_release_train', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Train(train_id='check'),),
    )
    def release_train(g: perennial.GraphBuilder, value: Train) -> perennial.GraphEnd[QuorumValue]:
        build_a = g.child('build_a', build_ok, BuildIn(name='a'))
        build_b = g.child('build_b', build_hold, BuildIn(name='b'))
        build_c = g.child('build_c', build_fail, BuildIn(name='c'), waits_for=perennial.AllOf(build_a))
        first_build = g.task(
            'first_build', note_task,
            NoteIn(train_id=value.train_id, outcomes=perennial.outcomes_of([build_a])),  # pyright: ignore[reportArgumentType]  # SAFETY: the placeholder of `values_of`, `outcomes_of` or `outcome()` stands for the values that the core binds before the task runs; the input record declares the type of those values, which the checker cannot relate to the placeholder
            waits_for=perennial.AnyOf(build_a, build_b, build_c),
        )
        test_x = g.child('test_x', run_test, TestIn(name='x'))
        test_y = g.child('test_y', run_test, TestIn(name='y'))
        test_z = g.child('test_z', run_test, TestIn(name='z'))
        quorum = g.task(
            'quorum', quorum_task,
            QuorumIn(train_id=value.train_id, outcomes=perennial.outcomes_of([test_x, test_y, test_z])),  # pyright: ignore[reportArgumentType]  # SAFETY: the placeholder of `values_of`, `outcomes_of` or `outcome()` stands for the values that the core binds before the task runs; the input record declares the type of those values, which the checker cannot relate to the placeholder
            waits_for=perennial.QuorumOf(2, test_x, test_y, test_z),
        )
        lint = g.task('lint', lint_task, LintIn(train_id=value.train_id))
        docs = g.child('docs', docs_graph, DocsIn(train_id=value.train_id), waits_for=perennial.AllOf(lint))
        publish_docs = g.task(
            'publish_docs', publish_task, DocsIn(train_id=value.train_id), waits_for=perennial.AllOf(docs)
        )
        announce = g.child(
            'announce_docs', announce_docs, DocsIn(train_id=value.train_id), waits_for=perennial.AllOf(publish_docs)
        )
        audit = g.task(
            'audit', audit_task,
            AuditIn(
                train_id=value.train_id, lint=lint.outcome(),  # pyright: ignore[reportArgumentType]  # SAFETY: the placeholder of `values_of`, `outcomes_of` or `outcome()` stands for the values that the core binds before the task runs; the input record declares the type of those values, which the checker cannot relate to the placeholder
                docs=docs.outcome(),  # pyright: ignore[reportArgumentType]  # SAFETY: the placeholder of `values_of`, `outcomes_of` or `outcome()` stands for the values that the core binds before the task runs; the input record declares the type of those values, which the checker cannot relate to the placeholder
            ),
            waits_for=perennial.AllOf(lint.ended(), docs.ended()),
        )
        deep = g.child('deep', deep_graph, BuildIn(name='deep'))
        return g.end(
            output=quorum,
            completes_when=perennial.AllOf(quorum, audit, first_build, announce.ended(), deep.ended()),
        )

    definitions = perennial.Definitions(
        tasks=(
            build_task, break_task, inner_break_task, note_task, probe_note_task, test_ok_step, test_gated_step, quorum_task, lint_task,
            publish_task, docs_task, announce_task, audit_task,
        ),
        workflows=(
            release_train, any_probe, build_ok, build_hold, build_fail, inner_graph, deep_graph, docs_graph, run_test,
            announce_docs,
        ),
    )
    return Program(
        mode=mode, definitions=definitions, release_train=release_train, build_ok=build_ok, build_hold=build_hold,
        build_fail=build_fail, run_test=run_test, docs_graph=docs_graph, announce_docs=announce_docs,
        deep_graph=deep_graph, inner_graph=inner_graph, build_task=build_task, break_task=break_task,
        inner_break_task=inner_break_task, note_task=note_task, test_ok_step=test_ok_step,
        test_gated_step=test_gated_step, quorum_task=quorum_task, lint_task=lint_task, publish_task=publish_task,
        audit_task=audit_task, any_probe=any_probe, probe_note_task=probe_note_task,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'cmp08-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async)."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
