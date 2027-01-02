"""A clean long-run history of the real shape, and the helpers that plant a break in a copy of it.

The clean history: a send whose attempt was lost with its worker and whose effect the next attempt applied again, a
`MaybeSent` that a repeat resolved, a keyed start of a flow with one step and one signal, the sightings of an observer, a
fired fault, the workers, the names of the task runs and the retry policies. `red` runs the checker command on a planted
copy and checks the finding and its slice; `valid` checks that a history that keeps every promise passes.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from pathlib import Path
from typing import Final

import pytest

from tests.e2e.history import check
from tests.e2e.history.findings import PREDICATE_SOURCES, Finding, slice_of
from tests.e2e.history.form import (
    AcceptedAnswer,
    Answer,
    AnswerDetail,
    Attempt,
    AttemptFact,
    BodyStart,
    Call,
    CallAccepted,
    CallerApp,
    CallUnknown,
    Detail,
    Effect,
    EffectApplied,
    EffectFence,
    EffectRepeat,
    End,
    FaultFired,
    FaultKind,
    FlowResult,
    HistoryClosed,
    HistoryRunEnd,
    Record,
    RepeatInvoked,
    RunForm,
    RunsBound,
    RunSeenEnded,
    RunSeenOpen,
    RunStarted,
    SendForm,
    SendInvoked,
    Setting,
    SignalAccepted,
    SignalConsumed,
    SignalInvoked,
    Source,
    StartInvoked,
    StateChanged,
    StateOutcome,
    StepRead,
    StepRecorded,
    TaskPolicy,
    TaskRunNamed,
    UnknownAnswer,
    WaitOutcome,
    WakeUpEnd,
    WorkerKilled,
    WorkerStarted,
    write_history_file,
)
from tests.e2e.history.predicates import check_history

SCENARIO: Final = 'long-run:seed-1'
LOSSES: Final = ('ATTEMPT_LOST_WITH_WORKER', 'ATTEMPT_CRASHED_ITS_CHILD_PROCESS', 'ATTEMPT_LOST_BEFORE_BODY_START')
SHARED: Final = 'hc_effect_shared'
ONCE: Final = 'hc_effect_once'
T1: Final = 'task-1'
T2: Final = 'task-2'
F1: Final = 'flow-1'
S1: Final = 'step-1'


def lost(run_id: str, number: int, worker: str) -> AttemptFact:
    """An attempt that recovery ended as lost with its worker."""
    return AttemptFact(run_id, number, worker, 'ended', 'ended_by_engine', 'ATTEMPT_LOST_WITH_WORKER', 'RECOVERY')


def done(run_id: str, number: int, worker: str = 'wk-2') -> AttemptFact:
    """An attempt that completed."""
    return AttemptFact(run_id, number, worker, 'ended', 'completed', None, None)


def answer(source: Source, order: int, detail: AnswerDetail) -> Answer:
    return Answer(SCENARIO, source, order, detail)


def call(order: int, detail: SendInvoked | StartInvoked | SignalInvoked | RepeatInvoked) -> Call:
    return Call(SCENARIO, Source.LONG_RUN_CALLS, order, detail)


def task_run(
    run_id: str, key: str, operation_key: str, body: str, first_row: int, attempts: list[AttemptFact],
    applied_by: tuple[int, ...] | None = None, end: str = 'COMPLETED',
) -> list[Record]:
    """The records of a task run whose attempts each started its body: the engine's name of its task, its attempts in
    the order given, one body start per attempt (ledger rows `first_row` and on), the effect of each attempt of
    `applied_by` (every attempt when None; the first is the apply, the others repeats), the fence of the highest applying
    token, and its `wait` and `state` reads with the end `end`."""
    applying = [fact.number for fact in attempts] if applied_by is None else list(applied_by)
    records: list[Record] = [answer(Source.ENGINE_STATE, 0, TaskRunNamed(run_id, body))]
    for position, (row, fact) in enumerate(zip(range(first_row, first_row + len(attempts)), attempts, strict=True), start=1):
        records.append(Attempt(SCENARIO, Source.LEDGER_BODY_STARTS, row, BodyStart(row, body, key, operation_key, fact.number, fact.number, 100 + fact.number, run_id)))
        records.append(Attempt(SCENARIO, Source.ENGINE_ATTEMPTS, position, fact))
    for index, number in enumerate(applying):
        detail = (
            EffectApplied(body, key, operation_key, number, number) if index == 0
            else EffectRepeat(first_row * 100 + number, body, key, operation_key, number, number)
        )
        records.append(Effect(SCENARIO, Source.LEDGER_EFFECTS if index == 0 else Source.LEDGER_REPEATS, index, detail))
    if applying:
        records.append(Effect(SCENARIO, Source.LEDGER_FENCES, 0, EffectFence(operation_key, max(applying))))
    ended = end != 'OPEN'
    records.append(answer(Source.ENGINE_WAIT, 0, WaitOutcome('task', run_id, ended, end if ended else None, 'Completed' if end == 'COMPLETED' else 'StillOpen' if not ended else 'NotCompleted', None)))
    records.append(answer(Source.ENGINE_STATE, 0, StateOutcome('task', run_id, ended, end if ended else None, 'ENDED' if ended else 'RUNNING')))
    return records


def flow() -> list[Record]:
    """A flow with one step and one signal, as the engine reads give it."""
    return [
        Call(SCENARIO, Source.ENGINE_WORKFLOW_RUN, 0, RunForm(F1, 'durable')),
        Call(SCENARIO, Source.ENGINE_HISTORY, 0, RunStarted(F1, 'hc_flow', 1)),
        Call(SCENARIO, Source.ENGINE_HISTORY, 1, StepRecorded(F1, 1, 'TASK', 'STARTED')),
        Call(SCENARIO, Source.ENGINE_HISTORY, 2, SignalAccepted(F1, 'hc_signal', 'BUFFERED')),
        Call(SCENARIO, Source.ENGINE_HISTORY, 3, SignalConsumed(F1, 'hc_signal', 2)),
        Call(SCENARIO, Source.ENGINE_HISTORY, 4, StepRecorded(F1, 1, 'TASK', 'SUCCEEDED')),
        End(SCENARIO, Source.ENGINE_HISTORY, 5, StateChanged(F1, 'ENDING', 'ENDING_BY_RETURN')),
        End(SCENARIO, Source.ENGINE_HISTORY, 6, HistoryRunEnd(F1, 'COMPLETED', None)),
        End(SCENARIO, Source.ENGINE_HISTORY, 7, WakeUpEnd(F1, 2, 'wk-2', 2, 'WORKFLOW_RUN_ENDED')),
        Call(SCENARIO, Source.ENGINE_STEPS, 0, StepRead(F1, 1, None, 'TASK', 'SUCCEEDED', S1)),
        answer(Source.ENGINE_WAIT, 0, WaitOutcome('workflow', F1, True, 'COMPLETED', 'Completed', None)),
        answer(Source.ENGINE_STATE, 0, StateOutcome('workflow', F1, True, 'COMPLETED', 'ENDED')),
        answer(Source.ENGINE_RESULT, 0, FlowResult(F1, 'c0-2', ('c0-2:s1',), ('c1-2',))),
    ]


def clean() -> list[Record]:
    return [
        Setting(SCENARIO, Source.LONG_RUN_PROGRAM, 0, TaskPolicy(SHARED, 4, LOSSES)),
        Setting(SCENARIO, Source.LONG_RUN_PROGRAM, 1, TaskPolicy(ONCE, 1, ())),
        Setting(SCENARIO, Source.LONG_RUN_WORKERS, 0, WorkerStarted('w1', 11, 'wk-1', 10)),
        Setting(SCENARIO, Source.LONG_RUN_WORKERS, 1, WorkerStarted('w2', 22, 'wk-2', 20)),
        call(0, SendInvoked(1, 0, CallerApp.REPAIRING, SHARED, 'c0-1', SendForm.UNKEYED, 100)),
        answer(Source.LONG_RUN_CALLS, 1, CallAccepted(1, AcceptedAnswer.SENT, T1, 110)),
        answer(Source.LONG_RUN_SIGHTINGS, 0, RunSeenOpen(6, 0, T1, 140, 150)),
        call(2, SendInvoked(2, 1, CallerApp.SURFACING, ONCE, 'c1-1', SendForm.UNKEYED, 200)),
        answer(Source.LONG_RUN_CALLS, 3, CallUnknown(2, UnknownAnswer.MAYBE_SENT, 'LOST_REPLY', T2, 210)),
        call(4, RepeatInvoked(3, 1, CallerApp.SURFACING, 2, 300)),
        answer(Source.LONG_RUN_CALLS, 5, CallAccepted(3, AcceptedAnswer.SENT, T2, 310)),
        call(6, StartInvoked(4, 0, CallerApp.REPAIRING, 'hc_flow', 'c0-2', SendForm.KEYED, 400)),
        answer(Source.LONG_RUN_CALLS, 7, CallAccepted(4, AcceptedAnswer.STARTED, F1, 410)),
        call(8, SignalInvoked(5, 1, CallerApp.SURFACING, F1, 'c1-2', 500)),
        answer(Source.LONG_RUN_CALLS, 9, CallAccepted(5, AcceptedAnswer.SIGNALED, F1, 510)),
        Setting(SCENARIO, Source.LONG_RUN_FAULTS, 0, FaultFired(1, FaultKind.KILL_WORKER, 'w1', 120, 121, 'exit code -9')),
        Setting(SCENARIO, Source.LONG_RUN_WORKERS, 2, WorkerKilled('w1', 11, 1, -9, 121)),
        answer(Source.LONG_RUN_SIGHTINGS, 1, RunSeenEnded(7, 0, T1, 'COMPLETED', 'Completed', None, 890, 900)),
        *task_run(T1, 'c0-1', 'op-1', SHARED, 1, [lost(T1, 1, 'wk-1'), done(T1, 2)]),
        *task_run(T2, 'c1-1', 'op-2', ONCE, 3, [done(T2, 1)]),
        *task_run(S1, 'c0-2:s1', 'op-3', SHARED, 4, [done(S1, 1)]),
        *flow(),
        Setting(SCENARIO, Source.LONG_RUN_PROGRAM, 2, HistoryClosed(5, 1, RunsBound.NOT_REACHED, 1000)),
    ]


def about_run(detail: Detail, run_id: str) -> bool:
    """Whether a detail is an engine read or a ledger row of the task run `run_id`."""
    match detail:
        case AttemptFact(task_run_id=run) | BodyStart(task_run_id=run) | WaitOutcome(run_id=run) | StateOutcome(run_id=run) \
                | TaskRunNamed(run_id=run):
            return run == run_id
        case _:
            return False


def about_key(detail: Detail, operation_key: str) -> bool:
    """Whether a detail is an effect row of the operation key `operation_key`."""
    match detail:
        case EffectApplied(operation_key=key) | EffectRepeat(operation_key=key) | EffectFence(operation_key=key):
            return key == operation_key
        case _:
            return False


def without_task_run(records: list[Record], run_id: str, operation_key: str) -> list[Record]:
    """The records without the task run `run_id` and the effects of its operation key."""
    return [record for record in records if not about_run(record.detail, run_id) and not about_key(record.detail, operation_key)]


def replace[D](records: list[Record], kind: type[D], chosen: Callable[[D], bool], change: Callable[[D], Detail]) -> list[Record]:
    """The records with the detail of each chosen record of `kind` changed; a plant that chooses nothing is a broken
    test. A change keeps the record kind of its record (an answer stays an answer)."""
    changed: list[Record] = []
    for record in records:
        detail = record.detail
        changed.append(dataclasses.replace(record, detail=change(detail)) if isinstance(detail, kind) and chosen(detail) else record)
    assert changed != records, 'the plant changed no record'
    return changed


def drop(records: list[Record], chosen: Callable[[Detail], bool]) -> list[Record]:
    kept = [record for record in records if not chosen(record.detail)]
    assert len(kept) < len(records), 'the plant dropped no record'
    return kept


def findings_of(records: list[Record]) -> tuple[Finding, ...]:
    return check_history(tuple(records)).findings


def shape(finding: Finding) -> tuple[str, str, str, str]:
    return finding.predicate, finding.subject, finding.expected, finding.observed


type Plant = Callable[[list[Record]], list[Record]]


def red(tmp_path: Path, capsys: pytest.CaptureFixture[str], plant: Plant, predicate: str, subject: str) -> Finding:
    """Plants a break, runs the checker command on the planted file, and gives the finding of `predicate` on `subject`.
    Its slice, checked alone, shows it again, and shows no finding that the whole history does not show."""
    planted = plant(clean())
    path = tmp_path / 'planted.jsonl'
    write_history_file(path, planted)
    assert check.main([str(path)]) == 1
    out = capsys.readouterr().out
    promises = ', '.join(PREDICATE_SOURCES[predicate].promises)
    assert any(line.startswith(f'{predicate}: {SCENARIO}: {subject}: ') and f'[promises: {promises}]' in line for line in out.splitlines()), out
    whole = findings_of(planted)
    found = [finding for finding in whole if finding.predicate == predicate and finding.subject == subject]
    assert found, out
    alone = findings_of(list(slice_of(found[0], tuple(planted))))
    assert shape(found[0]) in {shape(finding) for finding in alone}, alone
    assert {shape(finding) for finding in alone} <= {shape(finding) for finding in whole}, alone
    return found[0]


def valid(plant: Plant) -> None:
    """A history that keeps every promise passes every predicate."""
    assert findings_of(plant(clean())) == ()
