"""The callers of a long run: each loops until the faulted phase ends, and records each call before it and its answer
after it.

A caller picks its next operation by its seeded stream: a send (unkeyed or keyed, to one of four tasks), a start of a
flow (unkeyed or keyed), a signal to a flow that it started, the repeat of one of its own unknown answers, or the same
keyed call again. The keys and labels are `c<caller>-<sequence>`, unique in the run. Each answer becomes one record: an
accepted, a refused or an unknown answer (`form.CallAccepted`, `CallRefused`, `CallUnknown`). An answer variant that
this module does not know is a defect of the driver, and it raises.
"""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass, field
from typing import Final, Never, cast

import perennial
from tests.e2e.history.form import (
    AcceptedAnswer,
    AnswerDetail,
    CallAccepted,
    CallerApp,
    CallRefused,
    CallUnknown,
    RefusedAnswer,
    RepeatInvoked,
    SendForm,
    SendInvoked,
    SignalInvoked,
    Source,
    StartInvoked,
    UnknownAnswer,
)
from tests.e2e.history.long_run import bounds
from tests.e2e.history.long_run.program import FLOW, EffectDone, EffectIn, FlowIn, HcSignal, Program
from tests.e2e.history.long_run.recorder import HistoryWriter, now_ns

OPERATIONS: Final[tuple[tuple[str, int], ...]] = (
    ('send', 30), ('send_keyed', 12), ('start', 10), ('start_keyed', 10), ('signal', 18), ('repeat', 10), ('again', 10),
)
"""Each operation of a caller and its weight. Engine tuning: the weights set how often each call kind is in the
history; an operation that cannot run (no open flow, no unknown answer, no keyed call) is a send."""

TASK_WEIGHTS: Final[tuple[tuple[str, int], ...]] = (('shared', 4), ('isolated', 2), ('thread', 2), ('once', 1))
"""The task of a send, by weight. Engine tuning, as `OPERATIONS`."""


@dataclass(slots=True)
class Shared:
    """What the callers and the observers share: the next op id, the accepted runs, the count of made runs."""

    next_op: int = 1
    made_runs: int = 0
    accepted: list[perennial.AnyRunRef] = field(default_factory=lambda: [])

    def op_id(self) -> int:
        op_id = self.next_op
        self.next_op += 1
        return op_id


type Repairable = (
    perennial.MaybeSent[perennial.AnyTaskRunRef, perennial.LostReplyOnlyAsRepeat]
    | perennial.MaybeKeyedSent[perennial.AnyTaskRunRef, perennial.LostReplyCallAgain]
    | perennial.MaybeStarted[perennial.AnyWorkflowRunRef, perennial.LostReplyOnlyAsRepeat]
    | perennial.MaybeKeyedStarted[perennial.AnyWorkflowRunRef, perennial.LostReplyCallAgain]
    | perennial.MaybeSignaled[perennial.SignalSent, perennial.LostReplyOnlyAsRepeat]
)
"""An unknown answer whose reply was lost: `app.repeat` repairs it."""

type MaybeReason = perennial.LostReply | perennial.OutcomeUnknowable
"""The reasons of an unknown answer (`perennial._reasons.MaybeReason`, which the package does not export)."""

type CallOutcome = (
    perennial.Sent[perennial.AnyTaskRunRef]
    | perennial.AlreadySent[perennial.AnyTaskRunRef]
    | perennial.Started[perennial.AnyWorkflowRunRef]
    | perennial.AlreadyStarted[perennial.AnyWorkflowRunRef]
    | perennial.Signaled[perennial.SignalSent]
    | perennial.KeyConflict[perennial.AnyRunRef]
    | perennial.NotSent[perennial.Reason]
    | perennial.NotStarted[perennial.Reason]
    | perennial.NotSignaled[perennial.Reason]
    | perennial.MaybeSent[perennial.AnyTaskRunRef, MaybeReason]
    | perennial.MaybeKeyedSent[perennial.AnyTaskRunRef, MaybeReason]
    | perennial.MaybeStarted[perennial.AnyWorkflowRunRef, MaybeReason]
    | perennial.MaybeKeyedStarted[perennial.AnyWorkflowRunRef, MaybeReason]
    | perennial.MaybeSignaled[perennial.SignalSent, MaybeReason]
)
"""Every answer of the calls of a long run: a send, a keyed send, a start, a keyed start, a signal, and their repeats."""


@dataclass(frozen=True, slots=True)
class KeyedSend:
    """A keyed send that a caller made: the same call again has this key, task and input."""

    key: str
    task: perennial.Task[EffectIn, EffectDone, Never]
    value: EffectIn


@dataclass(frozen=True, slots=True)
class KeyedStart:
    """A keyed start that a caller made: the same call again has this label (its key) and input."""

    label: str
    value: FlowIn


@dataclass(slots=True)
class CallerState:
    """What one caller keeps between its calls."""

    number: int
    app_kind: CallerApp
    rng: random.Random
    sequence: int = 0
    open_flows: list[tuple[perennial.AnyDurableRunRef, str]] = field(default_factory=lambda: [])
    unknown: list[tuple[int, Repairable, str | None]] = field(default_factory=lambda: [])
    """Each unknown answer to repeat: the op of the first call, the answer, and the run of a signal (None for others)."""
    keyed: list[KeyedSend | KeyedStart] = field(default_factory=lambda: [])

    def key(self) -> str:
        self.sequence += 1
        return f'c{self.number}-{self.sequence}'


def reason_code(reason: perennial.Reason) -> str:
    return str(reason.code.value)


def _accepted(op_id: int, answer: AcceptedAnswer, run: perennial.AnyRunRef) -> CallAccepted:
    return CallAccepted(op_id, answer, run.id.to_text(), now_ns())


def answer_of(op_id: int, outcome: CallOutcome, signal_target: str | None) -> AnswerDetail:
    """The record of one answer. `signal_target` is the run of a signal call; None for every other call."""
    match outcome:
        case perennial.Sent(run=run):
            return _accepted(op_id, AcceptedAnswer.SENT, run)
        case perennial.AlreadySent(run=run):
            return _accepted(op_id, AcceptedAnswer.ALREADY_SENT, run)
        case perennial.Started(run=run):
            return _accepted(op_id, AcceptedAnswer.STARTED, run)
        case perennial.AlreadyStarted(run=run):
            return _accepted(op_id, AcceptedAnswer.ALREADY_STARTED, run)
        case perennial.Signaled() if signal_target is not None:
            return CallAccepted(op_id, AcceptedAnswer.SIGNALED, signal_target, now_ns())
        case perennial.KeyConflict():
            return CallRefused(op_id, RefusedAnswer.KEY_CONFLICT, 'KEY_CONFLICT', now_ns())
        case perennial.NotSent(reason=reason):
            return CallRefused(op_id, RefusedAnswer.NOT_SENT, reason_code(reason), now_ns())
        case perennial.NotStarted(reason=reason):
            return CallRefused(op_id, RefusedAnswer.NOT_STARTED, reason_code(reason), now_ns())
        case perennial.NotSignaled(reason=reason):
            return CallRefused(op_id, RefusedAnswer.NOT_SIGNALED, reason_code(reason), now_ns())
        case perennial.MaybeSent(reason=reason, run=run):
            return CallUnknown(op_id, UnknownAnswer.MAYBE_SENT, reason_code(reason), run.id.to_text(), now_ns())
        case perennial.MaybeKeyedSent(reason=reason, run=run):
            return CallUnknown(op_id, UnknownAnswer.MAYBE_KEYED_SENT, reason_code(reason), run.id.to_text(), now_ns())
        case perennial.MaybeStarted(reason=reason, run=run):
            return CallUnknown(op_id, UnknownAnswer.MAYBE_STARTED, reason_code(reason), run.id.to_text(), now_ns())
        case perennial.MaybeKeyedStarted(reason=reason, run=run):
            return CallUnknown(op_id, UnknownAnswer.MAYBE_KEYED_STARTED, reason_code(reason), run.id.to_text(), now_ns())
        case perennial.MaybeSignaled(reason=reason) if signal_target is not None:
            return CallUnknown(op_id, UnknownAnswer.MAYBE_SIGNALED, reason_code(reason), signal_target, now_ns())
        case perennial.Signaled() | perennial.MaybeSignaled():
            raise AssertionError(f'op {op_id}: a signal answer with no target run: {outcome!r}')


def _pick[T](rng: random.Random, weighted: tuple[tuple[T, int], ...]) -> T:
    return rng.choices([item for item, _ in weighted], weights=[weight for _, weight in weighted])[0]


@dataclass(frozen=True, slots=True)
class Caller:
    """One caller: its app, its program, the writer and what the callers share."""

    app: perennial.AsyncPerennial
    program: Program
    writer: HistoryWriter
    shared: Shared

    def task_of(self, name: str) -> perennial.Task[EffectIn, EffectDone, Never]:
        match name:
            case 'shared':
                return self.program.shared
            case 'isolated':
                return self.program.isolated
            case 'thread':
                return self.program.thread
            case _:
                return self.program.once

    def record(self, state: CallerState, op_id: int, first_op: int, outcome: CallOutcome, signal_target: str | None) -> None:
        """Writes the answer of the op `op_id`. An unknown answer that a repeat can repair is kept for a repeat of the
        first call `first_op` (the op itself, or the call that a repeat repeats)."""
        answer = answer_of(op_id, outcome, signal_target)
        self.writer.answer(Source.LONG_RUN_CALLS, answer)
        match outcome:
            case perennial.Sent(run=run) | perennial.AlreadySent(run=run) | perennial.Started(run=run) | perennial.AlreadyStarted(run=run):
                self.shared.accepted.append(run)
            case perennial.MaybeSent(reason=perennial.LostReply()) | perennial.MaybeKeyedSent(reason=perennial.LostReply()) \
                    | perennial.MaybeStarted(reason=perennial.LostReply()) | perennial.MaybeKeyedStarted(reason=perennial.LostReply()) \
                    | perennial.MaybeSignaled(reason=perennial.LostReply()):
                # SAFETY: the pattern narrowed the answer to a Maybe* answer of a lost reply, one of `Repairable`
                repairable = cast('Repairable', outcome)
                state.unknown.append((first_op, repairable, signal_target))
            case _:
                pass

    async def send(self, state: CallerState, form: SendForm) -> None:
        op_id, key = self.shared.op_id(), state.key()
        name = _pick(state.rng, TASK_WEIGHTS)
        task = self.task_of(name)
        value = EffectIn(key=key, work_ms=state.rng.randint(bounds.WORK_LOW_MS, bounds.WORK_HIGH_MS))
        self.shared.made_runs += 1
        self.writer.call(Source.LONG_RUN_CALLS, SendInvoked(op_id, state.number, state.app_kind, task.name, key, form, now_ns()))
        match form:
            case SendForm.UNKEYED:
                outcome: CallOutcome = await self.app.send(task, value)
            case SendForm.KEYED:
                outcome = await self.app.send_keyed(task, value, key=perennial.Once.forever(key))
                state.keyed.append(KeyedSend(key, task, value))
        self.record(state, op_id, op_id, outcome, None)

    async def start(self, state: CallerState, form: SendForm) -> None:
        op_id, label = self.shared.op_id(), state.key()
        value = FlowIn(
            label=label, steps=state.rng.randint(1, bounds.FLOW_STEPS_HIGH), signals=state.rng.randint(0, bounds.FLOW_SIGNALS_HIGH),
            work_ms=state.rng.randint(bounds.WORK_LOW_MS, bounds.WORK_HIGH_MS),
        )
        self.shared.made_runs += 2 + value.steps
        self.writer.call(Source.LONG_RUN_CALLS, StartInvoked(op_id, state.number, state.app_kind, FLOW, label, form, now_ns()))
        match form:
            case SendForm.UNKEYED:
                outcome: CallOutcome = await self.app.start(self.program.flow, value)
            case SendForm.KEYED:
                outcome = await self.app.start_keyed(self.program.flow, value, key=perennial.Once.forever(label))
                state.keyed.append(KeyedStart(label, value))
        self.record(state, op_id, op_id, outcome, None)
        if isinstance(outcome, perennial.Started):
            state.open_flows.append((outcome.run, label))

    async def signal(self, state: CallerState) -> None:
        run, label = state.rng.choice(state.open_flows)
        op_id, signal_id = self.shared.op_id(), state.key()
        run_id = run.id.to_text()
        self.writer.call(Source.LONG_RUN_CALLS, SignalInvoked(op_id, state.number, state.app_kind, run_id, signal_id, now_ns()))
        outcome = await self.app.signal(run, HcSignal(signal_id=signal_id), match_key=label)
        self.record(state, op_id, op_id, outcome, run_id)

    async def repeat(self, state: CallerState) -> None:
        first_op, maybe, signal_target = state.unknown.pop(state.rng.randrange(len(state.unknown)))
        op_id = self.shared.op_id()
        self.writer.call(Source.LONG_RUN_CALLS, RepeatInvoked(op_id, state.number, state.app_kind, first_op, now_ns()))
        match maybe:
            case perennial.MaybeSent():
                outcome: CallOutcome = await self.app.repeat(maybe)
            case perennial.MaybeKeyedSent():
                outcome = await self.app.repeat(maybe)
            case perennial.MaybeStarted():
                outcome = await self.app.repeat(maybe)
            case perennial.MaybeKeyedStarted():
                outcome = await self.app.repeat(maybe)
            case perennial.MaybeSignaled():
                outcome = await self.app.repeat(maybe)
        self.record(state, op_id, first_op, outcome, signal_target)

    async def again(self, state: CallerState) -> None:
        """The same keyed call again, with the same key and the same input."""
        op_id = self.shared.op_id()
        match state.rng.choice(state.keyed):
            case KeyedSend(key=key, task=task, value=effect_in):
                self.writer.call(Source.LONG_RUN_CALLS, SendInvoked(op_id, state.number, state.app_kind, task.name, key, SendForm.KEYED, now_ns()))
                outcome: CallOutcome = await self.app.send_keyed(task, effect_in, key=perennial.Once.forever(key))
            case KeyedStart(label=label, value=flow_in):
                self.writer.call(Source.LONG_RUN_CALLS, StartInvoked(op_id, state.number, state.app_kind, FLOW, label, SendForm.KEYED, now_ns()))
                outcome = await self.app.start_keyed(self.program.flow, flow_in, key=perennial.Once.forever(label))
        self.record(state, op_id, op_id, outcome, None)

    async def one(self, state: CallerState, operation: str) -> None:
        """One operation; an operation that cannot run now is an unkeyed send."""
        match operation:
            case 'send_keyed':
                await self.send(state, SendForm.KEYED)
            case 'start':
                await self.start(state, SendForm.UNKEYED)
            case 'start_keyed':
                await self.start(state, SendForm.KEYED)
            case 'signal' if state.open_flows:
                await self.signal(state)
            case 'repeat' if state.unknown:
                await self.repeat(state)
            case 'again' if state.keyed:
                await self.again(state)
            case _:
                await self.send(state, SendForm.UNKEYED)

    async def run(self, state: CallerState, stop_at_ns: int, max_runs: int) -> None:
        """Calls until the faulted phase ends or the callers made `max_runs` runs (counted at the invoke: a call that may
        make runs counts them, so the bound holds also when an answer is lost)."""
        low, high = bounds.CALLER_PAUSE_LOW.total_seconds(), bounds.CALLER_PAUSE_HIGH.total_seconds()
        while now_ns() < stop_at_ns and self.shared.made_runs < max_runs:
            await self.one(state, _pick(state.rng, OPERATIONS))
            await asyncio.sleep(state.rng.uniform(low, high))


def caller_states(seed: int, count: int) -> list[CallerState]:
    """The state of each caller: even callers use the repairing app, odd callers the surfacing one."""
    return [
        CallerState(number, CallerApp.REPAIRING if number % 2 == 0 else CallerApp.SURFACING, random.Random(f'{seed}-caller-{number}'))
        for number in range(count)
    ]
