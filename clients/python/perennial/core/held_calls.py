"""Calls in a caller transaction: the answers that hold a call, `HeldCall.parse`, and `app.held_answer`.

A call in a caller transaction gives one of three answers: the call written in the transaction (an unkeyed send, send
batch or rerun on the Perennial database: `...OnCommit`), the call held on the Perennial database, or the call queued in
the outbox of an app database (both: `...Held`). A held call names its verb and the definition of its runs; each
verb has its own held call and its own answer. The verb of the answer is checked against the verb of the call, and
a run ref is made from the definition that the call names (a typed call checks that the definition is its own).
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import typing
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any, Final, Literal, NoReturn, Protocol, assert_never, cast

import perennial._core as _core
from perennial._catalog import wire_ops as wo
from perennial._outcomes import (
    AlreadyRerun,
    AlreadySent,
    AlreadyStarted,
    BatchSent,
    BatchSentOnCommit,
    BatchStarted,
    BatchStartedOnCommit,
    CallNotCommitted,
    CallNotCommittedYet,
    CallNotYetApplied,
    Err,
    HeldCall,
    HeldRerun,
    HeldKeyedRerun,
    HeldSend,
    HeldBatchSend,
    HeldKeyedBatchSend,
    HeldKeyedSend,
    HeldSignal,
    HeldSignalOrStart,
    HeldStart,
    HeldBatchStart,
    HeldKeyedBatchStart,
    HeldKeyedStart,
    KeyConflict,
    KeyedBatchSent,
    KeyedBatchStarted,
    NotRead,
    Ok,
    Rerun,
    RerunHeld,
    RerunOnCommit,
    SendBatchHeld,
    SendHeld,
    Sent,
    SentOnCommit,
    SignalHeld,
    SignalOrStartHeld,
    Signaled,
    SignaledOpenRun,
    StartBatchHeld,
    StartHeld,
    Started,
    StartedOnCommit,
    StartedWithSignal,
)
from perennial._reasons import (
    CallName,
    DeployError,
    PerennialDefect,
    InvalidCall,
    OutcomeUnknowable,
    Reason,
    TransientError,
)
from perennial._runs import (
    AnyRunRef,
    AnyTaskRunRef,
    AnyWorkflowRunRef,
    DurableRunRef,
    GraphRunRef,
    SignalAwaitingReply,
    SignalSent,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
)
from perennial.core.codec import extract_signal_reply_type
from perennial.core.outcome_map import (
    FailedWriteOutcome,
    NotWrittenOutcome,
    WriteVerb,
    caller_refusal,
    failed_write,
    maybe_written,
    not_read,
    not_written,
)
from perennial.core.refusals import (
    CallAgainWire,
    KeyConflictWire,
    LostWriteWire,
    ReadsTheStateWire,
    UnmappedReasonWire,
    ScheduleNameTakenWire,
    WireRefusal,
    decode_refusal,
)
from perennial.core.text_refusal import stored_text_refusal
from perennial.core.wire_sends import (
    _build_signal_obj,
    _signal_delivery_from_wire,
    _signal_from_wire_ans,
    keyed_sent,
    keyed_started,
    unkeyed_sent,
    unkeyed_started,
)

if TYPE_CHECKING:
    from perennial._codes import ParseHeldCallInvalid
    from perennial._definitions import Signal, Task, WorkflowDefinition


type HeldAppliedAnswer = (
    Sent[AnyRunRef]
    | AlreadySent[AnyRunRef]
    | BatchSent[AnyRunRef]
    | KeyedBatchSent[AnyRunRef]
    | Rerun[AnyRunRef]
    | AlreadyRerun[AnyRunRef]
    | Started[AnyRunRef]
    | AlreadyStarted[AnyRunRef]
    | BatchStarted[AnyRunRef]
    | KeyedBatchStarted[AnyRunRef]
    | Signaled
    | StartedWithSignal[AnyRunRef]
    | SignaledOpenRun[AnyRunRef]
)
"""The answer of a held call after Perennial applied it: one answer type per verb."""

type HeldCallAnswer = (
    HeldAppliedAnswer
    | FailedWriteOutcome[Reason]
    | NotRead[Reason]
    | CallNotCommittedYet
    | CallNotYetApplied
    | CallNotCommitted
)
"""What `app.held_answer` gives: the applied answer, the refusal that the apply stored, or a state before the apply."""


class _HeldCallWire(Protocol):
    """The `call` member of a generated held answer: its text, its verb and the definition of its runs. Each answer
    of the catalog has a class of its own for it; all of them have these three members."""

    @property
    def text(self) -> str: ...

    @property
    def verb(self) -> object: ...

    @property
    def definition(self) -> object: ...


class HeldVerb(Enum):
    """The verb of a held call, as the core names it. One held call type and one answer type for each."""

    TASK_SEND = 'TASK_SEND'
    TASK_SEND_KEYED = 'TASK_SEND_KEYED'
    TASK_SEND_BATCH = 'TASK_SEND_BATCH'
    TASK_SEND_BATCH_KEYED = 'TASK_SEND_BATCH_KEYED'
    TASK_RERUN = 'TASK_RERUN'
    TASK_RERUN_KEYED = 'TASK_RERUN_KEYED'
    WORKFLOW_START = 'WORKFLOW_START'
    WORKFLOW_START_KEYED = 'WORKFLOW_START_KEYED'
    WORKFLOW_START_BATCH = 'WORKFLOW_START_BATCH'
    WORKFLOW_START_BATCH_KEYED = 'WORKFLOW_START_BATCH_KEYED'
    WORKFLOW_RERUN = 'WORKFLOW_RERUN'
    WORKFLOW_RERUN_KEYED = 'WORKFLOW_RERUN_KEYED'
    SIGNAL = 'SIGNAL'
    SIGNAL_OR_START = 'SIGNAL_OR_START'


_CONFLICT_VERBS: frozenset[HeldVerb] = frozenset(
    {
        HeldVerb.TASK_SEND_KEYED,
        HeldVerb.TASK_RERUN_KEYED,
        HeldVerb.WORKFLOW_START_KEYED,
        HeldVerb.WORKFLOW_RERUN_KEYED,
    }
)

_RUNLESS_VERBS: frozenset[HeldVerb] = frozenset({HeldVerb.SIGNAL})
"""The verbs whose outcome names no run of its own: a held signal names the run that it signals."""

_WRITE_VERB: dict[HeldVerb, WriteVerb] = {
    HeldVerb.TASK_SEND: WriteVerb.SEND,
    HeldVerb.TASK_SEND_KEYED: WriteVerb.KEYED_SEND,
    HeldVerb.TASK_SEND_BATCH: WriteVerb.SEND_BATCH,
    HeldVerb.TASK_SEND_BATCH_KEYED: WriteVerb.KEYED_SEND_BATCH,
    HeldVerb.TASK_RERUN: WriteVerb.RERUN,
    HeldVerb.TASK_RERUN_KEYED: WriteVerb.KEYED_RERUN,
    HeldVerb.WORKFLOW_START: WriteVerb.START,
    HeldVerb.WORKFLOW_START_KEYED: WriteVerb.KEYED_START,
    HeldVerb.WORKFLOW_START_BATCH: WriteVerb.START_BATCH,
    HeldVerb.WORKFLOW_START_BATCH_KEYED: WriteVerb.KEYED_START_BATCH,
    HeldVerb.WORKFLOW_RERUN: WriteVerb.RERUN,
    HeldVerb.WORKFLOW_RERUN_KEYED: WriteVerb.KEYED_RERUN,
    HeldVerb.SIGNAL: WriteVerb.SIGNAL,
    HeldVerb.SIGNAL_OR_START: WriteVerb.SIGNAL_OR_START,
}

_HELD_CALL_CLASS: dict[HeldVerb, type[HeldCall]] = {
    HeldVerb.TASK_SEND: HeldSend,
    HeldVerb.TASK_SEND_KEYED: HeldKeyedSend,
    HeldVerb.TASK_SEND_BATCH: HeldBatchSend,
    HeldVerb.TASK_SEND_BATCH_KEYED: HeldKeyedBatchSend,
    HeldVerb.TASK_RERUN: HeldRerun,
    HeldVerb.TASK_RERUN_KEYED: HeldKeyedRerun,
    HeldVerb.WORKFLOW_START: HeldStart,
    HeldVerb.WORKFLOW_START_KEYED: HeldKeyedStart,
    HeldVerb.WORKFLOW_START_BATCH: HeldBatchStart,
    HeldVerb.WORKFLOW_START_BATCH_KEYED: HeldKeyedBatchStart,
    HeldVerb.WORKFLOW_RERUN: HeldRerun,
    HeldVerb.WORKFLOW_RERUN_KEYED: HeldKeyedRerun,
    HeldVerb.SIGNAL: HeldSignal,
    HeldVerb.SIGNAL_OR_START: HeldSignalOrStart,
}


@dataclass(frozen=True, slots=True)
class TaskRunsOf:
    """The runs of the held call are runs of this task."""

    task_name: str


@dataclass(frozen=True, slots=True)
class WorkflowRunsOf:
    """The runs of the held call are runs of this version of this workflow, of this form."""

    workflow_name: str
    version: int
    form: Literal['GRAPH', 'DURABLE_FUNCTION']


@dataclass(frozen=True, slots=True)
class SignalTargetRunsOf:
    """The held call is a signal: it makes no run and records no definition of the run that it signals."""


@dataclass(frozen=True, slots=True)
class TaskByIdRunsOf:
    """The held call is a task rerun of an id-only ref: the relay locates the source task by id."""


@dataclass(frozen=True, slots=True)
class WorkflowByIdRunsOf:
    """The held call is a workflow rerun of an id-only ref: `form` comes from the ref's type and the relay locates by id."""

    form: Literal['GRAPH', 'DURABLE_FUNCTION']


type RunsOf = TaskRunsOf | WorkflowRunsOf | SignalTargetRunsOf | TaskByIdRunsOf | WorkflowByIdRunsOf


@dataclass(frozen=True, slots=True)
class HeldCallFacts:
    """What the `call` member of a held answer says: the text to store, the verb and the definition of the runs."""

    text: str
    verb: HeldVerb
    runs_of: RunsOf


# SAFETY: `member` is a generated wire class of the catalog (`...Verb<Name>`, `...Definition<Name>`, `...Form<Name>`); the function reads only its class name and refuses a name without the marker.
def _wire_suffix(member: object, marker: str, subject: str) -> str:
    """The part of the class name of a generated wire member after `marker`: the name of its variant."""
    name = type(member).__name__
    _, found, suffix = name.rpartition(marker)
    if not found or not suffix:
        raise PerennialDefect(subject, f'the wire class {name} has no {marker} variant name')
    return suffix


# The held verb of each name of a wire class suffix: `TASK_SEND` is `...VerbTaskSend`.
_VERB_BY_SUFFIX: Final[Mapping[str, HeldVerb]] = {
    ''.join(part.capitalize() for part in verb.value.split('_')): verb for verb in HeldVerb
}


def _verb_name_of_suffix(suffix: str) -> str:
    """The name of a held verb in the form of `HeldVerb`, for a suffix that names no verb: `TaskTeleport` is
    `TASK_TELEPORT`. Only the text of a defect uses it."""
    return ''.join(f'_{letter}' if index > 0 and 'A' <= letter <= 'Z' else letter for index, letter in enumerate(suffix)).upper()


# SAFETY: `verb` is the generated wire class of a held verb (`...Verb<Name>`); `_wire_suffix` reads its name and `_VERB_BY_SUFFIX` refuses a name that this client does not know.
def _verb_of_wire(verb: object, subject: str) -> HeldVerb:
    suffix = _wire_suffix(verb, 'Verb', subject)
    found = _VERB_BY_SUFFIX.get(suffix)
    if found is None:
        raise PerennialDefect(
            subject, f'the core named the held verb {_verb_name_of_suffix(suffix)}, which this client does not know'
        )
    return found


# SAFETY: `definition` is a generated wire class `...Definition<Task|Workflow|SignalTarget>`: the variant name that `_wire_suffix` reads says which fields it has (`task_name`; `workflow_name`, `version` and `form`; none), and the catalog has no common type for them.
def _runs_of_wire(definition: Any, subject: str) -> RunsOf:
    match _wire_suffix(definition, 'Definition', subject):
        case 'Task':
            return TaskRunsOf(definition.task_name)
        case 'Workflow':
            match _wire_suffix(definition.form, 'Form', subject):
                case 'Graph':
                    form: Literal['GRAPH', 'DURABLE_FUNCTION'] = 'GRAPH'
                case 'DurableFunction':
                    form = 'DURABLE_FUNCTION'
                case other:
                    raise PerennialDefect(subject, f'the core named the workflow form {other}, which this client does not know')
            return WorkflowRunsOf(definition.workflow_name, definition.version, form)
        case 'SignalTarget':
            return SignalTargetRunsOf()
        case 'TaskById':
            return TaskByIdRunsOf()
        case 'WorkflowById':
            match _wire_suffix(definition.form, 'Form', subject):
                case 'Graph':
                    form_by_id: Literal['GRAPH', 'DURABLE_FUNCTION'] = 'GRAPH'
                case 'DurableFunction':
                    form_by_id = 'DURABLE_FUNCTION'
                case other:
                    raise PerennialDefect(subject, f'the core named the workflow form {other}, which this client does not know')
            return WorkflowByIdRunsOf(form_by_id)
        case other:
            raise PerennialDefect(subject, f'the core named the definition {other}, which this client does not know')


def held_facts(call: _HeldCallWire, subject: str) -> HeldCallFacts:
    """The facts of the `call` member of a held answer (`text`, `verb`, `definition`)."""
    return HeldCallFacts(call.text, _verb_of_wire(call.verb, subject), _runs_of_wire(call.definition, subject))


def _expect_verb(facts: HeldCallFacts, expected: HeldVerb, subject: str) -> None:
    if facts.verb is not expected:
        raise PerennialDefect(subject, f'the call is a {expected.value}, and the core held it as {facts.verb.value}')


def _expect_task(facts: HeldCallFacts, task_name: str, subject: str) -> None:
    match facts.runs_of:
        case TaskRunsOf(task_name=name) if name == task_name:
            return
        case TaskRunsOf() | WorkflowRunsOf() | SignalTargetRunsOf() | TaskByIdRunsOf() | WorkflowByIdRunsOf():
            raise PerennialDefect(subject, f'the call is of task {task_name!r}, and the core held runs of {facts.runs_of}')
        case _:
            assert_never(facts.runs_of)


def _expect_workflow(facts: HeldCallFacts, workflow: WorkflowDefinition, subject: str) -> None:
    from perennial._definitions import Graph

    form = 'GRAPH' if isinstance(workflow, Graph) else 'DURABLE_FUNCTION'
    match facts.runs_of:
        case WorkflowRunsOf(workflow_name=name, version=version, form=held_form) if (
            name == workflow.name and version == workflow.version and held_form == form
        ):
            return
        case TaskRunsOf() | WorkflowRunsOf() | SignalTargetRunsOf() | TaskByIdRunsOf() | WorkflowByIdRunsOf():
            raise PerennialDefect(
                subject,
                f'the call is of workflow {workflow.name!r} version {workflow.version} ({form}), '
                f'and the core held runs of {facts.runs_of}',
            )
        case _:
            assert_never(facts.runs_of)


def _expect_signal_target(facts: HeldCallFacts, subject: str) -> None:
    match facts.runs_of:
        case SignalTargetRunsOf():
            return
        case TaskRunsOf() | WorkflowRunsOf() | TaskByIdRunsOf() | WorkflowByIdRunsOf():
            raise PerennialDefect(subject, f'the call is a signal, and the core held runs of {facts.runs_of}')
        case _:
            assert_never(facts.runs_of)


def _no_ref(run: uuid.UUID) -> NoReturn:
    raise PerennialDefect('held_answer', f'a held signal makes no run ref (asked for {run})')


type _LocatedForm = (
    wo.CallAnswerAnsAppliedOutcomeWorkflowRerunAppliedForm | wo.CallAnswerAnsAppliedOutcomeWorkflowRerunKeyReplayedForm
)
"""The form of the source run of an applied workflow rerun."""


def _verbs_that_make(outcome: wo.CallAnswerAnsAppliedOutcome) -> frozenset[HeldVerb]:
    """The verbs whose apply makes `outcome`. Only a keyed verb replays the run of its key."""
    match outcome:
        case wo.CallAnswerAnsAppliedOutcomeTaskSent():
            return frozenset({HeldVerb.TASK_SEND, HeldVerb.TASK_SEND_KEYED})
        case wo.CallAnswerAnsAppliedOutcomeTaskKeyReplayed():
            return frozenset({HeldVerb.TASK_SEND_KEYED, HeldVerb.TASK_RERUN_KEYED})
        case wo.CallAnswerAnsAppliedOutcomeTaskBatchApplied():
            return frozenset({HeldVerb.TASK_SEND_BATCH, HeldVerb.TASK_SEND_BATCH_KEYED})
        case wo.CallAnswerAnsAppliedOutcomeTaskRerunApplied():
            return frozenset({HeldVerb.TASK_RERUN, HeldVerb.TASK_RERUN_KEYED})
        case wo.CallAnswerAnsAppliedOutcomeWorkflowStarted():
            return frozenset({HeldVerb.WORKFLOW_START, HeldVerb.WORKFLOW_START_KEYED})
        case wo.CallAnswerAnsAppliedOutcomeWorkflowKeyReplayed():
            return frozenset({HeldVerb.WORKFLOW_START_KEYED})
        case wo.CallAnswerAnsAppliedOutcomeWorkflowBatchApplied():
            return frozenset({HeldVerb.WORKFLOW_START_BATCH, HeldVerb.WORKFLOW_START_BATCH_KEYED})
        case wo.CallAnswerAnsAppliedOutcomeWorkflowRerunApplied():
            return frozenset({HeldVerb.WORKFLOW_RERUN, HeldVerb.WORKFLOW_RERUN_KEYED})
        case wo.CallAnswerAnsAppliedOutcomeWorkflowRerunKeyReplayed():
            return frozenset({HeldVerb.WORKFLOW_RERUN_KEYED})
        case wo.CallAnswerAnsAppliedOutcomeSignalSent():
            return frozenset({HeldVerb.SIGNAL})
        case wo.CallAnswerAnsAppliedOutcomeRunStartedWithSignal() | wo.CallAnswerAnsAppliedOutcomeSignaledOpenRun():
            return frozenset({HeldVerb.SIGNAL_OR_START})
        case _:
            assert_never(outcome)


@dataclass(frozen=True, slots=True)
class HeldApply:
    """How the apply of one held call is read: `applied` for the outcome that the apply made, `refused` for the
    refusal that the apply stored. `make_ref` makes the ref of a run of the call; `pre_assigned` are the runs that the
    held call named before it was applied (empty for a call read back from a text); `reply_type` is the reply type of
    the signal of a signal or signal-or-start."""

    verb: HeldVerb
    make_ref: Callable[[uuid.UUID], AnyRunRef]
    pre_assigned: tuple[uuid.UUID, ...]
    # SAFETY: `reply_type` is the reply type of a signal, a Python type expression that the standard library has no type for (`typing.Never` for a call with no reply); the reply decoders read it by `get_origin` and `get_args`.
    reply_type: object
    # SAFETY: `form_ref` makes a run ref of a located workflow form from the core's applied answer (`None`: the call keeps `make_ref`).
    form_ref: Callable[[uuid.UUID, Literal['GRAPH', 'DURABLE_FUNCTION']], AnyRunRef] | None = None

    def applied(self, outcome: wo.CallAnswerAnsAppliedOutcome) -> HeldAppliedAnswer:
        """The answer of the verb for the outcome that the apply made. An outcome of another verb is a defect."""
        if self.verb not in _verbs_that_make(outcome):
            raise PerennialDefect(
                'held_answer', f'the core gave {type(outcome).__name__}, which no apply of {self.verb.value} makes'
            )
        match outcome:
            case wo.CallAnswerAnsAppliedOutcomeTaskSent(run=run):
                return Sent(self.make_ref(run))
            case wo.CallAnswerAnsAppliedOutcomeTaskKeyReplayed(run=run):
                ref = self.make_ref(run)
                return AlreadyRerun(ref) if self.verb is HeldVerb.TASK_RERUN_KEYED else AlreadySent(ref)
            case wo.CallAnswerAnsAppliedOutcomeTaskBatchApplied(items=items):
                if self.verb is HeldVerb.TASK_SEND_BATCH_KEYED:
                    return KeyedBatchSent(
                        tuple(keyed_sent(self.make_ref(item.run), replayed=item.replayed) for item in items)
                    )
                return BatchSent(
                    tuple(unkeyed_sent(self.make_ref(item.run), replayed=item.replayed) for item in items)
                )
            case wo.CallAnswerAnsAppliedOutcomeTaskRerunApplied(run=run):
                return Rerun(self.make_ref(run))
            case wo.CallAnswerAnsAppliedOutcomeWorkflowStarted(run=run):
                return Started(self.make_ref(run))
            case wo.CallAnswerAnsAppliedOutcomeWorkflowKeyReplayed(run=run):
                return AlreadyStarted(self.make_ref(run))
            case wo.CallAnswerAnsAppliedOutcomeWorkflowBatchApplied(items=items):
                if self.verb is HeldVerb.WORKFLOW_START_BATCH_KEYED:
                    return KeyedBatchStarted(
                        tuple(keyed_started(self.make_ref(item.run), replayed=item.replayed) for item in items)
                    )
                return BatchStarted(
                    tuple(unkeyed_started(self.make_ref(item.run), replayed=item.replayed) for item in items)
                )
            case wo.CallAnswerAnsAppliedOutcomeWorkflowRerunApplied(run=run, form=form):
                return Rerun(self._located_form_ref(run, form))
            case wo.CallAnswerAnsAppliedOutcomeWorkflowRerunKeyReplayed(run=run, form=form):
                return AlreadyRerun(self._located_form_ref(run, form))
            case wo.CallAnswerAnsAppliedOutcomeSignalSent(receiver=receiver, answer=answer):
                return Signaled(_signal_from_wire_ans(answer, WorkflowRunId._from_uuid(receiver.run), self.reply_type))
            case wo.CallAnswerAnsAppliedOutcomeRunStartedWithSignal():
                return StartedWithSignal(self.make_ref(outcome.run.run), self._signal_of_the_start(outcome))
            case wo.CallAnswerAnsAppliedOutcomeSignaledOpenRun(run=run, answer=answer):
                sent = _signal_from_wire_ans(answer, WorkflowRunId._from_uuid(run.run), self.reply_type)
                return SignaledOpenRun(self.make_ref(run.run), sent)
            case _:
                assert_never(outcome)

    def _signal_of_the_start(
        self, started: wo.CallAnswerAnsAppliedOutcomeRunStartedWithSignal
    ) -> SignalSent | SignalAwaitingReply[Any]:
        """The signal that the start of a signal-or-start carried."""
        return _build_signal_obj(
            WorkflowRunId._from_uuid(started.run.run),
            _signal_delivery_from_wire(started.delivery),
            started.buffered,
            started.signal_seq,
            self.reply_type,
            started.sent.receiver.retention_class_id,
            started.sent.dedup_digest,
        )

    def _located_form_ref(self, run: uuid.UUID, form: _LocatedForm) -> AnyRunRef:
        """The ref of a rerun: of the form that the relay located, for a call that has a maker for it."""
        if self.form_ref is None:
            return self.make_ref(run)
        match form:
            case wo.CallAnswerAnsAppliedOutcomeWorkflowRerunAppliedFormGraph():
                return self.form_ref(run, 'GRAPH')
            case wo.CallAnswerAnsAppliedOutcomeWorkflowRerunAppliedFormDurableFunction():
                return self.form_ref(run, 'DURABLE_FUNCTION')
            case _:
                assert_never(form)

    def refused(self, refusal: WireRefusal) -> FailedWriteOutcome[Reason]:
        """The answer of the verb for the refusal that the apply stored: its `Not...`, a `KeyConflict`, or the
        `Maybe...` of a record that retention swept."""
        write_verb = _WRITE_VERB[self.verb]
        match refusal:
            case OutcomeUnknowable() as unknowable:
                return self._maybe(write_verb, unknowable)
            case KeyConflictWire() as conflict:
                if self.verb not in _CONFLICT_VERBS:
                    raise PerennialDefect('held_answer', f'the apply of {self.verb.value} answered a key conflict')
                return KeyConflict(self.make_ref(conflict.existing._uuid))
            case Reason() | ScheduleNameTakenWire() | LostWriteWire() | CallAgainWire() | ReadsTheStateWire() | UnmappedReasonWire():
                return failed_write(refusal, write_verb, decoder=lambda r: r)
            case _:
                assert_never(refusal)

    def _maybe(self, write_verb: WriteVerb, unknowable: OutcomeUnknowable) -> FailedWriteOutcome[Reason]:
        """The `Maybe...` of an apply whose record retention swept. It has no text form: nothing is there to repeat."""
        if self.verb in _RUNLESS_VERBS:
            return maybe_written(write_verb, unknowable, runs=(), text=None, lost_decoder=None, decoder=lambda r: r)
        ids = tuple(run._uuid for run in unknowable.run_ids) or self.pre_assigned
        if not ids:
            raise PerennialDefect('held_answer', f'a Maybe answer of {self.verb.value} names no run')
        return maybe_written(write_verb, unknowable, runs=tuple(self.make_ref(run) for run in ids), text=None, lost_decoder=None, decoder=lambda r: r)


def held_call_of(verb: HeldVerb, text: str, apply: HeldApply) -> HeldCall:
    """The held call type of `verb`."""
    return _HELD_CALL_CLASS[verb](text, apply)


# --- HeldCall.parse


def _task_ref_made(run: uuid.UUID, task_name: str, definition: Task[Any, Any, Any] | None) -> TaskRunRef[Any, Any, Any]:
    return TaskRunRef[Any, Any, Any](TaskRunId._from_uuid(run), task_name, definition)


def _workflow_ref_made(
    run: uuid.UUID, name: str, version: int, form: Literal['GRAPH', 'DURABLE_FUNCTION'], definition: WorkflowDefinition | None
) -> DurableRunRef[Any, Any, Any] | GraphRunRef[Any, Any]:
    run_id = WorkflowRunId._from_uuid(run)
    match form:
        case 'GRAPH':
            return GraphRunRef[Any, Any](run_id, name, version, definition)
        case 'DURABLE_FUNCTION':
            return DurableRunRef[Any, Any, Any](run_id, name, version, definition)
        case _:
            assert_never(form)


def _workflow_ref_of_id(run: uuid.UUID, form: Literal['GRAPH', 'DURABLE_FUNCTION']) -> AnyWorkflowRunRef:
    """The ref of a run of the form `form` that names no workflow."""
    run_id = WorkflowRunId._from_uuid(run)
    match form:
        case 'GRAPH':
            return GraphRunRef.of_id(run_id)
        case 'DURABLE_FUNCTION':
            return DurableRunRef.of_id(run_id)
        case _:
            assert_never(form)


def _encoded_ref_maker(
    facts: (
        _core.DeferredTaskFacts
        | _core.DeferredWorkflowFacts
        | _core.DeferredSignalFacts
        | _core.DeferredTaskByIdFacts
        | _core.DeferredWorkflowByIdFacts
    ),
) -> Callable[[uuid.UUID], AnyRunRef]:
    match facts['kind']:
        case 'TASK':
            task_name = facts['task_name']
            return lambda run: _task_ref_made(run, task_name, None)
        case 'WORKFLOW':
            name, version, form = facts['workflow_name'], facts['version'], facts['form']
            return lambda run: _workflow_ref_made(run, name, version, form, None)
        case 'SIGNAL_TARGET':
            return _no_ref
        case 'TASK_BY_ID':
            return lambda run: TaskRunRef.of_id(TaskRunId._from_uuid(run))
        case 'WORKFLOW_BY_ID':
            form_by_id = facts['form']
            return lambda run: _workflow_ref_of_id(run, form_by_id)
        case _:
            assert_never(facts['kind'])


def id_of_held_call_text(text: str) -> uuid.UUID:
    """The id that the text of a held call holds. The core wrote or read the text, so a text that does not read is a
    defect."""
    try:
        return _core.held_call_id(text)
    except ValueError as err:
        raise PerennialDefect('HeldCall.id', f'the text of a held call does not read: {err}') from None


def parse_held_call_text(text: str) -> Ok[Any] | Err[InvalidCall[ParseHeldCallInvalid]]:
    """`HeldCall.parse`: the held call of the verb that the text names, with refs that carry the definition
    that the text records. A text that is no held call text is the `InvalidCall`."""
    try:
        facts = _core.parse_deferred_call(text)
    except ValueError as err:
        return Err(stored_text_refusal(err))
    try:
        verb = HeldVerb(facts['verb'])
    except ValueError:
        raise PerennialDefect('HeldCall.parse', f'the core named the held verb {facts["verb"]}') from None
    apply = HeldApply(verb, _encoded_ref_maker(facts), (), typing.Never)
    return Ok(held_call_of(verb, text, apply))


# --- Calls in a caller transaction


def _single_run(runs: tuple[uuid.UUID, ...], verb: HeldVerb) -> uuid.UUID:
    if len(runs) != 1:
        raise PerennialDefect(verb.value, f'the core held the call with {len(runs)} pre-assigned runs, not one')
    return runs[0]


def _many_runs(runs: tuple[uuid.UUID, ...], verb: HeldVerb) -> tuple[uuid.UUID, ...]:
    if not runs:
        raise PerennialDefect(verb.value, 'the core held a batch with no pre-assigned run')
    return runs


def _task_apply(task: Task[Any, Any, Any], verb: HeldVerb, runs: tuple[uuid.UUID, ...]) -> HeldApply:
    return HeldApply(verb, lambda run: task.ref(TaskRunId._from_uuid(run)), runs, typing.Never)


# SAFETY: `reply_type` is the reply type of a signal, a Python type expression that the standard library has no type for (`typing.Never` for a call with no reply); `HeldApply` hands it to the reply decoders.
def _workflow_apply(workflow: WorkflowDefinition, verb: HeldVerb, runs: tuple[uuid.UUID, ...], reply_type: object) -> HeldApply:
    return HeldApply(verb, lambda run: workflow.ref(WorkflowRunId._from_uuid(run)), runs, reply_type)


def _held_task_call(call: _HeldCallWire, task_name: str, expected: HeldVerb, subject: str) -> HeldCallFacts:
    facts = held_facts(call, subject)
    _expect_verb(facts, expected, subject)
    _expect_task(facts, task_name, subject)
    return facts


def _held_workflow_call(call: _HeldCallWire, workflow: WorkflowDefinition, expected: HeldVerb, subject: str) -> HeldCallFacts:
    facts = held_facts(call, subject)
    _expect_verb(facts, expected, subject)
    _expect_workflow(facts, workflow, subject)
    return facts


# SAFETY: `answer` is the generated wire answer of a call in a caller transaction, of any class of its catalog; the message reads only its class name.
def _impossible(subject: str, answer: object) -> PerennialDefect:
    return PerennialDefect(subject, f'the core gave {type(answer).__name__}, which is no answer of this call')


def _held_send(
    task: Task[Any, Any, Any], verb: HeldVerb, call: _HeldCallWire, runs: tuple[uuid.UUID, ...]
) -> SendHeld[AnyTaskRunRef, HeldCall]:
    facts = _held_task_call(call, task.name, verb, 'send')
    run = _single_run(runs, verb)
    return SendHeld(task.ref(TaskRunId._from_uuid(run)), held_call_of(verb, facts.text, _task_apply(task, verb, runs)))


def decode_send_in_caller_reply(
    answered: bool, meta: bytes, values: bytes, task: Task[Any, Any, Any], *, keyed: bool
) -> NotWrittenOutcome[Reason] | SentOnCommit[AnyTaskRunRef] | SendHeld[AnyTaskRunRef, HeldCall]:
    """The sends of `tx.now` and `tx.after_commit`: `SentOnCommit` for an unkeyed send on the Perennial database, `SendHeld`
    otherwise."""
    if not answered:
        return not_written(WriteVerb.SEND, caller_refusal(decode_refusal(meta), 'send'), lambda r: r)
    verb = HeldVerb.TASK_SEND_KEYED if keyed else HeldVerb.TASK_SEND
    ans = wo.decode_send_task_in_caller_answer(meta, values)
    match ans:
        case wo.SendTaskInCallerAnsQueued(call=call, runs=runs):
            return _held_send(task, verb, call, runs)
        case wo.SendTaskInCallerAnsEngine(outcome=outcome):
            match outcome:
                case wo.SendTaskInCallerAnsEngineOutcomeDeferred(call=call, runs=runs):
                    return _held_send(task, verb, call, runs)
                case wo.SendTaskInCallerAnsEngineOutcomeWritten(
                    outcome=wo.SendTaskInCallerAnsEngineOutcomeWrittenOutcomeSent(run=run)
                ) if not keyed:
                    return SentOnCommit(task.ref(TaskRunId._from_uuid(run)))
                case wo.SendTaskInCallerAnsEngineOutcomeWritten(
                    outcome=wo.SendTaskInCallerAnsEngineOutcomeWrittenOutcomeSent()
                    | wo.SendTaskInCallerAnsEngineOutcomeWrittenOutcomeReplayed()
                ):
                    # The core holds a keyed send, and no send in a caller transaction is a repeat.
                    raise _impossible('send', outcome)
                case _:
                    assert_never(outcome)
        case _:
            assert_never(ans)


def _held_send_batch(
    task: Task[Any, Any, Any], verb: HeldVerb, call: _HeldCallWire, runs: tuple[uuid.UUID, ...]
) -> SendBatchHeld[AnyTaskRunRef, HeldCall]:
    facts = _held_task_call(call, task.name, verb, 'send_batch')
    refs = tuple(task.ref(TaskRunId._from_uuid(run)) for run in _many_runs(runs, verb))
    return SendBatchHeld(refs, held_call_of(verb, facts.text, _task_apply(task, verb, runs)))


def decode_send_batch_in_caller_reply(
    answered: bool, meta: bytes, values: bytes, task: Task[Any, Any, Any], *, keyed: bool
) -> NotWrittenOutcome[Reason] | BatchSentOnCommit[AnyTaskRunRef] | SendBatchHeld[AnyTaskRunRef, HeldCall]:
    """The send batches of `tx.now` and `tx.after_commit`: `BatchSentOnCommit` for an unkeyed batch on the Perennial database,
    `SendBatchHeld` otherwise."""
    if not answered:
        return not_written(WriteVerb.SEND_BATCH, caller_refusal(decode_refusal(meta), 'send_batch'), lambda r: r)
    verb = HeldVerb.TASK_SEND_BATCH_KEYED if keyed else HeldVerb.TASK_SEND_BATCH
    ans = wo.decode_send_task_batch_in_caller_answer(meta, values)
    match ans:
        case wo.SendTaskBatchInCallerAnsQueued(call=call, runs=runs):
            return _held_send_batch(task, verb, call, runs)
        case wo.SendTaskBatchInCallerAnsEngine(outcome=outcome):
            match outcome:
                case wo.SendTaskBatchInCallerAnsEngineOutcomeDeferred(call=call, runs=runs):
                    return _held_send_batch(task, verb, call, runs)
                case wo.SendTaskBatchInCallerAnsEngineOutcomeWritten(answer=answer) if not keyed:
                    return BatchSentOnCommit(tuple(task.ref(TaskRunId._from_uuid(item.run)) for item in answer.items))
                case wo.SendTaskBatchInCallerAnsEngineOutcomeWritten():
                    # The core holds a keyed batch.
                    raise _impossible('send_batch', outcome)
                case _:
                    assert_never(outcome)
        case _:
            assert_never(ans)


def _held_start(
    workflow: WorkflowDefinition, verb: HeldVerb, call: _HeldCallWire, runs: tuple[uuid.UUID, ...]
) -> StartHeld[AnyWorkflowRunRef, HeldCall]:
    facts = _held_workflow_call(call, workflow, verb, 'start')
    run = _single_run(runs, verb)
    held = held_call_of(verb, facts.text, _workflow_apply(workflow, verb, runs, typing.Never))
    return StartHeld(workflow.ref(WorkflowRunId._from_uuid(run)), held)


def decode_start_in_caller_reply(
    answered: bool, meta: bytes, values: bytes, workflow: WorkflowDefinition, *, keyed: bool
) -> NotWrittenOutcome[Reason] | StartedOnCommit[AnyWorkflowRunRef] | StartHeld[AnyWorkflowRunRef, HeldCall]:
    """The starts of `tx.now` and `tx.after_commit`: `StartedOnCommit` for an unkeyed start on the Perennial database,
    `StartHeld` otherwise."""
    if not answered:
        return not_written(WriteVerb.START, caller_refusal(decode_refusal(meta), 'start'), lambda r: r)
    verb = HeldVerb.WORKFLOW_START_KEYED if keyed else HeldVerb.WORKFLOW_START
    ans = wo.decode_start_workflow_in_caller_answer(meta, values)
    match ans:
        case wo.StartWorkflowInCallerAnsWritten(start=start) if not keyed:
            return StartedOnCommit(workflow.ref(WorkflowRunId._from_uuid(start.run)))
        case wo.StartWorkflowInCallerAnsWritten():
            # The core holds a keyed start.
            raise _impossible('start', ans)
        case wo.StartWorkflowInCallerAnsSameDatabase(call=call, runs=runs):
            return _held_start(workflow, verb, call, runs)
        case wo.StartWorkflowInCallerAnsAppOutbox(call=call, runs=runs):
            return _held_start(workflow, verb, call, runs)
        case _:
            assert_never(ans)


def _held_start_batch(
    workflow: WorkflowDefinition, verb: HeldVerb, call: _HeldCallWire, runs: tuple[uuid.UUID, ...]
) -> StartBatchHeld[AnyWorkflowRunRef, HeldCall]:
    facts = _held_workflow_call(call, workflow, verb, 'start_batch')
    refs = tuple(workflow.ref(WorkflowRunId._from_uuid(run)) for run in _many_runs(runs, verb))
    return StartBatchHeld(refs, held_call_of(verb, facts.text, _workflow_apply(workflow, verb, runs, typing.Never)))


def decode_start_batch_in_caller_reply(
    answered: bool, meta: bytes, values: bytes, workflow: WorkflowDefinition, *, keyed: bool
) -> NotWrittenOutcome[Reason] | BatchStartedOnCommit[AnyWorkflowRunRef] | StartBatchHeld[AnyWorkflowRunRef, HeldCall]:
    """The start batches of `tx.now` and `tx.after_commit`: `BatchStartedOnCommit` for an unkeyed batch on the Perennial
    database, `StartBatchHeld` otherwise."""
    if not answered:
        return not_written(WriteVerb.START_BATCH, caller_refusal(decode_refusal(meta), 'start_batch'), lambda r: r)
    verb = HeldVerb.WORKFLOW_START_BATCH_KEYED if keyed else HeldVerb.WORKFLOW_START_BATCH
    ans = wo.decode_start_workflow_batch_in_caller_answer(meta, values)
    match ans:
        case wo.StartWorkflowBatchInCallerAnsWritten(starts=starts) if not keyed:
            return BatchStartedOnCommit(tuple(workflow.ref(WorkflowRunId._from_uuid(start.run)) for start in starts))
        case wo.StartWorkflowBatchInCallerAnsWritten():
            # The core holds a keyed batch.
            raise _impossible('start_batch', ans)
        case wo.StartWorkflowBatchInCallerAnsSameDatabase(call=call, runs=runs):
            return _held_start_batch(workflow, verb, call, runs)
        case wo.StartWorkflowBatchInCallerAnsAppOutbox(call=call, runs=runs):
            return _held_start_batch(workflow, verb, call, runs)
        case _:
            assert_never(ans)


def _held_signal(call: _HeldCallWire, payload: Signal[Any]) -> SignalHeld:
    facts = held_facts(call, 'signal')
    _expect_verb(facts, HeldVerb.SIGNAL, 'signal')
    _expect_signal_target(facts, 'signal')
    apply = HeldApply(HeldVerb.SIGNAL, _no_ref, (), extract_signal_reply_type(type(payload)))
    # SAFETY: `held_call_of` makes the class of its verb, which `_HELD_CALL_CLASS` names `HeldSignal` for `SIGNAL`.
    return SignalHeld(cast('HeldSignal[SignalSent]', held_call_of(HeldVerb.SIGNAL, facts.text, apply)))


def decode_signal_in_caller_reply(
    answered: bool, meta: bytes, values: bytes, run: AnyWorkflowRunRef, payload: Signal[Any]
) -> NotWrittenOutcome[Reason] | SignalHeld:
    """`tx.after_commit.signal`: `SignalHeld`."""
    if not answered:
        return not_written(WriteVerb.SIGNAL, caller_refusal(decode_refusal(meta), 'signal'), lambda r: r)
    ans = wo.decode_signal_workflow_in_caller_answer(meta, values)
    match ans:
        case wo.SignalWorkflowInCallerAnsHeld(call=call):
            return _held_signal(call, payload)
        case wo.SignalWorkflowInCallerAnsOutboxed(call=call):
            return _held_signal(call, payload)
        case _:
            assert_never(ans)


def _held_signal_or_start(
    workflow: WorkflowDefinition, payload: Signal[Any], call: _HeldCallWire, runs: tuple[uuid.UUID, ...]
) -> SignalOrStartHeld[AnyWorkflowRunRef]:
    verb = HeldVerb.SIGNAL_OR_START
    facts = _held_workflow_call(call, workflow, verb, 'signal_or_start')
    run = _single_run(runs, verb)
    apply = _workflow_apply(workflow, verb, runs, extract_signal_reply_type(type(payload)))
    # SAFETY: `held_call_of` makes the class of its verb, which `_HELD_CALL_CLASS` names `HeldSignalOrStart` for `SIGNAL_OR_START`.
    deferred = cast('HeldSignalOrStart[AnyWorkflowRunRef, SignalSent]', held_call_of(verb, facts.text, apply))
    return SignalOrStartHeld(workflow.ref(WorkflowRunId._from_uuid(run)), deferred)


def decode_signal_or_start_in_caller_reply(
    answered: bool, meta: bytes, values: bytes, workflow: WorkflowDefinition, payload: Signal[Any]
) -> NotWrittenOutcome[Reason] | SignalOrStartHeld[AnyWorkflowRunRef]:
    """`tx.after_commit.signal_or_start`: `SignalOrStartHeld`."""
    if not answered:
        return not_written(WriteVerb.SIGNAL_OR_START, caller_refusal(decode_refusal(meta), 'signal_or_start'), lambda r: r)
    ans = wo.decode_signal_or_start_workflow_in_caller_answer(meta, values)
    match ans:
        case wo.SignalOrStartWorkflowInCallerAnsSameDatabase(call=call, runs=runs):
            return _held_signal_or_start(workflow, payload, call, runs)
        case wo.SignalOrStartWorkflowInCallerAnsAppOutbox(call=call, runs=runs):
            return _held_signal_or_start(workflow, payload, call, runs)
        case _:
            assert_never(ans)


def decode_rerun_in_caller_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    source: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef,
    *,
    keyed: bool,
) -> NotWrittenOutcome[Reason] | RerunOnCommit[AnyRunRef] | RerunHeld[AnyRunRef, HeldCall]:
    """The reruns of `tx.now` and `tx.after_commit`: `RerunOnCommit` for an unkeyed rerun on the Perennial database, `RerunHeld`
    otherwise."""
    if not answered:
        return not_written(WriteVerb.RERUN, caller_refusal(decode_refusal(meta), 'rerun'), lambda r: r)
    if isinstance(source, TaskRunRef):
        return _decode_task_rerun_in_caller(meta, values, source, keyed)
    return _decode_workflow_rerun_in_caller(meta, values, source, keyed)


def _rerun_task_ref_maker(source: TaskRunRef[Any, Any, Any], facts: HeldCallFacts) -> Callable[[uuid.UUID], AnyTaskRunRef]:
    """The refs of the runs of a task rerun: of the task that the core recorded. A source made from an id has no name,
    so it takes the recorded one when present or stays id-only (`NOT_KNOWN`); a source with a name must be a run of the
    recorded task."""
    match facts.runs_of:
        case TaskRunsOf(task_name=name) if source._task_name in (None, '', name):
            definition = source._definition
            return lambda made: _task_ref_made(made, name, definition)
        case TaskByIdRunsOf() if source._task_name is None:
            return lambda made: TaskRunRef.of_id(TaskRunId._from_uuid(made))
        case TaskRunsOf() | WorkflowRunsOf() | SignalTargetRunsOf() | TaskByIdRunsOf() | WorkflowByIdRunsOf():
            raise PerennialDefect(
                'rerun', f'the source is a run of task {source.task_name!r}, and the core held runs of {facts.runs_of}'
            )
        case _:
            assert_never(facts.runs_of)


def _rerun_workflow_form_ref_maker(
    source: AnyWorkflowRunRef, facts: HeldCallFacts
) -> Callable[[uuid.UUID, Literal['GRAPH', 'DURABLE_FUNCTION']], AnyRunRef] | None:
    """The applied answer's refs of a workflow rerun: the form is the located source run's form from the answer; the name
    and version stay those of the recorded facts (id-only for a ref made from an id)."""
    definition = source._definition
    match facts.runs_of:
        case WorkflowRunsOf(workflow_name=name, version=version):
            return lambda made, form: _workflow_ref_made(made, name, version, form, definition)
        case WorkflowByIdRunsOf():
            return _workflow_ref_of_id
        case TaskRunsOf() | SignalTargetRunsOf() | TaskByIdRunsOf():
            return None


def _rerun_workflow_ref_maker(source: AnyWorkflowRunRef, facts: HeldCallFacts) -> Callable[[uuid.UUID], AnyWorkflowRunRef]:
    """The refs of the runs of a workflow rerun: of the workflow version and form that the core recorded. A source made
    from an id has no name, so it takes the recorded facts when present or stays id-only (`NOT_KNOWN`) with its form; a
    source with a name must be a run of the recorded workflow and form. The version is not compared: a run keeps its
    workflow when it moves to another version, and a ref made by a newer definition names the newer version."""
    source_form: Literal['GRAPH', 'DURABLE_FUNCTION'] = 'GRAPH' if isinstance(source, GraphRunRef) else 'DURABLE_FUNCTION'
    match facts.runs_of:
        case WorkflowRunsOf(workflow_name=name, version=version, form=form) if (
            source._workflow_name in (None, '') or (source._workflow_name, source_form) == (name, form)
        ):
            definition = source._definition
            return lambda made: _workflow_ref_made(made, name, version, form, definition)
        case WorkflowByIdRunsOf(form=form) if source._workflow_name is None and source_form == form:
            return lambda made: _workflow_ref_of_id(made, form)
        case TaskRunsOf() | WorkflowRunsOf() | SignalTargetRunsOf() | TaskByIdRunsOf() | WorkflowByIdRunsOf():
            raise PerennialDefect(
                'rerun',
                f'the source is a run of {source.workflow_name!r} ({source_form}), '
                f'and the core held runs of {facts.runs_of}',
            )
        case _:
            assert_never(facts.runs_of)


def _held_task_rerun(
    source: TaskRunRef[Any, Any, Any], verb: HeldVerb, call: _HeldCallWire, runs: tuple[uuid.UUID, ...]
) -> RerunHeld[AnyRunRef, HeldCall]:
    facts = held_facts(call, 'rerun')
    _expect_verb(facts, verb, 'rerun')
    make_ref = _rerun_task_ref_maker(source, facts)
    run = _single_run(runs, verb)
    return RerunHeld(make_ref(run), held_call_of(verb, facts.text, HeldApply(verb, make_ref, runs, typing.Never)))


def _written_task_rerun(source: TaskRunRef[Any, Any, Any], call: _HeldCallWire, run: uuid.UUID) -> RerunOnCommit[AnyRunRef]:
    facts = held_facts(call, 'rerun')
    _expect_verb(facts, HeldVerb.TASK_RERUN, 'rerun')
    return RerunOnCommit(_rerun_task_ref_maker(source, facts)(run))


def _decode_task_rerun_in_caller(
    meta: bytes, values: bytes, source: TaskRunRef[Any, Any, Any], keyed: bool
) -> RerunOnCommit[AnyRunRef] | RerunHeld[AnyRunRef, HeldCall]:
    verb = HeldVerb.TASK_RERUN_KEYED if keyed else HeldVerb.TASK_RERUN
    ans = wo.decode_rerun_task_run_in_caller_answer(meta, values)
    match ans:
        case wo.RerunTaskRunInCallerAnsQueued(call=call, runs=runs):
            return _held_task_rerun(source, verb, call, runs)
        case wo.RerunTaskRunInCallerAnsEngine(outcome=outcome):
            match outcome:
                case wo.RerunTaskRunInCallerAnsEngineOutcomeDeferred(call=call, runs=runs):
                    return _held_task_rerun(source, verb, call, runs)
                case wo.RerunTaskRunInCallerAnsEngineOutcomeWritten(
                    outcome=wo.RerunTaskRunInCallerAnsEngineOutcomeWrittenOutcomeSent(run=run), call=call
                ) if not keyed:
                    return _written_task_rerun(source, call, run)
                case wo.RerunTaskRunInCallerAnsEngineOutcomeWritten(
                    outcome=wo.RerunTaskRunInCallerAnsEngineOutcomeWrittenOutcomeSent()
                    | wo.RerunTaskRunInCallerAnsEngineOutcomeWrittenOutcomeReplayed()
                ):
                    # The core holds a keyed rerun, and no rerun in a caller transaction is a repeat.
                    raise _impossible('rerun', outcome)
                case _:
                    assert_never(outcome)
        case _:
            assert_never(ans)


def _held_workflow_rerun(
    source: AnyWorkflowRunRef, verb: HeldVerb, call: _HeldCallWire, runs: tuple[uuid.UUID, ...]
) -> RerunHeld[AnyRunRef, HeldCall]:
    facts = held_facts(call, 'rerun')
    _expect_verb(facts, verb, 'rerun')
    make_ref = _rerun_workflow_ref_maker(source, facts)
    form_ref = _rerun_workflow_form_ref_maker(source, facts)
    run = _single_run(runs, verb)
    return RerunHeld(
        make_ref(run),
        held_call_of(verb, facts.text, HeldApply(verb, make_ref, runs, typing.Never, form_ref=form_ref)),
    )


def _written_workflow_rerun(source: AnyWorkflowRunRef, call: _HeldCallWire, run: uuid.UUID) -> RerunOnCommit[AnyRunRef]:
    facts = held_facts(call, 'rerun')
    _expect_verb(facts, HeldVerb.WORKFLOW_RERUN, 'rerun')
    return RerunOnCommit(_rerun_workflow_ref_maker(source, facts)(run))


def _decode_workflow_rerun_in_caller(
    meta: bytes, values: bytes, source: AnyWorkflowRunRef, keyed: bool
) -> RerunOnCommit[AnyRunRef] | RerunHeld[AnyRunRef, HeldCall]:
    verb = HeldVerb.WORKFLOW_RERUN_KEYED if keyed else HeldVerb.WORKFLOW_RERUN
    ans = wo.decode_rerun_workflow_run_in_caller_answer(meta, values)
    match ans:
        case wo.RerunWorkflowRunInCallerAnsHeld(call=call, runs=runs):
            return _held_workflow_rerun(source, verb, call, runs)
        case wo.RerunWorkflowRunInCallerAnsDeferred(call=call, runs=runs):
            return _held_workflow_rerun(source, verb, call, runs)
        case wo.RerunWorkflowRunInCallerAnsWritten(run=run, call=call) if not keyed:
            return _written_workflow_rerun(source, call, run)
        case wo.RerunWorkflowRunInCallerAnsWritten():
            # The core holds a keyed rerun.
            raise _impossible('rerun', ans)
        case _:
            assert_never(ans)


# --- held_answer


def _refuses_the_read(refusal: WireRefusal) -> bool:
    """Whether `refusal` refuses the read of `app.held_answer` itself, and not the held call that it reads."""
    match refusal:
        case TransientError() | DeployError() | InvalidCall():
            return True
        case Reason() | KeyConflictWire() | ScheduleNameTakenWire() | LostWriteWire() | CallAgainWire() | ReadsTheStateWire() | UnmappedReasonWire():
            return False
        case _:
            assert_never(refusal)


def decode_call_answer_reply(answered: bool, meta: bytes, values: bytes, call: HeldCall) -> HeldCallAnswer:
    """`app.held_answer`: a pending answer, the answer of the verb of `call`, or `NotRead` when the call itself was
    refused (transient, deployment or an invalid text). A refusal that the apply stored is read by the verb."""
    if not answered:
        refusal = decode_refusal(meta)
        if _refuses_the_read(refusal):
            return not_read(refusal, CallName.HELD_ANSWER, lambda r: r)
        return call._decoder.refused(refusal)
    ans = wo.decode_call_answer_answer(meta, values)
    match ans:
        case wo.CallAnswerAnsNotCommittedYet():
            return CallNotCommittedYet()
        case wo.CallAnswerAnsNotYetApplied():
            return CallNotYetApplied()
        case wo.CallAnswerAnsNotCommitted():
            return CallNotCommitted()
        case wo.CallAnswerAnsApplied(outcome=outcome):
            return call._decoder.applied(outcome)
        case _:
            assert_never(ans)
