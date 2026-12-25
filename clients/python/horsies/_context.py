"""horsies public API, Python client: wait members, the graph builder and the end-hook inputs.

The attempt, the output writer and the workflow context (async and blocking) are written by
tools/gen_context_calls.py in horsies/_context_calls.py from the spec stubs; this module gives them their public home.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Literal, Never, cast, final, overload
from uuid import UUID

from horsies._definitions import (
    Deadline,
    DurableFunction,
    EndHook,
    Graph,
    PublishedValue,
    Queue,
    Signal,
    Task,
)
from horsies._outcomes import (
    Eighth,
    Fifth,
    First,
    Fourth,
    Second,
    Seventh,
    Sixth,
    Third,
    DurableEndChange,
    GraphChildNodeOutcome,
    GraphEndChange,
    NodeOutcome,
    NotCompleted,
    PublishedChange,
    ChildOutcome,
    ReplyChange,
    StateChange,
    StepOutcome,
    TaskEndChange,
)
from horsies._reasons import ChildStepReleased, EndJoinNotMet, HorsiesDefect
from horsies._other_members import OtherMembers as OtherMembers
from horsies._runs import (
    AnyRunRef,
    AnyWorkflowRunRef,
    ChangeToken,
    DurableRunRef,
    GraphRunRef,
    Origin,
    RunEndKind,
    SignalAwaitingReply,
    StepEndKind,
    TaskRunRef,
    WorkflowRunId,
    workflow_form_of,
)
from horsies.core.codec import NodeBindingPlaceholder
from horsies.core.end_kind import step_end_kind_of
from horsies.core.graph import GraphBuildState
from horsies.core.graph_mistake import GraphBuildMistake, GraphBuildMistakeCode

_ANSWER_BY_POSITION: tuple[type[Any], ...] = (First, Second, Third, Fourth, Fifth, Sixth, Seventh, Eighth)
"""The wait_first answer class of each member position (0 to 7)."""


type NumberedAnswer = (
    First[object]
    | Second[object]
    | Third[object]
    | Fourth[object]
    | Fifth[object]
    | Sixth[object]
    | Seventh[object]
    | Eighth[object]
)


# SAFETY: the answer of a wait member has the type of that member; the numbered class only holds it.
def numbered_answer(index: int, answer: object) -> NumberedAnswer:
    """`First(answer)` for member 0, `Second(answer)` for member 1, and so on up to `Eighth`."""
    if not 0 <= index < len(_ANSWER_BY_POSITION):
        raise HorsiesDefect('ctx.wait_first', f'the core named the member {index}, and a wait has 1 to 8 members')
    return _ANSWER_BY_POSITION[index](answer)


class ChildAtParentEnd(Enum):
    """What a started child run does when its parent ends."""

    CANCEL = 'CANCEL'
    KEEP_RUNNING = 'KEEP_RUNNING'


# --- Wait members, signals, and the end request


class WaitMember[A]:
    """One member of a durable wait (`wait_first`). `A` is the answer when this member comes first."""

    def _answer(self) -> A:
        raise HorsiesDefect('WaitMember._answer', 'type-check marker only')


class WaitAllMember[A](WaitMember[A]):
    """A member that `wait_all` also takes (`Pending` or a `ChangeOf` member)."""


class SignalArrival[A](WaitMember[A]):
    """The arrival of a signal, or of the end request."""

    __slots__ = ('_signal_cls', '_match_key', '_is_end_request')
    _signal_cls: type[object] | None
    _match_key: str | None
    _is_end_request: bool

    def __init__(
        self,
        *,
        signal_cls: type[object] | None,
        match_key: str | None,
        is_end_request: bool,
    ) -> None:
        self._signal_cls = signal_cls
        self._match_key = match_key
        self._is_end_request = is_end_request


class _ChangeMember[A](WaitAllMember[A]):
    """Wait member built by `ChangeOf.*`."""

    __slots__ = (
        '_kind',
        '_is_workflow',
        '_run_uuid',
        '_def_name',
        '_form',
        '_value_type',
        '_error_map',
        '_return_encoded',
        '_after',
        '_sent',
        '_published_name',
    )
    _kind: Literal['END', 'STATE', 'PUBLISHED', 'REPLY']
    _is_workflow: bool
    _run_uuid: UUID
    _def_name: str | None
    _form: Literal['GRAPH', 'DURABLE_FUNCTION']
    _value_type: object
    _error_map: Mapping[str, type]
    _return_encoded: bool
    _after: ChangeToken | None
    _sent: SignalAwaitingReply[Any] | None
    _published_name: str | None

    def __init__(
        self,
        *,
        kind: Literal['END', 'STATE', 'PUBLISHED', 'REPLY'],
        is_workflow: bool,
        run_uuid: UUID,
        def_name: str | None = None,
        form: Literal['GRAPH', 'DURABLE_FUNCTION'] = 'DURABLE_FUNCTION',
        # SAFETY: a type expression of the author (class, generic alias, union); the decoder that reads it checks it.
        value_type: object = object,
        error_map: Mapping[str, type] | None = None,
        return_encoded: bool = False,
        after: ChangeToken | None = None,
        sent: SignalAwaitingReply[Any] | None = None,
        published_name: str | None = None,
    ) -> None:
        self._kind = kind
        self._is_workflow = is_workflow
        self._run_uuid = run_uuid
        # The definition that the ref of the member names; `None` for a ref that was made from an id alone.
        self._def_name = def_name
        # The form that the type of a workflow run ref names; a member on a task run does not read it.
        self._form = form
        self._value_type = value_type
        self._error_map = error_map if error_map is not None else {}
        self._return_encoded = return_encoded
        self._after = after
        self._sent = sent
        self._published_name = published_name


@final
class SignalReceived[S]:
    """A signal that a wait took. Reply with `ctx.reply(it, value)` when the signal has a reply type."""

    __match_args__ = ('payload', 'match_key', 'sent_at')
    __slots__ = ('_payload', '_match_key', '_sent_at', '_signal_seq', '_raw_payload', '_dedup_digest')
    _payload: S
    _match_key: str | None
    _sent_at: datetime
    _signal_seq: int
    _raw_payload: bytes
    _dedup_digest: UUID | None

    def __init__(
        self,
        *,
        payload: S,
        match_key: str | None,
        sent_at: datetime,
        signal_seq: int = 0,
        raw_payload: bytes = b'',
        dedup_digest: UUID | None = None,
    ) -> None:
        self._payload = payload
        self._match_key = match_key
        self._sent_at = sent_at
        self._signal_seq = signal_seq
        self._raw_payload = raw_payload
        self._dedup_digest = dedup_digest

    @property
    def payload(self) -> S:
        return self._payload

    @property
    def match_key(self) -> str | None:
        return self._match_key

    @property
    def sent_at(self) -> datetime:
        return self._sent_at

    def __repr__(self) -> str:
        return f'SignalReceived(payload={self._payload!r}, match_key={self._match_key!r}, sent_at={self._sent_at!r})'


@final
class EndRunCancelled:
    """What a durable body returns to end cancelled after an end request (`END_REQUEST_ACCEPTED_BY_CODE`). Made only
    by `EndRequested.end_run_cancelled()`."""

    __slots__ = ('_command_id',)
    _command_id: UUID

    def __init__(self, *, _command_id: UUID) -> None:
        self._command_id = _command_id


@final
class EndRequested:
    """A wait took the end request of the run. Still open at `window_ends_at`, the run ends cancelled."""

    __slots__ = ('_requested_at', '_window_ends_at', '_reason', '_command_id')
    _requested_at: datetime
    _window_ends_at: datetime
    _reason: str
    _command_id: UUID

    def __init__(self, *, requested_at: datetime, window_ends_at: datetime, reason: str, command_id: UUID) -> None:
        self._requested_at = requested_at
        self._window_ends_at = window_ends_at
        self._reason = reason
        self._command_id = command_id

    @staticmethod
    def _create(*, requested_at: datetime, window_ends_at: datetime, reason: str, command_id: UUID) -> EndRequested:
        return EndRequested(
            requested_at=requested_at, window_ends_at=window_ends_at, reason=reason, command_id=command_id
        )

    @property
    def requested_at(self) -> datetime:
        return self._requested_at

    @property
    def window_ends_at(self) -> datetime:
        return self._window_ends_at

    @property
    def reason(self) -> str:
        return self._reason

    def end_run_cancelled(self) -> EndRunCancelled:
        return EndRunCancelled(_command_id=self._command_id)

    def __repr__(self) -> str:
        return f'EndRequested(requested_at={self._requested_at!r}, window_ends_at={self._window_ends_at!r}, reason={self._reason!r})'


@final
class TimeReached:
    """The `until` bound of a durable wait came first."""

    __slots__ = ('_reached_at',)
    _reached_at: datetime

    def __init__(self, *, reached_at: datetime) -> None:
        self._reached_at = reached_at

    @property
    def reached_at(self) -> datetime:
        return self._reached_at

    def __repr__(self) -> str:
        return f'TimeReached(reached_at={self._reached_at!r})'


@final
class NewSegment:
    """What a durable body returns to go on in a fresh segment with the same run id (`ctx.new_segment`)."""

    __slots__ = ('_carry', '_target_version')
    _carry: bytes
    _target_version: int

    def __init__(self, *, _carry: bytes, _target_version: int) -> None:
        self._carry = _carry
        self._target_version = _target_version


class Pending[A](WaitAllMember[A]):
    """A started step that is not waited for yet; pass it to `wait_first`, `wait_all`, `wait_all_list` or `stop_steps`.
    """

    __slots__ = ('_step_seq', '_kind', '_task_run_id', '_child_workflow_run_id', '_ok_type', '_error_map', '_refused_start')
    _step_seq: int
    _kind: str
    _task_run_id: UUID | None
    _child_workflow_run_id: UUID | None
    _ok_type: object
    _error_map: Mapping[str, type]
    _refused_start: object | None

    def __init__(
        self,
        *,
        step_seq: int,
        kind: str,
        task_run_id: UUID | None,
        child_workflow_run_id: UUID | None,
        # SAFETY: a type expression of the author (class, generic alias, union); the decoder that reads it checks it.
        ok_type: object,
        error_map: Mapping[str, type],
        # SAFETY: a failed outcome or a declared error (any class) of a child that was refused at its start; the ledger reads only its identity.
        refused_start: object | None = None,
    ) -> None:
        self._step_seq = step_seq
        self._kind = kind
        self._task_run_id = task_run_id
        self._child_workflow_run_id = child_workflow_run_id
        self._ok_type = ok_type
        self._error_map = error_map
        self._refused_start = refused_start


@final
class StepItem[In]:
    """One item of `ctx.start_steps`: an input with the options of `ctx.start_step` (`end_hooks` 0 to 8)."""

    __slots__ = ('_input', '_deadline', '_priority', '_end_hooks')
    _input: In
    _deadline: Deadline | None
    _priority: int | None
    _end_hooks: tuple[EndHook, ...]

    def __init__(
        self,
        input: In,
        *,
        deadline: Deadline | None = None,
        priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> None:
        self._input = input
        self._deadline = deadline
        self._priority = priority
        self._end_hooks = tuple(end_hooks)


@final
class ChildPending[A, R](Pending[A]):
    """A started child workflow run that is not waited for yet; `run` is the child's typed run ref. Pass it to
    `wait_first`, `wait_all`, `wait_all_list` or `stop_steps`.
    """

    __slots__ = ('_run',)
    _run: R

    def __init__(
        self,
        *,
        run: R,
        step_seq: int,
        kind: str,
        task_run_id: UUID | None,
        child_workflow_run_id: UUID | None,
        # SAFETY: a type expression of the author (class, generic alias, union); the decoder that reads it checks it.
        ok_type: object,
        error_map: Mapping[str, type],
        # SAFETY: a failed outcome or a declared error (any class) of a child that was refused at its start; the ledger reads only its identity.
        refused_start: object | None = None,
    ) -> None:
        super().__init__(
            step_seq=step_seq,
            kind=kind,
            task_run_id=task_run_id,
            child_workflow_run_id=child_workflow_run_id,
            ok_type=ok_type,
            error_map=error_map,
            refused_start=refused_start,
        )
        self._run = run

    @property
    def run(self) -> R:
        return self._run


@final
class ChangeOf:
    """Wait members that observe another run inside `wait_first` and `wait_all`."""

    @overload
    @staticmethod
    def end[In, T, E](run: TaskRunRef[In, T, E]) -> WaitAllMember[TaskEndChange[T, E]]: ...
    @overload
    @staticmethod
    def end[In, T, E](run: DurableRunRef[In, T, E]) -> WaitAllMember[DurableEndChange[T, E]]: ...
    @overload
    @staticmethod
    def end[In, T](run: GraphRunRef[In, T]) -> WaitAllMember[GraphEndChange[T]]: ...
    @staticmethod
    def end(run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef) -> WaitAllMember[Any]:
        defn = run._definition
        ok_tp = getattr(defn, '_ok_type', object) if defn is not None else object
        err_map: Mapping[str, type] = getattr(defn, '_error_map', {}) if defn is not None else {}
        if isinstance(run, TaskRunRef):
            return _ChangeMember(
                kind='END',
                is_workflow=False,
                run_uuid=run.id._uuid,
                def_name=run._task_name,
                value_type=ok_tp,
                error_map=err_map,
                return_encoded=defn is None,
            )
        return _ChangeMember(
            kind='END',
            is_workflow=True,
            run_uuid=run.id._uuid,
            def_name=run._workflow_name,
            form=workflow_form_of(run),
            value_type=ok_tp,
            error_map=err_map,
            return_encoded=defn is None,
        )

    @staticmethod
    def state(run: AnyWorkflowRunRef, after: ChangeToken | None = None) -> WaitAllMember[StateChange]:
        """The state of a workflow run (no `after`: the current state at once; a token: a newer state). A task run has
        no state wait: wait for its end or a published value."""
        return _ChangeMember(
            kind='STATE',
            is_workflow=True,
            run_uuid=run.id._uuid,
            def_name=run._workflow_name,
            form=workflow_form_of(run),
            after=after,
        )

    @staticmethod
    def published[V](
        run: AnyRunRef, published: PublishedValue[V], after: ChangeToken | None = None
    ) -> WaitAllMember[PublishedChange[V]]:
        if isinstance(run, TaskRunRef):
            return _ChangeMember(
                kind='PUBLISHED',
                is_workflow=False,
                run_uuid=run.id._uuid,
                def_name=run._task_name,
                value_type=published._value_type,
                after=after,
                published_name=published.name,
            )
        return _ChangeMember(
            kind='PUBLISHED',
            is_workflow=True,
            run_uuid=run.id._uuid,
            def_name=run._workflow_name,
            form=workflow_form_of(run),
            value_type=published._value_type,
            after=after,
            published_name=published.name,
        )

    @staticmethod
    def reply[R](sent: SignalAwaitingReply[R]) -> WaitAllMember[ReplyChange[R]]:
        return _ChangeMember(
            kind='REPLY',
            is_workflow=True,
            run_uuid=sent.run._uuid,
            value_type=sent._reply_type_hint,
            sent=sent,
        )


# --- Graphs


class Node:
    """A graph node; as a join member it needs this node to complete."""

    __slots__ = ('_id', '_step_seq', '_builder_id')
    _id: str
    _step_seq: int
    _builder_id: int

    def __init__(self, node_id: str, step_seq: int, builder_id: int) -> None:
        self._id = node_id
        self._step_seq = step_seq
        self._builder_id = builder_id

    @property
    def id(self) -> str:
        return self._id

    def ended(self) -> Ended:
        """A join member that holds when this node ends with any outcome."""
        return Ended(self)


@final
class Ended:
    """A join member that holds when a node ends with any outcome (`node.ended()`)."""

    __slots__ = ('_node',)
    _node: Node

    def __init__(self, node: Node) -> None:
        self._node = node


type JoinMember = Node | Ended | Join


@final
class WorkNode[T, E](Node):
    """A graph node that runs a task or a durable function."""

    __slots__ = ()

    def value(self) -> T:
        """Stands for the output of the node inside the input of a later node (it must complete; elsewhere a defect)."""
        # SAFETY: a placeholder; the core binds the stored value of the node (type `T`) before the task runs.
        return cast('T', NodeBindingPlaceholder(kind='NODE_VALUE', builder_id=self._builder_id, node_id=self._id))

    def outcome(self) -> NodeOutcome[T, E]:
        """Stands for the outcome of the node inside the input of a later node."""
        # SAFETY: a placeholder; the core binds the stored outcome of the node (`NodeOutcome[T, E]`) before the task runs.
        return cast(
            'NodeOutcome[T, E]',
            NodeBindingPlaceholder(kind='NODE_OUTCOME', builder_id=self._builder_id, node_id=self._id),
        )


@final
class GraphChildNode[T](Node):
    """A graph node that runs a child graph: its outcome adds `NotCompleted(EndJoinNotMet)`."""

    __slots__ = ()

    def value(self) -> T:
        """Stands for the output of the node inside the input of a later node (the node must complete; elsewhere a defect).
        """
        # SAFETY: a placeholder; the core binds the stored value of the child node (type `T`) before the task runs.
        return cast('T', NodeBindingPlaceholder(kind='NODE_VALUE', builder_id=self._builder_id, node_id=self._id))

    def outcome(self) -> GraphChildNodeOutcome[T]:
        """Stands for the outcome of the node inside the input of a later node."""
        # SAFETY: a placeholder; the core binds the stored outcome of the node (`GraphChildNodeOutcome[T]`) at the run.
        return cast(
            'GraphChildNodeOutcome[T]',
            NodeBindingPlaceholder(kind='NODE_OUTCOME', builder_id=self._builder_id, node_id=self._id),
        )


@final
class SignalWaitNode[S](Node):
    """A graph node that waits for a signal with no reply. If `until` passes first, the node fails
    (`SIGNAL_WAIT_TIMED_OUT`), the nodes that read its value are skipped, and `.ended()` joins go on.
    """

    __slots__ = ()

    def value(self) -> S:
        """Stands for the signal inside the input of a later node (the node must complete; elsewhere a defect)."""
        # SAFETY: a placeholder; the core binds the stored signal payload (type `S`) before the task runs.
        return cast('S', NodeBindingPlaceholder(kind='NODE_VALUE', builder_id=self._builder_id, node_id=self._id))

    def outcome(self) -> NodeOutcome[S, Never]:
        """Stands for the outcome of the node inside the input of a later node."""
        # SAFETY: a placeholder; the core binds the stored outcome of the node (`NodeOutcome[S, Never]`) before the task runs.
        return cast(
            'NodeOutcome[S, Never]',
            NodeBindingPlaceholder(kind='NODE_OUTCOME', builder_id=self._builder_id, node_id=self._id),
        )


@final
class SleepNode(Node):
    """A graph node that waits for a length (from the time it is ready) or a time."""

    __slots__ = ()

    def outcome(self) -> NodeOutcome[None, Never]:
        """Stands for the outcome of the node inside the input of a later node."""
        # SAFETY: a placeholder; the core binds the stored outcome of the node (`NodeOutcome[None, Never]`) before the task runs.
        return cast(
            'NodeOutcome[None, Never]',
            NodeBindingPlaceholder(kind='NODE_OUTCOME', builder_id=self._builder_id, node_id=self._id),
        )


@final
class JoinNode(Node):
    """A graph node that holds a join."""

    __slots__ = ()

    def outcome(self) -> NodeOutcome[None, Never]:
        """Stands for the outcome of the node inside the input of a later node."""
        # SAFETY: a placeholder; the core binds the stored outcome of the node (`NodeOutcome[None, Never]`) before the task runs.
        return cast(
            'NodeOutcome[None, Never]',
            NodeBindingPlaceholder(kind='NODE_OUTCOME', builder_id=self._builder_id, node_id=self._id),
        )


class Join:
    """A rule for `waits_for` and `completes_when`."""

    __slots__ = ('_members',)
    _members: tuple[JoinMember, ...]

    def __init__(self, members: tuple[JoinMember, ...]) -> None:
        self._members = members


@final
class AllOf(Join):
    """At least one member: the type refuses an empty join (`GRAPH_JOIN_WITHOUT_MEMBERS` when one is built anyway)."""

    __slots__ = ()

    def __init__(self, *members: *tuple[JoinMember, *tuple[JoinMember, ...]]) -> None:
        super().__init__(members)


@final
class AnyOf(Join):
    """At least one member: the type refuses an empty join (`GRAPH_JOIN_WITHOUT_MEMBERS` when one is built anyway)."""

    __slots__ = ()

    def __init__(self, *members: *tuple[JoinMember, *tuple[JoinMember, ...]]) -> None:
        super().__init__(members)


@final
class QuorumOf(Join):
    """Holds when at least `min_completed` members hold (`QUORUM_ABOVE_DEPENDENCY_COUNT`). At least one member, as
    `AllOf`.
    """

    __slots__ = ('_min_completed',)
    _min_completed: int

    def __init__(self, min_completed: int, *members: *tuple[JoinMember, *tuple[JoinMember, ...]]) -> None:
        super().__init__(members)
        self._min_completed = min_completed


@overload
def outcomes_of[T, E](nodes: Sequence[WorkNode[T, E]]) -> tuple[NodeOutcome[T, E], ...]:
    """Stands for the outcomes of `nodes`, in order, inside the input of a later node. The nodes are all task or durable function nodes, or all child graph nodes.
    """
@overload
def outcomes_of[T](nodes: Sequence[GraphChildNode[T]]) -> tuple[GraphChildNodeOutcome[T], ...]: ...
def outcomes_of(nodes: Sequence[WorkNode[Any, Any]] | Sequence[GraphChildNode[Any]]) -> tuple[object, ...]:
    """Stands for the outcomes of `nodes`, in order, inside the input of a later node. The nodes are all task or durable function nodes, or all child graph nodes.
    """
    builder_id = nodes[0]._builder_id if nodes else 0
    for n in nodes:
        if n._builder_id != builder_id:
            raise GraphBuildMistake(
                'outcomes_of', GraphBuildMistakeCode.NODE_OF_ANOTHER_BUILDER, 'nodes come from different GraphBuilders'
            )
    # SAFETY: a placeholder; the core binds a tuple of the stored outcomes of `nodes`, in order, before the task runs.
    return cast(
        'tuple[object, ...]',
        NodeBindingPlaceholder(
            kind='OUTCOMES_OF',
            builder_id=builder_id,
            node_ids=tuple(n.id for n in nodes),
        ),
    )


@overload
def values_of[T](nodes: Sequence[WorkNode[T, object]]) -> tuple[T, ...]:
    """Stands for the values of `nodes`, in order, inside the input of a later node. The nodes are all task or durable function nodes, or all child graph nodes.
    """
@overload
def values_of[T](nodes: Sequence[GraphChildNode[T]]) -> tuple[T, ...]: ...
def values_of(nodes: Sequence[WorkNode[Any, object]] | Sequence[GraphChildNode[Any]]) -> tuple[object, ...]:
    """Stands for the values of `nodes`, in order, inside the input of a later node. The nodes are all task or durable function nodes, or all child graph nodes.
    """
    builder_id = nodes[0]._builder_id if nodes else 0
    for n in nodes:
        if n._builder_id != builder_id:
            raise GraphBuildMistake(
                'values_of', GraphBuildMistakeCode.NODE_OF_ANOTHER_BUILDER, 'nodes come from different GraphBuilders'
            )
    # SAFETY: a placeholder; the core binds a tuple of the stored values of `nodes`, in order, before the task runs.
    return cast(
        'tuple[object, ...]',
        NodeBindingPlaceholder(
            kind='VALUES_OF',
            builder_id=builder_id,
            node_ids=tuple(n.id for n in nodes),
        ),
    )


@final
class GraphEnd[T]:
    """The end rule of a graph: its output node and its completion join."""

    __slots__ = ('_output', '_completes_when')
    _output: WorkNode[T, Any] | GraphChildNode[T] | SignalWaitNode[T]
    _completes_when: Join

    def __init__(
        self, output: WorkNode[T, Any] | GraphChildNode[T] | SignalWaitNode[T], completes_when: Join
    ) -> None:
        self._output = output
        self._completes_when = completes_when

    def _value(self) -> T:
        raise HorsiesDefect('GraphEnd._value', 'type-check marker only')


@final
class GraphBuilder:
    """Builds the nodes of one graph run from its input (up to 10,000 nodes; unique ids of 1 to 255 bytes)."""

    __slots__ = ('_state',)
    _state: GraphBuildState

    def __init__(self, state: GraphBuildState) -> None:
        self._state = state

    def task[In, T, E](
        self,
        node_id: str,
        task: Task[In, T, E],
        input: In,
        *,
        waits_for: Join | None = None,
        deadline: Deadline | None = None,
        queue: Queue | None = None,
        priority: int | None = None,
        publish_as: PublishedValue[T] | None = None,
        end_hooks: Sequence[EndHook] = (),
        among: Sequence[Task[In, T, E]] | None = None,
    ) -> WorkNode[T, E]:
        """A task node (no `waits_for`: it runs at once; a join that can no longer hold skips it).

        `among`: the tasks that this call can start, for a `task` that the builder picks at run time. The build refuses a pick
        outside the list (`NODE_DEFINITION_NOT_IN_CANDIDATES`).
        """
        seq = self._state.add_task(
            node_id,
            task,
            input,
            waits_for=waits_for,
            deadline=deadline,
            queue=queue,
            priority=priority,
            publish_as=publish_as,
            end_hooks=end_hooks,
            among=among,
        )
        return WorkNode(node_id, seq, self._state.builder_id)

    @overload
    def child[In, T, E](
        self,
        node_id: str,
        workflow: DurableFunction[In, T, E],
        input: In,
        *,
        waits_for: Join | None = None,
        deadline: timedelta | None = None,
        priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
        among: Sequence[DurableFunction[In, T, E]] | None = None,
    ) -> WorkNode[T, E]:
        """A child workflow node. `among`: as in `task`, for a `workflow` that the builder picks at run time."""

    @overload
    def child[In, T](
        self,
        node_id: str,
        workflow: Graph[In, T],
        input: In,
        *,
        waits_for: Join | None = None,
        deadline: timedelta | None = None,
        priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
        among: Sequence[Graph[In, T]] | None = None,
    ) -> GraphChildNode[T]: ...
    def child(
        self,
        node_id: str,
        workflow: DurableFunction[Any, Any, Any] | Graph[Any, Any],
        # SAFETY: the two typed overloads above tie `input` to the child's input type; the build state checks it.
        input: Any,
        *,
        waits_for: Join | None = None,
        deadline: timedelta | None = None,
        priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
        among: Sequence[DurableFunction[Any, Any, Any] | Graph[Any, Any]] | None = None,
    ) -> WorkNode[Any, Any] | GraphChildNode[Any]:
        """A child workflow node. `among`: as in `task`, for a `workflow` that the builder picks at run time."""
        seq = self._state.add_child(
            node_id, workflow, input, waits_for=waits_for, deadline=deadline, priority=priority, end_hooks=end_hooks,
            among=among
        )
        if isinstance(workflow, Graph):
            return GraphChildNode(node_id, seq, self._state.builder_id)
        return WorkNode(node_id, seq, self._state.builder_id)

    def signal_wait[S: Signal[Never]](
        self,
        node_id: str,
        signal: type[S],
        *,
        until: timedelta | datetime,
        match_key: str | None = None,
        waits_for: Join | None = None,
    ) -> SignalWaitNode[S]:
        seq = self._state.add_signal_wait(node_id, signal, until=until, match_key=match_key, waits_for=waits_for)
        return SignalWaitNode(node_id, seq, self._state.builder_id)

    def sleep(self, node_id: str, until: timedelta | datetime, *, waits_for: Join | None = None) -> SleepNode:
        seq = self._state.add_sleep(node_id, until, waits_for=waits_for)
        return SleepNode(node_id, seq, self._state.builder_id)

    def join(self, node_id: str, join: Join) -> JoinNode:
        """Names a join as a node, so several later nodes can wait for it."""
        seq = self._state.add_join(node_id, join)
        return JoinNode(node_id, seq, self._state.builder_id)

    def end[T](
        self, *, output: WorkNode[T, object] | GraphChildNode[T] | SignalWaitNode[T], completes_when: Join
    ) -> GraphEnd[T]:
        """Completes with the value of `output` when `completes_when` holds; else the run ends `NotCompleted
        (EndJoinNotMet)`. Every sink node is in `completes_when`. A sleep and a join have no value, so neither is an `output`.
        """
        self._state.set_end(output=output, completes_when=completes_when)
        return GraphEnd(output, completes_when)

    def origin(self) -> Origin:
        return self._state.origin

    def root_origin(self) -> Origin:
        return self._state.root_origin


# --- End hook inputs


@final
class RunEndHookInput[In, T, E]:
    """The input of a workflow-run end hook: the run, its input, and how it ended."""

    __slots__ = ('_run', '_input', '_end', '_end_kind', '_stored_text')
    _run: DurableRunRef[In, T, E] | GraphRunRef[In, T]
    _input: In
    _end: ChildOutcome[T, E] | NotCompleted[EndJoinNotMet]
    _end_kind: RunEndKind
    _stored_text: bytes | None

    def __init__(
        self,
        *,
        run: DurableRunRef[In, T, E] | GraphRunRef[In, T],
        input: In,
        end: ChildOutcome[T, E] | NotCompleted[EndJoinNotMet],
        end_kind: RunEndKind,
    ) -> None:
        self._run = run
        self._input = input
        self._end = end
        self._end_kind = end_kind
        self._stored_text = None

    @classmethod
    def for_check(cls, *, input: In, end: ChildOutcome[T, E] | NotCompleted[EndJoinNotMet]) -> RunEndHookInput[In, T, E]:
        """A sample for the `check_inputs` of a graph that a run end hook starts, for example
        `RunEndHookInput[Order, int, Never].for_check(input=order, end=Completed(2))`. `run` is a ref with an id of zeros and no
        workflow name. A sample is no input of a call.
        """
        ended_as = RunEndKind(step_end_kind_of(end, 'RunEndHookInput.for_check').value)
        run = DurableRunRef[In, T, E](WorkflowRunId(UUID(int=0)), None, None, None)
        return RunEndHookInput(run=run, input=input, end=end, end_kind=ended_as)

    @property
    def run(self) -> DurableRunRef[In, T, E] | GraphRunRef[In, T]:
        return self._run

    @property
    def input(self) -> In:
        return self._input

    @property
    def end(self) -> ChildOutcome[T, E] | NotCompleted[EndJoinNotMet]:
        return self._end

    @property
    def end_kind(self) -> RunEndKind:
        return self._end_kind


@final
class StepEndHookInput[In, T, E]:
    """The input of a step end hook: the workflow run, the 1-based `step`, its input, and how it ended
    (`NotCompleted(ChildStepReleased)` when the parent ended and released the child run of the step).
    """

    __slots__ = ('_run', '_step', '_input', '_end', '_end_kind', '_stored_text')
    _run: WorkflowRunId
    _step: int
    _input: In
    _end: StepOutcome[T, E] | NotCompleted[EndJoinNotMet] | NotCompleted[ChildStepReleased]
    _end_kind: StepEndKind
    _stored_text: bytes | None

    def __init__(
        self,
        *,
        run: WorkflowRunId,
        step: int,
        input: In,
        end: StepOutcome[T, E] | NotCompleted[EndJoinNotMet] | NotCompleted[ChildStepReleased],
        end_kind: StepEndKind,
    ) -> None:
        self._run = run
        self._step = step
        self._input = input
        self._end = end
        self._end_kind = end_kind
        self._stored_text = None

    @classmethod
    def for_check(
        cls, *, input: In, end: StepOutcome[T, E] | NotCompleted[EndJoinNotMet] | NotCompleted[ChildStepReleased]
    ) -> StepEndHookInput[In, T, E]:
        """A sample for the `check_inputs` of a graph that a step end hook starts, for example
        `StepEndHookInput[Order, int, Never].for_check(input=order, end=Completed(2))`: step 1 of a run with an id of zeros.
        A sample is no input of a call.
        """
        ended_as = step_end_kind_of(end, 'StepEndHookInput.for_check')
        return StepEndHookInput(run=WorkflowRunId(UUID(int=0)), step=1, input=input, end=end, end_kind=ended_as)

    @property
    def run(self) -> WorkflowRunId:
        return self._run

    @property
    def step(self) -> int:
        return self._step

    @property
    def input(self) -> In:
        return self._input

    @property
    def end(self) -> StepOutcome[T, E] | NotCompleted[EndJoinNotMet] | NotCompleted[ChildStepReleased]:
        return self._end

    @property
    def end_kind(self) -> StepEndKind:
        return self._end_kind


# --- The classes written by tools/gen_context_calls.py from the stubs of the spec projection.
from horsies._context_calls import (  # noqa: E402
    AsyncAttempt as AsyncAttempt,
    AsyncOutputWriter as AsyncOutputWriter,
    AsyncWorkflowContext as AsyncWorkflowContext,
)
