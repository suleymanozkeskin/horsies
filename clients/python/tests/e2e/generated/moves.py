"""The shrink moves (design 5): every smaller case that one edit of a case gives, in the order of the design.

`candidates(case)` yields cases, never runs them. A candidate is kept only when `validate` passes it, `case_size` is smaller
than the size of `case`, and its text is new. The moves, in this order:

1. faults: remove one; move one to an earlier step; replace its point by an earlier one of `CRASH_POINTS`;
2. events: remove one; move one to an earlier window; drop its keys;
3. children: remove a child run; replace a child run by one queued step;
4. statements and nodes: remove a chunk (halves first), then one; joins and waits drop the removed member;
5. hoist: replace a child run by one of its own children;
6. simplify: scripts to `[ok]` or one entry shorter; any palette task to `gen_task_none`; inline or database step to queued;
   `on_fail` to continue; timers shorter; list members fewer; a graph bound input fewer; the mode to `isolated`.

`case_size` is a count that every move lowers by at least one: it bounds the number of accepted moves (`shrink.py`).
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Iterator
from typing import Final

from tests.e2e.generated.case import (
    AllOf,
    AnyOf,
    ArrivalMember,
    BodyRaises,
    Case,
    ChildNode,
    Durable,
    Ending,
    Event,
    Fault,
    Graph,
    KeyedStart,
    MoveToVersion,
    NewSegment,
    PauseRun,
    ResumeRun,
    PlainStart,
    RepeatStart,
    GraphEnd,
    Join,
    JoinNode,
    Node,
    OnFailContinue,
    PendingMember,
    QuorumOf,
    ReturnErr,
    ReturnOk,
    Run,
    RunChild,
    RunStep,
    ScriptOk,
    CancelRun,
    SendSignal,
    SignalWaitNode,
    Publish,
    Read,
    Record,
    Send,
    Sleep,
    SleepNode,
    StartChild,
    StartRun,
    StartStep,
    StartStepList,
    Stmt,
    StopSteps,
    TaskNode,
    WaitAll,
    WaitAllList,
    WaitFirst,
    Work,
)
from tests.e2e.generated.palette_spec import CRASH_POINTS
from tests.e2e.generated.validate import child_runs, iter_runs, validate

SIMPLEST_TASK: Final = 'gen_task_none'
"""The palette task that has no retry policy and no declared error: the smallest stand-in for any queued work."""
WORK_UNITS: Final = 8
RUN_UNITS: Final = 8
ELEMENT_UNITS: Final = 4
"""Weights of `case_size`. A weight only orders the size: each move lowers the size by at least 1, whatever the weights."""


# --- the size ---------------------------------------------------------------------------------------------------


def work_size(work: Work, kind: str = 'queued') -> int:
    return (
        WORK_UNITS
        + len(work.script)
        + sum(0 if isinstance(b, ScriptOk) else 1 for b in work.script)
        + (0 if work.palette_task == SIMPLEST_TASK else 1)
        + (0 if kind == 'queued' else 1)
        + (1 if work.hook else 0)
    )


def stmt_size(stmt: Stmt) -> int:
    match stmt:
        case RunStep(kind=kind, work=work, on_fail=on_fail):
            return ELEMENT_UNITS + work_size(work, kind) + (0 if isinstance(on_fail, OnFailContinue) else 1)
        case StartStep(work=work):
            return ELEMENT_UNITS + work_size(work)
        case StartStepList(works=works):
            return ELEMENT_UNITS + sum(work_size(w) for w in works)
        case RunChild(child=child, on_fail=on_fail):
            return ELEMENT_UNITS + run_size(child) + (0 if isinstance(on_fail, OnFailContinue) else 1)
        case StartChild(child=child):
            return ELEMENT_UNITS + run_size(child)
        case WaitFirst(members=members, until=until):
            return ELEMENT_UNITS + until + len(members)
        case WaitAll(labels=labels) | StopSteps(labels=labels):
            return ELEMENT_UNITS + len(labels)
        case WaitAllList():
            return ELEMENT_UNITS
        case Sleep(units=units):
            return ELEMENT_UNITS + units
        case Publish() | Read() | Record():
            return ELEMENT_UNITS
        case Send(work=work, key=key):
            return ELEMENT_UNITS + work_size(work) + (0 if key is None else 1)
        case StartRun(child=child, key=key):
            return ELEMENT_UNITS + run_size(child) + (0 if key is None else 1)


def node_size(node: Node) -> int:
    match node:
        case TaskNode(work=work, bind=bind):
            return ELEMENT_UNITS + work_size(work) + len(bind) + join_size(node.waits_for)
        case ChildNode(child=child):
            return ELEMENT_UNITS + run_size(child) + join_size(node.waits_for)
        case SignalWaitNode(until=until):
            return ELEMENT_UNITS + until + join_size(node.waits_for)
        case SleepNode(units=units):
            return ELEMENT_UNITS + units + join_size(node.waits_for)
        case JoinNode(join=join):
            return ELEMENT_UNITS + join_size(join)


def join_size(join: Join | None) -> int:
    return 0 if join is None else len(join.refs)


def ending_size(ending: Ending) -> int:
    match ending:
        case ReturnOk():
            return 0
        case ReturnErr() | BodyRaises():
            return 1
        case NewSegment(body=body, ending=next_ending, version=version):
            return 1 + sum(stmt_size(s) for s in body) + ending_size(next_ending) + (0 if version == 1 else 1)


def run_size(run: Run) -> int:
    match run:
        case Durable(body=body, ending=ending):
            return RUN_UNITS + sum(stmt_size(s) for s in body) + ending_size(ending)
        case Graph(nodes=nodes, end=end):
            return RUN_UNITS + sum(node_size(n) for n in nodes) + join_size(end.completes_when)


def event_size(event: Event) -> int:
    match event.kind:
        case SendSignal(match_key=match_key, dedup_key=dedup_key):
            return ELEMENT_UNITS + event.window + (0 if match_key is None else 1) + (0 if dedup_key is None else 1)
        case CancelRun():
            return ELEMENT_UNITS + event.window
        case PauseRun() | ResumeRun():
            return ELEMENT_UNITS + event.window
        case MoveToVersion():
            return ELEMENT_UNITS + event.window
        case RepeatStart(same_input=same_input):
            return ELEMENT_UNITS + event.window + (0 if same_input else 1)


def fault_size(fault: Fault) -> int:
    return ELEMENT_UNITS + fault.step_index + CRASH_POINTS.index(fault.point)


def start_size(case: Case) -> int:
    match case.root_start:
        case PlainStart():
            base = 0
        case KeyedStart(lose_first_reply=lose):
            base = 1 + (1 if lose else 0)
    if case.root_send is not None:
        base += ELEMENT_UNITS + work_size(case.root_send.work) + 1 + (1 if case.root_send.lose_first_reply else 0)
    return base


def case_size(case: Case) -> int:
    """A count of what the case holds. Every move of this module lowers it; it is zero only for no run at all."""
    return (
        run_size(case.program)
        + sum(event_size(e) for e in case.events)
        + sum(fault_size(f) for f in case.faults)
        + start_size(case)
        + (0 if case.mode == 'isolated' else 1)
    )


# --- rewriting the run tree -------------------------------------------------------------------------------------


def with_children(run: Run, rewrite_child: Callable[[Run], Iterator[Run]]) -> Iterator[Run]:
    """Every variant of `run` in which exactly one child run is replaced by one of its variants."""
    match run:
        case Durable(body=body):
            for index, stmt in enumerate(body):
                match stmt:
                    case RunChild(child=child) | StartChild(child=child) | StartRun(child=child):
                        for variant in rewrite_child(child):
                            yield dataclasses.replace(
                                run, body=(*body[:index], dataclasses.replace(stmt, child=variant), *body[index + 1 :])
                            )
                    case _:
                        pass
        case Graph(nodes=nodes):
            for index, node in enumerate(nodes):
                if isinstance(node, ChildNode):
                    for variant in rewrite_child(node.child):
                        yield dataclasses.replace(
                            run, nodes=(*nodes[:index], dataclasses.replace(node, child=variant), *nodes[index + 1 :])
                        )


def everywhere(edit: Callable[[Run], Iterator[Run]], run: Run) -> Iterator[Run]:
    """Every variant that `edit` gives for `run` or for a run below it, the root first."""
    yield from edit(run)
    yield from with_children(run, lambda child: everywhere(edit, child))


# --- dropping a member from joins, waits and bound inputs ---------------------------------------------------------


def drop_ref(join: Join | None, node: str) -> Join | None:
    """`join` without the references to `node`; `None` when no reference is left. A quorum keeps `k` within its members."""
    if join is None:
        return None
    refs = tuple(r for r in join.refs if r.node != node)
    if not refs:
        return None
    match join:
        case AllOf():
            return AllOf(refs)
        case AnyOf():
            return AnyOf(refs)
        case QuorumOf(k=k):
            return QuorumOf(min(k, len(refs)), refs)


def graph_without(graph: Graph, removed: str) -> Graph | None:
    """The graph without node `removed` and without every join node that is left with no member. `None` when the end of the
    graph would have no join left."""
    gone = {removed}
    kept = list(graph.nodes)
    changed = True
    while changed:
        changed = False
        rebuilt: list[Node] = []
        for node in kept:
            if node.id in gone:
                continue
            match node:
                case JoinNode(join=join):
                    dropped = join
                    for name in gone:
                        dropped = drop_ref(dropped, name) if dropped is not None else None
                    if dropped is None:
                        gone.add(node.id)
                        changed = True
                        continue
                    rebuilt.append(dataclasses.replace(node, join=dropped))
                case TaskNode(waits_for=join, bind=bind):
                    rebuilt.append(
                        dataclasses.replace(
                            node,
                            waits_for=_drop_refs(join, gone),
                            bind=tuple(b for b in bind if b.node not in gone),
                        )
                    )
                case ChildNode() | SignalWaitNode() | SleepNode():
                    rebuilt.append(dataclasses.replace(node, waits_for=_drop_refs(node.waits_for, gone)))
        kept = rebuilt
    end_join: Join | None = graph.end.completes_when
    for name in gone:
        end_join = drop_ref(end_join, name) if end_join is not None else None
    if end_join is None or not kept:
        return None
    return Graph(path=graph.path, nodes=tuple(kept), end=GraphEnd(output=graph.end.output, completes_when=end_join))


def _drop_refs(join: Join | None, gone: set[str]) -> Join | None:
    result = join
    for name in gone:
        result = drop_ref(result, name)
    return result


def labels_made_by(stmt: Stmt) -> tuple[str, ...]:
    match stmt:
        case StartStep(label=label) | StartStepList(label=label) | StartChild(label=label):
            return (label,)
        case WaitFirst(members=members):
            return tuple(m.label for m in members if isinstance(m, ArrivalMember))
        case RunStep() | RunChild() | WaitAll() | WaitAllList() | StopSteps() | Sleep() | Publish() | Read() | Record() | Send() | StartRun():
            return ()


def body_without(body: tuple[Stmt, ...], indexes: frozenset[int]) -> tuple[Stmt, ...]:
    """The body without the statements at `indexes`. Later waits and stops drop the labels that those statements made; a wait
    or stop left with no label is dropped too."""
    gone = {label for i in indexes for label in labels_made_by(body[i])}
    kept: list[Stmt] = []
    for index, stmt in enumerate(body):
        if index in indexes:
            continue
        match stmt:
            case WaitFirst(members=members, until=until):
                left = tuple(m for m in members if not (isinstance(m, PendingMember) and m.label in gone))
                if left:
                    kept.append(WaitFirst(left, until))
            case WaitAll(labels=labels):
                left_labels = tuple(label for label in labels if label not in gone)
                if left_labels:
                    kept.append(WaitAll(left_labels))
            case StopSteps(labels=labels):
                left_labels = tuple(label for label in labels if label not in gone)
                if left_labels:
                    kept.append(StopSteps(left_labels))
            case WaitAllList(label=label):
                if label not in gone:
                    kept.append(stmt)
            case _:
                kept.append(stmt)
    return tuple(kept)


# --- the moves on runs --------------------------------------------------------------------------------------------


def stand_in(child: Run) -> Work:
    """One queued step that takes the place of a child run."""
    return Work(path=child.path, palette_task=SIMPLEST_TASK, script=(ScriptOk(),))


def child_edits(run: Run) -> Iterator[Run]:
    """Move 3: drop a child of this run, or put one queued step in its place."""
    match run:
        case Durable(body=body):
            for index, stmt in enumerate(body):
                match stmt:
                    case RunChild() | StartChild() | StartRun():
                        yield dataclasses.replace(run, body=body_without(body, frozenset({index})))
                    case _:
                        pass
            for index, stmt in enumerate(body):
                match stmt:
                    case RunChild(child=child, on_fail=on_fail):
                        step = RunStep(kind='queued', work=stand_in(child), on_fail=on_fail)
                        yield dataclasses.replace(run, body=(*body[:index], step, *body[index + 1 :]))
                    case StartChild(label=label, child=child):
                        yield dataclasses.replace(
                            run, body=(*body[:index], StartStep(label=label, work=stand_in(child)), *body[index + 1 :])
                        )
                    case StartRun(child=child, key=key):
                        yield dataclasses.replace(run, body=(*body[:index], Send(stand_in(child), key), *body[index + 1 :]))
                    case _:
                        pass
        case Graph(nodes=nodes):
            for node in nodes:
                if isinstance(node, ChildNode):
                    smaller = graph_without(run, node.id)
                    if smaller is not None:
                        yield smaller
            for index, node in enumerate(nodes):
                if isinstance(node, ChildNode):
                    task = TaskNode(id=node.id, work=stand_in(node.child), waits_for=node.waits_for, bind=())
                    yield dataclasses.replace(run, nodes=(*nodes[:index], task, *nodes[index + 1 :]))


def statement_edits(run: Run) -> Iterator[Run]:
    """Move 4: drop a chunk of statements or nodes (halves first), then one."""
    match run:
        case Durable(body=body):
            size = len(body)
            half = size // 2
            if half >= 2:
                yield dataclasses.replace(run, body=body_without(body, frozenset(range(half))))
                yield dataclasses.replace(run, body=body_without(body, frozenset(range(half, size))))
            for index in range(size):
                yield dataclasses.replace(run, body=body_without(body, frozenset({index})))
        case Graph(nodes=nodes):
            for node in nodes:
                smaller = graph_without(run, node.id)
                if smaller is not None:
                    yield smaller


def hoist_edits(run: Run) -> Iterator[Run]:
    """Move 5: replace a child of this run by one of the children of that child."""
    match run:
        case Durable(body=body):
            for index, stmt in enumerate(body):
                match stmt:
                    case RunChild(child=child) | StartChild(child=child) | StartRun(child=child):
                        for grandchild in child_runs(child):
                            yield dataclasses.replace(
                                run, body=(*body[:index], dataclasses.replace(stmt, child=grandchild), *body[index + 1 :])
                            )
                    case _:
                        pass
        case Graph(nodes=nodes):
            for index, node in enumerate(nodes):
                if isinstance(node, ChildNode):
                    for grandchild in child_runs(node.child):
                        yield dataclasses.replace(
                            run, nodes=(*nodes[:index], dataclasses.replace(node, child=grandchild), *nodes[index + 1 :])
                        )


def work_edits(work: Work) -> Iterator[Work]:
    """The smaller versions of one work: the hook, the script, then the palette task."""
    if work.hook:
        yield dataclasses.replace(work, hook=False)
    if work.script != (ScriptOk(),):
        yield dataclasses.replace(work, script=(ScriptOk(),))
    if len(work.script) > 1:
        yield dataclasses.replace(work, script=work.script[:-1])
    if work.palette_task != SIMPLEST_TASK:
        yield dataclasses.replace(work, palette_task=SIMPLEST_TASK)


def smaller_units(units: int) -> Iterator[int]:
    """1, then half, then one less: the timers of the move 'shorten'. Each is below `units` and at least 1."""
    for value in dict.fromkeys((1, units // 2, units - 1)):
        if 1 <= value < units:
            yield value


def _stmt_edits(stmt: Stmt) -> Iterator[Stmt]:
    match stmt:
        case RunStep(kind=kind, work=work, on_fail=on_fail):
            if kind != 'queued':
                yield RunStep('queued', dataclasses.replace(work, palette_task=SIMPLEST_TASK), on_fail)
            for smaller in work_edits(work):
                yield RunStep(kind, smaller, on_fail)
            if not isinstance(on_fail, OnFailContinue):
                yield RunStep(kind, work, OnFailContinue())
        case StartStep(label=label, work=work):
            for smaller in work_edits(work):
                yield StartStep(label, smaller)
        case Send(work=work, key=key):
            for smaller in work_edits(work):
                yield Send(smaller, key)
            if key is not None:
                yield Send(work, None)
        case StartStepList(label=label, works=works, limit=limit):
            if len(works) > 1:
                yield StartStepList(label, works[:-1], limit)
            for index, work in enumerate(works):
                for smaller in work_edits(work):
                    yield StartStepList(label, (*works[:index], smaller, *works[index + 1 :]), limit)
        case RunChild(child=child, on_fail=on_fail):
            if not isinstance(on_fail, OnFailContinue):
                yield RunChild(child, OnFailContinue())
        case WaitFirst(members=members, until=until):
            for value in smaller_units(until):
                yield WaitFirst(members, value)
            if len(members) > 1:
                for index in range(len(members)):
                    yield WaitFirst((*members[:index], *members[index + 1 :]), until)
        case Sleep(units=units):
            for value in smaller_units(units):
                yield Sleep(value)
        case StartChild() | StartRun() | WaitAll() | WaitAllList() | StopSteps() | Publish() | Read() | Record():
            return


def _node_edits(node: Node) -> Iterator[Node]:
    match node:
        case TaskNode(work=work, bind=bind):
            for smaller in work_edits(work):
                yield dataclasses.replace(node, work=smaller)
            for index in range(len(bind)):
                yield dataclasses.replace(node, bind=(*bind[:index], *bind[index + 1 :]))
        case SignalWaitNode(until=until):
            for value in smaller_units(until):
                yield dataclasses.replace(node, until=value)
        case SleepNode(units=units):
            for value in smaller_units(units):
                yield dataclasses.replace(node, units=value)
        case ChildNode() | JoinNode():
            return


def simplify_edits(run: Run) -> Iterator[Run]:
    """Move 6 on one run: each statement or node, one edit at a time; a returned error becomes ok."""
    match run:
        case Durable(body=body, ending=ending):
            for index, stmt in enumerate(body):
                for smaller in _stmt_edits(stmt):
                    yield dataclasses.replace(run, body=(*body[:index], smaller, *body[index + 1 :]))
            if not isinstance(ending, ReturnOk):
                yield dataclasses.replace(run, ending=ReturnOk())
        case Graph(nodes=nodes):
            for index, node in enumerate(nodes):
                for smaller in _node_edits(node):
                    yield dataclasses.replace(run, nodes=(*nodes[:index], smaller, *nodes[index + 1 :]))


# --- the moves on the case ----------------------------------------------------------------------------------------


def prune_events(case: Case) -> Case:
    """The case without events whose target run is gone (a removed or replaced child run)."""
    paths = {run.path for run, _ in iter_runs(case.program)}
    kept = tuple(e for e in case.events if e.kind.path in paths)
    return case if len(kept) == len(case.events) else dataclasses.replace(case, events=kept)


def fault_moves(case: Case) -> Iterator[Case]:
    faults = case.faults
    for index in range(len(faults)):
        yield dataclasses.replace(case, faults=(*faults[:index], *faults[index + 1 :]))
    for index, fault in enumerate(faults):
        for step in dict.fromkeys((0, fault.step_index // 2, fault.step_index - 1)):
            if 0 <= step < fault.step_index:
                moved = dataclasses.replace(fault, step_index=step)
                yield dataclasses.replace(case, faults=(*faults[:index], moved, *faults[index + 1 :]))
        for earlier in CRASH_POINTS[: CRASH_POINTS.index(fault.point)]:
            moved = dataclasses.replace(fault, point=earlier)
            yield dataclasses.replace(case, faults=(*faults[:index], moved, *faults[index + 1 :]))


def event_moves(case: Case) -> Iterator[Case]:
    events = case.events
    for index in range(len(events)):
        yield dataclasses.replace(case, events=(*events[:index], *events[index + 1 :]))
    for index, event in enumerate(events):
        kind = event.kind
        for window in dict.fromkeys((0, event.window // 2, event.window - 1)):
            if 0 <= window < event.window:
                moved = dataclasses.replace(event, window=window)
                yield dataclasses.replace(case, events=(*events[:index], moved, *events[index + 1 :]))
        if isinstance(kind, RepeatStart) and not kind.same_input:
            same = dataclasses.replace(event, kind=RepeatStart(kind.path, True))
            yield dataclasses.replace(case, events=(*events[:index], same, *events[index + 1 :]))
        if isinstance(kind, SendSignal) and kind.dedup_key is not None:
            moved_kind = SendSignal(kind.path, kind.signal, kind.payload, kind.match_key, None)
            yield dataclasses.replace(
                case, events=(*events[:index], dataclasses.replace(event, kind=moved_kind), *events[index + 1 :])
            )


def start_moves(case: Case) -> Iterator[Case]:
    """A lost reply becomes a kept one; a keyed start with no repeat becomes a plain start; the root send goes, or its lost
    reply becomes kept."""
    if case.root_send is not None:
        yield dataclasses.replace(case, root_send=None)
        if case.root_send.lose_first_reply:
            yield dataclasses.replace(case, root_send=dataclasses.replace(case.root_send, lose_first_reply=False))
    match case.root_start:
        case PlainStart():
            return
        case KeyedStart(lose_first_reply=lose):
            match lose:
                case True:
                    yield dataclasses.replace(case, root_start=KeyedStart(False))
                case False:
                    if not any(isinstance(e.kind, RepeatStart) for e in case.events):
                        yield dataclasses.replace(case, root_start=PlainStart())


def program_moves(case: Case, edit: Callable[[Run], Iterator[Run]]) -> Iterator[Case]:
    for program in everywhere(edit, case.program):
        yield prune_events(dataclasses.replace(case, program=program))


def mode_moves(case: Case) -> Iterator[Case]:
    if case.mode != 'isolated':
        yield dataclasses.replace(case, mode='isolated')


def raw_candidates(case: Case) -> Iterator[Case]:
    """Every edit of the case, in the order of the design, not yet checked."""
    yield from fault_moves(case)
    yield from event_moves(case)
    yield from start_moves(case)
    yield from program_moves(case, child_edits)
    yield from program_moves(case, statement_edits)
    yield from program_moves(case, hoist_edits)
    yield from program_moves(case, simplify_edits)
    yield from mode_moves(case)


def candidates(case: Case) -> Iterator[Case]:
    """The smaller valid cases that one edit of `case` gives. Each passes `validate` and has a smaller `case_size`; a case is
    not given twice."""
    size = case_size(case)
    seen: set[Case] = {case}
    for candidate in raw_candidates(case):
        if candidate in seen:
            continue
        seen.add(candidate)
        if case_size(candidate) < size and not validate(candidate):
            yield candidate
