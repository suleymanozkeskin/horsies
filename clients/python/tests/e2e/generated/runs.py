# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Finding the runs of a case by their path (design 1.2: the driver never depends on engine step numbers).

Every run of a case has a path (`r`, `r.s3`, `r.s3.n2`). A workflow run carries its path in its input text; a task run
carries it in the field `path` of its input. `index_runs` lists every workflow run and the task runs of every workflow
run, reads each input, and gives the runs by path.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Final, Literal, cast

import perennial

import perennial.sets
from tests.e2e.generated.bounds import MAX_RUNS
from tests.e2e.generated.palette import Palette
from tests.e2e.generated.palette_types import RunIn
from tests.e2e.generated.program_text import parse_run
from tests.e2e.scenarios.invariants import PAGE_BOUND, PAGE_SIZE

NOT_ENDED_WORKFLOW_RUNS: Final = (
    perennial.RunFilter.open_workflow_runs(),
    perennial.RunFilter.quarantined_workflow_runs(),
)
"""The lists of the workflow runs that have not ended (the lists that `check_no_stuck_run` of the scenarios reads)."""


@dataclass(frozen=True, slots=True)
class EngineFailure:
    """The engine refused a call of the driver or the observer. `call` names the call; `detail` is the refusal."""

    call: str
    detail: str


@dataclass(frozen=True, slots=True)
class RunHandle:
    """One run of the case: its path, its kind, its engine name and the ref that reads it.

    `workflow_ref` is set for a durable or graph run; `task_ref` for a task run (a generic ref: `TaskRunRef.of_id`).
    """

    path: str
    kind: Literal['durable', 'graph', 'task']
    name: str
    workflow_ref: perennial.DurableRunRef[object, object, object] | perennial.GraphRunRef[object, object] | None
    task_ref: perennial.TaskRunRef[object, object, object] | None
    maker: str | None
    """The path of the workflow run whose step or node made this run; `None` for the root."""


async def _pages(app: perennial.AsyncPerennial, run_filter: perennial.RunFilter) -> list[object] | EngineFailure:
    items: list[object] = []
    after: perennial.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        found = await app.ops.list_runs(run_filter, page_size=PAGE_SIZE, after=after)
        if not isinstance(found, perennial.Found):
            return EngineFailure('ops.list_runs', repr(found))
        items.extend(found.value.items)
        after = found.value.next_page
        if after is None:
            return items
    return EngineFailure('ops.list_runs', f'more than {PAGE_BOUND} pages')


def _workflow_ref(
    pal: Palette, summary: perennial.WorkflowRunSummary
) -> perennial.DurableRunRef[object, object, object] | perennial.GraphRunRef[object, object]:
    match summary.form:
        case perennial.RunForm.GRAPH:
            return pal.workflows.graph.ref(summary.run_id)
        case perennial.RunForm.DURABLE_FUNCTION:
            match summary.workflow_version:
                case 1:
                    return pal.workflows.durable_v1.ref(summary.run_id)
                case 2:
                    return pal.workflows.durable_v2.ref(summary.run_id)
                case other:
                    raise AssertionError(f'a gen_durable of version {other}')


def _path_of_input(value: object) -> str:  # SAFETY: the value is the input of a run read back as JSON data of any type; the function checks its type before it reads it
    assert isinstance(value, RunIn), f'the input of a workflow run is not a RunIn: {value!r}'
    return parse_run(value.text).path


async def _path_of_workflow(
    app: perennial.AsyncPerennial,
    ref: perennial.DurableRunRef[object, object, object] | perennial.GraphRunRef[object, object],
) -> str | EngineFailure:
    match ref:
        case perennial.DurableRunRef():
            durable_read = await app.input(ref)
            if not isinstance(durable_read, perennial.Found):
                return EngineFailure('app.input', repr(durable_read))
            return _path_of_input(durable_read.value)
        case perennial.GraphRunRef():
            graph_read = await app.input(ref)
            if not isinstance(graph_read, perennial.Found):
                return EngineFailure('app.input', repr(graph_read))
            return _path_of_input(graph_read.value)


async def _path_of_task(app: perennial.AsyncPerennial, ref: perennial.TaskRunRef[object, object, object]) -> str | EngineFailure:
    read = await app.input(ref)
    if not isinstance(read, perennial.Found):
        return EngineFailure('app.input', repr(read))
    encoded = read.value
    assert isinstance(encoded, perennial.EncodedValue), f'the input of a task run is not encoded: {encoded!r}'
    text = encoded.text
    path = json.loads(text)['path']
    assert isinstance(path, str), f'the input of a task run has no path: {text}'
    return path


@dataclass(frozen=True, slots=True)
class _RunMadeDuringIndexing:
    """A live engine made a run between two lists of one indexing pass; the pass starts again."""


async def index_runs(app: perennial.AsyncPerennial, pal: Palette) -> dict[str, RunHandle] | EngineFailure:
    """Every run of the case that exists now, by path. On live workers a run may appear while the lists are read: the pass
    then starts again. Each repeat sees at least one more run, and a case makes at most `MAX_RUNS` of them, so
    `MAX_RUNS + 1` passes end the loop."""
    for _ in range(MAX_RUNS + 1):
        indexed = await _index_pass(app, pal)
        if not isinstance(indexed, _RunMadeDuringIndexing):
            return indexed
    return EngineFailure('index_runs', f'the set of runs changed in each of {MAX_RUNS + 1} passes')


async def _index_pass(app: perennial.AsyncPerennial, pal: Palette) -> dict[str, RunHandle] | EngineFailure | _RunMadeDuringIndexing:
    listed: dict[object, perennial.WorkflowRunSummary] = {}
    for run_filter in (*NOT_ENDED_WORKFLOW_RUNS, perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED)):
        rows = await _pages(app, run_filter)
        if isinstance(rows, EngineFailure):
            return rows
        for row in rows:
            assert isinstance(row, perennial.WorkflowRunSummary), row
            listed[row.run_id] = row
    found: dict[str, RunHandle] = {}
    makers: list[tuple[str, perennial.DurableRunRef[object, object, object] | perennial.GraphRunRef[object, object]]] = []
    path_of_run: dict[object, str] = {}
    for summary in listed.values():
        ref = _workflow_ref(pal, summary)
        path = await _path_of_workflow(app, ref)
        if isinstance(path, EngineFailure):
            return path
        kind: Literal['durable', 'graph'] = 'graph' if summary.form is perennial.RunForm.GRAPH else 'durable'
        found[path] = RunHandle(path, kind, summary.name, ref, None, None)
        path_of_run[summary.run_id] = path
        makers.append((path, ref))
    for sent in pal.send_log.records():
        # the same sent run is named by every execution of its send (a replay of the body, an equal keyed send)
        found.setdefault(
            sent.work_path, RunHandle(sent.work_path, 'task', sent.task_name, None, sent.run, sent.sender)
        )
    for maker, ref in makers:
        added = await _add_tasks(app, found, maker, ref)
        if isinstance(added, EngineFailure):
            return added
        marked = await _mark_children(app, found, path_of_run, maker, ref)
        if isinstance(marked, (EngineFailure, _RunMadeDuringIndexing)):
            return marked
    for started in pal.start_log.records():
        # a started run is a root of its own tree: `children_of` does not list it, the log names its maker
        handle = found.get(started.child_path)
        if handle is not None:
            found[started.child_path] = RunHandle(
                handle.path, handle.kind, handle.name, handle.workflow_ref, handle.task_ref, started.sender
            )
    for hook in pal.hook_log.records():
        found.setdefault(hook.path, RunHandle(hook.path, 'task', 'gen_hook_task', None, hook.run, hook.subject))
    for maker, ref in makers:
        discovered = await _discover_hook_runs(app, pal, maker, ref)
        if isinstance(discovered, EngineFailure):
            return discovered
        for path, handle in discovered.items():
            found.setdefault(path, handle)
    return found


def _first_path(value: object) -> str | None:  # SAFETY: the value is the input of a run read back as JSON data of any type; the function checks its type before it reads it
    if isinstance(value, dict):
        record = cast('dict[str, object]', value)  # SAFETY: the value is the input of a run read back as JSON data of any type; the function checks its type before it reads it
        path = record.get('path')
        if isinstance(path, str):
            return path
        for item in record.values():
            found_item = _first_path(item)
            if found_item is not None:
                return found_item
    elif isinstance(value, list):
        for item in cast('list[object]', value):  # SAFETY: the value is the input of a run read back as JSON data of any type; the function checks its type before it reads it
            found_item = _first_path(item)
            if found_item is not None:
                return found_item
    return None


@dataclass(frozen=True)
class _HookReadRefused:
    """`app.end_hooks` refused the step probe."""

    cause: str


@dataclass(frozen=True)
class _HookInputNotJson:
    """The stored input text of a hook task run is not JSON."""

    cause: str


async def _read_end_hooks(
    app: perennial.AsyncPerennial,
    ref: perennial.DurableRunRef[object, object, object] | perennial.GraphRunRef[object, object],
    probe: int | str,
) -> perennial.sets.DurableStepEndHooksReadOutcome | perennial.sets.GraphStepEndHooksReadOutcome | _HookReadRefused:
    try:
        if isinstance(ref, perennial.DurableRunRef) and isinstance(probe, int):
            return await app.end_hooks(ref, step=probe)
        if isinstance(ref, perennial.GraphRunRef) and isinstance(probe, str):
            return await app.end_hooks(ref, step=probe)
        return _HookReadRefused(cause=f'step probe {probe!r} does not match {type(ref).__name__}')
    except (perennial.PerennialDefect, TypeError, ValueError) as refused:
        return _HookReadRefused(cause=str(refused))


def _decode_hook_input(text: str) -> object | _HookInputNotJson:  # SAFETY: the decoded value is a JSON object of any shape; `_first_path` checks its shape
    try:
        return json.loads(text)
    except json.JSONDecodeError as refused:
        return _HookInputNotJson(cause=str(refused))


async def _discover_hook_runs(
    app: perennial.AsyncPerennial,
    pal: Palette,
    maker: str,
    ref: perennial.DurableRunRef[object, object, object] | perennial.GraphRunRef[object, object],
) -> dict[str, RunHandle] | EngineFailure:
    """The hook task runs of one workflow run, read through `app.end_hooks` for its steps (test runtime and live)."""
    found: dict[str, RunHandle] = {}
    steps = await _steps_of(app, ref)
    if isinstance(steps, EngineFailure):
        return steps
    for number, node in steps:
        if isinstance(node, str):
            probe: int | str = node
        elif isinstance(number, int):
            probe = number
        else:
            continue
        answer = await _read_end_hooks(app, ref, probe)
        if isinstance(answer, _HookReadRefused):
            continue
        if not isinstance(answer, perennial.Found):
            continue
        for hook_id in answer.value.runs:
            if not isinstance(hook_id, perennial.TaskRunId):
                continue
            task_ref = perennial.TaskRunRef.of_id(hook_id)
            read = await app.input(task_ref)
            if not isinstance(read, perennial.Found):
                continue
            encoded = read.value
            data = _decode_hook_input(encoded.text)
            if isinstance(data, _HookInputNotJson):
                continue
            subject = _first_path(data)
            if subject is None:
                continue
            path = f'{subject}.hook'
            found[path] = RunHandle(path, 'task', 'gen_hook_task', None, task_ref, subject)
    return found


async def _steps_of(
    app: perennial.AsyncPerennial,
    ref: perennial.DurableRunRef[object, object, object] | perennial.GraphRunRef[object, object],
) -> list[tuple[int | None, str | None]] | EngineFailure:
    listed: list[tuple[int | None, str | None]] = []
    after: perennial.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        answer = await app.steps(ref, page_size=PAGE_SIZE, after=after)
        if isinstance(answer, perennial.NotRead):
            return listed
        for step in answer.value.items:
            number = getattr(step, 'number', None)
            node = getattr(step, 'node', None)
            if isinstance(number, int) or isinstance(node, str):
                listed.append((number if isinstance(number, int) else None, node if isinstance(node, str) else None))
        after = answer.value.next_page
        if after is None:
            return listed
    return EngineFailure('app.steps', f'more than {PAGE_BOUND} pages')


async def _mark_children(
    app: perennial.AsyncPerennial,
    found: dict[str, RunHandle],
    path_of_run: dict[object, str],
    maker: str,
    ref: perennial.DurableRunRef[object, object, object] | perennial.GraphRunRef[object, object],
) -> EngineFailure | _RunMadeDuringIndexing | None:
    children = await _pages(app, perennial.RunFilter.children_of(ref))
    if isinstance(children, EngineFailure):
        return children
    for item in children:
        assert isinstance(item, perennial.WorkflowRunSummary), item
        if item.run_id not in path_of_run:
            return _RunMadeDuringIndexing()
        path = path_of_run[item.run_id]
        handle = found[path]
        found[path] = RunHandle(handle.path, handle.kind, handle.name, handle.workflow_ref, handle.task_ref, maker)
    return None


async def _add_tasks(
    app: perennial.AsyncPerennial,
    found: dict[str, RunHandle],
    maker: str,
    ref: perennial.DurableRunRef[object, object, object] | perennial.GraphRunRef[object, object],
) -> EngineFailure | None:
    steps = await _pages(app, perennial.RunFilter.steps_of(ref))
    if isinstance(steps, EngineFailure):
        return steps
    for item in steps:
        if not isinstance(item, perennial.TaskRunSummary):
            continue
        task_ref = perennial.TaskRunRef.of_id(item.run_id)
        path = await _path_of_task(app, task_ref)
        if isinstance(path, EngineFailure):
            return path
        found[path] = RunHandle(path, 'task', item.name, None, task_ref, maker)
    return None


async def open_run_count(app: perennial.AsyncPerennial) -> int | EngineFailure:
    """The runs that have not ended: workflow runs in an open state, claimed or running task runs, waiting task runs."""
    count = 0
    for run_filter in NOT_ENDED_WORKFLOW_RUNS:
        found = await app.ops.list_runs(run_filter, page_size=PAGE_SIZE)
        if not isinstance(found, perennial.Found):
            return EngineFailure('ops.list_runs', repr(found))
        count += len(found.value.items)
    live = await app.ops.list_runs(perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING})), page_size=PAGE_SIZE)
    if not isinstance(live, perennial.Found):
        return EngineFailure('ops.list_runs', repr(live))
    waiting = await app.ops.list_runs(
        perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.WAITING})), page_size=PAGE_SIZE
    )
    if not isinstance(waiting, perennial.Found):
        return EngineFailure('ops.list_runs', repr(waiting))
    return count + len(live.value.items) + len(waiting.value.items)
