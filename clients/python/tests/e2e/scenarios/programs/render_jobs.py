# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario MOD-01: render jobs whose page body kills its own child process.

The durable function `render_job` starts four `render_page` steps together and waits for all of them. The graph
`render_sheet` has three independent `render_node` nodes. Every body of one program runs on one seat kind (the mode of
the plan), so on a shared mode the pages and the nodes share one child process.

Page 3 kills its own child process in its first attempt: it waits at the gate `render-kill`, forks a helper process
that inherits the child's descriptors and sleeps (so the helper keeps the child's pipes open after the child died), and
sends SIGKILL to itself. Every other body of the first attempts waits at the gate `render-release`, so it is a seat
occupant of the child at that moment. The helper's pid goes to a file in the folder that the environment variable
`E2E_HELPER_FOLDER` names (the harness reads it; the ledger does not carry process ids of helpers).
"""

from __future__ import annotations

import functools
import os
import signal
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    GATED_BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)
from tests import environment

KILL_GATE: Final = 'render-kill'
RELEASE_GATE: Final = 'render-release'
HELPER_FOLDER_VARIABLE: Final = 'E2E_HELPER_FOLDER'
"""The environment variable that names the folder where a killing page leaves one file per helper process (the file name
is the helper's pid)."""
HELPER_LIFETIME: Final = timedelta(seconds=120)
"""How long a helper process sleeps if nobody ends it: above the longest scenario run, so the helper still holds the
child's descriptors when the worker has to find the child dead. The scenario ends every helper itself."""
PAGES_PER_JOB: Final = 4
KILLING_PAGE: Final = 3
NODES_PER_SHEET: Final = 3
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEATS_PER_SHARED_PROCESS: Final = 12
"""Seats of the one shared child process of each kind: four pages, three nodes and the wake-ups of both runs."""
ISOLATED_PROCESSES: Final = 10
"""Isolated child processes: the seven bodies of the retries run alone at the same time (they wait at the release
gate), and the isolated mode runs its two wake-ups beside them."""


@dataclass(frozen=True)
class RenderIn:
    job: str


@dataclass(frozen=True)
class Rendered:
    job: str
    pages: tuple[int, ...]


@dataclass(frozen=True)
class SheetIn:
    job: str


@dataclass(frozen=True)
class PageIn:
    job: str
    page: int


@dataclass(frozen=True)
class Page:
    job: str
    page: int


@dataclass(frozen=True)
class NodeIn:
    job: str
    node: int


@dataclass(frozen=True)
class NodeDone:
    job: str
    node: int


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    render_job: perennial.DurableFunction[RenderIn, Rendered, None]
    render_sheet: perennial.Graph[SheetIn, NodeDone]
    render_page: perennial.Task[PageIn, Page, None]
    render_node: perennial.Task[NodeIn, NodeDone, None]


def page_key(job: str, page: int) -> str:
    return f'{job}:{page}'


def node_key(job: str, node: int) -> str:
    return f'{job}:n{node}'


def fork_helper_then_die() -> None:
    """Fork a helper that holds the descriptors of this process and sleeps, write a marker file to the helper folder,
    then kill this process with SIGKILL. The file is named by the helper's pid and holds the pid of this process and the
    database time of the kill, one per line. Never returns."""
    folder = environment.required_variable(HELPER_FOLDER_VARIABLE)
    helper = os.fork()
    if helper == 0:
        try:
            time.sleep(HELPER_LIFETIME.total_seconds())
        finally:
            os._exit(0)
    with open(os.path.join(folder, str(helper)), 'w', encoding='utf-8') as marker:
        marker.write(f'{os.getpid()}\n{ledger.database_time().isoformat()}')
    os.kill(os.getpid(), signal.SIGKILL)


@functools.cache
def program(mode: Mode) -> Program:
    retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    execution = mode.execution

    if mode.blocking:

        @perennial.task('mod01_render_page', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry)
        def render_page(attempt: perennial.Attempt, value: PageIn) -> perennial.TaskResult[Page]:
            key = page_key(value.job, value.page)
            ledger.record_start('page', key, facts_of(attempt))
            if value.page == KILLING_PAGE and attempt.number == 1:
                closed = ledger.wait_gate(KILL_GATE)
                if closed is not None:
                    raise RuntimeError(f'page {key}: the gate {closed.gate} was never opened')
                fork_helper_then_die()
            closed = ledger.wait_gate(RELEASE_GATE)
            if closed is not None:
                raise RuntimeError(f'page {key}: the gate {closed.gate} was never opened')
            ledger.apply_effect('page', key, facts_of(attempt))
            return perennial.Ok(Page(job=value.job, page=value.page))

        @perennial.task('mod01_render_node', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry)
        def render_node(attempt: perennial.Attempt, value: NodeIn) -> perennial.TaskResult[NodeDone]:
            key = node_key(value.job, value.node)
            ledger.record_start('node', key, facts_of(attempt))
            closed = ledger.wait_gate(RELEASE_GATE)
            if closed is not None:
                raise RuntimeError(f'node {key}: the gate {closed.gate} was never opened')
            ledger.apply_effect('node', key, facts_of(attempt))
            return perennial.Ok(NodeDone(job=value.job, node=value.node))

    else:

        @perennial.task('mod01_render_page', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry)
        async def render_page(attempt: perennial.AsyncAttempt, value: PageIn) -> perennial.TaskResult[Page]:
            key = page_key(value.job, value.page)
            await ledger.record_start_async('page', key, facts_of(attempt))
            if value.page == KILLING_PAGE and attempt.number == 1:
                closed = await ledger.wait_gate_async(KILL_GATE)
                if closed is not None:
                    raise RuntimeError(f'page {key}: the gate {closed.gate} was never opened')
                fork_helper_then_die()
            closed = await ledger.wait_gate_async(RELEASE_GATE)
            if closed is not None:
                raise RuntimeError(f'page {key}: the gate {closed.gate} was never opened')
            await ledger.apply_effect_async('page', key, facts_of(attempt))
            return perennial.Ok(Page(job=value.job, page=value.page))

        @perennial.task('mod01_render_node', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry)
        async def render_node(attempt: perennial.AsyncAttempt, value: NodeIn) -> perennial.TaskResult[NodeDone]:
            key = node_key(value.job, value.node)
            await ledger.record_start_async('node', key, facts_of(attempt))
            closed = await ledger.wait_gate_async(RELEASE_GATE)
            if closed is not None:
                raise RuntimeError(f'node {key}: the gate {closed.gate} was never opened')
            await ledger.apply_effect_async('node', key, facts_of(attempt))
            return perennial.Ok(NodeDone(job=value.job, node=value.node))

    if mode.blocking:

        @perennial.durable_function('mod01_render_job', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def render_job(ctx: perennial.WorkflowContext, value: RenderIn) -> perennial.WorkflowResult[Rendered]:
            pending = [
                ctx.start_step(render_page, PageIn(job=value.job, page=page)) for page in range(1, PAGES_PER_JOB + 1)
            ]
            outcomes = ctx.wait_all_list(pending)
            pages: list[int] = []
            for outcome in outcomes:
                match outcome:
                    case perennial.Completed(page):
                        pages.append(page.page)
                    case perennial.NotCompleted() as failure:
                        return failure
            return perennial.Ok(Rendered(job=value.job, pages=tuple(pages)))

    else:

        @perennial.durable_function('mod01_render_job', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def render_job(ctx: perennial.AsyncWorkflowContext, value: RenderIn) -> perennial.WorkflowResult[Rendered]:
            pending = [
                await ctx.start_step(render_page, PageIn(job=value.job, page=page))
                for page in range(1, PAGES_PER_JOB + 1)
            ]
            outcomes = await ctx.wait_all_list(pending)
            pages: list[int] = []
            for outcome in outcomes:
                match outcome:
                    case perennial.Completed(page):
                        pages.append(page.page)
                    case perennial.NotCompleted() as failure:
                        return failure
            return perennial.Ok(Rendered(job=value.job, pages=tuple(pages)))

    @perennial.graph(
        'mod01_render_sheet', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(SheetIn(job='check'),),
    )
    def render_sheet(g: perennial.GraphBuilder, value: SheetIn) -> perennial.GraphEnd[NodeDone]:
        nodes = [
            g.task(f'node_{node}', render_node, NodeIn(job=value.job, node=node))
            for node in range(1, NODES_PER_SHEET + 1)
        ]
        return g.end(output=nodes[-1], completes_when=perennial.AllOf(*nodes))

    definitions = perennial.Definitions(
        tasks=(render_page, render_node), workflows=(render_job, render_sheet)
    )
    return Program(
        mode=mode, definitions=definitions, render_job=render_job, render_sheet=render_sheet,
        render_page=render_page, render_node=render_node,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(
        f'mod01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS
    )
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the worker app of one mode (locator `tests.e2e.scenarios.programs.render_jobs:app_isolated`)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
