# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CTL-01: a data pipeline of graphs, a child graph with a grandchild graph, and a child durable function.

Graph `pipeline` has the task `extract`, the child graph `transform` (its task `clean` and its child graph
`normalize`, which has the task `normalize_task`), the child durable function `load` (one queued step), and the task
`publish`, which waits for `transform` and `load`. Every body except `publish` stands at its gate (`<stage>:<label>`).

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app of that mode (locator
`tests.e2e.scenarios.programs.pipeline:app_<mode>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
ISOLATED_PROCESSES: Final = 8
"""Seats of the isolated group: four gated bodies of one run at once, and the wake-ups of its workflow runs."""
SEATS_PER_SHARED_PROCESS: Final = 8

STAGES: Final = ('extract', 'clean', 'normalize', 'load')
"""The gated stages of one run, in the order of the nodes that own them."""


@dataclass(frozen=True)
class Published:
    label: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    pipeline: perennial.Graph[Label, Published]
    transform: perennial.Graph[Label, Done]
    normalize: perennial.Graph[Label, Done]
    load: perennial.DurableFunction[Label, Done, Any]
    extract: perennial.Task[Label, Done, Any]
    clean: perennial.Task[Label, Done, Any]
    normalize_task: perennial.Task[Label, Done, Any]
    load_step: perennial.Task[Label, Done, Any]
    publish: perennial.Task[Label, Published, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    extract = gated_task('ctl01_extract', 'extract', mode)
    clean = gated_task('ctl01_clean', 'clean', mode)
    normalize_task = gated_task('ctl01_normalize_task', 'normalize', mode)
    load_step = gated_task('ctl01_load_step', 'load', mode)

    if mode.blocking:

        @perennial.task('ctl01_publish', execution=execution, timeout=BODY_TIMEOUT)
        def publish(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Published]:
            ledger.record_start('publish', value.label, facts_of(attempt))
            ledger.apply_effect('publish', value.label, facts_of(attempt))
            return perennial.Ok(Published(label=value.label))

    else:

        @perennial.task('ctl01_publish', execution=execution, timeout=BODY_TIMEOUT)
        async def publish(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Published]:
            await ledger.record_start_async('publish', value.label, facts_of(attempt))
            await ledger.apply_effect_async('publish', value.label, facts_of(attempt))
            return perennial.Ok(Published(label=value.label))

    @perennial.graph(
        'ctl01_normalize', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Label(label='check'),),
    )
    def normalize(g: perennial.GraphBuilder, value: Label) -> perennial.GraphEnd[Done]:
        node = g.task('normalize_task', normalize_task, value)
        return g.end(output=node, completes_when=perennial.AllOf(node))

    @perennial.graph(
        'ctl01_transform', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Label(label='check'),),
    )
    def transform(g: perennial.GraphBuilder, value: Label) -> perennial.GraphEnd[Done]:
        cleaned = g.task('clean', clean, value)
        grandchild = g.child('normalize', normalize, value)
        return g.end(output=cleaned, completes_when=perennial.AllOf(cleaned, grandchild))

    if mode.blocking:

        @perennial.durable_function('ctl01_load', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def load(ctx: perennial.WorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            match ctx.run_step(load_step, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

    else:

        @perennial.durable_function('ctl01_load', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def load(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            match await ctx.run_step(load_step, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

    @perennial.graph(
        'ctl01_pipeline', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Label(label='check'),),
    )
    def pipeline(g: perennial.GraphBuilder, value: Label) -> perennial.GraphEnd[Published]:
        extracted = g.task('extract', extract, value)
        transformed = g.child('transform', transform, value)
        loaded = g.child('load', load, value)
        published = g.task('publish', publish, value, waits_for=perennial.AllOf(transformed, loaded))
        return g.end(output=published, completes_when=perennial.AllOf(extracted, published))

    definitions = perennial.Definitions(
        tasks=(extract, clean, normalize_task, load_step, publish),
        workflows=(pipeline, transform, normalize, load),
    )
    return Program(
        mode=mode, definitions=definitions, pipeline=pipeline, transform=transform, normalize=normalize, load=load,
        extract=extract, clean=clean, normalize_task=normalize_task, load_step=load_step, publish=publish,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'ctl01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
