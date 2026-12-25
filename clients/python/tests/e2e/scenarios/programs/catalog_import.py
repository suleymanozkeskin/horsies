# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-05: catalog import, a deploy bug and its bulk repair.

Two builds of one program, chosen by the environment variable `HORSIES_E2E_CMP05_BUILD` that a worker reads at import:
- build 1 has a bug: the durable function `normalize_item` raises for a sku that starts with `X`, and the graph builder
  `shard_index` builds two nodes with one id when the shard count is 3 (a graph that the engine refuses, so no node
  was made and no body ran);
- build 2 is fixed.
The code of both builds is the same text: only the variable differs, so a run that build 1 quarantined holds no journal
that build 2 could contradict.

Parents: graph `import_catalog` (a child durable `normalize_item` for each sku, a child graph `shard_index`, a report
task) and durable `rebuild_index` (starts the child graph `shard_index` and the child durable `normalize_item` for one
sku, and waits for both).

`program(mode)` builds the definitions (async bodies: isolated and shared_async); `app_<mode>` is the worker app.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios.helpers_e import effect_core, sync_task
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, mixed_worker, worker_app
from tests import environment

BUILD_VARIABLE: Final = 'HORSIES_E2E_CMP05_BUILD'
BUILD_WITH_BUG: Final = '1'
BUILD_FIXED: Final = '2'
BUG_IN_THIS_PROCESS: Final = environment.variable_or(BUILD_VARIABLE, BUILD_FIXED) == BUILD_WITH_BUG
"""True in a worker of build 1. Read once at import, as a deployed build is fixed for the life of its process."""
BUGGY_SHARD_COUNT: Final = 3
BUGGY_SKU_PREFIX: Final = 'X'
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEATS_PER_SHARED_PROCESS: Final = 8
ISOLATED_PROCESSES: Final = 6
CATALOG_ID: Final = 'c1'
REBUILD_ID: Final = 'r1'


@horsies.signal('cmp05_frontier_signal', buffer_limit=2, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class FrontierSignal(horsies.Signal):
    label: str


@dataclass(frozen=True)
class Catalog:
    catalog_id: str
    skus: tuple[str, ...]
    shards: int


@dataclass(frozen=True)
class Rebuild:
    rebuild_id: str
    sku: str
    shards: int


@dataclass(frozen=True)
class Item:
    sku: str


@dataclass(frozen=True)
class Normalized:
    sku: str
    text: str


@dataclass(frozen=True)
class ShardIn:
    label: str
    count: int


@dataclass(frozen=True)
class ShardTaskIn:
    label: str
    number: int


@dataclass(frozen=True)
class ShardPart:
    label: str
    number: int


@dataclass(frozen=True)
class CollectIn:
    label: str
    parts: tuple[ShardPart, ...]


@dataclass(frozen=True)
class Sharded:
    label: str
    parts: tuple[int, ...]


@dataclass(frozen=True)
class ReportIn:
    catalog_id: str
    items: tuple[Normalized, ...]
    sharded: Sharded


@dataclass(frozen=True)
class Report:
    catalog_id: str
    items: tuple[Normalized, ...]
    sharded: Sharded


@dataclass(frozen=True)
class Rebuilt:
    rebuild_id: str
    sharded: Sharded
    item: Normalized


def normalized_text(sku: str) -> str:
    return f'normalized:{sku}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    import_catalog: horsies.Graph[Catalog, Report]
    rebuild_index: horsies.DurableFunction[Rebuild, Rebuilt, Any]
    normalize_item: horsies.DurableFunction[Item, Normalized, Any]
    shard_index: horsies.Graph[ShardIn, Sharded]
    explode_index: horsies.Graph[ShardIn, Sharded]
    frontier: horsies.DurableFunction[Item, Normalized, Any]
    frontier_kid: horsies.DurableFunction[Item, Normalized, Any]
    frontier_step: horsies.Task[Item, Normalized, Any]
    normalize_step: horsies.Task[Item, Normalized, Any]
    shard_task: horsies.Task[ShardTaskIn, ShardPart, Any]
    collect_task: horsies.Task[CollectIn, Sharded, Any]
    report_task: horsies.Task[ReportIn, Report, Any]


@functools.cache
def program(mode: Mode) -> Program:
    assert not mode.blocking, 'CMP-05 runs on async bodies (isolated and shared_async)'
    execution = mode.execution
    normalize_step = sync_task(
        'cmp05_normalize_step', mode,
        effect_core('normalize', lambda v: v.sku, lambda v: Normalized(sku=v.sku, text=normalized_text(v.sku))),
        input_type=Item, ok_type=Normalized,
    )
    shard_task = sync_task(
        'cmp05_shard', mode,
        effect_core('shard', lambda v: f'{v.label}:{v.number}', lambda v: ShardPart(label=v.label, number=v.number)),
        input_type=ShardTaskIn, ok_type=ShardPart,
    )
    collect_task = sync_task(
        'cmp05_collect', mode,
        effect_core('collect', lambda v: v.label, lambda v: Sharded(label=v.label, parts=tuple(p.number for p in v.parts))),
        input_type=CollectIn, ok_type=Sharded,
    )
    report_task = sync_task(
        'cmp05_report', mode,
        effect_core('report', lambda v: v.catalog_id, lambda v: Report(catalog_id=v.catalog_id, items=v.items, sharded=v.sharded)),
        input_type=ReportIn, ok_type=Report,
    )

    @horsies.durable_function('cmp05_normalize_item', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def normalize_item(ctx: horsies.AsyncWorkflowContext, value: Item) -> horsies.WorkflowResult[Normalized]:
        if BUG_IN_THIS_PROCESS and value.sku.startswith(BUGGY_SKU_PREFIX):
            raise RuntimeError(f'normalize_item {value.sku}: the bug of build 1')
        match await ctx.run_step(normalize_step, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.task('cmp05_frontier_step', execution=execution, timeout=BODY_TIMEOUT)
    async def frontier_step(attempt: horsies.AsyncAttempt, value: Item) -> horsies.TaskResult[Normalized]:
        from tests.e2e.scenarios import ledger
        from tests.e2e.scenarios.programs.common import facts_of

        await ledger.record_start_async('frontier_step', value.sku, facts_of(attempt))
        closed = await ledger.wait_gate_or_stop_async(
            f'frontier_step:{value.sku}',
            lambda: isinstance(attempt.stop_request(), horsies.StopRequested),
        )
        if isinstance(closed, ledger.GateStopped):
            return horsies.Ok(Normalized(sku=value.sku, text='stopped'))
        if isinstance(closed, ledger.GateTimedOut):
            raise RuntimeError(f'frontier_step {value.sku}: gate {closed.gate} never opened')
        await ledger.apply_effect_async('frontier_step', value.sku, facts_of(attempt))
        return horsies.Ok(Normalized(sku=value.sku, text=normalized_text(value.sku)))

    @horsies.durable_function(
        'cmp05_frontier_kid', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(FrontierSignal,)
    )
    async def frontier_kid(ctx: horsies.AsyncWorkflowContext, value: Item) -> horsies.WorkflowResult[Normalized]:
        match await ctx.wait_first(FrontierSignal.arrival(match_key=f'kid:{value.sku}'), until=timedelta(minutes=10)):
            case horsies.First(horsies.SignalReceived()):
                return horsies.Ok(Normalized(sku=value.sku, text='kid-done'))
            case horsies.TimeReached():
                raise RuntimeError(f'frontier_kid {value.sku}: no signal')

    @horsies.durable_function(
        'cmp05_frontier', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(FrontierSignal,)
    )
    async def frontier(ctx: horsies.AsyncWorkflowContext, value: Item) -> horsies.WorkflowResult[Normalized]:
        await ctx.start_step(frontier_step, value)
        await ctx.start_child(frontier_kid, value, when_parent_ends=horsies.ChildAtParentEnd.CANCEL)
        await ctx.wait_first(FrontierSignal.arrival(match_key=value.sku), until=timedelta(minutes=10))
        raise RuntimeError(f'frontier {value.sku}: escaping exception')

    @horsies.graph(
        'cmp05_explode_index', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(ShardIn(label='check', count=2),),
    )
    def explode_index(g: horsies.GraphBuilder, value: ShardIn) -> horsies.GraphEnd[Sharded]:
        if BUG_IN_THIS_PROCESS and value.count == 4:
            raise KeyError('explode_index: the bug of build 1')
        shards = [g.task(f'shard_{n}', shard_task, ShardTaskIn(label=value.label, number=n)) for n in range(value.count)]
        collect = g.task(
            'collect', collect_task, CollectIn(label=value.label, parts=horsies.values_of(shards)),
            waits_for=horsies.AllOf(*shards),
        )
        return g.end(output=collect, completes_when=horsies.AllOf(collect))

    @horsies.graph(
        'cmp05_shard_index', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(ShardIn(label='check', count=2),),
    )
    def shard_index(g: horsies.GraphBuilder, value: ShardIn) -> horsies.GraphEnd[Sharded]:
        numbers = list(range(value.count))
        if BUG_IN_THIS_PROCESS and value.count == BUGGY_SHARD_COUNT:
            numbers[-1] = numbers[-2]  # the bug of build 1: two shard nodes with one id, a graph that the engine refuses
        shards = [g.task(f'shard_{n}', shard_task, ShardTaskIn(label=value.label, number=n)) for n in numbers]
        collect = g.task(
            'collect', collect_task, CollectIn(label=value.label, parts=horsies.values_of(shards)),
            waits_for=horsies.AllOf(*shards),
        )
        return g.end(output=collect, completes_when=horsies.AllOf(collect))

    @horsies.graph(
        'cmp05_import_catalog', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(Catalog(catalog_id='check', skus=('A1',), shards=2),),
    )
    def import_catalog(g: horsies.GraphBuilder, value: Catalog) -> horsies.GraphEnd[Report]:
        items = [g.child(f'n_{sku}', normalize_item, Item(sku=sku)) for sku in value.skus]
        shards = g.child('shards', shard_index, ShardIn(label='import', count=value.shards))
        explode = g.child('explode', explode_index, ShardIn(label='explode', count=4))
        report = g.task(
            'report', report_task,
            ReportIn(
                catalog_id=value.catalog_id, items=horsies.values_of(items),  # pyright: ignore[reportArgumentType]  # SAFETY: the placeholder of `values_of`, `outcomes_of` or `outcome()` stands for the values that the core binds before the task runs; the input record declares the type of those values, which the checker cannot relate to the placeholder
                sharded=shards.value(),
            ),
            waits_for=horsies.AllOf(*items, shards, explode),
        )
        return g.end(output=report, completes_when=horsies.AllOf(report))

    @horsies.durable_function('cmp05_rebuild_index', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def rebuild_index(ctx: horsies.AsyncWorkflowContext, value: Rebuild) -> horsies.WorkflowResult[Rebuilt]:
        cancel = horsies.ChildAtParentEnd.CANCEL
        shards = await ctx.start_child(
            shard_index, ShardIn(label='rebuild', count=value.shards), when_parent_ends=cancel
        )
        item = await ctx.start_child(normalize_item, Item(sku=value.sku), when_parent_ends=cancel)
        match await ctx.wait_all(shards, item):
            case (horsies.Completed(sharded), horsies.Completed(normalized)):
                return horsies.Ok(Rebuilt(rebuild_id=value.rebuild_id, sharded=sharded, item=normalized))
            case (horsies.NotCompleted() as failure, _) | (_, horsies.NotCompleted() as failure):
                return failure

    definitions = horsies.Definitions(
        tasks=(normalize_step, shard_task, collect_task, report_task, frontier_step),
        workflows=(import_catalog, rebuild_index, normalize_item, shard_index, explode_index, frontier, frontier_kid),
    )
    return Program(
        mode=mode, definitions=definitions, import_catalog=import_catalog, rebuild_index=rebuild_index,
        normalize_item=normalize_item, shard_index=shard_index, explode_index=explode_index, frontier=frontier,
        frontier_kid=frontier_kid, frontier_step=frontier_step, normalize_step=normalize_step, shard_task=shard_task,
        collect_task=collect_task, report_task=report_task,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'cmp05-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async)."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
