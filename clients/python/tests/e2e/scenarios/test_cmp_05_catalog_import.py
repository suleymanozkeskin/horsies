# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-05 (composition): children that a deploy bug quarantined hold their parents visibly until a fixed build
runs and the operator unblocks each child."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_e import STEP_BOUND, child_run
from tests.e2e.scenarios.programs.catalog_import import (
    BUILD_FIXED,
    BUILD_VARIABLE,
    BUILD_WITH_BUG,
    CATALOG_ID,
    REBUILD_ID,
    Catalog,
    Normalized,
    Program,
    Rebuild,
    Rebuilt,
    Report,
    ShardPart,
    Sharded,
    program,
)
from tests.e2e.scenarios.programs.common import Mode

MODES: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]
END_BOUND: Final = timedelta(seconds=120)
"""From the unblock of every child to the end of both parents: two child graphs of three shard tasks each and four
normalize steps, on a worker that has just started."""
SKUS: Final = ('A1', 'X2', 'X3')
SHARDS: Final = 3

# The specification of CMP-05, written out from the scenario (never read from the program).
EXPECTED_IMPORT: Final = horsies.Completed(
    Report(
        catalog_id=CATALOG_ID,
        items=tuple(Normalized(sku=sku, text=f'normalized:{sku}') for sku in SKUS),
        sharded=Sharded(label='import', parts=(0, 1, 2)),
    )
)
EXPECTED_REBUILD: Final = horsies.Completed(
    Rebuilt(
        rebuild_id=REBUILD_ID, sharded=Sharded(label='rebuild', parts=(0, 1, 2)),
        item=Normalized(sku='X4', text='normalized:X4'),
    )
)
# The quarantine reason of each child that build 1 stops: a durable body that raises, a graph builder that raises.
QUARANTINED: Final = {
    'import/X2': horsies.QuarantineReason.WORKFLOW_CODE_RAISED,
    'import/X3': horsies.QuarantineReason.WORKFLOW_CODE_RAISED,
    'import/shards': horsies.QuarantineReason.GRAPH_BUILD_REFUSED,
    'rebuild/shards': horsies.QuarantineReason.GRAPH_BUILD_REFUSED,
    'rebuild/X4': horsies.QuarantineReason.WORKFLOW_CODE_RAISED,
}


async def quarantine_of(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef) -> horsies.Quarantine | None:
    state = await app.state(run)
    # guarantee: R44p
    assert isinstance(state, horsies.Found), state
    held = state.value.state
    return held.quarantine if isinstance(held, horsies.WorkflowRunQuarantined) else None


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_05_children_quarantined_by_a_deploy_bug_hold_their_parents_until_a_bulk_unblock(
    scenario: Scenario, mode: Mode
) -> None:
    prog: Program = program(mode)
    locator = f'tests.e2e.scenarios.programs.catalog_import:app_{mode.value}'
    first = scenario.workers.start(locator, name='build1', env={BUILD_VARIABLE: BUILD_WITH_BUG})
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, first.pid)
        imported = await when_range_open(lambda: app.start(prog.import_catalog, Catalog(CATALOG_ID, SKUS, SHARDS)))
        # guarantee: R45p
        assert isinstance(imported, horsies.Started), imported
        rebuilt = await when_range_open(lambda: app.start(prog.rebuild_index, Rebuild(REBUILD_ID, 'X4', SHARDS)))
        # guarantee: R49p
        assert isinstance(rebuilt, horsies.Started), rebuilt
        import_run, rebuild_run = imported.run, rebuilt.run

        children: dict[str, Any] = {  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
            'import/A1': await child_run(app, import_run, 'n_A1', prog.normalize_item, what='the run of n_A1'),
            'import/X2': await child_run(app, import_run, 'n_X2', prog.normalize_item, what='the run of n_X2'),
            'import/X3': await child_run(app, import_run, 'n_X3', prog.normalize_item, what='the run of n_X3'),
            'import/shards': await child_run(app, import_run, 'shards', prog.shard_index, what='the run of shards'),
            'rebuild/shards': await child_run(app, rebuild_run, 1, prog.shard_index, what='the shard child of rebuild'),
            'rebuild/X4': await child_run(app, rebuild_run, 2, prog.normalize_item, what='the item child of rebuild'),
        }

        async def all_quarantined() -> bool | None:
            for name in QUARANTINED:
                if await quarantine_of(app, children[name]) is None:
                    return None
            return True

        await wait_until(all_quarantined, bound=STEP_BOUND, what='the five children quarantined by build 1')
        ids: dict[str, horsies.QuarantineId] = {}
        for name, reason in QUARANTINED.items():
            held = await quarantine_of(app, children[name])
            # guarantee: W10
            assert held is not None and held.reason is reason, f'{name}: quarantine {held}, expected {reason}'
            ids[name] = held.id

        # The quarantined list names exactly those five runs; the parents stay open; no step of a quarantined child ran.
        listed = await app.ops.list_runs(horsies.RunFilter.quarantined(), page_size=inv.PAGE_SIZE)
        # guarantee: G10p
        assert isinstance(listed, horsies.Found), listed
        # guarantee: D34p
        assert {row.run for row in listed.value.items} == {children[name].id for name in QUARANTINED}, listed.value.items
        for parent in (import_run, rebuild_run):
            state = await app.state(parent)
            # guarantee: R41p
            assert isinstance(state, horsies.Found) and isinstance(state.value.state, horsies.WorkflowRunOpen), state
            # guarantee: R47p
            assert state.value.state.code is horsies.WorkflowRunStateCode.ACTIVE, state
            # guarantee: G11p
            assert isinstance(await app.wait(parent, max_wait=timedelta(0)), horsies.StillOpen)
        inv.check_effects_once(scenario.url, {'normalize': {'A1'}})
        # guarantee: G09p
        assert {s.key for s in ledger.body_starts(scenario.url)} == {'A1'}, ledger.body_starts(scenario.url)
        for name in QUARANTINED:
            # guarantee: R01p
            assert await inv.steps(app, children[name]) == [], f'{name}: a step ran before the unblock'

        # Deploy build 2; unblock each child with its current id; a second unblock with the old id is refused: the run is
        # not quarantined any more (NotQuarantined; QuarantineNotCurrent is for a run that is quarantined again).
        first.terminate()
        second = scenario.workers.start(locator, name='build2', env={BUILD_VARIABLE: BUILD_FIXED})
        await live_worker_id(app, second.pid)
        for name in QUARANTINED:
            unblocked = await app.unblock(children[name], quarantine=ids[name], reason=f'deploy fixed: unblock {name}')
            assert isinstance(unblocked, horsies.Applied), f'{name}: {unblocked}'
            again = await app.unblock(children[name], quarantine=ids[name], reason=f'again {name}')
            assert isinstance(again, horsies.NotApplied) and isinstance(again.reason, horsies.NotQuarantined), again
        import_end = await app.wait(import_run, max_wait=END_BOUND)
        rebuild_end = await app.wait(rebuild_run, max_wait=END_BOUND)
        assert import_end == EXPECTED_IMPORT, import_end
        assert rebuild_end == EXPECTED_REBUILD, rebuild_end

        # outcome_everywhere: both parents and every child, through wait, state, end event, and a fresh app.
        await inv.check_workflow_end(app, import_run, horsies.RunEndKind.COMPLETED, import_end)
        await inv.check_workflow_end(app, rebuild_run, horsies.RunEndKind.COMPLETED, rebuild_end)
        ends: list[tuple[Any, object]] = [(import_run, import_end), (rebuild_run, rebuild_end)]
        for name, child in children.items():
            waited = await app.wait(child, max_wait=timedelta(0))
            assert isinstance(waited, horsies.Completed), f'{name}: {waited}'
            await inv.check_workflow_end(app, child, horsies.RunEndKind.COMPLETED, waited)
            ends.append((child, waited))
        expected_nodes: dict[str, tuple[Any, object]] = {  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
            'n_A1': (prog.normalize_item, horsies.Completed(Normalized('A1', 'normalized:A1'))),
            'n_X2': (prog.normalize_item, horsies.Completed(Normalized('X2', 'normalized:X2'))),
            'n_X3': (prog.normalize_item, horsies.Completed(Normalized('X3', 'normalized:X3'))),
            'shards': (prog.shard_index, horsies.Completed(Sharded(label='import', parts=(0, 1, 2)))),
        }
        for node_id, (definition, expected) in expected_nodes.items():
            node = await app.step(import_run, node_id, definition)
            assert isinstance(node, horsies.Found) and node.value.outcome == expected, (node_id, node)
        shard_step = await app.step(rebuild_run, 1, prog.shard_index)
        assert isinstance(shard_step, horsies.Found) and shard_step.value.outcome == horsies.Completed(
            Sharded(label='rebuild', parts=(0, 1, 2))
        ), shard_step
        item_step = await app.step(rebuild_run, 2, prog.normalize_item)
        assert isinstance(item_step, horsies.Found) and item_step.value.outcome == horsies.Completed(
            Normalized('X4', 'normalized:X4')
        ), item_step

        # history_matches_effects: every task run of the shape has one completed attempt and its origin, and its
        # body start and effect count.
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_outcomes: list[tuple[Any, object]] = []
        task_origins: list[tuple[Any, object]] = []
        for name, sku in (('import/A1', 'A1'), ('import/X2', 'X2'), ('import/X3', 'X3'), ('rebuild/X4', 'X4')):
            child = children[name]
            step = await app.step(child, 1, prog.normalize_step)
            assert isinstance(step, horsies.Found), (name, step)
            ref = prog.normalize_step.ref(inv.task_run_id_of_step(step.value.facts))
            expected = horsies.Completed(Normalized(sku, f'normalized:{sku}'))
            task_runs[('normalize', sku)] = ref
            task_outcomes.append((ref, expected))
            task_origins.append((ref, horsies.SentByRun(run=child.id, step=1)))
        for graph_name, label in (('import/shards', 'import'), ('rebuild/shards', 'rebuild')):
            graph = children[graph_name]
            for number in range(SHARDS):
                node_id = f'shard_{number}'
                step = await app.step(graph, node_id, prog.shard_task)
                assert isinstance(step, horsies.Found), (graph_name, node_id, step)
                ref = prog.shard_task.ref(inv.task_run_id_of_step(step.value.facts))
                key = f'{label}:{number}'
                task_runs[('shard', key)] = ref
                task_outcomes.append((ref, horsies.Completed(ShardPart(label=label, number=number))))
                task_origins.append((ref, horsies.SentByRun(run=graph.id, step=step.value.facts.number)))
            collect_step = await app.step(graph, 'collect', prog.collect_task)
            assert isinstance(collect_step, horsies.Found), collect_step
            ref = prog.collect_task.ref(inv.task_run_id_of_step(collect_step.value.facts))
            task_runs[('collect', label)] = ref
            task_outcomes.append((ref, horsies.Completed(Sharded(label=label, parts=(0, 1, 2)))))
            task_origins.append((ref, horsies.SentByRun(run=graph.id, step=collect_step.value.facts.number)))
        report_step = await app.step(import_run, 'report', prog.report_task)
        assert isinstance(report_step, horsies.Found), report_step
        report_ref = prog.report_task.ref(inv.task_run_id_of_step(report_step.value.facts))
        task_runs[('report', CATALOG_ID)] = report_ref
        task_outcomes.append((report_ref, EXPECTED_IMPORT))
        task_origins.append((report_ref, horsies.SentByRun(run=import_run.id, step=report_step.value.facts.number)))
        await check_attempts_match_ledger(app, scenario.url, task_runs)
        for ref, outcome in task_outcomes:
            waited_task = await app.wait(ref, max_wait=timedelta(0))
            assert waited_task == outcome, (ref, waited_task, outcome)
        for ref, origin in task_origins:
            await inv.check_origin(app, ref, origin)
        await check_fresh_app_reads(prog.definitions, scenario.url, ends + task_outcomes)

        # history: each quarantined child records its quarantine with the reason, then the operator's unblock, then ends.
        for name, reason in QUARANTINED.items():
            events = await inv.history(app, children[name])
            quarantined = inv.events_of(events, horsies.WorkflowRunQuarantinedEvent)
            # guarantee: G21
            assert [(e.reason, e.quarantine_id) for e in quarantined] == [(reason, ids[name])], f'{name}: {quarantined}'
            causes = await inv.state_causes(app, children[name])
            # guarantee: G21
            assert horsies.StateChangeCause.UNBLOCKED_BY_OPERATOR in causes, f'{name}: {causes}'
            assert causes.count(horsies.StateChangeCause.UNBLOCKED_BY_OPERATOR) == 1, f'{name}: {causes}'
            assert inv.events_of(events, horsies.CommandAppliedEvent) == [], (
                f'{name}: an unblock changes state and is recorded as WorkflowRunStateChanged UNBLOCKED_BY_OPERATOR'
            )
            kinds = [type(event) for _, event in events]
            assert kinds.index(horsies.WorkflowRunQuarantinedEvent) < kinds.index(horsies.WorkflowRunEndedEvent)
        a1_causes = await inv.state_causes(app, children['import/A1'])
        assert horsies.StateChangeCause.UNBLOCKED_BY_OPERATOR not in a1_causes, a1_causes

        # effects_once and bodies_bounded: every normalize and shard step ran once, none before the unblock.
        shard_keys = {f'{label}:{n}' for label in ('import', 'rebuild') for n in range(SHARDS)}
        inv.check_effects_once(
            scenario.url,
            {
                'normalize': {'A1', 'X2', 'X3', 'X4'}, 'shard': shard_keys, 'collect': {'import', 'rebuild'},
                'report': {CATALOG_ID},
            },
        )
        starts: dict[tuple[str, str], int] = {('normalize', sku): 1 for sku in ('A1', 'X2', 'X3', 'X4')}
        starts.update({('shard', key): 1 for key in shard_keys})
        starts.update({('collect', 'import'): 1, ('collect', 'rebuild'): 1, ('report', CATALOG_ID): 1})
        inv.check_body_starts(scenario.url, starts)

        # lineage: each child names the node or step of its parent.
        await inv.check_origin(app, import_run, horsies.SentByCaller())
        await inv.check_origin(app, rebuild_run, horsies.SentByCaller())
        for name, child in children.items():
            parent, _, label = name.partition('/')
            if parent == 'import':
                position = {'A1': 1, 'X2': 2, 'X3': 3, 'shards': 4}[label]
                await inv.check_origin(app, child, horsies.SentByRun(run=import_run.id, step=position))
            else:
                position = {'shards': 1, 'X4': 2}[label]
                await inv.check_origin(app, child, horsies.SentByRun(run=rebuild_run.id, step=position))
        await inv.check_no_stuck_run(app)
