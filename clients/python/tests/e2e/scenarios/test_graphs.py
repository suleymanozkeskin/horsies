# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Graph scenarios of the catalog (GRF-...), on live workers."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final, cast

import pytest

import perennial

import perennial.sets
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.helpers_a import RECOVERY_BOUND, check_attempts_match_ledger, check_fresh_app_reads, wait_for_end
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until, when_range_open
from tests.e2e.scenarios.programs import publish_node as pn
from tests.e2e.scenarios.programs.common import RETRY_DELAY, Mode
from tests.e2e.scenarios.programs.invoices import (
    INVOICE_GATE,
    RATE_ATTEMPTS,
    RATE_BUSY,
    InvoiceIn,
    Program,
    RateBusy,
    ReviewReport,
    key_of,
    program,
)

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a graph may take to end, or a gated node to show, on a loaded machine."""

OPEN_PROBE: Final = timedelta(milliseconds=100)
"""The wait on a graph that is held open at its gate (the catalog entry: a wait of 0.1 s reads StillOpen)."""

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]

# The specification of the completed nodes of invoice_dag: node -> (base, parents). A node returns its base plus
# the values of its parents; `fetch` has the literal parent 0.
VALUE_SPEC: Final[dict[str, tuple[int, tuple[str, ...]]]] = {
    'fetch': (1, ()),
    'validate': (10, ('fetch',)),
    'enrich': (100, ('validate',)),
    'line_a': (1000, ('enrich',)),
    'line_b': (2000, ('enrich',)),
    'line_c': (3000, ('enrich',)),
    'line_d': (4000, ('enrich',)),
    'left': (5, ('line_a',)),
    'right': (6, ('line_a',)),
    'merge': (7, ('left', 'right')),
    'l1_x': (20, ('line_b',)),
    'l1_y': (30, ('line_c',)),
    'l2': (40, ('l1_x', 'l1_y')),
    'l3': (50, ('l2', 'merge')),
}
FAILED_NODES: Final = ('bad_tax', 'rate_lookup')
SKIPPED_NODES: Final = ('post_tax', 'ledger_tax')
ALL_DAG_NODES: Final = (*VALUE_SPEC, *FAILED_NODES, *SKIPPED_NODES, 'review')
DAG: Final = 'i1'
SOLO: Final = 's1'
CHAIN: Final = 'f1'


def expected_value(node: str) -> int:
    base, parents = VALUE_SPEC[node]
    return base + sum(expected_value(p) for p in parents)


EXPECTED_REVIEW: Final = ReviewReport(
    invoice_id=DAG,
    merge_value=7 + (5 + 1000 + 111) + (6 + 1000 + 111),  # merge = 7 + left + right; line_a = 1000 + enrich (111)
    merge_completed=True,
    failed=('UNHANDLED_EXCEPTION', RATE_BUSY),
    tax_chain='NODE_SKIPPED',
)


def definition_of(prog: Program, node: str) -> inv.AnyDefinition:
    """The task definition that the node runs."""
    match node:
        case 'merge' | 'l3':
            return prog.pair_step
        case 'l2':
            return prog.many_step
        case 'bad_tax':
            return prog.tax_raiser
        case 'rate_lookup':
            return prog.rate_lookup
        case 'review':
            return prog.review_task
        case _:
            return prog.chain_step


def is_system_failure(outcome: object, code: perennial.BuiltInCode) -> bool:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    return (
        isinstance(outcome, perennial.NotCompleted)
        and isinstance(outcome.reason, perennial.BuiltInFailure)
        and outcome.reason.code is code
    )


def is_skipped(outcome: object) -> bool:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    return isinstance(outcome, perennial.NotCompleted) and isinstance(outcome.reason, perennial.NodeSkipped)


async def read_node(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, node: str, definition: inv.AnyDefinition
) -> perennial.StepState[object, object, object]:
    # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and an outcome
    found = cast(
        'perennial.sets.GraphStepReadOutcome[perennial.StepState[object, object, object]] | perennial.sets.DurableStepReadOutcome[perennial.StepState[object, object, object]]',
        await app.step(run, node, definition),  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and an outcome
    )
    # guarantee: G1
    assert isinstance(found, perennial.Found), f'node {node}: {found}'
    return found.value


async def check_open_graph(app: perennial.AsyncPerennial, prog: Program, run: perennial.AnyGraphRunRef, scenario_url: str) -> None:
    """While `fetch` stands at its gate: the graph reads open, only `fetch` has started, and every other node is
    pending without a run (a join does not begin before its parents ended)."""
    waited = await app.wait(run, max_wait=OPEN_PROBE)
    # guarantee: G2
    assert isinstance(waited, perennial.StillOpen), f'a wait on an open graph read {waited}'
    # guarantee: G3
    assert waited.state is perennial.WorkflowRunStateCode.ACTIVE, waited
    state = await app.state(run)
    # guarantee: G4
    assert isinstance(state, perennial.Found) and state.value.state == perennial.WorkflowRunOpen(code=waited.state), state
    steps = await inv.steps(app, run)
    # guarantee: G11
    assert sorted(s.node for s in steps) == sorted(ALL_DAG_NODES), [s.node for s in steps]
    for step in steps:
        # guarantee: E7
        assert isinstance(step, perennial.StepOpen), f'node {step.node} is not open while fetch holds the graph: {step}'
        if step.node == 'fetch':
            # guarantee: G17
            assert step.state is perennial.StepStateCode.STARTED, step
        else:
            assert step.run == perennial.StepRunNotMadeYet(), f'node {step.node} has a run before its parents ended: {step}'
    started = {s.key for s in ledger.body_starts(scenario_url, 'node') if s.key.startswith(f'{DAG}:')}
    assert started == {key_of(DAG, 'fetch')}, f'bodies started while fetch holds the graph: {started}'
    pending = await app.step(run, 'merge', prog.pair_step)
    assert isinstance(pending, perennial.Found) and isinstance(pending.value.facts, perennial.StepOpen), pending
    assert isinstance(pending.value.outcome, perennial.SubjectNotEnded), pending


async def check_dag_nodes(app: perennial.AsyncPerennial, prog: Program, run: perennial.AnyGraphRunRef) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """Every node of invoice_dag reads its specified outcome through `app.step` and `app.steps`; gives each step's
    task run ref (None for a node that made no run)."""
    runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    listed = {s.node: s for s in await inv.steps(app, run)}
    assert sorted(listed) == sorted(ALL_DAG_NODES), sorted(listed)
    for node in ALL_DAG_NODES:
        state = await read_node(app, run, node, definition_of(prog, node))
        facts = state.facts
        assert facts.node == node and facts.kind is perennial.StepKind.TASK, facts
        assert state.facts == listed[node], f'node {node}: app.step and app.steps disagree'
        if node in VALUE_SPEC:
            assert state.outcome == perennial.Completed(expected_value(node)), f'node {node}: {state.outcome}'
            assert isinstance(facts, perennial.StepEnded) and facts.end is perennial.RunEndKind.COMPLETED, facts
        elif node == 'review':
            assert state.outcome == perennial.Completed(EXPECTED_REVIEW), state.outcome
            assert isinstance(facts, perennial.StepEnded) and facts.end is perennial.RunEndKind.COMPLETED, facts
        elif node == 'bad_tax':
            assert is_system_failure(state.outcome, perennial.BuiltInCode.UNHANDLED_EXCEPTION), state.outcome
            assert isinstance(facts, perennial.StepEnded) and facts.end is perennial.RunEndKind.FAILED, facts
        elif node == 'rate_lookup':
            assert state.outcome == RateBusy(invoice_id=DAG), state.outcome
            assert isinstance(facts, perennial.StepEnded) and facts.end is perennial.RunEndKind.FAILED, facts
        else:
            assert is_skipped(state.outcome), f'node {node}: {state.outcome}'
            assert isinstance(facts, perennial.StepSkipped), f'node {node} is not skipped: {facts}'
        if isinstance(facts, perennial.StepEnded):
            assert isinstance(facts.run, perennial.StepHasRun), facts
            runs[node] = inv.ref_of_definition(definition_of(prog, node), facts.run.run_id)
    return runs


async def check_join_order(app: perennial.AsyncPerennial, url: str, run: perennial.AnyWorkflowRunRef) -> None:
    """A node began only after every parent that it waits for ended: after the parent step's end time, and after the
    effect of a completed parent; for the review, after the step ends of the failed parents too; rate_lookup started
    three times, one retry delay apart."""
    starts = ledger.start_times(url, 'node')
    applied = ledger.effect_times(url, 'node')
    ended_steps = {
        s.node: s.recorded_at for s in await inv.steps(app, run)
        if isinstance(s, perennial.StepEnded) and s.node is not None
    }
    for node, (_, parents) in VALUE_SPEC.items():
        first_start = starts[key_of(DAG, node)][0]
        for parent in parents:
            parent_done = applied[key_of(DAG, parent)]
            assert first_start >= parent_done, f'{node} began before its parent {parent} completed'
            assert first_start >= ended_steps[parent], f'{node} began before its parent {parent} step ended'
    review_start = starts[key_of(DAG, 'review')][0]
    assert review_start >= applied[key_of(DAG, 'merge')], 'review began before merge completed'
    assert review_start >= ended_steps['merge'], 'review began before merge step ended'
    for failed in FAILED_NODES:
        assert review_start >= ended_steps[failed], f'review began before {failed} step ended'
        assert review_start >= starts[key_of(DAG, failed)][-1], f'review began before {failed} started its last body'
    rate_starts = starts[key_of(DAG, 'rate_lookup')]
    assert len(rate_starts) == RATE_ATTEMPTS, rate_starts
    for earlier, later in zip(rate_starts, rate_starts[1:], strict=False):
        assert later - earlier >= RETRY_DELAY, f'rate_lookup retried after {later - earlier}, the delay is {RETRY_DELAY}'
    for chain_node in ('post_tax', 'ledger_tax'):
        assert key_of(DAG, chain_node) not in starts, f'skipped node {chain_node} started a body'


async def check_attempts(app: perennial.AsyncPerennial, url: str, runs: dict[str, Any]) -> None:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """history_matches_effects: each applied effect belongs to the one completed attempt of its node's task run;
    rate_lookup has three failed attempts; bad_tax one attempt that did not complete."""
    applied = {e.key: e for e in ledger.effects(url) if e.effect == 'node'}
    for node, run in runs.items():
        attempts = await inv.attempts(app, run)
        assert all(isinstance(a, perennial.AttemptEnded) for a in attempts), f'{node}: {attempts}'
        if node == 'rate_lookup':
            assert len(attempts) == RATE_ATTEMPTS, attempts
            assert all(isinstance(a.end, perennial.AttemptFailed) for a in attempts), attempts
            assert all(a.end.error.code == RATE_BUSY for a in attempts), attempts
        elif node == 'bad_tax':
            assert len(attempts) == 1 and not isinstance(attempts[0].end, perennial.AttemptCompleted), attempts
        else:
            assert len(attempts) == 1 and isinstance(attempts[0].end, perennial.AttemptCompleted), f'{node}: {attempts}'
            assert applied[key_of(DAG, node)].attempt == attempts[0].number, f'{node}: effect and attempt differ'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_grf_01_invoice_graphs_run_every_shape_and_every_node_reads_back_its_specified_outcome(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.invoices:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.invoice_dag, InvoiceIn(invoice_id=DAG)))
        assert isinstance(started, perennial.Started), started
        dag = started.run
        solo_started = await app.start(prog.solo_graph, InvoiceIn(invoice_id=SOLO))
        chain_started = await app.start(prog.failing_chain, InvoiceIn(invoice_id=CHAIN))
        assert isinstance(solo_started, perennial.Started) and isinstance(chain_started, perennial.Started)

        async def fetch_at_gate() -> bool | None:
            return True if key_of(DAG, 'fetch') in {s.key for s in ledger.body_starts(scenario.url, 'node')} else None

        await wait_until(fetch_at_gate, bound=STEP_BOUND, what='fetch at its gate')
        solo_end = await app.wait(solo_started.run, max_wait=STEP_BOUND)
        chain_end = await app.wait(chain_started.run, max_wait=STEP_BOUND)
        assert solo_end == perennial.Completed(7 + 35), solo_end
        assert isinstance(chain_end, perennial.NotCompleted) and isinstance(chain_end.reason, perennial.EndJoinNotMet), chain_end
        await check_open_graph(app, prog, dag, scenario.url)

        ledger.open_gate(scenario.url, INVOICE_GATE)
        end = await app.wait(dag, max_wait=STEP_BOUND)
        assert end == perennial.Completed(EXPECTED_REVIEW), end

        # outcome_everywhere: wait, state and the history end event agree on every graph.
        await inv.check_workflow_end(app, dag, perennial.RunEndKind.COMPLETED, end)
        await inv.check_workflow_end(app, solo_started.run, perennial.RunEndKind.COMPLETED, solo_end)
        await inv.check_end_reads(
            app, chain_started.run, perennial.RunEndKind.FAILED,
            lambda o: isinstance(o, perennial.NotCompleted) and isinstance(o.reason, perennial.EndJoinNotMet), subject='failing_chain',
        )

        # Every node of every graph reads back its specified outcome.
        dag_runs = await check_dag_nodes(app, prog, dag)
        assert sorted(dag_runs) == sorted(n for n in ALL_DAG_NODES if n not in SKIPPED_NODES)
        solo = await read_node(app, solo_started.run, 'solo', prog.chain_step)
        assert solo.outcome == perennial.Completed(42), solo
        assert isinstance(solo.facts, perennial.StepEnded), solo.facts
        solo_run = prog.chain_step.ref(inv.task_run_id_of_step(solo.facts))
        chain_runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for node, definition in (('c1', prog.chain_step), ('c2', prog.tax_raiser), ('c3', prog.chain_step), ('c4', prog.chain_step)):
            state = await read_node(app, chain_started.run, node, definition)
            if node == 'c1':
                assert state.outcome == perennial.Completed(1), state
            elif node == 'c2':
                assert is_system_failure(state.outcome, perennial.BuiltInCode.UNHANDLED_EXCEPTION), state
            else:
                assert is_skipped(state.outcome) and isinstance(state.facts, perennial.StepSkipped), state
            if isinstance(state.facts, perennial.StepEnded):
                chain_runs[node] = definition.ref(inv.task_run_id_of_step(state.facts))
        assert sorted(chain_runs) == ['c1', 'c2']

        # effects_once, bodies_bounded: the specified effects, and one start per body except rate_lookup.
        completed = (*VALUE_SPEC, 'review')
        inv.check_effects_once(
            scenario.url,
            {'node': {key_of(DAG, n) for n in completed} | {key_of(SOLO, 'solo'), key_of(CHAIN, 'c1')}},
        )
        starts = {('node', key_of(DAG, n)): 1 for n in (*completed, 'bad_tax')}
        starts[('node', key_of(DAG, 'rate_lookup'))] = RATE_ATTEMPTS
        starts[('node', key_of(SOLO, 'solo'))] = 1
        starts[('node', key_of(CHAIN, 'c1'))] = 1
        starts[('node', key_of(CHAIN, 'c2'))] = 1
        inv.check_body_starts(scenario.url, starts)
        await check_join_order(app, scenario.url, dag)

        # history_matches_effects: attempts of every task run (the DAG nodes, solo and the two chain nodes) against
        # the ledger, and a fresh app reads each workflow end.
        await check_attempts(app, scenario.url, dag_runs)
        all_runs: dict[tuple[str, str], Any] = {('node', key_of(DAG, node)): run for node, run in dag_runs.items()}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        all_runs[('node', key_of(SOLO, 'solo'))] = solo_run
        for node, run in chain_runs.items():
            all_runs[('node', key_of(CHAIN, node))] = run
        await check_attempts_match_ledger(app, scenario.url, all_runs)
        await check_fresh_app_reads(
            prog.definitions, scenario.url,
            [(dag, end), (solo_started.run, solo_end), (chain_started.run, chain_end)],
        )
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_grf_01_publish_as_writes_the_node_value_with_the_node_completion(
    scenario: Scenario, mode: Mode
) -> None:
    prog = pn.program(mode)
    locator = f'tests.e2e.scenarios.programs.publish_node:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, first.pid)
        started = await when_range_open(lambda: app.start(prog.publish_graph, pn.NodeIn(label='P1')))
        assert isinstance(started, perennial.Started), started
        run = started.run

        async def produce_at_gate() -> bool | None:
            return True if any(s.key == 'P1' for s in ledger.body_starts(scenario.url, 'publish_produce')) else None

        await wait_until(produce_at_gate, bound=STEP_BOUND, what='the publish node body at its gate')
        # guarantee: G12p
        assert await app.published(run, pn.NODE_VALUE) == perennial.NotPublishedYet()
        ledger.open_gate(scenario.url, pn.PUBLISH_GATE)

        async def publish_ended() -> bool | None:
            found = await app.step(run, 'publish', prog.produce)
            assert isinstance(found, perennial.Found), found
            return True if isinstance(found.value.facts, perennial.StepEnded) else None

        await wait_until(publish_ended, bound=STEP_BOUND, what='the publish node ended')
        # guarantee: G12p
        assert await app.published(run, pn.NODE_VALUE) == perennial.Published(pn.PUBLISHED_VALUE)

        async def after_at_gate() -> bool | None:
            return True if any(s.key == 'P1' for s in ledger.body_starts(scenario.url, 'publish_after')) else None

        await wait_until(after_at_gate, bound=STEP_BOUND, what='the next node body at its gate')
        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        # guarantee: G12p
        assert await app.published(run, pn.NODE_VALUE) == perennial.Published(pn.PUBLISHED_VALUE)
        ledger.open_gate(scenario.url, pn.AFTER_GATE)
        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        assert end == perennial.Completed(0), end
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        # guarantee: G12p
        assert await app.published(run, pn.NODE_VALUE) == perennial.Published(pn.PUBLISHED_VALUE)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])
        inv.check_effects_once(scenario.url, {'publish_produce': {'P1'}, 'publish_after': {'P1'}})
        inv.check_body_starts(scenario.url, {('publish_produce', 'P1'): 1, ('publish_after', 'P1'): 2})
        await inv.check_no_stuck_run(app)
