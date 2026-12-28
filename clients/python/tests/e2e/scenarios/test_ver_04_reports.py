# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-04: report graphs across deploys. A built graph does not change when a build with another builder
deploys; a run that is not built yet waits while only a build without the report is up, and builds when a build with
the report is back."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WorkerProcess, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_h import STEP_BOUND
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.monthly_report import (
    BAD_INPUT_BUILD,
    BUILD_VARIABLE,
    FOUR_SECTIONS_BUILD,
    NO_REPORT_BUILD,
    THREE_SECTIONS_BUILD,
    Approve,
    Month,
    Ping,
    Pong,
    Report,
    program,
)

MODES: Final = [pytest.param(Mode.ISOLATED, id='isolated'), pytest.param(Mode.SHARED_ASYNC, id='shared_async')]
END_BOUND: Final = timedelta(seconds=60)
M1, M2, M3 = '2026-11', '2026-12', '2027-01'


async def nodes_of(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> list[str]:
    """The node ids of a built graph run, in step order; empty while the graph is not built."""
    return [s.node for s in await inv.steps(app, run)]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_04_a_built_graph_keeps_its_nodes_across_a_deploy_and_an_unbuilt_one_waits_for_a_build_with_the_report(
    scenario: Scenario, mode: Mode
) -> None:
    builds = {n: program(mode, n) for n in (THREE_SECTIONS_BUILD, FOUR_SECTIONS_BUILD, NO_REPORT_BUILD)}
    report = builds[THREE_SECTIONS_BUILD]
    locator = f'tests.e2e.scenarios.programs.monthly_report:app_{mode.value}'
    url = scenario.url

    def worker(name: str, build: int) -> WorkerProcess:
        return scenario.workers.start(locator, name=name, env={BUILD_VARIABLE: str(build)})

    report_graph = report.monthly_report
    # guarantee: G16p
    assert report_graph is not None, 'build 1 has the monthly_report graph'
    async with open_app(report.definitions, url) as app, open_app(builds[NO_REPORT_BUILD].definitions, url) as app_no_report:
        w1 = worker('build1', THREE_SECTIONS_BUILD)
        build1_id = await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(report_graph, Month(month=M1)))
        # guarantee: G24
        assert isinstance(started, perennial.Started), started
        m1 = started.run

        async def built() -> list[str] | None:
            nodes = await nodes_of(app, m1)
            return nodes or None

        first_nodes = await wait_until(built, bound=STEP_BOUND, what='M1 built by build 1')
        # guarantee: C22p
        assert first_nodes == ['approval', 'section_1', 'section_2', 'section_3', 'assemble'], first_nodes

        # build 2 builds four sections from the same input. M1 was built by build 1: it keeps its three sections, and
        # it completes on build 2. A run started on build 2 is built with four sections (the control).
        w1.terminate()
        w2 = worker('build2', FOUR_SECTIONS_BUILD)
        build2_id = await live_worker_id(app, w2.pid)
        started = await when_range_open(lambda: app.start(report_graph, Month(month=M3)))
        assert isinstance(started, perennial.Started), started
        m3 = started.run
        m3_nodes = await wait_until(
            lambda: built_nodes(app, m3), bound=STEP_BOUND, what='M3 built by build 2'
        )
        assert m3_nodes == ['approval', 'section_1', 'section_2', 'section_3', 'section_4', 'assemble'], m3_nodes
        assert await nodes_of(app, m1) == first_nodes
        for month, run in ((M1, m1), (M3, m3)):
            sent = await app.signal(run, Approve(by='controller'), match_key=month)
            assert isinstance(sent, perennial.Signaled), (month, sent)
        m1_end = await app.wait(m1, max_wait=END_BOUND)
        m3_end = await app.wait(m3, max_wait=END_BOUND)
        assert m1_end == perennial.Completed(Report(month=M1, sections=3)), m1_end
        assert m3_end == perennial.Completed(Report(month=M3, sections=4)), m3_end
        assert await nodes_of(app, m1) == first_nodes

        # A run that nobody has built yet, and only a build without the report: the run waits unbuilt, and the build
        # that is up proves that it serves by running a task that was sent after the run.
        w2.terminate()
        started = await when_range_open(lambda: app.start(report_graph, Month(month=M2)))
        assert isinstance(started, perennial.Started), started
        m2 = started.run
        sent_ping = await app_no_report.send(builds[NO_REPORT_BUILD].ping, Ping(label='alive'))
        assert isinstance(sent_ping, perennial.Sent), sent_ping
        w3 = worker('build3', NO_REPORT_BUILD)
        await live_worker_id(app, w3.pid)
        assert await app_no_report.wait(sent_ping.run, max_wait=END_BOUND) == perennial.Completed(Pong(label='alive'))
        assert await nodes_of(app, m2) == [], 'a worker that has no report built it'
        m2_state = await app.state(m2)
        assert isinstance(m2_state, perennial.Found) and isinstance(m2_state.value.state, perennial.WorkflowRunOpen), m2_state
        assert [type(e) for _, e in await inv.history(app, m2)] == [perennial.WorkflowRunStartedEvent]

        # The live check of the build without the report names the run that waits to be built.
        checked = await app_no_report.ops.check_live()
        assert isinstance(checked, perennial.LiveCheckReport), checked
        unbuilt = [
            (p.code, p.severity, p.subject.text, p.detail) for p in (*checked.problems, *checked.findings) if p.subject.text != 'server'
        ]
        # (The build also drops the version and the tasks of the report, and the check names those too.)
        workflow_version = 'workflow ver04_monthly_report version 1'
        assert (
            perennial.CheckProblemCode.GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS, 'PROBLEM', workflow_version,
            '1 runs wait to be built; this build has no builder',
        ) in unbuilt, unbuilt
        assert (
            perennial.CheckProblemCode.VERSION_WITH_OPEN_RUNS_REMOVED, 'PROBLEM', workflow_version,
            '1 open runs; this build does not declare the version',
        ) in unbuilt, unbuilt

        # The build with the report is back: the run is built (three sections) and completes.
        w3.terminate()
        w4 = worker('build1-again', THREE_SECTIONS_BUILD)
        build1_again_id = await live_worker_id(app, w4.pid)
        m2_nodes = await wait_until(lambda: built_nodes(app, m2), bound=STEP_BOUND, what='M2 built by build 1 again')
        assert m2_nodes == first_nodes, m2_nodes
        sent = await app.signal(m2, Approve(by='controller'), match_key=M2)
        assert isinstance(sent, perennial.Signaled), sent
        m2_end = await app.wait(m2, max_wait=END_BOUND)
        assert m2_end == perennial.Completed(Report(month=M2, sections=3)), m2_end

        # outcome_everywhere.
        ends: list[tuple[Any, object]] = [(m1, m1_end), (m3, m3_end), (m2, m2_end)]
        for run, end in ends:
            await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(report.definitions, url, ends)

        # history: no run was quarantined; the first wake-up of M2 ran on the returning build; M1's first wake-ups ran on
        # build 1 and its last on build 2; M3 only on build 2.
        for run in (m1, m2, m3):
            events = await inv.history(app, run)
            assert inv.events_of(events, perennial.WorkflowRunQuarantinedEvent) == [], run
            await inv.check_signals_once(app, run, [(perennial.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)])
            await inv.check_origin(app, run, perennial.SentByCaller())
        m2_workers = {e.worker for e in inv.events_of(await inv.history(app, m2), perennial.WakeUpEndedEvent)}
        assert m2_workers == {build1_again_id}, m2_workers
        m1_workers = [e.worker for e in inv.events_of(await inv.history(app, m1), perennial.WakeUpEndedEvent)]
        assert m1_workers[0] == build1_id and m1_workers[-1] == build2_id, m1_workers
        m3_workers = {e.worker for e in inv.events_of(await inv.history(app, m3), perennial.WakeUpEndedEvent)}
        assert m3_workers == {build2_id}, m3_workers

        # effects_once and bodies_bounded: six sections for the two three-section reports, four for the control, one
        # assembly each, one ping.
        sections = {f'{M1}:{n}' for n in (1, 2, 3)} | {f'{M2}:{n}' for n in (1, 2, 3)} | {f'{M3}:{n}' for n in (1, 2, 3, 4)}
        inv.check_effects_once(url, {'section': sections, 'assemble': {M1, M2, M3}, 'ping': {'alive'}})
        starts: dict[tuple[str, str], int] = {('section', key): 1 for key in sections}
        starts.update({('assemble', month): 1 for month in (M1, M2, M3)})
        starts.update({('ping', 'alive'): 1})
        inv.check_body_starts(url, starts)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_04_an_unreadable_builder_input_quarantines_with_record_unreadable(
    scenario: Scenario, mode: Mode
) -> None:
    report = program(mode, THREE_SECTIONS_BUILD)
    locator = f'tests.e2e.scenarios.programs.monthly_report:app_{mode.value}'
    url = scenario.url
    report_graph = report.monthly_report
    assert report_graph is not None
    # Build 1 installs the schema and registers version 1, then stops: M4 is started while no worker runs.
    w1 = scenario.workers.start(locator, name='build1', env={BUILD_VARIABLE: str(THREE_SECTIONS_BUILD)})
    async with open_app(report.definitions, url) as app:
        await live_worker_id(app, w1.pid)
        w1.terminate()
        m4_started = await when_range_open(lambda: app.start(report_graph, Month(month='2027-02')))
        assert isinstance(m4_started, perennial.Started), m4_started
        m4 = m4_started.run
        w5 = scenario.workers.start(locator, name='build5', env={BUILD_VARIABLE: str(BAD_INPUT_BUILD)})
        await live_worker_id(app, w5.pid)

        async def m4_quarantined() -> perennial.Quarantine | None:
            st = await app.state(m4)
            assert isinstance(st, perennial.Found), st
            return st.value.state.quarantine if isinstance(st.value.state, perennial.WorkflowRunQuarantined) else None

        m4_held = await wait_until(m4_quarantined, bound=STEP_BOUND, what='M4 quarantined by build 5')
        # guarantee: G10p
        assert m4_held.reason is perennial.QuarantineReason.RECORD_UNREADABLE, m4_held
        # guarantee: G10p
        assert await nodes_of(app, m4) == [], 'M4 built a step despite unreadable builder input'
        cancelled = await app.cancel(m4, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
        assert isinstance(cancelled, perennial.Applied), cancelled
        assert isinstance(await app.wait(m4, max_wait=END_BOUND), perennial.NotCompleted)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_04_a_build_without_the_builder_registers_no_version(
    scenario: Scenario, mode: Mode
) -> None:
    report = program(mode, THREE_SECTIONS_BUILD)
    no_report = program(mode, NO_REPORT_BUILD)
    locator = f'tests.e2e.scenarios.programs.monthly_report:app_{mode.value}'
    url = scenario.url
    report_graph = report.monthly_report
    assert report_graph is not None
    w3 = scenario.workers.start(locator, name='build3', env={BUILD_VARIABLE: str(NO_REPORT_BUILD)})
    async with open_app(report.definitions, url) as app, open_app(no_report.definitions, url) as app_no_report:
        await live_worker_id(app_no_report, w3.pid)
        reg = await app_no_report.ops.registered_workflow('ver04_monthly_report')
        # guarantee: G10p
        assert isinstance(reg, perennial.NotRead) or (
            isinstance(reg, perennial.Found) and 1 not in {v.version for v in reg.value.versions}
        ), reg
        started = await app.start(report_graph, Month(month='2027-03'))
        # guarantee: G10p
        assert isinstance(started, perennial.NotStarted) and isinstance(started.reason, perennial.DeployError), started
        # guarantee: G10p
        assert started.reason.code is perennial.DeployCode.WORKFLOW_VERSION_NOT_REGISTERED, started
        await inv.check_no_stuck_run(app)


async def built_nodes(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> list[str] | None:
    nodes = await nodes_of(app, run)
    return nodes or None
