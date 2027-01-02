"""Scenario CMP-02: a survey whose parts are known only while it runs, and the lineage that each level of it reads.

The task `open_survey` starts the graph `survey`, so the root of the tree is a run that another run started. `survey`
asks the task `list_sites` for the sites of the north and of the south; each body stands at the gate `sites` and then
returns the sites that the test wrote for its region, so no code can know them earlier. The child graph `visit_sites`
takes both values: it builds one task node `visit_<site>` for each site of the north, and the child durable function
`report_sites` for the sites of the south. The step `file_report` of that function, four levels below the start, answers
the report. The builder, the function and the step each put the origin and the root origin that they read into it.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.survey:app_shared_async`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import psycopg

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)

SITES_GATE: Final = 'sites'
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
"""Far above the scenario: no run ends at its deadline."""
ISOLATED_PROCESSES: Final = 1
"""The smallest count of the worker profile: no work of the program is isolated."""
SEATS_PER_SHARED_PROCESS: Final = 8
"""Room for the three `visit_site` bodies and for the wake-ups of the three runs of the tree."""
SITES_SCHEMA: Final = (
    'CREATE TABLE IF NOT EXISTS e2e_sites (region text, position integer, site text, PRIMARY KEY (region, position))'
)


@dataclass(frozen=True)
class SurveyIn:
    survey_id: str


@dataclass(frozen=True)
class Opened:
    survey_run: str
    """The text of the id of the survey run."""


@dataclass(frozen=True)
class Region:
    survey_id: str
    name: str


@dataclass(frozen=True)
class Sites:
    names: tuple[str, ...]


@dataclass(frozen=True)
class VisitsIn:
    survey_id: str
    visit: Sites
    report: Sites


@dataclass(frozen=True)
class SiteRef:
    survey_id: str
    site: str


@dataclass(frozen=True)
class Visited:
    site: str


@dataclass(frozen=True)
class Lineage:
    """The text of the origin and of the root origin that a body read."""

    origin: str
    root_origin: str


@dataclass(frozen=True)
class ReportIn:
    survey_id: str
    sites: Sites
    read_by: tuple[Lineage, ...]


@dataclass(frozen=True)
class Report:
    sites: tuple[str, ...]
    read_by: tuple[Lineage, ...]
    """What the builder of the child graph, the durable function and its step read, in this order."""


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    open_survey: perennial.Task[SurveyIn, Opened, Any]
    list_sites: perennial.Task[Region, Sites, Any]
    visit_site: perennial.Task[SiteRef, Visited, Any]
    file_report: perennial.Task[ReportIn, Report, Any]
    survey: perennial.Graph[SurveyIn, Report]
    visit_sites: perennial.Graph[VisitsIn, Report]
    report_sites: perennial.DurableFunction[ReportIn, Report, Any]


def install_sites(url: str) -> None:
    """Create the table of the sites in the scenario database (harness side)."""
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(SITES_SCHEMA)


def write_sites(url: str, region: str, names: tuple[str, ...]) -> None:
    """Write the sites that `list_sites` returns for `region` (harness side)."""
    with psycopg.connect(url, autocommit=True) as connection:
        for position, name in enumerate(names):
            connection.execute('INSERT INTO e2e_sites (region, position, site) VALUES (%s, %s, %s)', (region, position, name))


async def _read_sites(region: str) -> tuple[str, ...]:
    url = environment.required_variable(ledger.DATABASE_URL_VARIABLE)
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as connection:
        cursor = await connection.execute('SELECT site FROM e2e_sites WHERE region = %s ORDER BY position', (region,))
        return tuple(str(row[0]) for row in await cursor.fetchall())


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @perennial.task('cmp02_list_sites', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def list_sites(attempt: perennial.AsyncAttempt, value: Region) -> perennial.TaskResult[Sites]:
        key = f'{value.survey_id}:{value.name}'
        await ledger.record_start_async('list_sites', key, facts_of(attempt))
        closed = await ledger.wait_gate_async(SITES_GATE)
        if closed is not None:
            raise RuntimeError(f'list_sites {key}: the gate {closed.gate} was never opened')
        return perennial.Ok(Sites(names=await _read_sites(value.name)))

    @perennial.task('cmp02_visit_site', execution=execution, timeout=BODY_TIMEOUT)
    async def visit_site(attempt: perennial.AsyncAttempt, value: SiteRef) -> perennial.TaskResult[Visited]:
        key = f'{value.survey_id}:{value.site}'
        await ledger.record_start_async('visit_site', key, facts_of(attempt))
        await ledger.apply_effect_async('visit_site', key, facts_of(attempt))
        return perennial.Ok(Visited(site=value.site))

    @perennial.task('cmp02_file_report', execution=execution, timeout=BODY_TIMEOUT)
    async def file_report(attempt: perennial.AsyncAttempt, value: ReportIn) -> perennial.TaskResult[Report]:
        await ledger.record_start_async('file_report', value.survey_id, facts_of(attempt))
        await ledger.apply_effect_async('file_report', value.survey_id, facts_of(attempt))
        read_here = Lineage(origin=repr(attempt.origin), root_origin=repr(attempt.root_origin))
        return perennial.Ok(Report(sites=value.sites.names, read_by=(*value.read_by, read_here)))

    @perennial.durable_function('cmp02_report_sites', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def report_sites(ctx: perennial.AsyncWorkflowContext, value: ReportIn) -> perennial.WorkflowResult[Report]:
        read_here = Lineage(origin=repr(ctx.origin()), root_origin=repr(ctx.root_origin()))
        filed = await ctx.run_step(
            file_report, ReportIn(survey_id=value.survey_id, sites=value.sites, read_by=(*value.read_by, read_here))
        )
        match filed:
            case perennial.Completed(report):
                return perennial.Ok(report)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.graph(
        'cmp02_visit_sites', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(VisitsIn(survey_id='check', visit=Sites(names=('a',)), report=Sites(names=('b',))),),
    )
    def visit_sites(g: perennial.GraphBuilder, value: VisitsIn) -> perennial.GraphEnd[Report]:
        visits = [
            g.task(f'visit_{site}', visit_site, SiteRef(survey_id=value.survey_id, site=site)) for site in value.visit.names
        ]
        read_here = Lineage(origin=repr(g.origin()), root_origin=repr(g.root_origin()))
        report = g.child(
            'report', report_sites, ReportIn(survey_id=value.survey_id, sites=value.report, read_by=(read_here,)),
            waits_for=perennial.AllOf(*visits),
        )
        return g.end(output=report, completes_when=perennial.AllOf(report))

    @perennial.graph(
        'cmp02_survey', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(SurveyIn(survey_id='check'),),
    )
    def survey(g: perennial.GraphBuilder, value: SurveyIn) -> perennial.GraphEnd[Report]:
        north = g.task('north', list_sites, Region(survey_id=value.survey_id, name='north'))
        south = g.task('south', list_sites, Region(survey_id=value.survey_id, name='south'))
        visits = g.child(
            'visits', visit_sites, VisitsIn(survey_id=value.survey_id, visit=north.value(), report=south.value()),
            waits_for=perennial.AllOf(north, south),
        )
        return g.end(output=visits, completes_when=perennial.AllOf(visits))

    @perennial.task('cmp02_open_survey', execution=execution, timeout=BODY_TIMEOUT)
    async def open_survey(attempt: perennial.AsyncAttempt, value: SurveyIn) -> perennial.TaskResult[Opened]:
        started = await attempt.app.start(survey, value)
        if not isinstance(started, perennial.Started):
            raise RuntimeError(f'open_survey {value.survey_id}: the survey did not start: {started!r}')
        return perennial.Ok(Opened(survey_run=started.run.id.to_text()))

    definitions = perennial.Definitions(
        tasks=(open_survey, list_sites, visit_site, file_report), workflows=(survey, visit_sites, report_sites)
    )
    return Program(
        definitions=definitions, open_survey=open_survey, list_sites=list_sites, visit_site=visit_site,
        file_report=file_report, survey=survey, visit_sites=visit_sites, report_sites=report_sites,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == f'app_{Mode.SHARED_ASYNC.value}':
        worker = mixed_worker('cmp02-survey', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
        return worker_app(program().definitions, worker)
    raise AttributeError(name)
