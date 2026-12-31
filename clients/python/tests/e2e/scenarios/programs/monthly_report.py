# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-04: a monthly report graph in three builds.

Graph `monthly_report` version 1: a signal-wait node `approval`, one task node `section_<n>` for each section (each
waits for the approval), and a task node `assemble` that waits for all sections. The worker reads the build number from
the environment variable `PERENNIAL_E2E_VER04_BUILD` when its module loads:
- build 1: three sections;
- build 2: four sections from the same input (the graph builder changed under the same version);
- build 3: no `monthly_report` at all, only the task `ping` (a deploy that dropped the report).
`program(mode, build)` builds the definitions of a build; `app_<mode>` is the worker app (isolated, shared_async).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests import environment

BUILD_VARIABLE: Final = 'PERENNIAL_E2E_VER04_BUILD'
THREE_SECTIONS_BUILD: Final = 1
FOUR_SECTIONS_BUILD: Final = 2
NO_REPORT_BUILD: Final = 3
BAD_INPUT_BUILD: Final = 5
BUILDS: Final = (THREE_SECTIONS_BUILD, FOUR_SECTIONS_BUILD, NO_REPORT_BUILD, BAD_INPUT_BUILD)
SECTIONS_OF_BUILD: Final = {THREE_SECTIONS_BUILD: 3, FOUR_SECTIONS_BUILD: 4, BAD_INPUT_BUILD: 3}
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
APPROVAL_WINDOW: Final = timedelta(minutes=10)
"""The until bound of the approval wait: far above the scenario; only a missing approval reaches it."""
ISOLATED_PROCESSES: Final = 3
SEATS_PER_SHARED_PROCESS: Final = 6


@perennial.signal('ver04_approve', buffer_limit=2, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Approve(perennial.Signal):
    by: str


@dataclass(frozen=True)
class Month:
    month: str


@dataclass(frozen=True)
class IntMonth:
    month: int


@dataclass(frozen=True)
class SectionIn:
    month: str
    number: int


@dataclass(frozen=True)
class SectionDone:
    month: str
    number: int


@dataclass(frozen=True)
class AssembleIn:
    month: str
    sections: tuple[SectionDone, ...]


@dataclass(frozen=True)
class Report:
    month: str
    sections: int


@dataclass(frozen=True)
class Ping:
    label: str


@dataclass(frozen=True)
class Pong:
    label: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    build: int
    definitions: perennial.Definitions
    monthly_report: perennial.Graph[Month, Report] | None
    section: Any
    assemble: Any
    ping: Any


@functools.cache
def program(mode: Mode, build: int) -> Program:
    assert not mode.blocking, 'VER-04 runs on async bodies (isolated and shared_async)'
    assert build in BUILDS, build
    execution = mode.execution

    @perennial.task('ver04_section', execution=execution, timeout=BODY_TIMEOUT)
    async def section(attempt: perennial.AsyncAttempt, value: SectionIn) -> perennial.TaskResult[SectionDone]:
        key = f'{value.month}:{value.number}'
        await ledger.record_start_async('section', key, facts_of(attempt))
        await ledger.apply_effect_async('section', key, facts_of(attempt))
        return perennial.Ok(SectionDone(month=value.month, number=value.number))

    @perennial.task('ver04_assemble', execution=execution, timeout=BODY_TIMEOUT)
    async def assemble(attempt: perennial.AsyncAttempt, value: AssembleIn) -> perennial.TaskResult[Report]:
        await ledger.record_start_async('assemble', value.month, facts_of(attempt))
        await ledger.apply_effect_async('assemble', value.month, facts_of(attempt))
        return perennial.Ok(Report(month=value.month, sections=len(value.sections)))

    @perennial.task('ver04_ping', execution=execution, timeout=BODY_TIMEOUT)
    async def ping(attempt: perennial.AsyncAttempt, value: Ping) -> perennial.TaskResult[Pong]:
        await ledger.record_start_async('ping', value.label, facts_of(attempt))
        await ledger.apply_effect_async('ping', value.label, facts_of(attempt))
        return perennial.Ok(Pong(label=value.label))

    if build == NO_REPORT_BUILD:
        definitions = perennial.Definitions(tasks=(ping,))
        return Program(
            mode=mode, build=build, definitions=definitions, monthly_report=None, section=section, assemble=assemble,
            ping=ping,
        )
    sections = SECTIONS_OF_BUILD[build]

    if build == BAD_INPUT_BUILD:

        @perennial.graph(
            'ver04_monthly_report', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            check_inputs=(IntMonth(month=202611),), signals=(Approve,),
        )
        def bad_input_report(g: perennial.GraphBuilder, value: IntMonth) -> perennial.GraphEnd[Report]:
            month_text = str(value.month)
            approval = g.signal_wait('approval', Approve, until=APPROVAL_WINDOW, match_key=month_text)
            parts = [
                g.task(f'section_{n}', section, SectionIn(month=month_text, number=n), waits_for=perennial.AllOf(approval))
                for n in range(1, sections + 1)
            ]
            done = g.task(
                'assemble', assemble, AssembleIn(month=month_text, sections=perennial.values_of(parts)),
                waits_for=perennial.AllOf(*parts),
            )
            return g.end(output=done, completes_when=perennial.AllOf(done))

        definitions = perennial.Definitions(tasks=(section, assemble, ping), workflows=(bad_input_report,))
        return Program(
            mode=mode, build=build, definitions=definitions, monthly_report=None, section=section,
            assemble=assemble, ping=ping,
        )

    @perennial.graph(
        'ver04_monthly_report', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Month(month='check'),), signals=(Approve,),
    )
    def monthly_report(g: perennial.GraphBuilder, value: Month) -> perennial.GraphEnd[Report]:
        approval = g.signal_wait('approval', Approve, until=APPROVAL_WINDOW, match_key=value.month)
        parts = [
            g.task(f'section_{n}', section, SectionIn(month=value.month, number=n), waits_for=perennial.AllOf(approval))
            for n in range(1, sections + 1)
        ]
        done = g.task(
            'assemble', assemble, AssembleIn(month=value.month, sections=perennial.values_of(parts)),
            waits_for=perennial.AllOf(*parts),
        )
        return g.end(output=done, completes_when=perennial.AllOf(done))

    definitions = perennial.Definitions(tasks=(section, assemble, ping), workflows=(monthly_report,))
    return Program(
        mode=mode, build=build, definitions=definitions, monthly_report=monthly_report, section=section,
        assemble=assemble, ping=ping,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'ver04-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode, int(environment.required_variable(BUILD_VARIABLE))).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async), of the build that the environment names."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
