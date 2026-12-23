# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-04: a monthly report graph in three builds.

Graph `monthly_report` version 1: a signal-wait node `approval`, one task node `section_<n>` for each section (each
waits for the approval), and a task node `assemble` that waits for all sections. The worker reads the build number from
the environment variable `HORSIES_E2E_VER04_BUILD` when its module loads:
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

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests import environment

BUILD_VARIABLE: Final = 'HORSIES_E2E_VER04_BUILD'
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


@horsies.signal('ver04_approve', buffer_limit=2, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Approve(horsies.Signal):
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
    definitions: horsies.Definitions
    monthly_report: horsies.Graph[Month, Report] | None
    section: Any
    assemble: Any
    ping: Any


@functools.cache
def program(mode: Mode, build: int) -> Program:
    assert not mode.blocking, 'VER-04 runs on async bodies (isolated and shared_async)'
    assert build in BUILDS, build
    execution = mode.execution

    @horsies.task('ver04_section', execution=execution, timeout=BODY_TIMEOUT)
    async def section(attempt: horsies.AsyncAttempt, value: SectionIn) -> horsies.TaskResult[SectionDone]:
        key = f'{value.month}:{value.number}'
        await ledger.record_start_async('section', key, facts_of(attempt))
        await ledger.apply_effect_async('section', key, facts_of(attempt))
        return horsies.Ok(SectionDone(month=value.month, number=value.number))

    @horsies.task('ver04_assemble', execution=execution, timeout=BODY_TIMEOUT)
    async def assemble(attempt: horsies.AsyncAttempt, value: AssembleIn) -> horsies.TaskResult[Report]:
        await ledger.record_start_async('assemble', value.month, facts_of(attempt))
        await ledger.apply_effect_async('assemble', value.month, facts_of(attempt))
        return horsies.Ok(Report(month=value.month, sections=len(value.sections)))

    @horsies.task('ver04_ping', execution=execution, timeout=BODY_TIMEOUT)
    async def ping(attempt: horsies.AsyncAttempt, value: Ping) -> horsies.TaskResult[Pong]:
        await ledger.record_start_async('ping', value.label, facts_of(attempt))
        await ledger.apply_effect_async('ping', value.label, facts_of(attempt))
        return horsies.Ok(Pong(label=value.label))

    if build == NO_REPORT_BUILD:
        definitions = horsies.Definitions(tasks=(ping,))
        return Program(
            mode=mode, build=build, definitions=definitions, monthly_report=None, section=section, assemble=assemble,
            ping=ping,
        )
    sections = SECTIONS_OF_BUILD[build]

    if build == BAD_INPUT_BUILD:

        @horsies.graph(
            'ver04_monthly_report', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
            check_inputs=(IntMonth(month=202611),), signals=(Approve,),
        )
        def bad_input_report(g: horsies.GraphBuilder, value: IntMonth) -> horsies.GraphEnd[Report]:
            month_text = str(value.month)
            approval = g.signal_wait('approval', Approve, until=APPROVAL_WINDOW, match_key=month_text)
            parts = [
                g.task(f'section_{n}', section, SectionIn(month=month_text, number=n), waits_for=horsies.AllOf(approval))
                for n in range(1, sections + 1)
            ]
            done = g.task(
                'assemble', assemble, AssembleIn(month=month_text, sections=horsies.values_of(parts)),
                waits_for=horsies.AllOf(*parts),
            )
            return g.end(output=done, completes_when=horsies.AllOf(done))

        definitions = horsies.Definitions(tasks=(section, assemble, ping), workflows=(bad_input_report,))
        return Program(
            mode=mode, build=build, definitions=definitions, monthly_report=None, section=section,
            assemble=assemble, ping=ping,
        )

    @horsies.graph(
        'ver04_monthly_report', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(Month(month='check'),), signals=(Approve,),
    )
    def monthly_report(g: horsies.GraphBuilder, value: Month) -> horsies.GraphEnd[Report]:
        approval = g.signal_wait('approval', Approve, until=APPROVAL_WINDOW, match_key=value.month)
        parts = [
            g.task(f'section_{n}', section, SectionIn(month=value.month, number=n), waits_for=horsies.AllOf(approval))
            for n in range(1, sections + 1)
        ]
        done = g.task(
            'assemble', assemble, AssembleIn(month=value.month, sections=horsies.values_of(parts)),
            waits_for=horsies.AllOf(*parts),
        )
        return g.end(output=done, completes_when=horsies.AllOf(done))

    definitions = horsies.Definitions(tasks=(section, assemble, ping), workflows=(monthly_report,))
    return Program(
        mode=mode, build=build, definitions=definitions, monthly_report=monthly_report, section=section,
        assemble=assemble, ping=ping,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'ver04-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode, int(environment.required_variable(BUILD_VARIABLE))).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async), of the build that the environment names."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
