# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Publishes and context reads (package 7, part 2): goldens of the model, mutated-observation tests of the checks, and
cases on the test runtime in each mode. Each expected value is derived by hand from the promise it cites.

Promises: DUR-15 and `PublishedValue` (readers see the latest published value), R17 (`NotPublishedYet` before the first
publish), D29 and DUR-16 (a replay returns the stored value), DUR-18 (`segment_steps_left`), DUR-25 (`origin`).
"""

from __future__ import annotations

import copy

import pytest
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import Case, Durable, Mode, Publish, Read, Record, ReturnOk, Sleep, StartChild
from tests.e2e.generated.case_runner import CaseObserved, run_case
from tests.e2e.generated.checks import CheckReport, format_report, judge
from tests.e2e.generated.model import (
    EndCancelled,
    PublishedAnyPrefix,
    PublishedLatest,
    PublishedNone,
)
from tests.e2e.generated.test_checks import assert_only
from tests.e2e.generated.test_model import case_of, durable, entries, result
from tests.e2e.generated.views import JsonObject

STABLE_READS: tuple[Read, ...] = (Read('now'), Read('new_id'), Read('origin'), Read('root_origin'))
"""The reads that give one answer on every execution in this tree. `segment_steps_left` does not (corpus entry
`segment_steps_left_changes_on_replay`; test below)."""


# --- the model -------------------------------------------------------------------------------------------------


def test_g67_a_run_that_never_published_reads_not_published_yet() -> None:
    """R17: the published value of a run that published nothing is `NotPublishedYet`."""
    found = result(case_of(durable('r', Sleep(1))))
    assert found.runs['r'].published == PublishedNone()


def test_g68_readers_see_the_latest_published_value() -> None:
    """DUR-15 (`PublishedValue`: readers see the latest published value): two publishes in program order; the second wins."""
    found = result(case_of(durable('r', Publish('first'), Publish('second'))))
    assert found.runs['r'].published == PublishedLatest('second')
    assert entries(found) == [{'i': 0, 's': 'publish'}, {'i': 1, 's': 'publish'}]


def test_g69_a_run_that_ended_cancelled_may_have_published_none_or_any_of_its_values() -> None:
    """D18, R32: a `CANCEL` child that ends with its parent in its start window may have run none of its statements; it may
    have run the publish before the cancel. A read gives `NotPublishedYet` or one of the texts."""
    child = durable('r.s0', Publish('c'), Sleep(3))
    found = result(case_of(durable('r', StartChild('L1', child, 'CANCEL'))))
    assert isinstance(found.runs['r.s0'].end, EndCancelled)
    assert found.runs['r.s0'].published == PublishedAnyPrefix(('c',), 0)


def test_g70_a_record_gives_its_text_and_every_read_leaves_an_entry_and_a_read_position() -> None:
    """DUR-16: `ctx.record` gives the computed value back; a read statement is a position in the log (D29)."""
    found = result(case_of(durable('r', Record('t'), Read('now'), Read('segment_steps_left'))))
    assert entries(found) == [
        {'i': 0, 's': 'record', 'value': 't'},
        {'i': 1, 's': 'read', 'kind': 'now'},
        {'i': 2, 's': 'read', 'kind': 'segment_steps_left'},
    ]
    assert found.runs['r'].reads == ((0, 'record'), (1, 'now'), (2, 'segment_steps_left'))


# --- the checks ------------------------------------------------------------------------------------------------


def _program(*body: object) -> Case:
    return case_of(Durable('r', 1, tuple(body), ReturnOk()))  # type: ignore[arg-type]


async def _observed(case: Case) -> JsonObject:
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    return ran.observation


def _judged(case: Case, observation: JsonObject) -> CheckReport:
    report = judge(case, observation)
    assert report.passed, format_report(report)
    return report


@pytest.mark.asyncio
async def test_a_published_value_and_a_stable_read_pass_and_each_mutation_breaks_its_invariant() -> None:
    """The base is a real run. A wrong published text breaks `model_end`; two answers for one read break `replay_stable_reads`; a
    wrong recorded text and a read that the log lacks break `replay_stable_reads`."""
    case = _program(Publish('b'), Record('t'), *STABLE_READS, Sleep(1))
    observation = await _observed(case)
    _judged(case, observation)
    assert observation['runs']['r']['published'] == {'state': 'published', 'text': 'b'}
    kinds = {entry['kind'] for entry in observation['reads']}
    assert kinds == {'record', 'now', 'new_id', 'origin', 'root_origin'}
    assert next(e for e in observation['reads'] if e['kind'] == 'now')['executions'] >= 2, 'the sleep makes the body replay'

    wrong_text = copy.deepcopy(observation)
    wrong_text['runs']['r']['published'] = {'state': 'published', 'text': 'zz'}
    assert_only(judge(case, wrong_text), 'model_end')

    nothing = copy.deepcopy(observation)
    nothing['runs']['r']['published'] = {'state': 'none'}
    assert_only(judge(case, nothing), 'model_end')

    two_answers = copy.deepcopy(observation)
    next(e for e in two_answers['reads'] if e['kind'] == 'new_id')['distinct'] = 2
    assert_only(judge(case, two_answers), 'replay_stable_reads')

    wrong_record = copy.deepcopy(observation)
    next(e for e in wrong_record['reads'] if e['kind'] == 'record')['record'] = 'other'
    assert_only(judge(case, wrong_record), 'replay_stable_reads')

    missing = copy.deepcopy(observation)
    missing['reads'] = [e for e in missing['reads'] if e['kind'] != 'origin']
    assert_only(judge(case, missing), 'replay_stable_reads')


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['isolated', 'shared_async', 'shared_thread', 'mixed'])
async def test_publishes_and_reads_conform_in_every_mode(mode: Mode) -> None:
    """The same program on each seat kind (async and thread bodies): every invariant holds."""
    case = Case(
        GEN_VERSION,
        '00000000000000fe',
        'test_runtime',
        mode,
        Durable('r', 1, (Publish('x'), Record('t'), *STABLE_READS, Sleep(2)), ReturnOk()),
        (),
        (),
    )
    observation = await _observed(case)
    _judged(case, observation)
    assert observation['runs']['r']['published'] == {'state': 'published', 'text': 'x'}


@pytest.mark.asyncio
@pytest.mark.xfail(strict=True, reason='segment_steps_left gives another number on a replay (B1 of the g scenarios); the corpus holds the case')
async def test_segment_steps_left_gives_the_same_answer_on_every_execution() -> None:
    """DUR-18, D29: the answer at one position of the body is the same on every execution."""
    case = _program(Read('segment_steps_left'), Sleep(1))
    observation = await _observed(case)
    _judged(case, observation)
