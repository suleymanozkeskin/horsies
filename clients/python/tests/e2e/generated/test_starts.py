# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Unwaited workflow runs with keys (package 8): goldens of the model, the rules of `validate`, and cases on the test runtime in
each mode. Each expected value is derived by hand from the rule it cites.

Rules: a run that `ctx.start` started is a root of its own tree: its parent's end does not reach it (durable-reach-design.md,
calls of a durable body). `Started.already_started` is true when the key named a run of an earlier, equal start; `KeyConflict` is
the answer when the key names a run made from another request (`_outcomes.py`).
"""

from __future__ import annotations

import copy
import dataclasses
import typing

import pytest
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    CancelRun,
    Case,
    Durable,
    Event,
    Graph,
    GraphEnd,
    AllOf,
    Mode,
    Ref,
    ReturnOk,
    RunStep,
    Send,
    SendKey,
    Sleep,
    StartRun,
    StartStep,
    TaskNode,
)
from tests.e2e.generated.case_runner import CaseObserved, run_case
from tests.e2e.generated.checks import CheckReport, format_report, judge
from tests.e2e.generated.model import EndCancelled, end_json
from tests.e2e.generated.test_checks import assert_only
from tests.e2e.generated.test_model import case_of, durable, entries, result, work
from tests.e2e.generated.validate import validate
from tests.e2e.generated.views import JsonObject

KEY: typing.Final = SendKey('r#k1', 'forever')


def answers(found: typing.Any) -> list[str]:
    return [str(e['answer']) for e in entries(found) if e['s'] == 'start_run']


def graph(path: str) -> Graph:
    node = TaskNode('n0', work(f'{path}.n0'), None, ())
    return Graph(path, (node,), GraphEnd('n0', AllOf((Ref('n0', False),))))


# --- the model ---------------------------------------------------------------------------------------------------


def test_g93_a_started_run_belongs_to_its_starter_and_ends_on_its_own() -> None:
    """The answer is `started`; the started run completes with its own value; the starter's lineage names it."""
    found = result(case_of(durable('r', StartRun(durable('r.s0', Sleep(1)), None))))
    assert answers(found) == ['started']
    started = found.runs['r.s0']
    assert (started.maker, end_json(started.end)['end'], started.end_window) == ('r', 'COMPLETED', 1)
    assert found.runs['r'].end_window == 0


def test_g94_the_end_of_the_starter_does_not_reach_the_started_run() -> None:
    """A started run is a root of its own tree (durable-reach-design.md): the starter returns in window 0; the started run
    sleeps 2 units and completes in window 2, not cancelled."""
    found = result(case_of(durable('r', StartRun(durable('r.s0', Sleep(2)), None))))
    assert found.runs['r'].end_window == 0
    assert end_json(found.runs['r.s0'].end)['end'] == 'COMPLETED'


def test_g95_the_cancel_of_the_starter_does_not_reach_the_started_run() -> None:
    starter = durable('r', StartRun(durable('r.s0', Sleep(2)), None), Sleep(3))
    found = result(case_of(starter, Event(1, CancelRun('r', 'LET_RUNNING_STEPS_FINISH'))))
    assert isinstance(found.runs['r'].end, EndCancelled)
    assert end_json(found.runs['r.s0'].end)['end'] == 'COMPLETED'


def test_g96_the_same_key_with_the_same_child_answers_replayed_and_makes_no_second_run() -> None:
    start = StartRun(durable('r.s0', Sleep(1)), KEY)
    found = result(case_of(durable('r', start, start)))
    assert answers(found) == ['started', 'replayed']
    assert set(found.runs) == {'r', 'r.s0'}


def test_g97_the_same_key_with_another_child_is_a_conflict_and_starts_no_run() -> None:
    found = result(case_of(durable('r', StartRun(durable('r.s0', Sleep(1)), KEY), StartRun(durable('r.s1', Sleep(1)), KEY))))
    assert answers(found) == ['started', 'key_conflict']
    assert set(found.runs) == {'r', 'r.s0'}


def test_g98_a_started_graph_runs_its_nodes() -> None:
    found = result(case_of(durable('r', StartRun(graph('r.s0'), None))))
    assert end_json(found.runs['r.s0'].end)['end'] == 'COMPLETED'
    assert found.works['r.s0.n0'].maker == 'r.s0'


# --- the rules of `validate` -------------------------------------------------------------------------------------


def _case(*body: StartRun | Send | RunStep | StartStep | Sleep) -> Case:
    return Case(GEN_VERSION, '0' * 16, 'test_runtime', 'isolated', Durable('r', 1, tuple(body), ReturnOk()), (), ())


def _rules(case: Case) -> set[str]:
    return {v.rule for v in validate(case)}


def test_a_repeat_of_a_keyed_start_is_valid() -> None:
    start = StartRun(durable('r.s0'), KEY)
    assert validate(_case(start, start)) == ()


def test_a_key_shared_by_a_send_and_a_start_is_refused() -> None:
    assert 'key' in _rules(_case(Send(work('r.s0'), KEY), StartRun(durable('r.s1'), KEY)))


def test_a_key_shared_by_a_durable_and_a_graph_start_is_refused() -> None:
    assert 'key' in _rules(_case(StartRun(durable('r.s0'), KEY), StartRun(graph('r.s1'), KEY)))


def test_the_same_started_run_again_without_its_key_is_refused() -> None:
    child = durable('r.s0')
    assert 'key' in _rules(_case(StartRun(child, KEY), StartRun(child, None)))


def test_a_started_run_below_another_run_counts_for_the_run_bound() -> None:
    assert validate(_case(StartRun(durable('r.s0'), None), StartRun(durable('r.s1'), None))) == ()


# --- the test runtime --------------------------------------------------------------------------------------------


async def _observed(case: Case) -> JsonObject:
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    return ran.observation


def _judged(case: Case, observation: JsonObject) -> CheckReport:
    report = judge(case, observation)
    assert report.passed, format_report(report)
    return report


STARTS = _case(
    StartRun(durable('r.s0', Sleep(1)), SendKey('r#k1', 'long')),
    StartRun(durable('r.s0', Sleep(1)), SendKey('r#k1', 'long')),
    StartRun(graph('r.s2'), None),
    Sleep(1),
)


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['isolated', 'shared_async', 'shared_thread', 'mixed'])
async def test_started_runs_and_a_keyed_replay_conform_in_every_mode(mode: Mode) -> None:
    """The same program on each seat kind: a started durable run, its replay and a started graph."""
    case = dataclasses.replace(STARTS, mode=mode)
    assert validate(case) == (), validate(case)
    observation = await _observed(case)
    _judged(case, observation)
    assert {p: r['maker'] for p, r in observation['runs'].items()} == {'r': None, 'r.s0': 'r', 'r.s2': 'r'}


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    reason='app.steps of a run that recorded a start refusal (a key conflict) fails with VALUE_CODEC_REFUSED; the corpus holds the case (send_refusal_makes_the_steps_read_fail)',
)
async def test_the_steps_of_a_run_with_a_recorded_start_conflict_can_be_read() -> None:
    case = _case(StartRun(durable('r.s0'), KEY), StartRun(durable('r.s1'), KEY))
    observation = await _observed(case)
    _judged(case, observation)


@pytest.mark.asyncio
async def test_a_wrong_maker_or_answer_breaks_its_invariant() -> None:
    case = STARTS
    observation = await _observed(case)
    _judged(case, observation)
    wrong_maker = copy.deepcopy(observation)
    wrong_maker['runs']['r.s0']['maker'] = 'r.s9'
    assert_only(judge(case, wrong_maker), 'lineage')

    wrong_word = copy.deepcopy(observation)
    entry = wrong_word['runs']['r']['end']['value']['entries'][1]
    assert entry['answer'] == 'replayed'
    entry['answer'] = 'started'
    assert_only(judge(case, wrong_word), 'model_end')
