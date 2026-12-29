# pyright: reportPrivateUsage=false, reportMissingImports=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUntypedFunctionDecorator=false, reportUnknownLambdaType=false
"""Tests of the new productions: end hooks, new segments, version moves and the outside keyed send root."""

from __future__ import annotations

import dataclasses

import pytest
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    Case,
    Durable,
    Event,
    KeyedSendRoot,
    MoveToVersion,
    NewSegment,
    OnFailContinue,
    ReturnOk,
    RunStep,
    ScriptOk,
    SendKey,
    Sleep,
    StartStep,
    Work,
)
from tests.e2e.generated.case_runner import CaseObserved, run_case
from tests.e2e.generated.checks import format_report, judge
from tests.e2e.generated.listing import listing
from tests.e2e.generated.model import EndCompleted, ViewCompleted, expect
from tests.e2e.generated.moves import candidates
from tests.e2e.generated.test_model import case_of, result
from tests.e2e.generated.validate import validate


def _hook_case() -> Case:
    work = Work('r.s0', 'gen_task_none', (ScriptOk(),), hook=True)
    return Case(GEN_VERSION, '0000000000000aa1', 'test_runtime', 'isolated', Durable('r', 1, (RunStep('queued', work, OnFailContinue()),), ReturnOk()), (), ())


def _segment_case() -> Case:
    body = (Sleep(1),)
    next_body = (RunStep('queued', Work('r.next.s0', 'gen_task_none', (ScriptOk(),)), OnFailContinue()),)
    return Case(GEN_VERSION, '0000000000000aa2', 'test_runtime', 'isolated', Durable('r', 1, body, NewSegment(2, next_body, ReturnOk())), (), ())


def _move_case() -> Case:
    step = RunStep('queued', Work('r.s0', 'gen_task_none', (ScriptOk(),)), OnFailContinue())
    return Case(GEN_VERSION, '0000000000000aa3', 'test_runtime', 'isolated', Durable('r', 1, (Sleep(2), step), ReturnOk()), (Event(0, MoveToVersion('r', 2)),), ())


def _send_case(*, lose: bool = False) -> Case:
    root = KeyedSendRoot(Work('q', 'gen_task_none', (ScriptOk(),)), SendKey('gen-send-aa4', 'long'), lose)
    return Case(GEN_VERSION, '0000000000000aa4', 'test_runtime', 'isolated', Durable('r', 1, (), ReturnOk()), (), (), root_send=root)


# --- end hooks ---------------------------------------------------------------------------------------------------


def test_g100_a_step_end_hook_starts_a_task_run_when_the_step_ends() -> None:
    """R18, R56: a step with an end hook starts a task run for the hook at the end of the step; the effect is under
    `<subject>.hook`."""
    case = _hook_case()
    assert validate(case) == (), validate(case)
    found = result(case)
    hook = found.works['r.s0.hook']
    assert (hook.view, hook.effect, hook.maker, hook.start_window) == (ViewCompleted(), 'required', 'r.s0', 0)
    assert found.works['r.s0'].effect == 'required'
    assert 'step end hook' in listing(case)


def test_g101_the_shrinker_removes_the_end_hook() -> None:
    case = _hook_case()
    assert any(isinstance(c.program, Durable) and isinstance(c.program.body[0], RunStep) and c.program.body[0].work.hook is False for c in candidates(case) if isinstance(c.program, Durable) and c.program.body)


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['isolated', 'shared_async'])
async def test_g102_a_step_end_hook_runs_on_the_test_runtime(mode: str) -> None:
    case = dataclasses.replace(_hook_case(), mode=mode)  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    report = judge(case, ran.observation)
    assert report.passed, format_report(report)
    assert 'r.s0.hook' in ran.observation['works']
    assert any(e['step_kind'] == 'hook' and e['path'] == 'r.s0.hook' for e in ran.observation['ledger']['effects'])


# --- new segments ------------------------------------------------------------------------------------------------


def test_g103_a_new_segment_keeps_the_run_path_and_restarts_at_line_one() -> None:
    """D45, D46: returning a new segment seals the segment, keeps the run id and starts the next segment at line 1 in its
    version; the final value is the last segment's summary."""
    case = _segment_case()
    assert validate(case) == (), validate(case)
    found = result(case)
    run = found.runs['r']
    assert (run.version, run.segments, run.end_window) == (2, 2, 1)
    assert isinstance(run.end, EndCompleted)
    assert found.works['r.next.s0'].start_window == 1
    assert 'ends: a new segment of version 2' in listing(case)


def test_g104_a_new_segment_with_an_open_handle_is_refused() -> None:
    step = StartStep('L1', Work('r.s0', 'gen_task_none', (ScriptOk(),)))
    next_body = (RunStep('queued', Work('r.next.s0', 'gen_task_none', (ScriptOk(),)), OnFailContinue()),)
    program = Durable('r', 1, (step,), NewSegment(2, next_body, ReturnOk()))
    case = Case(GEN_VERSION, '0000000000000aa5', 'test_runtime', 'isolated', program, (), ())
    assert [v.rule for v in validate(case)] == ['wait']


@pytest.mark.asyncio
async def test_g105_a_new_segment_and_a_version_move_hold_on_the_test_runtime() -> None:
    for case in (_segment_case(), _move_case()):
        ran = await run_case(case)
        assert isinstance(ran, CaseObserved), ran
        report = judge(case, ran.observation)
        assert report.passed, format_report(report)


# --- version moves -----------------------------------------------------------------------------------------------


def test_g106_an_outside_version_move_records_the_move_and_the_run_reads_the_target_version() -> None:
    """D38, D44: a move to a registered version records the move; the next wake-up replays on that version."""
    found = result(_move_case())
    assert [f.outcome for f in found.signals['r']] == ['move_recorded']
    assert found.runs['r'].version == 2
    same = result(case_of(Durable('r', 1, (Sleep(2),), ReturnOk()), Event(0, MoveToVersion('r', 1))))
    assert same.runs['r'].version == 1
    late = result(case_of(Durable('r', 1, (), ReturnOk()), Event(1, MoveToVersion('r', 2))))
    assert [f.outcome for f in late.signals['r']] == ['run_already_ended']


def test_g107_a_version_move_of_a_graph_run_is_refused() -> None:
    from tests.e2e.generated.case import AllOf, Graph, GraphEnd, Ref, TaskNode

    graph = Graph('r', (TaskNode('n0', Work('r.n0', 'gen_task_none', (ScriptOk(),)), None, ()),), GraphEnd('n0', AllOf((Ref('n0', False),))))
    case = Case(GEN_VERSION, '0000000000000aa6', 'test_runtime', 'isolated', graph, (Event(0, MoveToVersion('r', 2)),), ())
    assert [v.rule for v in validate(case)] == ['event']


# --- outside keyed send root -------------------------------------------------------------------------------------


def test_g108_an_outside_keyed_send_root_is_a_task_root_of_the_caller() -> None:
    found = result(_send_case())
    assert found.send_answer == 'sent'
    work = found.works['q']
    assert (work.view, work.effect, work.maker, work.start_window) == (ViewCompleted(), 'required', 'caller', 0)


def test_g109_a_lost_reply_of_the_outside_send_answers_sent() -> None:
    found = result(_send_case(lose=True))
    assert found.send_answer == 'sent'
    assert 'root send: keyed' in listing(_send_case(lose=True))


def test_g110_the_shrinker_removes_the_root_send_and_then_its_lost_reply() -> None:
    case = _send_case(lose=True)
    smaller = list(candidates(case))
    assert any(c.root_send is None for c in smaller)
    assert any(c.root_send is not None and not c.root_send.lose_first_reply for c in smaller)


@pytest.mark.asyncio
async def test_g111_the_outside_keyed_send_root_holds_on_the_test_runtime() -> None:
    case = _send_case()
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    report = judge(case, ran.observation)
    assert report.passed, format_report(report)
    # The in-call repair answers what the first try caused, so the lost reply of the root send holds too.
    lost = _send_case(lose=True)
    seen = await run_case(lost)
    assert isinstance(seen, CaseObserved), seen
    report = judge(lost, seen.observation)
    assert report.passed, format_report(report)


# --- revert proofs of the new checker rules --------------------------------------------------------------------


def test_g112_the_version_rule_of_model_end_is_required() -> None:
    import tests.e2e.generated.checks as checks
    from tests.e2e.generated.choices import choices_of
    from tests.e2e.generated.test_checks import load

    case, observation = load(7)
    found = expect(case, choices_of(case, observation))
    assert not isinstance(found, checks.ChoiceRefused)
    found = dataclasses.replace(found, runs={**found.runs, 'r': dataclasses.replace(found.runs['r'], version=2)})
    report = checks.check(case, observation, found)
    assert 'model_end' in report.broken
    saved = checks._version_findings
    checks._version_findings = lambda *_args: []
    try:
        reverted = checks.check(case, observation, found)
    finally:
        checks._version_findings = saved
    assert reverted.passed


def test_g113_the_new_segment_rule_of_history_consistent_is_required() -> None:
    import tests.e2e.generated.checks as checks
    from tests.e2e.generated.choices import choices_of
    from tests.e2e.generated.test_checks import load

    case, observation = load(7)
    found = expect(case, choices_of(case, observation))
    assert not isinstance(found, checks.ChoiceRefused)
    found = dataclasses.replace(found, runs={**found.runs, 'r': dataclasses.replace(found.runs['r'], segments=2)})
    report = checks.check(case, observation, found)
    assert 'history_consistent' in report.broken
    saved = checks._segment_findings
    checks._segment_findings = lambda *_args: []
    try:
        reverted = checks.check(case, observation, found)
    finally:
        checks._segment_findings = saved
    assert reverted.passed


def test_g114_the_send_answer_rule_of_signals_once_is_required() -> None:
    import tests.e2e.generated.checks as checks
    from tests.e2e.generated.choices import choices_of
    from tests.e2e.generated.test_checks import load

    case, observation = load(7)
    found = expect(case, choices_of(case, observation))
    assert not isinstance(found, checks.ChoiceRefused)
    found = dataclasses.replace(found, send_answer='sent')
    report = checks.check(case, observation, found)
    assert 'signals_once' in report.broken
    saved = checks._send_answer_findings
    checks._send_answer_findings = lambda *_args: []
    try:
        reverted = checks.check(case, observation, found)
    finally:
        checks._send_answer_findings = saved
    assert reverted.passed
