# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Pause and resume (question 19, R34, R35, R37, R38): model goldens and the rules of validate."""

from __future__ import annotations

from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    AllOf,
    Case,
    Event,
    Graph,
    GraphEnd,
    PauseRun,
    Record,
    Ref,
    ResumeRun,
    OnFailContinue,
    RunStep,
    Sleep,
    TaskNode,
)
from tests.e2e.generated.listing import listing
from tests.e2e.generated.model import EndCompleted
from tests.e2e.generated.test_model import ZERO_SEED, case_of, durable, result, work
from tests.e2e.generated.validate import validate


def test_a_paused_run_suspends_at_a_new_work_call_and_continues_after_resume() -> None:
    """Question 19: a call that starts new work suspends the body while paused; resume continues at that call."""
    program = durable('r', RunStep('queued', work('r.s0'), OnFailContinue()))
    case = case_of(program, Event(0, PauseRun('r')), Event(1, ResumeRun('r')))
    found = result(case)
    assert [f.outcome for f in found.signals['r']] == ['applied', 'applied']
    assert found.works['r.s0'].start_window == 1
    assert found.runs['r'].end_window == 1


def test_a_wait_and_a_record_keep_resolving_while_paused() -> None:
    """Question 19, R34: waits keep resolving and reads keep recording while paused; the body suspends at the new-work call."""
    program = durable('r', Sleep(1), Record('seen'), RunStep('queued', work('r.s0'), OnFailContinue()))
    case = case_of(program, Event(0, PauseRun('r')), Event(3, ResumeRun('r')))
    found = result(case)
    end = found.runs['r'].end
    assert isinstance(end, EndCompleted)
    assert isinstance(end.value, dict)
    entries = end.value['entries']
    assert isinstance(entries, list)
    assert [entry['s'] for entry in entries if isinstance(entry, dict)] == ['sleep', 'record', 'run_step']
    assert found.works['r.s0'].start_window == 3


def test_pause_and_resume_outcomes_are_the_closed_command_words() -> None:
    program = durable('r', Sleep(3))
    case = case_of(
        program,
        Event(0, PauseRun('r')),
        Event(1, PauseRun('r')),
        Event(2, ResumeRun('r')),
        Event(3, ResumeRun('r')),
        Event(4, PauseRun('r')),
    )
    found = result(case)
    assert [f.outcome for f in found.signals['r']] == [
        'applied', 'already_in_target_state', 'applied', 'already_in_target_state', 'run_already_ended'
    ]


def test_a_pause_cascades_to_open_children_and_resume_releases_them() -> None:
    from tests.e2e.generated.case import StartChild

    child = durable('r.s0', Sleep(2))
    program = durable('r', StartChild('L1', child, 'KEEP_RUNNING'))
    case = case_of(program, Event(0, PauseRun('r')), Event(2, ResumeRun('r')))
    found = result(case)
    assert [f.outcome for f in found.signals['r']] == ['applied', 'applied']
    assert found.runs['r.s0'].end_window == 4


def test_pause_or_resume_of_a_graph_run_is_refused() -> None:
    graph = Graph('r', (TaskNode('n0', work('r.n0'), None, ()),), GraphEnd('n0', AllOf((Ref('n0', False),))))
    case = Case(GEN_VERSION, ZERO_SEED, 'test_runtime', 'isolated', graph, (Event(0, PauseRun('r')),), ())
    assert [v.rule for v in validate(case)] == ['event']


def test_the_listing_shows_pause_and_resume() -> None:
    program = durable('r', Sleep(1))
    text = listing(case_of(program, Event(0, PauseRun('r')), Event(1, ResumeRun('r'))))
    assert 'window 0: pause r' in text and 'window 1: resume r' in text
