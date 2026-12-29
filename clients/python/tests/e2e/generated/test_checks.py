"""Checks of the checker.

The base of each test is an observation of a real case on the test runtime, stored in `fixtures/` with its case text (the
case text is in the file, so a change of the generator does not change the fixture). Each fixture passes every invariant.
A mutation changes one fact of the observation; the test then says which invariant breaks first and that the invariants
before it hold. No database, no build.

Fixtures: seed 7 (durable, four steps, a raise, two faults), seed 23 (signals consumed, buffered and left; waits), seed 37
(a graph that enters its ending), seed 41 (child lists, a lost attempt that a fault took).
"""

from __future__ import annotations

import copy
import dataclasses
import json
import pathlib
from typing import Final, cast

import perennial
import pytest
from tests.e2e.generated import model as model_module
from tests.e2e.generated.bulk import repeat_difference
from tests.e2e.generated.case import Case, parse_case
from tests.e2e.generated.model import OrderChoice, PickChoice
from tests.e2e.generated.checks import (
    CHECKED_INVARIANTS,
    UNCHECKED_INVARIANTS,
    CheckReport,
    InvariantName,
    format_report,
    judge,
)
from tests.e2e.generated.views import PARENT_ENDED_CAUSES, JsonObject

FIXTURES: Final[pathlib.Path] = pathlib.Path(__file__).parent / 'fixtures'


def load(seed: int) -> tuple[Case, JsonObject]:
    """The case and a fresh copy of the observation of a fixture."""
    data = json.loads((FIXTURES / f'seed_{seed}.json').read_text())
    return parse_case(json.dumps(data['case'])), copy.deepcopy(data['observation'])


def assert_breaks_first(report: CheckReport, invariant: InvariantName) -> None:
    """`invariant` is the headline, and every invariant that comes before it in the report order holds."""
    assert report.first is not None, 'nothing broke'
    assert report.first.invariant == invariant, format_report(report)
    assert report.broken[0] == invariant
    assert CHECKED_INVARIANTS.index(report.broken[0]) == min(CHECKED_INVARIANTS.index(i) for i in report.broken)


def assert_only(report: CheckReport, invariant: InvariantName) -> None:
    """Exactly this invariant broke: the others hold."""
    assert report.broken == (invariant,), format_report(report)


# --- the fixtures pass --------------------------------------------------------------------------------------------


@pytest.mark.parametrize('seed', [7, 23, 37, 41])
def test_a_real_observation_passes_every_invariant(seed: int) -> None:
    case, observation = load(seed)
    report = judge(case, observation)
    assert report.passed, format_report(report)
    assert set(report.unchecked) == {f'{name}: {reason}' for name, reason in UNCHECKED_INVARIANTS.items()}


def test_a_fault_that_was_not_reached_is_a_report_line_and_not_a_failure() -> None:
    case, observation = load(7)
    report = judge(case, observation)
    assert report.passed
    assert report.faults_not_reached == ('BEFORE_WAKE_UP_SLICE_COMMIT at step 22: armed, never reached',)


# --- one mutation per invariant -----------------------------------------------------------------------------------


def test_engine_clean_breaks_on_a_read_defect() -> None:
    case, observation = load(7)
    observation['read_defects'].append({'call': 'app.history', 'subject': 'r', 'text': 'HistoryReadContract'})
    report = judge(case, observation)
    assert_only(report, 'engine_clean')
    assert report.first is not None and report.first.subject == 'app.history r'


def test_faults_fired_breaks_when_a_fault_fired_before_it_was_armed() -> None:
    case, observation = load(41)
    fault = next(f for f in observation['faults'] if f['fired_at_step'] is not None)
    fault['fired_at_step'] = fault['armed_at_step'] - 1
    assert_only(judge(case, observation), 'faults_fired')


def test_model_end_breaks_on_another_end_of_a_run() -> None:
    """Seed 37: the graph ends `EndJoinNotMet`; the observation says another failure on every field that holds the end value."""
    case, observation = load(37)
    observation['runs']['r']['end'] = {'end': 'FAILED', 'view': {'class': 'declared_error', 'code': 'ERR_A'}}
    report = judge(case, observation)
    assert_only(report, 'model_end')
    assert report.first is not None and report.first.subject == 'r'
    assert report.first.window == 0


def test_model_end_breaks_on_another_view_of_a_task_run() -> None:
    case, observation = load(37)
    observation['works']['r.n0']['view'] = {'class': 'completed'}
    assert_breaks_first(judge(case, observation), 'model_end')


def test_outcome_everywhere_breaks_when_the_state_read_names_another_end() -> None:
    case, observation = load(37)
    observation['runs']['r']['state']['end'] = 'COMPLETED'
    assert_only(judge(case, observation), 'outcome_everywhere')


def test_outcome_everywhere_breaks_when_the_recorded_view_differs_from_the_step() -> None:
    """Seed 7: the body recorded `completed` for step `r.s1`; the task run shows a declared error and the model is not asked
    about that view (the run's own end value is unchanged)."""
    case, observation = load(7)
    observation['works']['r.s1']['view'] = {'class': 'declared_error', 'code': 'ERR_A'}
    report = judge(case, observation)
    assert 'outcome_everywhere' in report.broken
    assert report.broken[0] == 'model_end'  # the model also names the view; the recorded view is the other surface


def test_effects_once_breaks_on_an_effect_applied_twice() -> None:
    case, observation = load(7)
    effect = observation['ledger']['effects'][0]
    observation['ledger']['effects'].append(dict(effect))
    assert_only(judge(case, observation), 'effects_once')


def test_effects_once_breaks_on_a_repeat_with_another_operation_key() -> None:
    """A repeat must carry the operation key of the first apply (design 4)."""
    case, observation = load(41)
    fault = next(f for f in observation['faults'] if f['point'] == 'AFTER_BEGIN_COMMIT')
    fault['point'] = 'BEFORE_END_COMMIT'  # the allowance of one repeat exists
    effect = observation['ledger']['effects'][0]
    observation['ledger']['repeats'].append({**effect, 'operation': effect['operation'] + 100})
    report = judge(case, observation)
    assert report.first is not None and report.first.invariant == 'effects_once'
    assert 'operation' in str(report.first.expected)


def test_bodies_bounded_breaks_on_more_body_starts_than_attempts() -> None:
    case, observation = load(7)
    start = next(s for s in observation['ledger']['starts'] if s['path'] == 'r.s1')
    observation['ledger']['starts'].extend([dict(start), dict(start)])
    assert_only(judge(case, observation), 'bodies_bounded')


def test_history_matches_effects_breaks_on_an_effect_without_a_completed_attempt() -> None:
    case, observation = load(7)
    observation['works']['r.s1']['attempts'] = [{'end': 'failed', 'error_code': 'ERR_A', 'n': 1}]
    report = judge(case, observation)
    assert 'history_matches_effects' in report.broken
    assert report.broken[0] in ('model_end', 'bodies_bounded', 'history_matches_effects')
    assert not {'engine_clean', 'faults_fired'} & set(report.broken)


def test_history_matches_effects_breaks_on_an_attempt_the_engine_ended_without_a_code() -> None:
    case, observation = load(41)
    attempt = observation['works']['r.s3.m1']['attempts'][0]
    attempt['code'] = None
    report = judge(case, observation)
    assert 'history_matches_effects' in report.broken


def test_history_consistent_breaks_when_the_first_event_is_not_the_start() -> None:
    case, observation = load(7)
    history = observation['runs']['r']['history']
    history[0], history[1] = history[1], history[0]
    assert_only(judge(case, observation), 'history_consistent')


def test_history_consistent_breaks_on_a_step_recorded_after_the_end() -> None:
    case, observation = load(23)
    history = observation['runs']['r']['history']
    history.append({'event': 'StepRecorded', 'kind': 'SLEEP', 'state': 'COMPLETED', 'step': 99})
    assert_only(judge(case, observation), 'history_consistent')


def test_history_consistent_breaks_on_a_consumed_signal_that_was_not_accepted() -> None:
    case, observation = load(23)
    history = observation['runs']['r']['history']
    accepted = [i for i, e in enumerate(history) if e['event'] == 'SignalAccepted']
    for index in reversed(accepted):
        del history[index]
    report = judge(case, observation)
    assert 'history_consistent' in report.broken
    assert report.broken[0] in ('history_consistent', 'signals_once')


def test_signals_once_breaks_when_a_signal_got_another_delivery() -> None:
    case, observation = load(23)
    observation['events'][0]['outcome'] = 'delivered'
    assert_only(judge(case, observation), 'signals_once')


def test_signals_once_breaks_when_a_consumed_signal_is_missing_from_the_history() -> None:
    case, observation = load(23)
    history = observation['runs']['r']['history']
    index = next(i for i, e in enumerate(history) if e['event'] == 'SignalConsumed')
    del history[index]
    report = judge(case, observation)
    assert 'signals_once' in report.broken
    assert not {'engine_clean', 'faults_fired', 'model_end', 'outcome_everywhere', 'effects_once', 'bodies_bounded'} & set(report.broken)


def test_choice_allowed_breaks_on_a_winner_that_the_wait_cannot_have() -> None:
    case, observation = load(23)
    entry = next(e for e in observation['runs']['r']['end']['value']['entries'] if e['s'] == 'wait_first')
    entry['winner'] = 'L9'
    report = judge(case, observation)
    assert_only(report, 'choice_allowed')
    assert report.first is not None and report.first.subject.startswith('wait_first:r:')


def test_wake_ups_bounded_breaks_on_a_run_that_wakes_without_cause() -> None:
    case, observation = load(7)
    history = observation['runs']['r']['history']
    last = max(e['generation'] for e in history if e['event'] == 'WakeUpEnded')
    wake_up = next(e for e in history if e['event'] == 'WakeUpEnded')
    history.extend({**wake_up, 'generation': last + 1 + n} for n in range(30))
    assert_only(judge(case, observation), 'wake_ups_bounded')


def test_no_stuck_run_breaks_on_a_task_run_that_is_still_open() -> None:
    case, observation = load(7)
    work = observation['works']['r.s1']
    work['end'] = {'end': 'OPEN'}
    work['state'] = {'state': 'Claimed'}
    observation['open_runs'] = ['r.s1']
    assert_only(judge(case, observation), 'no_stuck_run')


def test_crash_traceable_breaks_on_a_lost_attempt_that_no_fired_fault_explains() -> None:
    case, observation = load(41)
    fault = next(f for f in observation['faults'] if f['point'] == 'AFTER_BEGIN_COMMIT')
    fault['fired_at_step'] = None
    report = judge(case, observation)
    assert 'crash_traceable' in report.broken, format_report(report)
    assert set(report.broken) <= {'bodies_bounded', 'crash_traceable'}, format_report(report)


def test_crash_traceable_breaks_on_a_loss_code_that_the_fired_fault_does_not_give() -> None:
    """A fault at `AFTER_BEGIN_COMMIT` gives `ATTEMPT_LOST_WITH_WORKER`; the observation shows the code of a child crash."""
    case, observation = load(41)
    attempt = observation['works']['r.s3.m1']['attempts'][0]
    attempt['code'] = 'ATTEMPT_CRASHED_ITS_CHILD_PROCESS'
    work = observation['works']['r.s3.m1']
    work['view'] = {'class': 'system_failure', 'code': 'ATTEMPT_CRASHED_ITS_CHILD_PROCESS'}
    work['end'] = {'end': 'FAILED', 'view': work['view']}
    report = judge(case, observation)
    assert 'crash_traceable' in report.broken


def test_crash_traceable_accepts_the_reused_child_code_for_a_fired_child_death_fault() -> None:
    """A child that died in its body gives `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` when fresh and
    `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED` when reused: one family, one attempt per fired fault."""
    case, observation = load(41)
    for fault in observation['faults']:
        fault['point'] = 'CHILD_PROCESS_DIES_IN_BODY'
        fault['fired_at_step'] = None
        fault['armed_at_step'] = 0
    lost: list[dict[str, object]] = []  # SAFETY: an attempt of an observation is a JSON object: text keys, values of any JSON type
    for work in observation['works'].values():
        attempts = cast('list[dict[str, object]]', work['attempts'] or [])  # SAFETY: an attempt of an observation is a JSON object: text keys, values of any JSON type
        lost.extend(attempt for attempt in attempts if attempt['end'] == 'ended_by_engine')
    assert lost and len(lost) <= len(observation['faults']), 'the fixture has no more lost attempts than faults'
    for attempt in lost:
        attempt['code'] = 'ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED'
    report = judge(case, observation)
    assert [f for f in report.findings if f.invariant == 'crash_traceable'] == []


def load_live(seed: int) -> tuple[Case, JsonObject]:
    """The case and the observation of a live run (a worker process per attempt), stored in `fixtures/live_seed_<seed>.json`."""
    data = json.loads((FIXTURES / f'live_seed_{seed}.json').read_text())
    return parse_case(json.dumps(data['case'])), copy.deepcopy(data['observation'])


def test_a_live_attempt_that_a_stop_reached_after_it_applied_its_effect_matches_the_effect() -> None:
    """The run returned with a step list not waited for: the engine stopped the members that had not ended; a stopped attempt
    that applied its effect before it saw the stop (the stop is cooperative) is the history of a possible effect."""
    case, observation = load_live(86)
    report = judge(case, observation)
    assert report.passed, format_report(report)
    applied = {e['path'] for e in observation['ledger']['effects']}
    stopped: list[str] = []
    for path, work in observation['works'].items():
        attempts = cast('list[dict[str, object]]', work['attempts'] or [])  # SAFETY: an attempt of an observation is a JSON object: text keys, values of any JSON type
        if path in applied and any(a['end'] == 'cancelled' for a in attempts):
            stopped.append(path)
    assert stopped, 'the fixture has a stopped attempt with an effect'


def test_a_live_graph_ending_that_found_its_node_attempts_finished_conforms_to_a_live_case_only() -> None:
    """Nodes of the graph ran their attempts before the cancel of the ending reached them. A live case may have that; the
    test runtime orders a wake-up before an attempt, so the same observation of a test-runtime case breaks `choice_allowed`."""
    case, observation = load_live(409)
    assert judge(case, observation).passed
    as_test_runtime = dataclasses.replace(case, runtime='test_runtime')
    assert 'choice_allowed' in judge(as_test_runtime, observation).broken


def test_a_task_run_that_its_run_cancelled_reads_as_ended_with_its_run() -> None:
    assert str(perennial.CancelCause.CANCELLED_BY_RUN) in PARENT_ENDED_CAUSES


def test_lineage_breaks_on_another_maker() -> None:
    case, observation = load(41)
    observation['works']['r.s1']['maker'] = 'r.s9'
    assert_only(judge(case, observation), 'lineage')


# --- the planted model error --------------------------------------------------------------------------------------


def test_a_planted_model_error_makes_the_end_comparison_fail(monkeypatch: pytest.MonkeyPatch) -> None:
    """The checker compares with the model, so an error of the model shows. Seed 7's first step raises: the planted model
    says another code for a raise, and `model_end` names the task run and the run that recorded it."""
    case, observation = load(7)
    assert judge(case, observation).passed
    monkeypatch.setattr(model_module, 'RAISE_CODE', 'PLANTED_WRONG_CODE')
    report = judge(case, observation)
    assert_breaks_first(report, 'model_end')
    subjects = {f.subject for f in report.findings if f.invariant == 'model_end'}
    assert {'r', 'r.s0'} <= subjects


# --- the report ----------------------------------------------------------------------------------------------------


def test_the_failure_report_names_the_seed_the_case_the_first_invariant_and_the_window() -> None:
    case, observation = load(37)
    observation['runs']['r']['end'] = {'end': 'FAILED', 'view': {'class': 'declared_error', 'code': 'ERR_A'}}
    report = judge(case, observation)
    text = format_report(report)
    assert f'seed {case.seed}' in text
    assert 'first broken invariant: model_end' in text
    assert 'smallest window: 0' in text
    assert report.case_text in text
    assert parse_case(report.case_text) == case


def test_a_passing_report_says_so() -> None:
    case, observation = load(37)
    assert format_report(judge(case, observation)).startswith('GENERATED CASE PASSED')


# --- the repeat check ----------------------------------------------------------------------------------------------


def test_two_runs_that_differ_only_in_the_start_order_of_siblings_agree() -> None:
    """Seed 37: the roots `n0`, `n2`, `n3` are ready together. The fixture took the order n0 first: `n0` failed and decided
    the end join, so `n2` and `n3` are cancelled with no attempt. In the other order, `n2` ran its first attempt before `n0`
    failed: `n2` is cancelled with 1 attempt (its retry never starts). Both conform to the same model; the repeat check sees
    the same verdict and the same picks, and the order choices differ."""
    case, observation = load(37)
    other = copy.deepcopy(observation)
    start = observation['ledger']['starts'][0]
    assert start['path'] == 'r.n0'
    other['ledger']['starts'] = [{**start, 'path': 'r.n2', 'operation': 7}, start]
    other['begin_ranks'] = {'r.n2': 0, 'r.n0': 1}
    other['works']['r.n2']['attempts'] = [{'end': 'failed', 'error_code': 'ERR_C', 'n': 1}]
    first, second = judge(case, observation), judge(case, other)
    assert first.passed, format_report(first)
    assert second.passed, format_report(second)
    assert repeat_difference(first, second) is None
    taken = [[p.taken for p in r.choice_points if isinstance(p, OrderChoice)] for r in (first, second)]
    assert taken == [[('n0', 'n2', 'n3')], [('n2', 'n0', 'n3')]]


def test_two_runs_with_another_verdict_disagree() -> None:
    case, observation = load(37)
    broken = copy.deepcopy(observation)
    broken['runs']['r']['end'] = {'end': 'FAILED', 'view': {'class': 'declared_error', 'code': 'ERR_A'}}
    difference = repeat_difference(judge(case, observation), judge(case, broken))
    assert difference is not None and 'verdict' in difference


def test_a_pick_that_differs_between_two_runs_is_a_difference() -> None:
    """A pick other than the start order that differs between two runs of one seed is not equal: a wait won by another
    member is a determinism finding."""
    case, observation = load(23)
    first = judge(case, observation)
    options = frozenset({'L1', 'TIME_REACHED'})
    one = dataclasses.replace(first, choice_points=(PickChoice('wait_first:r:1', options, 'L1', False),))
    other = dataclasses.replace(first, choice_points=(PickChoice('wait_first:r:1', options, 'TIME_REACHED', False),))
    difference = repeat_difference(one, other)
    assert difference is not None and 'picks differ' in difference


def test_a_run_that_completed_with_a_text_value_shows_no_summary_entries() -> None:
    """A graph run whose output node waits for a signal completes with the payload of that signal (a text)."""
    from tests.e2e.generated.choices import entries_of

    assert entries_of({'end': {'end': 'COMPLETED', 'value': 'p0'}}) == []
    assert entries_of({'end': {'end': 'COMPLETED', 'value': {'path': 'r', 'entries': [{'i': 1, 's': 'sleep'}]}}}) == [
        {'i': 1, 's': 'sleep'}
    ]
