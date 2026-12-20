"""Live sample, part 1: which cases a live run can judge, where its faults go, and the stratified choice. No database, no
process, no build: the filter reads the case and the model's expectation."""

from __future__ import annotations

import dataclasses

from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    AllOf,
    ArrivalMember,
    CancelRun,
    ReturnErr,
    Case,
    Durable,
    Event,
    Fault,
    Graph,
    GraphEnd,
    Mode,
    OnFailContinue,
    PendingMember,
    Read,
    Ref,
    ReturnOk,
    RunStep,
    ScriptDeclaredError,
    ScriptOk,
    Send,
    SendSignal,
    Sleep,
    StartChild,
    StartRun,
    StartStep,
    StartStepList,
    StopSteps,
    TaskNode,
    WaitAll,
    WaitAllList,
    WaitFirst,
    Work,
)
from tests.e2e.generated.live_filter import (
    LIVE_MODES,
    Candidate,
    LiveFault,
    LivePlan,
    NotLive,
    choose_live_cases,
    live_only_score,
    plan_live,
)


def work(path: str, task: str = 'gen_task_none', *script: object) -> Work:
    return Work(path, task, tuple(script) if script else (ScriptOk(),))  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case


def case_of(body: tuple[object, ...], *, events: tuple[Event, ...] = (), faults: tuple[Fault, ...] = (), mode: Mode = 'isolated') -> Case:
    program = Durable('r', 1, body, ReturnOk())  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case
    return Case(GEN_VERSION, '00000000000000a1', 'live', mode, program, events, faults)  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case


def plan_of(case: Case) -> LivePlan:
    verdict = plan_live(case)
    assert isinstance(verdict, LivePlan), verdict
    return verdict


def not_live(case: Case) -> NotLive:
    verdict = plan_live(case)
    assert isinstance(verdict, NotLive), verdict
    return verdict


def signal(window: int, path: str = 'r', name: str = 'GenNote') -> Event:
    return Event(window, SendSignal(path, name, 'p', None, None))  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case


def test_a_case_of_steps_with_no_timer_and_no_fault_is_live() -> None:
    plan = plan_of(case_of((RunStep('queued', work('r.s0'), OnFailContinue()),)))
    assert plan.faults == ()
    assert plan.held_gates == frozenset()


def test_a_signal_that_a_wait_takes_in_a_later_window_is_live() -> None:
    body = (WaitFirst((ArrivalMember('A', 'GenNote', None),), 2),)
    plan = plan_of(case_of(body, events=(signal(1),)))
    assert plan.expectation.runs['r'].end_window == 1


def test_a_sleep_statement_is_not_live() -> None:
    verdict = not_live(case_of((Sleep(1),)))
    assert verdict.reason == 'sleep'
    assert verdict.detail == 'r statement 0'


def test_a_slow_task_that_can_fail_is_not_live_because_its_retry_waits_a_time_unit() -> None:
    body = (RunStep('queued', work('r.s0', 'gen_task_slow', ScriptDeclaredError('ERR_A'), ScriptOk()), OnFailContinue()),)
    verdict = not_live(case_of(body))
    assert (verdict.reason, verdict.detail) == ('slow_retry', 'r.s0')


def test_a_slow_task_that_always_succeeds_is_live() -> None:
    plan_of(case_of((RunStep('queued', work('r.s0', 'gen_task_slow'), OnFailContinue()),)))


def test_a_wait_that_only_its_time_limit_ends_is_not_live() -> None:
    body = (WaitFirst((ArrivalMember('A', 'GenNote', None),), 1),)
    verdict = not_live(case_of(body))
    assert verdict.reason == 'timer_decides_a_wait'
    assert verdict.detail == 'r'


def test_a_wait_that_its_time_limit_ends_is_not_live_although_the_run_returns_a_declared_error_whatever_the_wait_gave() -> None:
    # seed 511: the run ends FAILED ERR_B in the model before the cancel of window 3; a live run has no clock jump, so the
    # cancel reaches a run that still waits. The wait's word is not in any result, only the model's record of the deadline.
    body = (WaitFirst((ArrivalMember('A', 'GenNote', None),), 2),)
    program = Durable('r', 1, body, ReturnErr('ERR_B'))  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case
    case = Case(GEN_VERSION, '00000000000001ff', 'live', 'shared_async', program, (Event(3, CancelRun('r', 'LET_RUNNING_STEPS_FINISH')),), ())  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case
    verdict = not_live(case)
    assert (verdict.reason, verdict.detail) == ('timer_decides_a_wait', 'r')


def test_a_run_that_the_model_leaves_open_is_not_live() -> None:
    waits = tuple(WaitFirst((ArrivalMember(f'A{i}', name, None),), 4) for i, name in enumerate(('GenNote', 'GenTight', 'GenAsk')))
    verdict = not_live(case_of(waits))
    # three waits of 4 units end at windows 4, 8 and 12: the third is after the last window, so the root stays open
    assert (verdict.reason, verdict.detail) == ('run_left_open', 'r')


def test_work_that_the_body_waits_for_or_stops_is_live() -> None:
    plan_of(case_of((StartStep('A', work('r.s0')), WaitAll(('A',)))))
    plan_of(case_of((StartStepList('L', (work('r.s0'),), 'none'), WaitAllList('L'))))
    plan_of(case_of((StartStep('A', work('r.s0')), StopSteps(('A',)))))


def test_a_keep_running_child_is_no_work_that_the_parents_end_cancels() -> None:
    child = Durable('r.s0', 1, (RunStep('queued', work('r.s0.s0'), OnFailContinue()),), ReturnOk())
    plan_of(case_of((StartChild('C', child, 'KEEP_RUNNING'),)))


def test_a_graph_that_completes_is_live() -> None:
    node = TaskNode('n0', work('r.n0'), None, ())
    graph = Graph('r', (node,), GraphEnd('n0', AllOf((Ref('n0', False),))))
    plan_of(Case(GEN_VERSION, '00000000000000a3', 'live', 'isolated', graph, (), ()))


def test_a_context_read_is_not_live_because_a_live_worker_keeps_no_read_log() -> None:
    verdict = not_live(case_of((Read('now'),)))
    assert (verdict.reason, verdict.detail) == ('context_reads', 'r')


def test_a_crash_point_that_only_the_test_runtime_places_is_not_live() -> None:
    body = (RunStep('queued', work('r.s0'), OnFailContinue()),)
    verdict = not_live(case_of(body, faults=(Fault(3, 'AFTER_CLAIM_COMMIT'),)))
    assert (verdict.reason, verdict.detail) == ('fault_without_live_form', 'AFTER_CLAIM_COMMIT')


def test_a_fault_before_the_end_commit_needs_a_target_that_applies_an_effect() -> None:
    body = (RunStep('queued', work('r.s0', 'gen_task_declared', ScriptDeclaredError('ERR_A')), OnFailContinue()),)
    verdict = not_live(case_of(body, faults=(Fault(0, 'BEFORE_END_COMMIT'),)))
    assert verdict.reason == 'fault_without_target'


def test_a_fault_after_the_begin_commit_is_a_worker_kill_before_the_effect_and_needs_no_effect() -> None:
    body = (RunStep('queued', work('r.s0', 'gen_task_loss', ScriptDeclaredError('ERR_A')), OnFailContinue()),)
    plan = plan_of(case_of(body, faults=(Fault(0, 'AFTER_BEGIN_COMMIT'),)))
    assert plan.faults == (LiveFault(0, 'AFTER_BEGIN_COMMIT', 'r.s0', 'kill_worker_tree_before_effect'),)
    assert plan.held_gates == frozenset({('before_effect', 'r.s0')})


def test_a_fault_before_the_end_commit_is_a_worker_kill_after_the_effect() -> None:
    body = (RunStep('queued', work('r.s0', 'gen_task_loss'), OnFailContinue()),)
    plan = plan_of(case_of(body, faults=(Fault(0, 'BEFORE_END_COMMIT'),)))
    assert plan.faults[0].form == 'kill_worker_tree_after_effect'
    assert plan.held_gates == frozenset({('after_effect', 'r.s0')})


def test_a_child_death_fault_holds_a_task_on_an_isolated_seat() -> None:
    body = (RunStep('queued', work('r.s0', 'gen_task_loss'), OnFailContinue()),)
    plan = plan_of(case_of(body, faults=(Fault(0, 'CHILD_PROCESS_DIES_IN_BODY'),), mode='isolated'))
    assert plan.faults[0].form == 'kill_child_before_effect'


def test_a_child_death_fault_has_no_target_where_no_task_runs_on_an_isolated_seat() -> None:
    body = (RunStep('queued', work('r.s0', 'gen_task_loss'), OnFailContinue()),)
    verdict = not_live(case_of(body, faults=(Fault(0, 'CHILD_PROCESS_DIES_IN_BODY'),), mode='shared_async'))
    assert verdict.reason == 'fault_without_target'


def test_a_database_step_and_an_inline_step_are_never_held() -> None:
    body = (
        RunStep('database', work('r.s0', 'gen_db_step'), OnFailContinue()),
        RunStep('inline', work('r.s1', 'gen_task_none'), OnFailContinue()),
    )
    verdict = not_live(case_of(body, faults=(Fault(0, 'AFTER_BEGIN_COMMIT'),), mode='shared_async'))
    assert verdict.reason == 'fault_without_target'


def test_two_faults_hold_two_different_task_runs() -> None:
    body = (StartStep('A', work('r.s0', 'gen_task_loss')), StartStep('B', work('r.s1', 'gen_task_loss')), WaitAll(('A', 'B')))
    plan = plan_of(case_of(body, faults=(Fault(0, 'AFTER_BEGIN_COMMIT'), Fault(1, 'AFTER_BEGIN_COMMIT'))))
    assert sorted(f.path for f in plan.faults) == ['r.s0', 'r.s1']


def test_a_second_fault_with_no_free_target_makes_the_case_not_live() -> None:
    body = (RunStep('queued', work('r.s0', 'gen_task_loss'), OnFailContinue()),)
    verdict = not_live(case_of(body, faults=(Fault(0, 'AFTER_BEGIN_COMMIT'), Fault(1, 'AFTER_BEGIN_COMMIT'))))
    assert verdict.reason == 'fault_without_target'


def test_the_fault_plan_is_a_function_of_the_case() -> None:
    body = (StartStep('A', work('r.s0', 'gen_task_loss')), StartStep('B', work('r.s1', 'gen_task_loss')), WaitAll(('A', 'B')))
    case = case_of(body, faults=(Fault(1, 'AFTER_BEGIN_COMMIT'),))
    assert plan_of(case).faults == plan_of(case).faults
    assert plan_of(case).faults[0].path == 'r.s1'  # step index 1 modulo two candidates


def test_a_cancel_event_in_a_later_window_is_live() -> None:
    body = (WaitFirst((ArrivalMember('A', 'GenNote', None),), 4),)
    plan_of(case_of(body, events=(Event(1, CancelRun('r', 'STOP_RUNNING_STEPS')),)))


def test_the_live_plan_keeps_the_case_text_unchanged() -> None:
    body = (StartStep('A', work('r.s0')), WaitFirst((PendingMember('A'),), 1), WaitAll(('A',)))
    case = case_of(body)
    assert plan_of(case).case == case


# --- The stratified choice -----------------------------------------------------------------------------------------


def candidate(seed: int, mode: Mode, passed: bool = True, faults: tuple[Fault, ...] = ()) -> Candidate:
    body = (RunStep('queued', work('r.s0', 'gen_task_loss'), OnFailContinue()),)
    case = dataclasses.replace(case_of(body, faults=faults, mode=mode), seed=f'{seed:016x}')
    return Candidate(plan_of(case), passed)


def test_the_choice_takes_three_cases_of_each_mode_and_the_modes_follow_the_mode_type() -> None:
    candidates = [candidate(seed, mode) for mode in LIVE_MODES for seed in range(1, 6)]
    chosen = choose_live_cases(candidates, 3)
    assert [c.mode for c in chosen] == [mode for mode in LIVE_MODES for _ in range(3)]
    assert [int(c.seed, 16) for c in chosen[:3]] == [1, 2, 3]


def test_a_case_that_failed_on_the_test_runtime_is_not_chosen() -> None:
    chosen = choose_live_cases([candidate(1, 'isolated', passed=False), candidate(2, 'isolated')], 3)
    assert [int(c.seed, 16) for c in chosen] == [2]


def test_a_case_that_reaches_a_live_only_value_comes_before_a_plain_one_of_a_lower_seed() -> None:
    plain = candidate(1, 'isolated')
    killed = candidate(9, 'isolated', faults=(Fault(0, 'AFTER_BEGIN_COMMIT'),))
    assert live_only_score(killed.plan) > live_only_score(plain.plan)
    assert [int(c.seed, 16) for c in choose_live_cases([plain, killed], 1)] == [9]


def test_a_kill_form_that_no_chosen_case_reaches_yet_comes_before_one_that_is_reached_already() -> None:
    before = candidate(1, 'isolated', faults=(Fault(0, 'AFTER_BEGIN_COMMIT'),))
    again = candidate(2, 'isolated', faults=(Fault(0, 'AFTER_BEGIN_COMMIT'),))
    child = candidate(3, 'isolated', faults=(Fault(0, 'CHILD_PROCESS_DIES_IN_BODY'),))
    chosen = choose_live_cases([before, again, child], 2)
    assert [int(c.seed, 16) for c in chosen] == [1, 3]


def test_the_mixed_mode_counts_as_a_live_only_value() -> None:
    assert live_only_score(candidate(1, 'mixed').plan) == live_only_score(candidate(1, 'isolated').plan) + 1


def test_a_mode_with_fewer_passing_cases_gives_all_it_has() -> None:
    chosen = choose_live_cases([candidate(1, 'mixed'), candidate(2, 'mixed', passed=False)], 3)
    assert [c.mode for c in chosen] == ['mixed']


def test_an_event_of_window_zero_is_live_because_it_is_sent_before_the_workers_run() -> None:
    plan = plan_of(case_of((RunStep('queued', work('r.s0'), OnFailContinue()),), events=(signal(0),)))
    assert [event.window for event in plan.case.events] == [0]


def test_a_step_that_the_body_never_waits_for_is_live() -> None:
    plan_of(case_of((StartStep('A', work('r.s0')),)))
    plan_of(case_of((StartStepList('L', (work('r.s0'), work('r.s1')), 'none'),)))


def test_a_cancel_child_that_the_body_never_waits_for_is_live() -> None:
    child = Durable('r.s0', 1, (RunStep('queued', work('r.s0.s0'), OnFailContinue()),), ReturnOk())
    plan_of(case_of((StartChild('C', child, 'CANCEL'),)))


def test_a_graph_that_ends_because_its_end_join_cannot_hold_is_live() -> None:
    node = TaskNode('n0', work('r.n0', 'gen_task_none', ScriptDeclaredError('ERR_A')), None, ())
    graph = Graph('r', (node,), GraphEnd('n0', AllOf((Ref('n0', False),))))
    plan_of(Case(GEN_VERSION, '00000000000000a2', 'live', 'isolated', graph, (), ()))


def test_a_send_is_not_live_because_the_observer_finds_the_sent_run_through_a_log_of_the_workers_process() -> None:
    verdict = not_live(case_of((Send(work('r.s0'), None),)))
    assert (verdict.reason, verdict.detail) == ('sent_or_started_run_log', 'r statement 0')


def test_a_workflow_start_is_not_live_for_the_same_reason() -> None:
    child = Durable('r.c0', 1, (), ReturnOk())
    verdict = not_live(case_of((StartRun(child, None),)))
    assert (verdict.reason, verdict.detail) == ('sent_or_started_run_log', 'r statement 0')


def test_a_second_fault_whose_target_never_runs_after_the_first_loss_is_not_live() -> None:
    """`n1` waits for `n0`; a task that retries no loss ends failed when its attempt is lost, so `n1` is skipped and never reaches
    its gate: the plan must not hold it."""
    n0 = TaskNode('n0', work('r.n0', 'gen_task_none'), None, ())
    n1 = TaskNode('n1', work('r.n1', 'gen_task_none'), AllOf((Ref('n0', False),)), ())
    graph = Graph('r', (n0, n1), GraphEnd('n1', AllOf((Ref('n1', False),))))
    faults = (Fault(0, 'BEFORE_END_COMMIT'), Fault(1, 'AFTER_BEGIN_COMMIT'))
    verdict = not_live(Case(GEN_VERSION, '00000000000000a4', 'live', 'isolated', graph, (), faults))
    assert verdict.reason == 'fault_without_target'
