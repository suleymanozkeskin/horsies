"""Which cases a live run can judge, where its faults go, and which live cases a night runs (design 6.3).

Pure functions over a case and the model's expectation of it; no engine call, no process. The live driver (`live_driver`)
acts on the plan that `plan_live` gives.

A live run has real time and no clock jump. The filter therefore keeps only cases whose model result needs no timer to fire:
the model's own answers show whether a timer decided something (`TIME_REACHED`, `SIGNAL_WAIT_TIMED_OUT`).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Final, Literal, assert_never, cast, get_args

import perennial
from tests.e2e.generated.case import (
    Case,
    Durable,
    Graph,
    KeyedStart,
    Mode,
    Send,
    Sleep,
    SleepNode,
    StartRun,
    Work,
    ScriptOk,
)
from tests.e2e.generated.model import (
    NO_CHOICES,
    Choices,
    SIGNAL_TIMEOUT_CODE,
    TIME_REACHED,
    ChoiceRefused,
    Expectation,
    end_json,
    expect,
    loss_code_of_crash_point,
    view_json,
)
from tests.e2e.generated.live_hold import HeldGate, HoldStage
from tests.e2e.generated.palette_plan import plan_of
from tests.e2e.generated.validate import iter_runs, works_of

KillForm = Literal['kill_worker_tree_before_effect', 'kill_worker_tree_after_effect', 'kill_child_before_effect']
"""How a live worker takes the attempt of a held body: the whole worker tree dies while the body stands at the gate before
its effect (`AFTER_BEGIN_COMMIT`) or after it (`BEFORE_END_COMMIT`); or only the child process of the body dies
(`CHILD_PROCESS_DIES_IN_BODY`)."""

LIVE_FORM_OF_POINT: Final[dict[str, KillForm]] = {
    'AFTER_BEGIN_COMMIT': 'kill_worker_tree_before_effect',
    'BEFORE_END_COMMIT': 'kill_worker_tree_after_effect',
    'CHILD_PROCESS_DIES_IN_BODY': 'kill_child_before_effect',
}
"""The crash points that a live worker can take (design 6.3). Every other point is an engine commit point that only the test
runtime can place: a live run cannot stop a process between two commits of the engine."""

NotLiveReason = Literal[
    'lost_start_reply',
    'sleep',
    'timer_decides_a_wait',
    'slow_retry',
    'run_left_open',
    'context_reads',
    'sent_or_started_run_log',
    'fault_without_live_form',
    'fault_without_target',
    'root_send',
    'end_hooks',
]


@dataclass(frozen=True, slots=True)
class NotLive:
    """A live run cannot judge the case. `detail` names the subject (an event, a path, a point)."""

    reason: NotLiveReason
    detail: str


@dataclass(frozen=True, slots=True)
class LiveFault:
    """One fault of a case in its live form: kill `form` while the body of the task run at `path` stands at its gate.

    `case_index`: the position of the fault in `Case.faults`."""

    case_index: int
    point: str
    path: str
    form: KillForm

    @property
    def stage(self) -> HoldStage:
        """The gate where the body stands when the kill happens."""
        match self.form:
            case 'kill_worker_tree_before_effect' | 'kill_child_before_effect':
                return 'before_effect'
            case 'kill_worker_tree_after_effect':
                return 'after_effect'


@dataclass(frozen=True, slots=True)
class LivePlan:
    """A case that a live run can judge: the model's result without faults, and the faults in their live form. Each live
    fault holds its own task run (no two faults hold one path)."""

    case: Case
    expectation: Expectation
    faults: tuple[LiveFault, ...]

    @property
    def held_gates(self) -> frozenset[HeldGate]:
        return frozenset((f.stage, f.path) for f in self.faults)


LiveVerdict = LivePlan | NotLive


def _strings(value: object) -> Iterable[str]:  # SAFETY: the value is read from a corpus or a night file (JSON data of any type); the function checks its type before it reads it
    """Every text in a JSON value, keys included."""
    match value:
        case str():
            yield value
        case dict():
            for key, item in cast('dict[object, object]', value).items():  # SAFETY: the value is read from a corpus or a night file (JSON data of any type); the function checks its type before it reads it
                yield str(key)
                yield from _strings(item)
        case list():
            for item in cast('list[object]', value):  # SAFETY: the value is read from a corpus or a night file (JSON data of any type); the function checks its type before it reads it
                yield from _strings(item)
        case _:
            return


def _timer_decides(expectation: Expectation) -> str | None:
    """The path of a run where a deadline answered a wait (the model records it, whatever the run then returns), or of a run
    or task run whose model result holds a timer's word, if any."""
    if expectation.timer_decided:
        return min(expectation.timer_decided)
    results: list[tuple[str, object]] = [(path, end_json(run.end)) for path, run in expectation.runs.items()]
    results.extend((path, view_json(work.view)) for path, work in expectation.works.items())
    for path, result in sorted(results, key=lambda item: item[0]):
        if any(text in (TIME_REACHED, SIGNAL_TIMEOUT_CODE) for text in _strings(result)):
            return path
    return None


def _statement_or_node_that_sleeps(case: Case) -> str | None:
    for run, _ in iter_runs(case.program):
        match run:
            case Durable(body=body):
                for position, statement in enumerate(body):
                    if isinstance(statement, Sleep):
                        return f'{run.path} statement {position}'
            case Graph(nodes=nodes):
                for node in nodes:
                    if isinstance(node, SleepNode):
                        return f'{run.path} node {node.id}'
    return None


def _statement_that_sends_or_starts(case: Case) -> str | None:
    """A body that sends a task run or starts a workflow run it does not wait for: the observer finds that run through a log
    that the body fills inside its own process (`SendLog`, `StartLog`). A live body runs in a worker process, so the log of
    the observer stays empty."""
    for run, _ in iter_runs(case.program):
        if isinstance(run, Durable):
            for position, statement in enumerate(run.body):
                if isinstance(statement, (Send, StartRun)):
                    return f'{run.path} statement {position}'
    return None


def _statement_that_reads(expectation: Expectation) -> str | None:
    for path, run in sorted(expectation.runs.items()):
        if run.reads:
            return path
    return None


def _slow_retry(case: Case) -> str | None:
    """A `gen_task_slow` whose script can end an attempt without success: its retry waits one time unit."""
    for run, _ in iter_runs(case.program):
        for work in works_of(run):
            if work.palette_task == 'gen_task_slow' and any(not isinstance(entry, ScriptOk) for entry in work.script):
                return work.path
    return None


def _works_by_path(case: Case) -> dict[str, Work]:
    return {work.path: work for run, _ in iter_runs(case.program) for work in works_of(run)}


def _target_candidates(case: Case, expectation: Expectation, form: KillForm) -> list[str]:
    """The task runs that the fault form can hold, by path: queued (not inline, not a database step), their first attempt
    certain in the model, and, for the form after the effect, a first script entry that applies one; for the child kill, a
    palette task on an isolated seat (a child process that holds that body alone)."""
    works = _works_by_path(case)
    plan = plan_of(case.mode)
    found: list[str] = []
    for path, expected in sorted(expectation.works.items()):
        work = works.get(path)
        if work is None:
            continue
        if expected.effect_key[0] != 'queued' or expected.attempts_min < 1:
            continue
        match form:
            case 'kill_worker_tree_before_effect':
                pass
            case 'kill_worker_tree_after_effect':
                if not isinstance(work.script[0], ScriptOk):
                    continue
            case 'kill_child_before_effect':
                if plan.tasks[work.palette_task].execution is not perennial.Execution.ISOLATED:
                    continue
            case _:
                assert_never(form)
        found.append(path)
    return found


def _fault_plan(case: Case, expectation: Expectation) -> tuple[LiveFault, ...] | NotLive:
    """The live form and the target of each fault. Fault `i` takes the candidate `step_index mod count` that no earlier fault
    holds; the candidates are sorted by path, so one case always gives one plan. The candidates of fault `i` come from the model
    with the first attempt of each earlier target lost: a loss can stop a task run that depends on the target, and such a run
    never reaches its gate."""
    taken: set[str] = set()
    lost: dict[str, dict[int, str]] = {}
    current = expectation
    plan: list[LiveFault] = []
    for index, fault in enumerate(case.faults):
        form = LIVE_FORM_OF_POINT.get(fault.point)
        if form is None:
            return NotLive('fault_without_live_form', fault.point)
        candidates = [p for p in _target_candidates(case, current, form) if p not in taken]
        if not candidates:
            return NotLive('fault_without_target', f'{fault.point} at step {fault.step_index}')
        path = candidates[fault.step_index % len(candidates)]
        taken.add(path)
        plan.append(LiveFault(index, fault.point, path, form))
        code = loss_code_of_crash_point(fault.point, case.mode)
        assert code is not None, f'{fault.point} has a live form, so it takes an attempt'
        lost[path] = {1: code}
        after_loss = expect(case, Choices(lost_attempts=lost))
        if isinstance(after_loss, ChoiceRefused):
            return NotLive('fault_without_target', f'{fault.point} at step {fault.step_index}: {after_loss.subject}: {after_loss.cause}')
        current = after_loss
    return tuple(plan)


def plan_live(case: Case) -> LiveVerdict:
    """The live plan of `case`, or the first reason that a live run cannot judge it. The model runs without the faults'
    effects: a fault takes an attempt, and the checker reads which attempt from the engine after the run."""
    if case.root_send is not None:
        return NotLive('root_send', case.root_send.work.path)
    hooked = next((work.path for run, _depth in iter_runs(case.program) for work in works_of(run) if work.hook), None)
    if hooked is not None:
        return NotLive('end_hooks', hooked)
    if case.root_start == KeyedStart(lose_first_reply=True):
        return NotLive('lost_start_reply', 'a live caller cannot lose the reply of a start: only the test runtime can')
    sleeping = _statement_or_node_that_sleeps(case)
    if sleeping is not None:
        return NotLive('sleep', sleeping)
    slow = _slow_retry(case)
    if slow is not None:
        return NotLive('slow_retry', slow)
    expectation = expect(case, NO_CHOICES)
    assert not isinstance(expectation, ChoiceRefused), (
        f'seed {case.seed}: the model refused a case with no choices: {expectation.subject}: {expectation.cause}'
    )
    if expectation.open_runs:
        return NotLive('run_left_open', ', '.join(sorted(expectation.open_runs)))
    timed = _timer_decides(expectation)
    if timed is not None:
        return NotLive('timer_decides_a_wait', timed)
    logged = _statement_that_sends_or_starts(case)
    if logged is not None:
        return NotLive('sent_or_started_run_log', logged)
    reading = _statement_that_reads(expectation)
    if reading is not None:
        return NotLive('context_reads', reading)
    faults = _fault_plan(case, expectation)
    if isinstance(faults, NotLive):
        return faults
    return LivePlan(case, expectation, faults)


# --- The stratified choice of a night (design 6.3) --------------------------------------------------------------------

LIVE_MODES: Final[tuple[Mode, ...]] = get_args(Mode)


@dataclass(frozen=True, slots=True)
class Candidate:
    """A case that passed the live filter and the test runtime, ready for the choice."""

    plan: LivePlan
    passed_on_test_runtime: bool


def live_only_score(plan: LivePlan) -> int:
    """How many live-only catalog values the case reaches: a live kill form counts one each; the `mixed` mode counts one
    (catalog dimension `mode_mix`). A case that reaches more of them is chosen before one that reaches fewer."""
    forms = {fault.form for fault in plan.faults}
    return len(forms) + (1 if plan.case.mode == 'mixed' else 0)


def _forms_of(candidate: Candidate) -> frozenset[KillForm]:
    return frozenset(fault.form for fault in candidate.plan.faults)


def choose_live_cases(candidates: Sequence[Candidate], per_mode: int) -> tuple[Case, ...]:
    """Per mode, the `per_mode` passing cases that reach the most live-only values. A case that reaches a kill form that no
    case chosen so far reaches comes first; then the case with more live-only values (`live_only_score`); then the lowest
    seed. Modes go in the order of `Mode`. A mode with fewer passing candidates gives all it has."""
    by_mode: dict[str, list[Candidate]] = defaultdict(list)
    for candidate in candidates:
        if candidate.passed_on_test_runtime:
            by_mode[candidate.plan.case.mode].append(candidate)
    chosen: list[Case] = []
    covered: set[KillForm] = set()
    for mode in LIVE_MODES:
        pool = list(by_mode[mode])
        for _ in range(per_mode):
            if not pool:
                break
            best = max(pool, key=lambda c: (len(_forms_of(c) - covered), live_only_score(c.plan), -int(c.plan.case.seed, 16)))
            pool.remove(best)
            chosen.append(best.plan.case)
            covered |= _forms_of(best)
    return tuple(chosen)
