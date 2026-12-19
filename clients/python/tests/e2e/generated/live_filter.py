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

import horsies
from tests.e2e.generated.case import (
    Case,
    Durable,
    Graph,
    Mode,
    Sleep,
    SleepNode,
    StartChild,
    StartStep,
    StartStepList,
    StopSteps,
    WaitAll,
    WaitAllList,
    Work,
    ScriptOk,
)
from tests.e2e.generated.model import (
    NO_CHOICES,
    SIGNAL_TIMEOUT_CODE,
    TIME_REACHED,
    ChoiceRefused,
    Expectation,
    ViewEndJoinNotMet,
    end_json,
    expect,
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

END_JOIN_NOT_MET: Final[str] = view_json(ViewEndJoinNotMet())['class']  # type: ignore[assignment]
"""The class word of a graph run that ended because its end join could not hold."""

NotLiveReason = Literal[
    'event_before_first_work',
    'sleep',
    'timer_decides_a_wait',
    'slow_retry',
    'work_open_at_a_run_end',
    'graph_ending_races_its_nodes',
    'run_left_open',
    'context_reads',
    'fault_without_live_form',
    'fault_without_target',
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


def _strings(value: object) -> Iterable[str]:
    """Every text in a JSON value, keys included."""
    match value:
        case str():
            yield value
        case dict():
            for key, item in cast('dict[object, object]', value).items():
                yield str(key)
                yield from _strings(item)
        case list():
            for item in cast('list[object]', value):
                yield from _strings(item)
        case _:
            return


def _timer_decides(expectation: Expectation) -> str | None:
    """The path of a run or task run whose model result holds a timer's word, if any."""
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


def _work_open_at_a_run_end(case: Case) -> str | None:
    """A durable body that starts a step, a step list or a `CANCEL` child and never waits for it or stops it: the run's end
    cancels the work (D16), and on live workers the work may or may not have begun by then. The model orders these by the
    stepping order of the test runtime, so a live run cannot judge the result."""
    for run, _ in iter_runs(case.program):
        if not isinstance(run, Durable):
            continue
        started: list[str] = []
        closed: set[str] = set()
        for statement in run.body:
            match statement:
                case StartStep(label=label) | StartStepList(label=label) | StartChild(label=label, at_parent_end='CANCEL'):
                    started.append(label)
                case WaitAll(labels=labels) | StopSteps(labels=labels):
                    closed.update(labels)
                case WaitAllList(label=label):
                    closed.add(label)
                case _:
                    pass
        open_labels = [label for label in started if label not in closed]
        if open_labels:
            return f'{run.path} {open_labels[0]}'
    return None


def _graph_ending(expectation: Expectation) -> str | None:
    """The path of a run that ends because its end join cannot hold: the ending cancels the nodes that have not ended, and on
    live workers a node may be running at that instant (the model assumes the test runtime's stepping order)."""
    for path, run in sorted(expectation.runs.items()):
        if END_JOIN_NOT_MET in _strings(end_json(run.end)):
            return path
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
        work = works[path]
        if expected.effect_key[0] != 'queued' or expected.attempts_min < 1:
            continue
        match form:
            case 'kill_worker_tree_before_effect':
                pass
            case 'kill_worker_tree_after_effect':
                if not isinstance(work.script[0], ScriptOk):
                    continue
            case 'kill_child_before_effect':
                if plan.tasks[work.palette_task].execution is not horsies.Execution.ISOLATED:
                    continue
            case _:
                assert_never(form)
        found.append(path)
    return found


def _fault_plan(case: Case, expectation: Expectation) -> tuple[LiveFault, ...] | NotLive:
    """The live form and the target of each fault. Fault `i` takes the candidate `step_index mod count` that no earlier fault
    holds; the candidates are sorted by path, so one case always gives one plan."""
    taken: set[str] = set()
    plan: list[LiveFault] = []
    for index, fault in enumerate(case.faults):
        form = LIVE_FORM_OF_POINT.get(fault.point)
        if form is None:
            return NotLive('fault_without_live_form', fault.point)
        candidates = [p for p in _target_candidates(case, expectation, form) if p not in taken]
        if not candidates:
            return NotLive('fault_without_target', f'{fault.point} at step {fault.step_index}')
        path = candidates[fault.step_index % len(candidates)]
        taken.add(path)
        plan.append(LiveFault(index, fault.point, path, form))
    return tuple(plan)


def plan_live(case: Case) -> LiveVerdict:
    """The live plan of `case`, or the first reason that a live run cannot judge it. The model runs without the faults'
    effects: a fault takes an attempt, and the checker reads which attempt from the engine after the run."""
    if any(event.window == 0 for event in case.events):
        return NotLive('event_before_first_work', 'an event of window 0 reaches a run that has not worked yet; a live caller cannot send before the workers run')
    sleeping = _statement_or_node_that_sleeps(case)
    if sleeping is not None:
        return NotLive('sleep', sleeping)
    slow = _slow_retry(case)
    if slow is not None:
        return NotLive('slow_retry', slow)
    open_work = _work_open_at_a_run_end(case)
    if open_work is not None:
        return NotLive('work_open_at_a_run_end', open_work)
    expectation = expect(case, NO_CHOICES)
    assert not isinstance(expectation, ChoiceRefused), (
        f'seed {case.seed}: the model refused a case with no choices: {expectation.subject}: {expectation.cause}'
    )
    timed = _timer_decides(expectation)
    if timed is not None:
        return NotLive('timer_decides_a_wait', timed)
    ending = _graph_ending(expectation)
    if ending is not None:
        return NotLive('graph_ending_races_its_nodes', ending)
    if expectation.open_runs:
        return NotLive('run_left_open', ', '.join(sorted(expectation.open_runs)))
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


def choose_live_cases(candidates: Sequence[Candidate], per_mode: int) -> tuple[Case, ...]:
    """Per mode, the `per_mode` passing cases that reach the most live-only values; ties by seed. Modes in the order of
    `Mode`; inside a mode, the best first. A mode with fewer passing candidates gives all it has."""
    by_mode: dict[str, list[Candidate]] = defaultdict(list)
    for candidate in candidates:
        if candidate.passed_on_test_runtime:
            by_mode[candidate.plan.case.mode].append(candidate)
    chosen: list[Case] = []
    for mode in LIVE_MODES:
        ranked = sorted(by_mode[mode], key=lambda c: (-live_only_score(c.plan), c.plan.case.seed))
        chosen.extend(c.plan.case for c in ranked[:per_mode])
    return tuple(chosen)
