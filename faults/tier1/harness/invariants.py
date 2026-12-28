"""Shared durability invariant checker executed after every fault row.

The checker reads the redesigned v5.7 fact tables through schema-qualified SQL and the public app where needed:

1. Single task end: each task run has zero rows in ``perennial_attempt_queue`` and exactly one row in
   ``perennial_task_run_ends``.
2. Dense bounded attempts: attempts per task run are at most ``max_attempts`` and numbered ``1..N`` across
   ``perennial_attempt_queue``, ``perennial_task_run_superseded_attempts`` and ``perennial_task_run_ends``.
3. External fence safety: at most one commit per task run in the external fenced table, matching its state row.
4. Workflow completion: no ended workflow run keeps a wake-up queue row or an open step attempt entry; no active
   workflow run with no work stays without a wake-up queue row; expected workflow runs are terminal.
5. Closed worker exit codes: every worker exit code is in the redesigned 0..5 set.
6. Key, schedule and REFUSE limit uniqueness: keyed calls resolve to one run; schedule fire IDs are unique; every
   REFUSE limit holds at most ``max_open`` places and writes zero waiter rows.
7. Feed density: ``perennial_feed_events`` positions are dense from ``max(1, dropped_below)`` to
   ``next_position - 1`` and each writing transaction owns one contiguous block.
8. Durable wake-ups: a durable function run that is active or ending has a queued wake-up, an open wait, or an
   open task or child step that will wake it. Paused and quarantined runs are stopped and keep their frontier.
9. Durable waits: every durable sleep, wait or stop-steps step is resolved with no open wait, answer or change-waiter
   rows, or is open with an open wait row and a reason that resolves it (a timer, an open work member or a change
   waiter).
10. Durable segments: segment numbers are contiguous from the NEW_SEGMENT wake-ups, every step carries a segment
    without gaps, a sealed segment's steps are ended before the next segment begins, and the run has carried input
    state.
11. Child ownership: each child run names one parent step of kind 4 that names it, and an ended parent leaves no open
    child whose recorded policy is CANCEL.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Final, assert_never
from uuid import UUID

import psycopg
from psycopg.rows import dict_row

from perennial import (
    AsyncPerennial,
    DurableRunRef,
    GraphRunRef,
    Ok,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
)

CLEAN_STOP_EXIT_CODES: Final[frozenset[int]] = frozenset({0})
FAIL_CLOSED_EXIT_CODES: Final[frozenset[int]] = frozenset({1, 2, 3, 4, 5})
DOCUMENTED_WORKER_EXIT_CODES: Final[frozenset[int]] = frozenset({0, 1, 2, 3, 4, 5})
SIGKILL_EXIT_CODE: Final = 137
BOOT_REFUSED_EXIT_CODE: Final = 1

# Durable function run state codes (perennial_workflow_runs.state): ended are 7..10.
DURABLE_ACTIVE_ENDING_STATES: Final[tuple[int, ...]] = (1, 4)
DURABLE_ENDED_STATES: Final[tuple[int, ...]] = (7, 8, 9, 10)
DURABLE_WAIT_STEP_KINDS: Final[tuple[int, ...]] = (5, 13, 14, 15)
DURABLE_WORK_STEP_KINDS: Final[tuple[int, ...]] = (1, 2, 3, 4)
STEP_ENDED_STATE_MINIMUM: Final = 4
NEW_SEGMENT_WAKE_UP_ENDED_HOW: Final = 6
CHILD_STEP_KIND: Final = 4
WAIT_ANSWER_KINDS: Final[tuple[int, ...]] = (13, 14)


class ChildEndPolicy(str, Enum):
    """Closed policy of a child workflow when its parent run ends."""

    CANCEL = 'CANCEL'
    KEEP_RUNNING = 'KEEP_RUNNING'
    UNKNOWN = 'UNKNOWN'


class HarnessCheckError(RuntimeError):
    """Raised when an invariant check itself cannot read the fact tables."""


class ExitExpectation(str, Enum):
    """Allowed worker exit code set for a specific observed stop."""

    CLEAN_STOP = 'CLEAN_STOP'
    FAIL_CLOSED = 'FAIL_CLOSED'
    CLEAN_OR_FAIL_CLOSED = 'CLEAN_OR_FAIL_CLOSED'
    INJECTED_SIGKILL = 'INJECTED_SIGKILL'
    BOOT_REFUSED = 'BOOT_REFUSED'


@dataclass(frozen=True, slots=True)
class WorkerExitObservation:
    service: str
    exit_code: int
    expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED


@dataclass(frozen=True, slots=True)
class KeyedSendCheck:
    key_label: str
    observed_task_ids: tuple[str, ...]
    replay_probe: Callable[[], Awaitable[str]] | None = None


@dataclass(frozen=True, slots=True)
class TaskAttemptRow:
    task_run_id: str
    max_attempts: int
    attempts: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class WorkflowStateRow:
    workflow_id: str
    ended: bool


@dataclass(frozen=True, slots=True)
class ScheduleFireFact:
    schedule_name: str
    last_subject_id: str | None
    fire_count: int
    subject_found: bool


@dataclass(frozen=True, slots=True)
class FeedDensityFacts:
    dropped_below: int
    next_position: int
    position_count: int
    min_position: int
    max_position: int
    outside_position_count: int
    distinct_xact_count: int
    xact_group_count: int


@dataclass(frozen=True, slots=True)
class DurableWakeRow:
    run_id: str
    state: int
    has_wake_up_queue: bool
    has_open_wait: bool
    has_open_work_step: bool


@dataclass(frozen=True, slots=True)
class DurableWaitStepRow:
    run_id: str
    step_seq: int
    kind: int
    state: int
    has_due_at: bool
    open_wait_kind: int | None
    has_outcome_row: bool
    unended_work_member_count: int
    wait_answer_count: int
    change_waiter_count: int


@dataclass(frozen=True, slots=True)
class DurableOrphanOpenWaitRow:
    run_id: str
    step_seq: int
    kind: int


@dataclass(frozen=True, slots=True)
class DurableSegmentRunRow:
    run_id: str
    segment: int
    segment_first_seq: int
    input_length: int
    new_segment_wake_up_count: int


@dataclass(frozen=True, slots=True)
class DurableSegmentStepRow:
    run_id: str
    step_seq: int
    segment: int | None
    state: int


@dataclass(frozen=True, slots=True)
class ChildOwnershipRow:
    child_run_id: str
    parent_run_id: str | None
    parent_step_seq: int
    child_state: int
    parent_state: int | None
    parent_step_kind: int | None
    parent_step_names_child: bool
    policy: ChildEndPolicy


@dataclass(frozen=True, slots=True)
class ChildStepReferenceRow:
    parent_run_id: str
    step_seq: int
    child_run_id: str
    child_parent_run_id: str | None
    child_parent_step_seq: int | None


@dataclass(frozen=True, slots=True)
class DurableInvariantFacts:
    wake_rows: tuple[DurableWakeRow, ...]
    wait_steps: tuple[DurableWaitStepRow, ...]
    orphan_open_waits: tuple[DurableOrphanOpenWaitRow, ...]
    segment_runs: tuple[DurableSegmentRunRow, ...]
    segment_steps: tuple[DurableSegmentStepRow, ...]
    child_rows: tuple[ChildOwnershipRow, ...]
    child_step_references: tuple[ChildStepReferenceRow, ...]


@dataclass(slots=True)
class InvariantReport:
    checked_task_count: int = 0
    checked_workflow_count: int = 0
    checked_fenced_task_count: int = 0
    checked_worker_exit_count: int = 0
    checked_keyed_send_count: int = 0
    checked_schedule_count: int = 0
    checked_feed_event_count: int = 0
    checked_durable_run_count: int = 0
    checked_durable_wait_count: int = 0
    checked_child_run_count: int = 0
    violations: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return len(self.violations) == 0


def _db_id_of(value: object) -> str:
    """Return the database UUID text of an old UUID text or a new public run id."""
    if isinstance(value, (TaskRunRef, DurableRunRef, GraphRunRef)):
        return str(value.id._uuid)  # pyright: ignore[reportPrivateUsage]
    if isinstance(value, (TaskRunId, WorkflowRunId)):
        return str(value._uuid)  # pyright: ignore[reportPrivateUsage]
    text = str(value)
    try:
        return str(UUID(text))
    except ValueError:
        pass
    parsed_task = TaskRunId.parse(text)
    if isinstance(parsed_task, Ok):
        return str(parsed_task.value._uuid)  # pyright: ignore[reportPrivateUsage]
    parsed_workflow = WorkflowRunId.parse(text)
    if isinstance(parsed_workflow, Ok):
        return str(parsed_workflow.value._uuid)  # pyright: ignore[reportPrivateUsage]
    raise HarnessCheckError(f'{value!r} is neither a UUID nor a public TaskRunId or WorkflowRunId text')


def check_worker_exits(worker_exits: Sequence[WorkerExitObservation]) -> list[str]:
    """Validate observed worker exit codes against invariant 5. Pure."""
    violations: list[str] = []
    for obs in worker_exits:
        match obs.expectation:
            case ExitExpectation.CLEAN_STOP:
                if obs.exit_code not in CLEAN_STOP_EXIT_CODES:
                    violations.append(
                        f'INV-5 clean stop for {obs.service!r} produced exit_code={obs.exit_code} '
                        f'(expected {sorted(CLEAN_STOP_EXIT_CODES)})',
                    )
            case ExitExpectation.FAIL_CLOSED:
                if obs.exit_code not in FAIL_CLOSED_EXIT_CODES:
                    violations.append(
                        f'INV-5 fail-closed exit for {obs.service!r} produced exit_code={obs.exit_code} '
                        f'(expected {sorted(FAIL_CLOSED_EXIT_CODES)})',
                    )
            case ExitExpectation.CLEAN_OR_FAIL_CLOSED:
                if obs.exit_code not in DOCUMENTED_WORKER_EXIT_CODES:
                    violations.append(
                        f'INV-5 undocumented exit code for {obs.service!r}: exit_code={obs.exit_code} '
                        f'(documented={sorted(DOCUMENTED_WORKER_EXIT_CODES)})',
                    )
            case ExitExpectation.INJECTED_SIGKILL:
                if obs.exit_code != SIGKILL_EXIT_CODE:
                    violations.append(
                        f'INV-5 injected SIGKILL for {obs.service!r} produced exit_code={obs.exit_code} '
                        f'(expected {SIGKILL_EXIT_CODE})',
                    )
            case ExitExpectation.BOOT_REFUSED:
                if obs.exit_code != BOOT_REFUSED_EXIT_CODE:
                    violations.append(
                        f'INV-5 refused start of {obs.service!r} produced exit_code={obs.exit_code} '
                        f'(expected {BOOT_REFUSED_EXIT_CODE})',
                    )
            case unreachable:
                assert_never(unreachable)
    for obs in worker_exits:
        if obs.exit_code < 0 and obs.expectation is not ExitExpectation.INJECTED_SIGKILL:
            violations.append(f'INV-5 worker {obs.service!r} has negative exit code={obs.exit_code}')
    return violations


def evaluate_inv1_task_ends(
    *,
    duplicate_end_counts: Sequence[tuple[str, int]],
    live_attempt_queue_ids: Sequence[str],
    expected_end_counts: Sequence[tuple[str, int]],
) -> list[str]:
    """Pure evaluator for INV-1 single task end rules."""
    violations: list[str] = []
    for tid, count in duplicate_end_counts:
        violations.append(f'INV-1 duplicate task_run_ends rows for task_run_id={tid} (count={count})')
    for tid in live_attempt_queue_ids:
        violations.append(f'INV-1 ended task_run_id={tid} still has a perennial_attempt_queue row')
    for label, count in expected_end_counts:
        if count != 1:
            violations.append(f'INV-1 expected task_id={label} has {count} task_run_ends rows (expected 1)')
    return violations


def evaluate_inv2_attempts(rows: Sequence[TaskAttemptRow]) -> list[str]:
    """Pure evaluator for INV-2 bounded dense attempt numbers."""
    violations: list[str] = []
    for row in rows:
        attempts = list(row.attempts)
        if len(attempts) > row.max_attempts:
            violations.append(
                f'INV-2 task_id={row.task_run_id} recorded {len(attempts)} attempts > max_attempts ({row.max_attempts})',
            )
        expected_dense = list(range(1, len(attempts) + 1))
        if attempts != expected_dense:
            violations.append(
                f'INV-2 task_id={row.task_run_id} attempts {attempts} are not dense 1..N (expected {expected_dense})',
            )
    return violations


def evaluate_inv3_fenced_commits(
    *,
    commit_counts: Sequence[tuple[str, int, Sequence[int]]],
    mismatch_rows: Sequence[tuple[str, int, int | None]],
) -> list[str]:
    """Pure evaluator for INV-3 external fenced write uniqueness."""
    violations: list[str] = []
    for task_id, count, attempts in commit_counts:
        if count > 1:
            violations.append(
                f'INV-3 fenced table double-write for task_id={task_id}: count={count}, attempts={list(attempts)}',
            )
    for task_id, attempt, committed in mismatch_rows:
        violations.append(
            f'INV-3 fenced commit mismatch for task_id={task_id}: '
            f'committed row attempt={attempt} vs state committed_attempt={committed}',
        )
    return violations


def evaluate_inv4_workflows(
    *,
    ended_runs_with_wake_up_queue: Sequence[str],
    ended_runs_with_open_step_entries: Sequence[str],
    open_runs_without_work: Sequence[str],
    expected_workflow_states: Sequence[WorkflowStateRow],
) -> list[str]:
    """Pure evaluator for INV-4 workflow completion and zero orphan open work."""
    violations: list[str] = []
    for wf_id in ended_runs_with_wake_up_queue:
        violations.append(f'INV-4 ended workflow {wf_id} still has a perennial_wake_up_queue row')
    for wf_id in ended_runs_with_open_step_entries:
        violations.append(f'INV-4 ended workflow {wf_id} still has an open step entry in perennial_attempt_queue')
    for wf_id in open_runs_without_work:
        violations.append(f'INV-4 open workflow {wf_id} has no work and no queued wake-up')
    for row in expected_workflow_states:
        if not row.ended:
            violations.append(f'INV-4 expected workflow {row.workflow_id} is not ended')
    return violations


def evaluate_inv6_keyed_and_schedules(
    *,
    keyed_results: Sequence[tuple[str, Sequence[str], str | None]],
    schedules: Sequence[ScheduleFireFact],
    duplicate_fire_runs: Sequence[tuple[str, str, int]],
    refuse_limit_holders: Sequence[tuple[str, int, int]],
    refuse_limit_waiters: Sequence[tuple[str, int]],
) -> list[str]:
    """Pure evaluator for INV-6 keyed calls, schedules and REFUSE limits."""
    violations: list[str] = []
    for key_label, observed_ids, replayed_id in keyed_results:
        distinct_ids = sorted(set(observed_ids))
        if len(distinct_ids) != 1:
            violations.append(
                f'INV-6 keyed send {key_label!r} produced {len(distinct_ids)} distinct task ids: {distinct_ids}',
            )
            continue
        if replayed_id is not None and replayed_id != distinct_ids[0]:
            violations.append(
                f'INV-6 keyed send {key_label!r} replay returned task_id={replayed_id} '
                f'(expected {distinct_ids[0]})',
            )
    for sched in schedules:
        if sched.last_subject_id is None:
            continue
        if sched.fire_count < 1:
            violations.append(
                f'INV-6 schedule {sched.schedule_name!r} has last subject {sched.last_subject_id} '
                f'but fire_count={sched.fire_count}',
            )
        if not sched.subject_found:
            violations.append(
                f'INV-6 schedule {sched.schedule_name!r} last subject {sched.last_subject_id} '
                'was not found in the task or workflow runs',
            )
    for schedule_name, fire_id, count in duplicate_fire_runs:
        violations.append(
            f'INV-6 schedule {schedule_name!r} has {count} runs for fire id {fire_id} (expected 1)',
        )
    for limit_name, holders, max_open in refuse_limit_holders:
        if holders > max_open:
            violations.append(
                f'INV-6 REFUSE limit {limit_name!r} holds {holders} places > max_open ({max_open})',
            )
    for limit_name, waiter_count in refuse_limit_waiters:
        if waiter_count != 0:
            violations.append(
                f'INV-6 REFUSE limit {limit_name!r} has {waiter_count} waiter rows (expected 0)',
            )
    return violations


def evaluate_inv7_feed_density(facts: FeedDensityFacts) -> list[str]:
    """Pure evaluator for INV-7 dense feed positions and contiguous transaction blocks."""
    violations: list[str] = []
    if facts.dropped_below < 1 or facts.next_position < facts.dropped_below:
        violations.append(
            f'INV-7 feed counter invalid: dropped_below={facts.dropped_below}, next_position={facts.next_position}',
        )
        return violations
    start = max(1, facts.dropped_below)
    expected_count = facts.next_position - start
    if facts.outside_position_count != 0:
        violations.append(
            f'INV-7 {facts.outside_position_count} feed events lie outside '
            f'[{start}, {facts.next_position})',
        )
    if facts.position_count != expected_count:
        violations.append(
            f'INV-7 feed has {facts.position_count} events from position {start} '
            f'(expected {expected_count} to next_position={facts.next_position})',
        )
    if expected_count > 0 and (facts.min_position != start or facts.max_position != facts.next_position - 1):
        violations.append(
            f'INV-7 feed position range [{facts.min_position}, {facts.max_position}] '
            f'does not equal [{start}, {facts.next_position - 1}]',
        )
    if facts.distinct_xact_count != facts.xact_group_count:
        violations.append(
            f'INV-7 feed transactions are not contiguous: {facts.distinct_xact_count} distinct '
            f'xact_id values in {facts.xact_group_count} blocks',
        )
    return violations


def durable_child_policy_from_static_input(raw: bytes | None) -> ChildEndPolicy:
    """Decode the durable child step's HDS1 policy byte. Pure."""
    if raw is None or len(raw) < 5 or raw[:4] != b'HDS1':
        return ChildEndPolicy.UNKNOWN
    match raw[4]:
        case 0:
            return ChildEndPolicy.CANCEL
        case 1:
            return ChildEndPolicy.KEEP_RUNNING
        case _:
            return ChildEndPolicy.UNKNOWN


def graph_child_policy_from_shape_nodes(raw_nodes: bytes | None, step_seq: int) -> ChildEndPolicy:
    """Decode one graph child node's when_parent_ends from the shape JSON. Pure."""
    if raw_nodes is None:
        return ChildEndPolicy.UNKNOWN
    try:
        nodes = json.loads(raw_nodes.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return ChildEndPolicy.UNKNOWN
    if not isinstance(nodes, list):
        return ChildEndPolicy.UNKNOWN
    for node in nodes:
        if not isinstance(node, dict) or node.get('step_seq') != step_seq:
            continue
        kind = node.get('kind')
        if not isinstance(kind, dict) or 'ChildWorkflow' not in kind:
            return ChildEndPolicy.UNKNOWN
        spec = kind['ChildWorkflow']
        if not isinstance(spec, dict):
            return ChildEndPolicy.UNKNOWN
        match spec.get('when_parent_ends'):
            case 'Cancel':
                return ChildEndPolicy.CANCEL
            case 'KeepRunning':
                return ChildEndPolicy.KEEP_RUNNING
            case _:
                return ChildEndPolicy.UNKNOWN
    return ChildEndPolicy.UNKNOWN


def evaluate_inv8_durable_wake_ups(rows: Sequence[DurableWakeRow]) -> list[str]:
    """Pure evaluator for INV-8 durable wake-up reachability."""
    violations: list[str] = []
    for row in rows:
        if row.state not in DURABLE_ACTIVE_ENDING_STATES:
            continue
        if not (row.has_wake_up_queue or row.has_open_wait or row.has_open_work_step):
            violations.append(
                f'INV-8 durable run {row.run_id} (state={row.state}) has no queued wake-up, '
                'open wait or open work step',
            )
    return violations


def evaluate_inv9_durable_waits(
    steps: Sequence[DurableWaitStepRow],
    orphan_open_waits: Sequence[DurableOrphanOpenWaitRow],
) -> list[str]:
    """Pure evaluator for INV-9 resolved or rescuable durable waits."""
    violations: list[str] = []
    for step in steps:
        label = f'{step.run_id}:{step.step_seq}'
        if step.state < STEP_ENDED_STATE_MINIMUM:
            if step.open_wait_kind is None:
                violations.append(
                    f'INV-9 open durable wait step {label} (kind={step.kind}) has no open wait row',
                )
            elif step.open_wait_kind != step.kind:
                violations.append(
                    f'INV-9 open durable wait step {label} (kind={step.kind}) has open wait row '
                    f'kind={step.open_wait_kind}',
                )
            has_reason = (
                step.has_due_at
                or step.unended_work_member_count > 0
                or step.change_waiter_count > 0
            )
            if not has_reason:
                violations.append(
                    f'INV-9 open durable wait step {label} (kind={step.kind}) has no due time, '
                    'open work member or change waiter',
                )
            continue
        if step.open_wait_kind is not None:
            violations.append(
                f'INV-9 resolved durable wait step {label} still has an open wait row',
            )
        if step.wait_answer_count > 0:
            violations.append(
                f'INV-9 resolved durable wait step {label} still has {step.wait_answer_count} '
                'wait answer rows',
            )
        if step.change_waiter_count > 0:
            violations.append(
                f'INV-9 resolved durable wait step {label} still has {step.change_waiter_count} '
                'change waiter rows',
            )
        if (
            step.kind in WAIT_ANSWER_KINDS
            and step.state == STEP_ENDED_STATE_MINIMUM
            and not step.has_outcome_row
        ):
            violations.append(
                f'INV-9 resolved durable wait step {label} (kind={step.kind}) has no outcome row',
            )
    for orphan in orphan_open_waits:
        violations.append(
            f'INV-9 open wait row for durable run {orphan.run_id} step {orphan.step_seq} '
            f'(kind={orphan.kind}) has no matching wait step',
        )
    return violations


def evaluate_inv10_segments(
    runs: Sequence[DurableSegmentRunRow],
    steps: Sequence[DurableSegmentStepRow],
) -> list[str]:
    """Pure evaluator for INV-10 durable segment continuity."""
    violations: list[str] = []
    steps_by_run: dict[str, list[DurableSegmentStepRow]] = {}
    for step in steps:
        steps_by_run.setdefault(step.run_id, []).append(step)
    for run in runs:
        if run.segment < 1:
            violations.append(
                f'INV-10 durable run {run.run_id} has invalid segment={run.segment}',
            )
        expected_wake_ups = max(run.segment - 1, 0)
        if run.new_segment_wake_up_count != expected_wake_ups:
            violations.append(
                f'INV-10 durable run {run.run_id} has segment={run.segment} but '
                f'{run.new_segment_wake_up_count} NEW_SEGMENT wake-ups '
                f'(expected {expected_wake_ups})',
            )
        if run.input_length <= 0:
            violations.append(
                f'INV-10 durable run {run.run_id} has no carried input state',
            )
        if run.segment_first_seq < 0:
            violations.append(
                f'INV-10 durable run {run.run_id} has invalid segment_first_seq={run.segment_first_seq}',
            )
        run_steps = sorted(steps_by_run.get(run.run_id, ()), key=lambda step: step.step_seq)
        previous_segment: int | None = None
        for step in run_steps:
            label = f'{run.run_id}:{step.step_seq}'
            if (
                step.segment is None
                or step.segment < 1
                or step.segment > max(run.segment, 1)
            ):
                violations.append(
                    f'INV-10 durable step {label} has segment={step.segment} outside 1..{run.segment}',
                )
                continue
            if previous_segment is not None and step.segment < previous_segment:
                violations.append(
                    f'INV-10 durable step {label} segment={step.segment} decreases after '
                    f'segment={previous_segment}',
                )
            previous_segment = step.segment
            sealed = step.segment < run.segment
            if sealed and step.state < STEP_ENDED_STATE_MINIMUM:
                violations.append(
                    f'INV-10 sealed segment step {label} (segment={step.segment}) is still open '
                    f'(state={step.state})',
                )
            if sealed and step.step_seq > run.segment_first_seq:
                violations.append(
                    f'INV-10 sealed segment step {label} (segment={step.segment}) lies after '
                    f'segment_first_seq={run.segment_first_seq}',
                )
            if not sealed and step.step_seq <= run.segment_first_seq:
                violations.append(
                    f'INV-10 current segment step {label} begins at or before '
                    f'segment_first_seq={run.segment_first_seq}',
                )
        prior_steps = [
            step
            for step in run_steps
            if step.segment is not None and 1 <= step.segment < run.segment
        ]
        if prior_steps:
            prior_last_seq = max(step.step_seq for step in prior_steps)
            if prior_last_seq != run.segment_first_seq:
                violations.append(
                    f'INV-10 durable run {run.run_id} prior steps end at step {prior_last_seq} '
                    f'but segment_first_seq={run.segment_first_seq}',
                )
        elif run.segment_first_seq != 0:
            violations.append(
                f'INV-10 durable run {run.run_id} has no prior steps but '
                f'segment_first_seq={run.segment_first_seq} (expected 0)',
            )
    return violations


def evaluate_inv11_child_ownership(
    children: Sequence[ChildOwnershipRow],
    step_references: Sequence[ChildStepReferenceRow],
) -> list[str]:
    """Pure evaluator for INV-11 child run ownership and parent end policy."""
    violations: list[str] = []
    for child in children:
        if child.parent_run_id is None or child.parent_state is None:
            violations.append(
                f'INV-11 child run {child.child_run_id} names missing parent run '
                f'{child.parent_run_id}',
            )
            continue
        if child.parent_step_kind is None:
            violations.append(
                f'INV-11 child run {child.child_run_id} has no parent step '
                f'{child.parent_run_id}:{child.parent_step_seq}',
            )
            continue
        if child.parent_step_kind != CHILD_STEP_KIND:
            violations.append(
                f'INV-11 child run {child.child_run_id} parent step '
                f'{child.parent_run_id}:{child.parent_step_seq} has kind '
                f'{child.parent_step_kind} (expected {CHILD_STEP_KIND})',
            )
        if not child.parent_step_names_child:
            violations.append(
                f'INV-11 child run {child.child_run_id} parent step '
                f'{child.parent_run_id}:{child.parent_step_seq} does not name it',
            )
        if child.policy is ChildEndPolicy.UNKNOWN:
            violations.append(
                f'INV-11 child run {child.child_run_id} parent step '
                f'{child.parent_run_id}:{child.parent_step_seq} has unreadable child end policy',
            )
        if (
            child.parent_state in DURABLE_ENDED_STATES
            and child.policy is ChildEndPolicy.CANCEL
            and child.child_state not in DURABLE_ENDED_STATES
        ):
            violations.append(
                f'INV-11 ended parent run {child.parent_run_id} left child run '
                f'{child.child_run_id} open (state={child.child_state}, policy=CANCEL)',
            )
    for ref in step_references:
        if ref.child_parent_run_id is None or ref.child_parent_step_seq is None:
            violations.append(
                f'INV-11 parent step {ref.parent_run_id}:{ref.step_seq} names child run '
                f'{ref.child_run_id} that does not exist',
            )
        elif (
            ref.child_parent_run_id != ref.parent_run_id
            or ref.child_parent_step_seq != ref.step_seq
        ):
            violations.append(
                f'INV-11 parent step {ref.parent_run_id}:{ref.step_seq} names child run '
                f'{ref.child_run_id} whose parent is {ref.child_parent_run_id}:'
                f'{ref.child_parent_step_seq}',
            )
    return violations


def _read_task_attempt_rows(cur: psycopg.Cursor[Any]) -> list[TaskAttemptRow]:
    cur.execute(
        """
        WITH attempts AS (
            SELECT task_run_id, attempt
            FROM perennial.perennial_attempt_queue
            UNION ALL
            SELECT task_run_id, attempt
            FROM perennial.perennial_task_run_superseded_attempts
            UNION ALL
            SELECT task_run_id, final_attempt AS attempt
            FROM perennial.perennial_task_run_ends
            WHERE final_attempt IS NOT NULL
        ),
        grouped AS (
            SELECT task_run_id, array_agg(attempt ORDER BY attempt) AS values
            FROM attempts
            GROUP BY task_run_id
        )
        SELECT t.id::text AS task_run_id, t.max_attempts,
               COALESCE(g.values, ARRAY[]::smallint[]) AS attempts
        FROM perennial.perennial_task_runs t
        LEFT JOIN grouped g ON g.task_run_id = t.id
        ORDER BY t.id
        """,
    )
    return [
        TaskAttemptRow(
            task_run_id=str(row['task_run_id']),
            max_attempts=int(row['max_attempts']),
            attempts=tuple(int(value) for value in row['attempts']),
        )
        for row in cur.fetchall()
    ]


def _read_inv4_facts(cur: psycopg.Cursor[Any]) -> tuple[list[str], list[str], list[str]]:
    cur.execute(
        """
        SELECT w.id::text AS workflow_id
        FROM perennial.perennial_workflow_runs w
        WHERE w.state BETWEEN 7 AND 10
          AND EXISTS (SELECT 1 FROM perennial.perennial_wake_up_queue q WHERE q.workflow_run_id = w.id)
        ORDER BY w.id
        """,
    )
    ended_with_queue = [str(row['workflow_id']) for row in cur.fetchall()]
    cur.execute(
        """
        SELECT DISTINCT w.id::text AS workflow_id
        FROM perennial.perennial_workflow_runs w
        JOIN perennial.perennial_attempt_queue a ON a.workflow_run_id = w.id
        JOIN perennial.perennial_task_runs t
          ON t.id = a.task_run_id
         AND t.retention_class_id = a.retention_class_id
         AND t.origin = 4
        WHERE w.state BETWEEN 7 AND 10
        """,
    )
    ended_with_steps = [str(row['workflow_id']) for row in cur.fetchall()]
    cur.execute(
        """
        SELECT w.id::text AS workflow_id
        FROM perennial.perennial_workflow_runs w
        WHERE w.state BETWEEN 1 AND 6
          AND w.pause_reason IS NULL
          AND w.quarantine_reason IS NULL
          AND w.open_steps = 0
          AND w.wake_up_state = 1
          AND NOT EXISTS (SELECT 1 FROM perennial.perennial_wake_up_queue q WHERE q.workflow_run_id = w.id)
        ORDER BY w.id
        """,
    )
    open_without_work = [str(row['workflow_id']) for row in cur.fetchall()]
    return ended_with_queue, ended_with_steps, open_without_work


def _read_inv7_facts(cur: psycopg.Cursor[Any]) -> FeedDensityFacts:
    """Read the feed counter and the feed events of one moment.

    A worker can still move groups into the feed while the row is checked. Each statement of READ COMMITTED has a snapshot
    of its own, so the four reads share one REPEATABLE READ snapshot. ``cur`` belongs to a connection in autocommit mode.
    """
    with cur.connection.transaction():
        cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        return _read_inv7_facts_in_snapshot(cur)


def _read_inv7_facts_in_snapshot(cur: psycopg.Cursor[Any]) -> FeedDensityFacts:
    cur.execute('SELECT dropped_below, next_position FROM perennial.perennial_feed_counter')
    counter_rows = cur.fetchall()
    if len(counter_rows) != 1:
        raise HarnessCheckError(f'INV-7 perennial_feed_counter has {len(counter_rows)} rows (expected 1)')
    dropped_below = int(counter_rows[0]['dropped_below'])
    next_position = int(counter_rows[0]['next_position'])
    if dropped_below < 1 or next_position < dropped_below:
        return FeedDensityFacts(
            dropped_below=dropped_below,
            next_position=next_position,
            position_count=0,
            min_position=0,
            max_position=0,
            outside_position_count=0,
            distinct_xact_count=0,
            xact_group_count=0,
        )
    start = max(1, dropped_below)
    cur.execute(
        """
        SELECT COUNT(*)::bigint AS total_count,
               COALESCE(MIN(position), 0)::bigint AS min_position,
               COALESCE(MAX(position), 0)::bigint AS max_position,
               COUNT(*) FILTER (WHERE position < %s OR position >= %s)::bigint AS outside_count
        FROM perennial.perennial_feed_events
        """,
        (start, next_position),
    )
    row = cur.fetchone()
    assert row is not None
    cur.execute('SELECT COUNT(DISTINCT xact_id)::bigint AS distinct_xacts FROM perennial.perennial_feed_events')
    distinct_row = cur.fetchone()
    assert distinct_row is not None
    cur.execute(
        """
        WITH ordered AS (
            SELECT xact_id, LAG(xact_id) OVER (ORDER BY position) AS previous_xact
            FROM perennial.perennial_feed_events
        )
        SELECT COUNT(*)::bigint AS groups
        FROM ordered
        WHERE previous_xact IS NULL OR previous_xact <> xact_id
        """,
    )
    group_row = cur.fetchone()
    assert group_row is not None
    return FeedDensityFacts(
        dropped_below=dropped_below,
        next_position=next_position,
        position_count=int(row['total_count']),
        min_position=int(row['min_position']),
        max_position=int(row['max_position']),
        outside_position_count=int(row['outside_count']),
        distinct_xact_count=int(distinct_row['distinct_xacts']),
        xact_group_count=int(group_row['groups']),
    )


def _read_inv8_facts(cur: psycopg.Cursor[Any]) -> list[DurableWakeRow]:
    cur.execute(
        """
        SELECT w.id::text AS run_id,
               w.state,
               EXISTS (
                   SELECT 1 FROM perennial.perennial_wake_up_queue q
                   WHERE q.workflow_run_id = w.id
               ) AS has_wake_up_queue,
               EXISTS (
                   SELECT 1 FROM perennial.perennial_workflow_run_open_waits ow
                   WHERE ow.workflow_run_id = w.id
               ) AS has_open_wait,
               EXISTS (
                   SELECT 1 FROM perennial.perennial_workflow_run_steps s
                   WHERE s.workflow_run_id = w.id
                     AND s.retention_class_id = w.retention_class_id
                     AND s.state < 4
                     AND s.kind = ANY(%s)
               ) AS has_open_work_step
        FROM perennial.perennial_workflow_runs w
        WHERE w.form = 2
        ORDER BY w.id
        """,
        (list(DURABLE_WORK_STEP_KINDS),),
    )
    return [
        DurableWakeRow(
            run_id=str(row['run_id']),
            state=int(row['state']),
            has_wake_up_queue=bool(row['has_wake_up_queue']),
            has_open_wait=bool(row['has_open_wait']),
            has_open_work_step=bool(row['has_open_work_step']),
        )
        for row in cur.fetchall()
    ]


def _read_inv9_facts(
    cur: psycopg.Cursor[Any],
) -> tuple[list[DurableWaitStepRow], list[DurableOrphanOpenWaitRow]]:
    cur.execute(
        """
        SELECT w.id::text AS run_id,
               s.step_seq,
               s.kind,
               s.state,
               (s.due_at IS NOT NULL) AS has_due_at,
               ow.kind AS open_wait_kind,
               EXISTS (
                   SELECT 1 FROM perennial.perennial_workflow_run_step_outcomes o
                   WHERE o.workflow_run_id = s.workflow_run_id
                     AND o.step_seq = s.step_seq
                     AND o.retention_class_id = s.retention_class_id
               ) AS has_outcome_row,
               (
                   SELECT COUNT(*)::int
                   FROM unnest(COALESCE(s.wait_member_step_seqs, ARRAY[]::integer[])) AS member(seq)
                   JOIN perennial.perennial_workflow_run_steps ms
                     ON ms.workflow_run_id = s.workflow_run_id
                    AND ms.retention_class_id = s.retention_class_id
                    AND ms.step_seq = member.seq
                   WHERE ms.state < 4
               ) AS unended_work_member_count,
               (
                   SELECT COUNT(*)::int
                   FROM perennial.perennial_workflow_run_wait_answers wa
                   WHERE wa.workflow_run_id = s.workflow_run_id
                     AND wa.step_seq = s.step_seq
               ) AS wait_answer_count,
               (
                   SELECT COUNT(*)::int
                   FROM perennial.perennial_run_change_waiters cw
                   WHERE cw.waiter_run_id = s.workflow_run_id
                     AND cw.waiter_step_seq = s.step_seq
               ) AS change_waiter_count
        FROM perennial.perennial_workflow_runs w
        JOIN perennial.perennial_workflow_run_steps s
          ON s.workflow_run_id = w.id
         AND s.retention_class_id = w.retention_class_id
        LEFT JOIN perennial.perennial_workflow_run_open_waits ow
          ON ow.workflow_run_id = s.workflow_run_id
         AND ow.step_seq = s.step_seq
        WHERE w.form = 2
          AND s.kind = ANY(%s)
        ORDER BY w.id, s.step_seq
        """,
        (list(DURABLE_WAIT_STEP_KINDS),),
    )
    wait_steps = [
        DurableWaitStepRow(
            run_id=str(row['run_id']),
            step_seq=int(row['step_seq']),
            kind=int(row['kind']),
            state=int(row['state']),
            has_due_at=bool(row['has_due_at']),
            open_wait_kind=int(row['open_wait_kind']) if row['open_wait_kind'] is not None else None,
            has_outcome_row=bool(row['has_outcome_row']),
            unended_work_member_count=int(row['unended_work_member_count']),
            wait_answer_count=int(row['wait_answer_count']),
            change_waiter_count=int(row['change_waiter_count']),
        )
        for row in cur.fetchall()
    ]
    cur.execute(
        """
        SELECT ow.workflow_run_id::text AS run_id, ow.step_seq, ow.kind
        FROM perennial.perennial_workflow_run_open_waits ow
        JOIN perennial.perennial_workflow_runs w ON w.id = ow.workflow_run_id
        LEFT JOIN perennial.perennial_workflow_run_steps s
          ON s.workflow_run_id = ow.workflow_run_id
         AND s.retention_class_id = w.retention_class_id
         AND s.step_seq = ow.step_seq
        WHERE w.form = 2
          AND (s.step_seq IS NULL OR s.kind <> ow.kind)
        ORDER BY ow.workflow_run_id, ow.step_seq
        """,
    )
    orphan_open_waits = [
        DurableOrphanOpenWaitRow(
            run_id=str(row['run_id']),
            step_seq=int(row['step_seq']),
            kind=int(row['kind']),
        )
        for row in cur.fetchall()
    ]
    return wait_steps, orphan_open_waits


def _read_inv10_facts(
    cur: psycopg.Cursor[Any],
) -> tuple[list[DurableSegmentRunRow], list[DurableSegmentStepRow]]:
    cur.execute(
        """
        SELECT w.id::text AS run_id,
               COALESCE(w.segment, 0)::int AS segment,
               COALESCE(w.segment_first_seq, 0)::int AS segment_first_seq,
               COALESCE(octet_length(w.input), 0)::int AS input_length,
               (
                   SELECT COUNT(*)::int
                   FROM perennial.perennial_workflow_run_wake_ups wu
                   WHERE wu.workflow_run_id = w.id
                     AND wu.ended_how = %s
               ) AS new_segment_wake_up_count
        FROM perennial.perennial_workflow_runs w
        WHERE w.form = 2
        ORDER BY w.id
        """,
        (NEW_SEGMENT_WAKE_UP_ENDED_HOW,),
    )
    runs = [
        DurableSegmentRunRow(
            run_id=str(row['run_id']),
            segment=int(row['segment']),
            segment_first_seq=int(row['segment_first_seq']),
            input_length=int(row['input_length']),
            new_segment_wake_up_count=int(row['new_segment_wake_up_count']),
        )
        for row in cur.fetchall()
    ]
    cur.execute(
        """
        SELECT w.id::text AS run_id, s.step_seq, s.segment, s.state
        FROM perennial.perennial_workflow_runs w
        JOIN perennial.perennial_workflow_run_steps s
          ON s.workflow_run_id = w.id
         AND s.retention_class_id = w.retention_class_id
        WHERE w.form = 2
        ORDER BY w.id, s.step_seq
        """,
    )
    steps = [
        DurableSegmentStepRow(
            run_id=str(row['run_id']),
            step_seq=int(row['step_seq']),
            segment=int(row['segment']) if row['segment'] is not None else None,
            state=int(row['state']),
        )
        for row in cur.fetchall()
    ]
    return runs, steps


def _read_inv11_facts(
    cur: psycopg.Cursor[Any],
) -> tuple[list[ChildOwnershipRow], list[ChildStepReferenceRow]]:
    cur.execute(
        """
        SELECT c.id::text AS child_run_id,
               c.parent_workflow_run_id::text AS parent_run_id,
               c.parent_step_seq,
               c.state AS child_state,
               pw.state AS parent_state,
               pw.form AS parent_form,
               s.kind AS parent_step_kind,
               (s.child_workflow_run_id IS NOT DISTINCT FROM c.id) AS parent_step_names_child,
               s.static_input,
               sh.nodes AS shape_nodes
        FROM perennial.perennial_workflow_runs c
        LEFT JOIN perennial.perennial_workflow_runs pw ON pw.id = c.parent_workflow_run_id
        LEFT JOIN perennial.perennial_workflow_run_steps s
          ON s.workflow_run_id = c.parent_workflow_run_id
         AND s.retention_class_id = pw.retention_class_id
         AND s.step_seq = c.parent_step_seq
        LEFT JOIN perennial.perennial_graph_shapes sh ON sh.shape_id = pw.shape_id
        WHERE c.parent_workflow_run_id IS NOT NULL
        ORDER BY c.id
        """,
    )
    child_rows: list[ChildOwnershipRow] = []
    for row in cur.fetchall():
        parent_step_kind = (
            int(row['parent_step_kind']) if row['parent_step_kind'] is not None else None
        )
        parent_form = int(row['parent_form']) if row['parent_form'] is not None else None
        parent_step_seq = int(row['parent_step_seq'])
        static_input = row['static_input']
        shape_nodes = row['shape_nodes']
        match (parent_step_kind, parent_form):
            case (None, _):
                policy = ChildEndPolicy.UNKNOWN
            case (_, 2):
                policy = durable_child_policy_from_static_input(
                    bytes(static_input) if static_input is not None else None,
                )
            case (_, 1):
                policy = graph_child_policy_from_shape_nodes(
                    bytes(shape_nodes) if shape_nodes is not None else None,
                    parent_step_seq,
                )
            case _:
                policy = ChildEndPolicy.UNKNOWN
        child_rows.append(
            ChildOwnershipRow(
                child_run_id=str(row['child_run_id']),
                parent_run_id=(
                    str(row['parent_run_id']) if row['parent_run_id'] is not None else None
                ),
                parent_step_seq=parent_step_seq,
                child_state=int(row['child_state']),
                parent_state=(
                    int(row['parent_state']) if row['parent_state'] is not None else None
                ),
                parent_step_kind=parent_step_kind,
                parent_step_names_child=bool(row['parent_step_names_child']),
                policy=policy,
            ),
        )
    cur.execute(
        """
        SELECT s.workflow_run_id::text AS parent_run_id,
               s.step_seq,
               s.child_workflow_run_id::text AS child_run_id,
               c.parent_workflow_run_id::text AS child_parent_run_id,
               c.parent_step_seq AS child_parent_step_seq
        FROM perennial.perennial_workflow_run_steps s
        JOIN perennial.perennial_workflow_runs w
          ON w.id = s.workflow_run_id
         AND w.retention_class_id = s.retention_class_id
        LEFT JOIN perennial.perennial_workflow_runs c ON c.id = s.child_workflow_run_id
        WHERE s.kind = 4
          AND s.child_workflow_run_id IS NOT NULL
        ORDER BY s.workflow_run_id, s.step_seq
        """,
    )
    step_references = [
        ChildStepReferenceRow(
            parent_run_id=str(row['parent_run_id']),
            step_seq=int(row['step_seq']),
            child_run_id=str(row['child_run_id']),
            child_parent_run_id=(
                str(row['child_parent_run_id'])
                if row['child_parent_run_id'] is not None
                else None
            ),
            child_parent_step_seq=(
                int(row['child_parent_step_seq'])
                if row['child_parent_step_seq'] is not None
                else None
            ),
        )
        for row in cur.fetchall()
    ]
    return child_rows, step_references


def _read_durable_invariant_facts(cur: psycopg.Cursor[Any]) -> DurableInvariantFacts:
    wake_rows = _read_inv8_facts(cur)
    wait_steps, orphan_open_waits = _read_inv9_facts(cur)
    segment_runs, segment_steps = _read_inv10_facts(cur)
    child_rows, child_step_references = _read_inv11_facts(cur)
    return DurableInvariantFacts(
        wake_rows=tuple(wake_rows),
        wait_steps=tuple(wait_steps),
        orphan_open_waits=tuple(orphan_open_waits),
        segment_runs=tuple(segment_runs),
        segment_steps=tuple(segment_steps),
        child_rows=tuple(child_rows),
        child_step_references=tuple(child_step_references),
    )


def evaluate_durable_invariants(facts: DurableInvariantFacts) -> list[str]:
    """Run the INV-8 to INV-11 pure evaluators over the read durable facts."""
    violations: list[str] = []
    violations.extend(evaluate_inv8_durable_wake_ups(facts.wake_rows))
    violations.extend(evaluate_inv9_durable_waits(facts.wait_steps, facts.orphan_open_waits))
    violations.extend(evaluate_inv10_segments(facts.segment_runs, facts.segment_steps))
    violations.extend(evaluate_inv11_child_ownership(facts.child_rows, facts.child_step_references))
    return violations


async def check_all_invariants(
    app: AsyncPerennial,
    db_url: str,
    *,
    expected_task_ids: Sequence[object] | None = None,
    expected_workflow_ids: Sequence[object] | None = None,
    allow_live_task_ids: set[str] | None = None,
    worker_exits: Sequence[WorkerExitObservation] = (),
    keyed_send_checks: Sequence[KeyedSendCheck] = (),
    reaper_settle_s: float = 0.0,
) -> InvariantReport:
    """Run all seven shared invariants and return an ``InvariantReport``."""
    _ = app
    _ = allow_live_task_ids
    if reaper_settle_s > 0.0:
        await asyncio.sleep(reaper_settle_s)

    report = InvariantReport()
    expected_task_ids_seq = list(expected_task_ids or ())
    expected_workflow_ids_seq = list(expected_workflow_ids or ())

    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT task_run_id::text AS task_run_id, COUNT(*)::int AS cnt
                FROM perennial.perennial_task_run_ends
                GROUP BY task_run_id
                HAVING COUNT(*) > 1
                ORDER BY task_run_id
                """,
            )
            duplicate_ends = [(str(row['task_run_id']), int(row['cnt'])) for row in cur.fetchall()]
            cur.execute(
                """
                SELECT DISTINCT a.task_run_id::text AS task_run_id
                FROM perennial.perennial_attempt_queue a
                JOIN perennial.perennial_task_run_ends e ON e.task_run_id = a.task_run_id
                """,
            )
            live_after_end = [str(row['task_run_id']) for row in cur.fetchall()]
            expected_end_counts: list[tuple[str, int]] = []
            for item in expected_task_ids_seq:
                db_task_id = _db_id_of(item)
                cur.execute(
                    'SELECT COUNT(*)::int AS cnt FROM perennial.perennial_task_run_ends WHERE task_run_id = %s::uuid',
                    (db_task_id,),
                )
                row = cur.fetchone()
                expected_end_counts.append((str(item), int(row['cnt']) if row is not None else 0))
            report.violations.extend(
                evaluate_inv1_task_ends(
                    duplicate_end_counts=duplicate_ends,
                    live_attempt_queue_ids=live_after_end,
                    expected_end_counts=expected_end_counts,
                ),
            )

            attempt_rows = _read_task_attempt_rows(cur)
            report.checked_task_count = len(attempt_rows)
            report.violations.extend(evaluate_inv2_attempts(attempt_rows))

            cur.execute(
                """
                SELECT task_id::text AS task_id, COUNT(*)::int AS cnt,
                       array_agg(attempt ORDER BY id) AS attempts
                FROM fault_fenced_committed
                GROUP BY task_id
                ORDER BY task_id
                """,
            )
            fenced_counts = [
                (str(row['task_id']), int(row['cnt']), tuple(int(value) for value in row['attempts']))
                for row in cur.fetchall()
            ]
            report.checked_fenced_task_count = len(fenced_counts)
            cur.execute(
                """
                SELECT c.task_id::text AS task_id, c.attempt, s.committed_attempt
                FROM fault_fenced_committed c
                LEFT JOIN fault_fenced_state s ON s.task_id = c.task_id
                WHERE s.committed_attempt IS DISTINCT FROM c.attempt
                ORDER BY c.task_id
                """,
            )
            mismatches = [
                (
                    str(row['task_id']),
                    int(row['attempt']),
                    int(row['committed_attempt']) if row['committed_attempt'] is not None else None,
                )
                for row in cur.fetchall()
            ]
            report.violations.extend(
                evaluate_inv3_fenced_commits(commit_counts=fenced_counts, mismatch_rows=mismatches),
            )

            ended_with_queue, ended_with_steps, open_without_work = _read_inv4_facts(cur)
            expected_workflow_states: list[WorkflowStateRow] = []
            for item in expected_workflow_ids_seq:
                cur.execute(
                    'SELECT state BETWEEN 7 AND 10 AS ended FROM perennial.perennial_workflow_runs WHERE id = %s::uuid',
                    (_db_id_of(item),),
                )
                row = cur.fetchone()
                expected_workflow_states.append(
                    WorkflowStateRow(
                        workflow_id=str(item),
                        ended=bool(row['ended']) if row is not None else False,
                    ),
                )
            report.checked_workflow_count = len(expected_workflow_ids_seq)
            report.violations.extend(
                evaluate_inv4_workflows(
                    ended_runs_with_wake_up_queue=ended_with_queue,
                    ended_runs_with_open_step_entries=ended_with_steps,
                    open_runs_without_work=open_without_work,
                    expected_workflow_states=expected_workflow_states,
                ),
            )

            cur.execute(
                """
                SELECT n.name AS schedule_name,
                       s.last_fire_subject_id::text AS subject_id,
                       s.fire_count,
                       (
                           EXISTS (SELECT 1 FROM perennial.perennial_task_runs t WHERE t.id = s.last_fire_subject_id)
                           OR EXISTS (
                               SELECT 1 FROM perennial.perennial_workflow_runs w WHERE w.id = s.last_fire_subject_id
                           )
                       ) AS subject_found
                FROM perennial.perennial_schedule_state s
                LEFT JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = s.schedule_name_id
                WHERE s.last_fire_subject_id IS NOT NULL
                ORDER BY n.name
                """,
            )
            schedule_facts = [
                ScheduleFireFact(
                    schedule_name=str(row['schedule_name']),
                    last_subject_id=str(row['subject_id']) if row['subject_id'] is not None else None,
                    fire_count=int(row['fire_count']),
                    subject_found=bool(row['subject_found']),
                )
                for row in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT schedule_name, fire_id::text AS fire_id, COUNT(*)::int AS cnt
                FROM (
                    SELECT n.name AS schedule_name, t.id AS fire_id
                    FROM perennial.perennial_task_runs t
                    JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = t.schedule_name_id
                    WHERE t.origin = 2
                    UNION ALL
                    SELECT n.name AS schedule_name, w.id AS fire_id
                    FROM perennial.perennial_workflow_runs w
                    JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = w.schedule_name_id
                    WHERE w.origin = 2
                ) fired
                GROUP BY schedule_name, fire_id
                HAVING COUNT(*) > 1
                ORDER BY schedule_name, fire_id
                """,
            )
            duplicate_fire_runs = [
                (str(row['schedule_name']), str(row['fire_id']), int(row['cnt']))
                for row in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT l.name AS limit_name, COUNT(p.holder_id)::int AS holders, l.max_open
                FROM perennial.perennial_run_limits l
                LEFT JOIN perennial.perennial_run_limit_places p ON p.run_limit_id = l.run_limit_id
                WHERE l.when_full = 2
                GROUP BY l.run_limit_id, l.name, l.max_open
                HAVING COUNT(p.holder_id) > l.max_open
                ORDER BY l.name
                """,
            )
            refuse_limit_holders = [
                (str(row['limit_name']), int(row['holders']), int(row['max_open']))
                for row in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT l.name AS limit_name, COUNT(*)::int AS waiter_count
                FROM perennial.perennial_run_limit_waiters w
                JOIN perennial.perennial_run_limits l ON l.run_limit_id = w.run_limit_id
                WHERE l.when_full = 2
                GROUP BY l.name
                HAVING COUNT(*) > 0
                ORDER BY l.name
                """,
            )
            refuse_limit_waiters = [
                (str(row['limit_name']), int(row['waiter_count'])) for row in cur.fetchall()
            ]
            feed_facts = _read_inv7_facts(cur)
            report.checked_feed_event_count = feed_facts.position_count
            report.violations.extend(evaluate_inv7_feed_density(feed_facts))

            durable_facts = _read_durable_invariant_facts(cur)
            report.checked_durable_run_count = len(durable_facts.wake_rows)
            report.checked_durable_wait_count = len(durable_facts.wait_steps)
            report.checked_child_run_count = len(durable_facts.child_rows)
            report.violations.extend(evaluate_durable_invariants(durable_facts))

    report.checked_worker_exit_count = len(worker_exits)
    report.violations.extend(check_worker_exits(worker_exits))

    report.checked_keyed_send_count = len(keyed_send_checks)
    keyed_results: list[tuple[str, Sequence[str], str | None]] = []
    for kcheck in keyed_send_checks:
        replayed_id: str | None = None
        if kcheck.replay_probe is not None:
            replayed_id = await kcheck.replay_probe()
        keyed_results.append((kcheck.key_label, kcheck.observed_task_ids, replayed_id))
    report.checked_schedule_count = len(schedule_facts)
    report.violations.extend(
        evaluate_inv6_keyed_and_schedules(
            keyed_results=keyed_results,
            schedules=schedule_facts,
            duplicate_fire_runs=duplicate_fire_runs,
            refuse_limit_holders=refuse_limit_holders,
            refuse_limit_waiters=refuse_limit_waiters,
        ),
    )
    return report


def check_client_db_invariants(
    db_url: str,
    *,
    client_label: str,
    expected_task_ids: Sequence[object],
) -> list[str]:
    """Check INV-1, INV-2 and INV-3 on an isolated client database."""
    violations: list[str] = []
    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT task_run_id::text AS task_run_id, COUNT(*)::int AS cnt
                FROM perennial.perennial_task_run_ends
                GROUP BY task_run_id
                HAVING COUNT(*) > 1
                ORDER BY task_run_id
                """,
            )
            duplicate_ends = [(str(row['task_run_id']), int(row['cnt'])) for row in cur.fetchall()]
            cur.execute(
                """
                SELECT DISTINCT a.task_run_id::text AS task_run_id
                FROM perennial.perennial_attempt_queue a
                JOIN perennial.perennial_task_run_ends e ON e.task_run_id = a.task_run_id
                """,
            )
            live_after_end = [str(row['task_run_id']) for row in cur.fetchall()]
            expected_end_counts: list[tuple[str, int]] = []
            for item in expected_task_ids:
                cur.execute(
                    'SELECT COUNT(*)::int AS cnt FROM perennial.perennial_task_run_ends WHERE task_run_id = %s::uuid',
                    (_db_id_of(item),),
                )
                row = cur.fetchone()
                expected_end_counts.append((str(item), int(row['cnt']) if row is not None else 0))
            violations.extend(
                f'[{client_label}] {msg}'
                for msg in evaluate_inv1_task_ends(
                    duplicate_end_counts=duplicate_ends,
                    live_attempt_queue_ids=live_after_end,
                    expected_end_counts=expected_end_counts,
                )
            )
            attempt_rows = _read_task_attempt_rows(cur)
            violations.extend(f'[{client_label}] {msg}' for msg in evaluate_inv2_attempts(attempt_rows))
            cur.execute(
                """
                SELECT task_id::text AS task_id, COUNT(*)::int AS cnt,
                       array_agg(attempt ORDER BY id) AS attempts
                FROM fault_fenced_committed
                GROUP BY task_id
                ORDER BY task_id
                """,
            )
            fenced_counts = [
                (str(row['task_id']), int(row['cnt']), tuple(int(value) for value in row['attempts']))
                for row in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT c.task_id::text AS task_id, c.attempt, s.committed_attempt
                FROM fault_fenced_committed c
                LEFT JOIN fault_fenced_state s ON s.task_id = c.task_id
                WHERE s.committed_attempt IS DISTINCT FROM c.attempt
                ORDER BY c.task_id
                """,
            )
            mismatches = [
                (
                    str(row['task_id']),
                    int(row['attempt']),
                    int(row['committed_attempt']) if row['committed_attempt'] is not None else None,
                )
                for row in cur.fetchall()
            ]
            violations.extend(
                f'[{client_label}] {msg}'
                for msg in evaluate_inv3_fenced_commits(commit_counts=fenced_counts, mismatch_rows=mismatches)
            )
    return violations


def evaluate_client_inv2_details(
    *,
    client_label: str,
    expected_task_ids: Sequence[str],
    public_details_by_id: dict[str, dict[str, object] | None],
) -> list[str]:
    """Evaluate INV-2 (bounded, dense attempt numbers) from normalized client public details. Pure."""
    violations: list[str] = []
    for tid in expected_task_ids:
        detail = public_details_by_id.get(tid)
        if detail is None:
            violations.append(
                f'[{client_label}] INV-2 task_id={tid} missing from public get_task_detail',
            )
            continue
        raw_attempts = detail.get('attempts')
        raw_max_retries = detail.get('max_retries')
        if (
            not isinstance(raw_attempts, list)
            or not isinstance(raw_max_retries, int)
            or isinstance(raw_max_retries, bool)
        ):
            violations.append(
                f'[{client_label}] INV-2 task_id={tid} malformed public detail payload',
            )
            continue
        nums: list[int] = []
        malformed_attempt = False
        for a in raw_attempts:
            if not isinstance(a, dict) or 'attempt' not in a:
                malformed_attempt = True
                break
            raw_num = a['attempt']
            if not isinstance(raw_num, int) or isinstance(raw_num, bool):
                malformed_attempt = True
                break
            nums.append(raw_num)
        if malformed_attempt:
            violations.append(
                f'[{client_label}] INV-2 task_id={tid} malformed attempt entry in public detail',
            )
            continue
        max_allowed = raw_max_retries + 1
        if len(nums) > max_allowed:
            violations.append(
                f'[{client_label}] INV-2 task_id={tid} recorded {len(nums)} attempts > '
                f'max_retries+1 ({max_allowed})',
            )
        expected_dense = list(range(1, len(nums) + 1))
        if nums != expected_dense:
            violations.append(
                f'[{client_label}] INV-2 task_id={tid} non-dense attempt numbers {nums} '
                f'(expected {expected_dense})',
            )
    return violations


_shared_check_client_db_invariants = check_client_db_invariants


def check_client_db_invariants(
    db_url: str,
    *,
    client_label: str,
    expected_task_ids: Sequence[object],
    public_details_by_id: dict[str, dict[str, object] | None] | None = None,
) -> list[str]:
    """Check shared client invariants and, when public details are given, INV-2 of the public view."""
    violations = _shared_check_client_db_invariants(
        db_url,
        client_label=client_label,
        expected_task_ids=expected_task_ids,
    )
    if public_details_by_id is not None:
        violations.extend(
            evaluate_client_inv2_details(
                client_label=client_label,
                expected_task_ids=[str(item) for item in expected_task_ids],
                public_details_by_id=public_details_by_id,
            ),
        )
    return violations
