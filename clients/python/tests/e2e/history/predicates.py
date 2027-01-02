"""The history predicates over the history form.

Every predicate reads orders, tokens and counts from the records. No predicate compares wall-clock gaps or instants from
two different sources: the history event order, the ledger row order and the fencing tokens are the facts.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final

from tests.e2e.history.findings import CheckReport, Finding, SubjectCount, by_scenario, evidence
from tests.e2e.history.predicates_calls import (
    check_children_end_with_worker,
    check_maybe_resolved_one_way,
    check_no_accepted_run_lost,
    check_signals_once,
    subjects_of_calls,
)
from tests.e2e.history.form import (
    Answer,
    Attempt,
    AttemptFact,
    BodyStart,
    Call,
    ChildStepKeptRunning,
    CommandApplied,
    Effect,
    EffectApplied,
    EffectFence,
    EffectRefusal,
    EffectRepeat,
    End,
    FlowResult,
    HistoryRunEnd,
    Record,
    RunForm,
    RunSeenEnded,
    RunSeenOpen,
    RunStarted,
    Setting,
    SignalAccepted,
    SignalConsumed,
    SignalNotConsumedAtEnd,
    Source,
    StateChanged,
    StateOutcome,
    StepRead,
    StepRecorded,
    TaskPolicy,
    TaskRunNamed,
    WaitOutcome,
    WakeUpEnd,
)

PREDICATE_NAMES: Final = (
    'effects_once',
    'one_end_per_run',
    'growing_fencing_tokens',
    'legal_end_order',
    'no_steps_after_stop',
    'bounded_wake_ups',
    'no_accepted_run_lost',
    'maybe_resolved_one_way',
    'signals_once',
    'children_end_with_worker',
)
"""Every predicate, in report order. The last four read the calls and the workers of a long run (`predicates_calls`)."""

WAKE_UP_FACTOR: Final = 2
"""From the generated-program design: wake-ups of a run are at most twice its wake causes."""

AFTER_END_EVENTS: Final[frozenset[str]] = frozenset({
    'WakeUpEnd',
    'ChildStepKeptRunning',
    'SignalNotConsumedAtEnd',
    'DuplicateDropped',
})
"""The history events that may follow the end event of a run."""

STOP_CAUSES: Final[frozenset[str]] = frozenset({
    'ENDING_BY_OPERATOR_FAIL',
    'ENDING_BY_OPERATOR_CANCEL',
    'ENDING_BY_DEADLINE',
    'ENDING_BY_DEADLINE_WAITING_FOR_LIMIT_PLACE',
    'ENDING_BY_DEADLINE_WHILE_QUEUE_PAUSED',
    'ENDING_BY_RUN_FAIL',
    'ENDING_BY_RUN_CANCEL',
    'ENDING_BY_RETURN',
    'ENDING_BY_PARENT_CANCEL',
    'ENDING_BY_CODE_AFTER_END_REQUEST',
    'ENDING_BY_END_WINDOW',
    'ENDING_BY_END_WINDOW_WAITING_FOR_LIMIT_PLACE',
    'ENDING_BY_END_WINDOW_WHILE_QUEUE_PAUSED',
    'REFUSED_BY_RUN_LIMIT',
})
"""State change causes that accept a stop: after one, no recorded call creates new work."""

LOSS_END_CODES: Final[frozenset[str]] = frozenset({
    'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS',
    'ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED',
    'ATTEMPT_LOST_WITH_WORKER',
    'ATTEMPT_LOST_AT_WORKER_SHUTDOWN',
    'ATTEMPT_LOST_SEAT_LEASE_EXPIRED',
    'ATTEMPT_LOST_SEAT_DEFECT',
    'ATTEMPT_LOST_SEAT_START_TIMED_OUT',
    'ATTEMPT_LOST_SEAT_START_FAILED',
    'ATTEMPT_LOST_BEFORE_BODY_START',
    'ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED',
    'NEIGHBOUR_BLOCKED_LOOP',
    'NEIGHBOUR_STUCK',
})
"""The codes of `PROCESS_LOSS_CODES`, as texts: the history form holds no member of the package."""

RUN_ENDING_ATTEMPT_ENDS: Final[frozenset[str]] = frozenset({'completed', 'cancelled'})
"""The `end_kind` words of an attempt that end its task run (`recorder._attempt_raw`): no attempt follows one."""

TERMINAL_STEP_STATES: Final[frozenset[str]] = frozenset({
    'SUCCEEDED',
    'FAILED',
    'SKIPPED',
    'CANCELLED',
    'KEPT_RUNNING',
})


def _history_run_id(record: Record) -> str | None:
    if record.source is not Source.ENGINE_HISTORY:
        return None
    detail = record.detail
    match detail:
        case RunStarted(run_id=run_id) | StepRecorded(run_id=run_id) | SignalAccepted(run_id=run_id) \
                | SignalConsumed(run_id=run_id) | CommandApplied(run_id=run_id) \
                | SignalNotConsumedAtEnd(run_id=run_id) | WakeUpEnd(run_id=run_id) \
                | StateChanged(run_id=run_id) | HistoryRunEnd(run_id=run_id) | ChildStepKeptRunning(run_id=run_id):
            return run_id
        case _:
            return None


def _history_event_name(record: Record) -> str:
    return type(record.detail).__name__


def _history_events(records: list[Record]) -> dict[str, list[Record]]:
    result: dict[str, list[Record]] = defaultdict(list)
    for record in records:
        run_id = _history_run_id(record)
        if run_id is not None:
            result[run_id].append(record)
    for events in result.values():
        events.sort(key=lambda item: item.source_order)
    return result


type EffectGroups = tuple[
    dict[tuple[str, str], tuple[EffectApplied, Record]],
    list[tuple[EffectRepeat, Record]],
    list[tuple[EffectRefusal, Record]],
    dict[str, int],
    dict[str, list[BodyStart]],
]


def _effect_groups(scenario: str, items: list[Record]) -> tuple[EffectGroups, list[Finding]]:
    findings: list[Finding] = []
    applied: dict[tuple[str, str], tuple[EffectApplied, Record]] = {}
    repeats: list[tuple[EffectRepeat, Record]] = []
    refusals: list[tuple[EffectRefusal, Record]] = []
    fences: dict[str, int] = {}
    starts: dict[str, list[BodyStart]] = defaultdict(list)
    for record in items:
        match record:
            case Attempt(detail=BodyStart() as start):
                starts[start.operation_key].append(start)
            case Effect(detail=EffectApplied() as effect):
                key = (effect.effect, effect.key)
                if key in applied:
                    findings.append(Finding(
                        'effects_once', scenario, f'{effect.effect} {effect.key}', 'one applied effect',
                        'two applied effect records', (evidence(applied[key][1]), evidence(record)),
                    ))
                else:
                    applied[key] = (effect, record)
            case Effect(detail=EffectRepeat() as repeat):
                repeats.append((repeat, record))
            case Effect(detail=EffectRefusal() as refusal):
                refusals.append((refusal, record))
            case Effect(detail=EffectFence() as fence):
                fences[fence.operation_key] = fence.fence
            case Call() | Answer() | Attempt() | End() | Setting():
                pass
            case Effect():
                raise AssertionError(f'an effect record with a detail that this check does not know: {record}')
    return (applied, repeats, refusals, fences, starts), findings


def _repeat_findings(
    scenario: str, applied: dict[tuple[str, str], tuple[EffectApplied, Record]],
    repeats: list[tuple[EffectRepeat, Record]],
) -> list[Finding]:
    """A repeat of a key has the first apply's operation key and a higher attempt and token than each apply before it.
    Whether a body start made it is `_apply_start_findings`."""
    findings: list[Finding] = []
    latest = {key: (effect.attempt, effect.fencing_token) for key, (effect, _) in applied.items()}
    for repeat, record in sorted(repeats, key=lambda pair: pair[0].row_id):
        key = (repeat.effect, repeat.key)
        if key not in applied:
            findings.append(Finding(
                'effects_once', scenario, f'{repeat.effect} {repeat.key}', 'a first apply before the repeat',
                'repeat without an applied effect', (evidence(record),),
            ))
            continue
        effect, first_record = applied[key]
        if repeat.operation_key != effect.operation_key:
            findings.append(Finding(
                'effects_once', scenario, f'{repeat.effect} {repeat.key}',
                f'operation key {effect.operation_key}', f'operation key {repeat.operation_key}',
                (evidence(first_record), evidence(record)),
            ))
        previous_attempt, previous_token = latest[key]
        if repeat.attempt <= previous_attempt:
            findings.append(Finding(
                'effects_once', scenario, f'{repeat.effect} {repeat.key}',
                f'attempt above {previous_attempt}', f'attempt {repeat.attempt}',
                (evidence(first_record), evidence(record)),
            ))
        if repeat.fencing_token <= previous_token:
            findings.append(Finding(
                'effects_once', scenario, f'{repeat.effect} {repeat.key}',
                f'fencing token above {previous_token}', f'fencing token {repeat.fencing_token}',
                (evidence(first_record), evidence(record)),
            ))
        latest[key] = (max(previous_attempt, repeat.attempt), max(previous_token, repeat.fencing_token))
    return findings


def _highest_applies(
    applied: dict[tuple[str, str], tuple[EffectApplied, Record]], repeats: list[tuple[EffectRepeat, Record]],
) -> dict[tuple[str, str], tuple[int, int, Record]]:
    """The highest (attempt, token) that applied each key, the first apply and the repeats together, with its record."""
    highest = {key: (effect.attempt, effect.fencing_token, record) for key, (effect, record) in applied.items()}
    for repeat, record in repeats:
        key = (repeat.effect, repeat.key)
        if key in highest and (repeat.attempt, repeat.fencing_token) > highest[key][:2]:
            highest[key] = (repeat.attempt, repeat.fencing_token, record)
    return highest


def _refusal_findings(
    scenario: str, applied: dict[tuple[str, str], tuple[EffectApplied, Record]],
    repeats: list[tuple[EffectRepeat, Record]], refusals: list[tuple[EffectRefusal, Record]], fences: dict[str, int],
) -> list[Finding]:
    """A refused write is stale: its token and attempt are below the highest apply of its key, and its token is below the
    fence of its operation key, which a refusal needs (the fence refused it)."""
    findings: list[Finding] = []
    highest = _highest_applies(applied, repeats)
    for refusal, record in sorted(refusals, key=lambda pair: pair[0].row_id):
        key = (refusal.effect, refusal.key)
        subject = f'{refusal.effect} {refusal.key}'
        if key not in applied:
            findings.append(Finding(
                'effects_once', scenario, subject, 'a refusal of an applied effect', 'no applied effect for the refusal',
                (evidence(record),),
            ))
            continue
        effect, first_record = applied[key]
        if refusal.operation_key != effect.operation_key:
            findings.append(Finding(
                'effects_once', scenario, subject, f'operation key {effect.operation_key}',
                f'operation key {refusal.operation_key}', (evidence(first_record), evidence(record)),
            ))
        attempt, token, top = highest[key]
        if refusal.fencing_token >= token or refusal.attempt >= attempt:
            findings.append(Finding(
                'effects_once', scenario, subject, f'token below {token} and attempt below {attempt}',
                f'token {refusal.fencing_token}, attempt {refusal.attempt}', (evidence(top), evidence(record)),
            ))
        fence = fences.get(refusal.operation_key)
        if fence is None or refusal.fencing_token >= fence:
            findings.append(Finding(
                'effects_once', scenario, subject, 'a fencing token below the fence of its operation key',
                f'fencing token {refusal.fencing_token}, fence {fence}', (evidence(record),),
            ))
    return findings


def _apply_start_findings(
    scenario: str, items: list[Record], starts: dict[str, list[BodyStart]], policies: dict[str, TaskPolicy],
) -> list[Finding]:
    """Each apply and each repeat comes from a body start of its operation key at its attempt and token. An effect of a
    task of a long-run program needs its body starts; a scenario capture may keep none, and then is not judged here."""
    findings: list[Finding] = []
    for record in items:
        match record.detail:
            case EffectApplied(effect=effect, key=key, operation_key=operation_key, attempt=number, fencing_token=token) \
                    | EffectRepeat(effect=effect, key=key, operation_key=operation_key, attempt=number, fencing_token=token):
                key_starts = starts.get(operation_key, [])
                if not key_starts and effect not in policies:
                    continue
                if not any((start.attempt, start.fencing_token) == (number, token) for start in key_starts):
                    findings.append(Finding(
                        'effects_once', scenario, f'{effect} {key}', f'a body start at attempt {number} token {token}',
                        'no matching body start', (evidence(record),),
                    ))
            case _:
                pass
    return findings


def _policies(items: list[Record]) -> dict[str, TaskPolicy]:
    """The retry policy of each task of a long-run program, by task name; empty for a scenario capture."""
    return {record.detail.task_name: record.detail for record in items if isinstance(record.detail, TaskPolicy)}


@dataclass(frozen=True, slots=True)
class TaskRun:
    """What the history holds of one task run of a long-run program: its task, its attempts in the order of the read, its
    body starts and the keys of its effects."""

    task_name: str
    attempts: tuple[tuple[AttemptFact, Record], ...]
    starts: tuple[Record, ...]


def _task_runs(items: list[Record]) -> dict[str, TaskRun]:
    """Each task run that the engine named (`TaskRunNamed`), with its attempts and its body starts."""
    names = {record.detail.run_id: record.detail.task_name for record in items if isinstance(record.detail, TaskRunNamed)}
    attempts: dict[str, list[tuple[AttemptFact, Record]]] = defaultdict(list)
    starts: dict[str, list[Record]] = defaultdict(list)
    for record in items:
        match record.detail:
            case AttemptFact(task_run_id=run_id) as fact:
                attempts[run_id].append((fact, record))
            case BodyStart(task_run_id=str() as run_id):
                starts[run_id].append(record)
            case _:
                pass
    return {
        run_id: TaskRun(name, tuple(sorted(attempts[run_id], key=lambda pair: pair[1].source_order)), tuple(starts[run_id]))
        for run_id, name in names.items()
    }


def _attempt_policy_findings(scenario: str, run_id: str, run: TaskRun, policy: TaskPolicy) -> list[Finding]:
    """The attempts of a task run fit the retry policy of its task: at most `max_attempts` of them (an attempt released
    at a drain does not count), and each attempt before the last ended with a code that the policy retries."""
    findings: list[Finding] = []
    counted = [(fact, record) for fact, record in run.attempts if fact.state != 'released_at_drain']
    if len(counted) > policy.max_attempts:
        findings.append(Finding(
            'effects_once', scenario, f'task run {run_id}', f'at most {policy.max_attempts} attempts of {run.task_name}',
            f'{len(counted)} attempts', tuple(evidence(record) for _, record in counted),
        ))
    for fact, record in counted[:-1]:
        if fact.state != 'ended' or fact.end_code not in policy.retried_codes:
            findings.append(Finding(
                'effects_once', scenario, f'task run {run_id}',
                f'an attempt after attempt {fact.number} only when {run.task_name} retries its end',
                f'attempt {fact.number} {fact.state} {fact.end_kind} {fact.end_code}', (evidence(record),),
            ))
    return findings


def _completed_findings(scenario: str, run_id: str, run: TaskRun, effect_keys: set[tuple[str, str]]) -> list[Finding]:
    """A completed task run of a long-run program ran its body and applied its effect: the body applies it before it
    returns."""
    if not run.attempts or run.attempts[-1][0].end_kind != 'completed':
        return []
    last = run.attempts[-1][1]
    if not run.starts:
        return [Finding(
            'effects_once', scenario, f'task run {run_id}', f'a body start of the completed {run.task_name}',
            'no body start', (evidence(last),),
        )]
    start = run.starts[-1].detail
    assert isinstance(start, BodyStart)
    if (start.body, start.key) not in effect_keys:
        return [Finding(
            'effects_once', scenario, f'{start.body} {start.key}', 'the effect of a completed run', 'no applied effect',
            (evidence(last), *(evidence(record) for record in run.starts)),
        )]
    return []


def _flow_step_findings(scenario: str, items: list[Record], effect_keys: set[tuple[str, str]]) -> list[Finding]:
    """Each step that a flow's value names as completed applied the effect of its key."""
    keys = {key for _effect, key in effect_keys}
    findings: list[Finding] = []
    for record in items:
        if isinstance(record.detail, FlowResult):
            findings.extend(
                Finding('effects_once', scenario, f'step {key}', 'the effect of a completed step', 'no applied effect', (evidence(record),))
                for key in record.detail.steps_completed if key not in keys
            )
    return findings


def _retry_policy_findings(scenario: str, items: list[Record]) -> list[Finding]:
    """The task runs of a long-run program against the policies of their tasks. A history with no task policy (a scenario
    capture) has nothing to check here."""
    policies = _policies(items)
    if not policies:
        return []
    effect_keys = {
        (record.detail.effect, record.detail.key) for record in items if isinstance(record.detail, EffectApplied | EffectRepeat)
    }
    findings: list[Finding] = []
    for run_id, run in sorted(_task_runs(items).items()):
        policy = policies.get(run.task_name)
        if policy is not None:
            findings.extend(_attempt_policy_findings(scenario, run_id, run, policy))
            findings.extend(_completed_findings(scenario, run_id, run, effect_keys))
    findings.extend(_flow_step_findings(scenario, items, effect_keys))
    return findings


def _check_effects_scenario(scenario: str, items: list[Record]) -> list[Finding]:
    (applied, repeats, refusals, fences, starts), findings = _effect_groups(scenario, items)
    findings.extend(_repeat_findings(scenario, applied, repeats))
    findings.extend(_refusal_findings(scenario, applied, repeats, refusals, fences))
    findings.extend(_apply_start_findings(scenario, items, starts, _policies(items)))
    findings.extend(_retry_policy_findings(scenario, items))
    return findings


def check_effects_once(records: tuple[Record, ...]) -> list[Finding]:
    """Each business effect is applied once; a repeat or refusal follows the documented fence rule."""
    findings: list[Finding] = []
    for scenario, items in sorted(by_scenario(records).items()):
        findings.extend(_check_effects_scenario(scenario, items))
    return findings


type RunReads = tuple[
    dict[str, list[Record]],
    set[str],
    dict[tuple[str, str], list[tuple[WaitOutcome, Record]]],
    dict[tuple[str, str], list[tuple[StateOutcome, Record]]],
    dict[str, list[tuple[AttemptFact, Record]]],
]


def _collect_run_reads(items: list[Record]) -> RunReads:
    histories = _history_events(items)
    run_form_ids = {
        record.detail.run_id
        for record in items
        if record.source is Source.ENGINE_WORKFLOW_RUN and isinstance(record.detail, RunForm)
    }
    workflow_ids = set(histories) | run_form_ids
    wait_by_run: dict[tuple[str, str], list[tuple[WaitOutcome, Record]]] = defaultdict(list)
    state_by_run: dict[tuple[str, str], list[tuple[StateOutcome, Record]]] = defaultdict(list)
    attempts_by_run: dict[str, list[tuple[AttemptFact, Record]]] = defaultdict(list)
    for record in items:
        detail = record.detail
        match detail:
            case WaitOutcome():
                wait_by_run[(detail.run_kind, detail.run_id)].append((detail, record))
                if detail.run_kind == 'task':
                    workflow_ids.discard(detail.run_id)
            case StateOutcome():
                state_by_run[(detail.run_kind, detail.run_id)].append((detail, record))
            case AttemptFact():
                attempts_by_run[detail.task_run_id].append((detail, record))
            case _:
                pass
    return histories, workflow_ids, wait_by_run, state_by_run, attempts_by_run


def _workflow_end_findings(
    scenario: str, run_id: str, events: list[Record],
    waits: list[tuple[WaitOutcome, Record]], states: list[tuple[StateOutcome, Record]],
) -> list[Finding]:
    findings: list[Finding] = []
    ends = [record for record in events if isinstance(record.detail, HistoryRunEnd)]
    if len(ends) > 1:
        findings.append(Finding(
            'one_end_per_run', scenario, f'workflow run {run_id}', 'one end event',
            f'{len(ends)} end events', tuple(evidence(record) for record in ends),
        ))
    if len(ends) == 1:
        end_detail = ends[0].detail
        assert isinstance(end_detail, HistoryRunEnd)
        for wait, record in waits:
            if not wait.ended or wait.end != end_detail.end:
                findings.append(Finding(
                    'one_end_per_run', scenario, f'workflow run {run_id}',
                    f'wait ended {end_detail.end}', f'wait ended={wait.ended} end={wait.end}',
                    (evidence(ends[0]), evidence(record)),
                ))
        for state, record in states:
            if not state.ended or state.end != end_detail.end:
                findings.append(Finding(
                    'one_end_per_run', scenario, f'workflow run {run_id}',
                    f'state ended {end_detail.end}', f'state ended={state.ended} end={state.end}',
                    (evidence(ends[0]), evidence(record)),
                ))
        return findings
    for wait, record in waits:
        if wait.ended:
            findings.append(Finding(
                'one_end_per_run', scenario, f'workflow run {run_id}', 'one end event after an ended wait',
                'no end event', (evidence(record),),
            ))
    for state, record in states:
        if state.ended:
            findings.append(Finding(
                'one_end_per_run', scenario, f'workflow run {run_id}', 'one end event after an ended state',
                'no end event', (evidence(record),),
            ))
    return findings


END_OF_ATTEMPT: Final[dict[str, str]] = {'completed': 'COMPLETED', 'cancelled': 'CANCELLED'}
"""The end word of a task run whose last attempt ended with this `end_kind` (`recorder._attempt_raw`, `_end_word`)."""


def _read_end_findings(
    scenario: str, run_id: str, waits: list[tuple[WaitOutcome, Record]], states: list[tuple[StateOutcome, Record]],
) -> list[Finding]:
    """Every end read of a task run names one end: each `wait` and each `state`, open or ended alike."""
    reads: list[tuple[bool, str | None, Record]] = [
        *((wait.ended, wait.end, record) for wait, record in waits), *((state.ended, state.end, record) for state, record in states),
    ]
    if len({(ended, end) for ended, end, _ in reads}) <= 1:
        return []
    return [Finding(
        'one_end_per_run', scenario, f'task run {run_id}', 'one end in every wait and state read',
        ', '.join(f'ended={ended} end={end}' for ended, end, _ in reads), tuple(evidence(record) for _, _, record in reads),
    )]


def _attempt_end_findings(
    scenario: str, run_id: str, ended_end: str | None, attempts: list[tuple[AttemptFact, Record]],
) -> list[Finding]:
    """The attempts of a task run: none follows an attempt that ended the run; when the run ended, no attempt is open, and
    its last attempt agrees with its end (a completed attempt is a COMPLETED run, a cancelled one a CANCELLED run)."""
    findings: list[Finding] = []
    for (detail, record), (after, after_record) in zip(attempts, attempts[1:], strict=False):
        if detail.end_kind in RUN_ENDING_ATTEMPT_ENDS:
            findings.append(Finding(
                'one_end_per_run', scenario, f'task run {run_id}', f'no attempt after an attempt that {detail.end_kind}',
                f'attempt {after.number} after attempt {detail.number}', (evidence(record), evidence(after_record)),
            ))
    if ended_end is None or not attempts:
        return findings
    for detail, record in attempts:
        if detail.state == 'open':
            findings.append(Finding(
                'one_end_per_run', scenario, f'task run {run_id}', 'no open attempt at the task end',
                f'attempt {detail.number} is open', (evidence(record),),
            ))
    last, last_record = attempts[-1]
    implied = END_OF_ATTEMPT.get(last.end_kind or '')
    if last.state != 'ended' or (implied is not None and implied != ended_end) or (ended_end == 'COMPLETED' and implied != 'COMPLETED'):
        findings.append(Finding(
            'one_end_per_run', scenario, f'task run {run_id}', f'a last attempt that agrees with the end {ended_end}',
            f'last attempt {last.number} {last.state} {last.end_kind} {last.end_code}', (evidence(last_record),),
        ))
    return findings


def _task_end_findings(
    scenario: str, run_id: str,
    waits: list[tuple[WaitOutcome, Record]], states: list[tuple[StateOutcome, Record]],
    attempts: list[tuple[AttemptFact, Record]],
) -> list[Finding]:
    """A task run has one end: its reads agree, and its attempts agree with them."""
    findings = _read_end_findings(scenario, run_id, waits, states)
    ended = [wait.end for wait, _ in waits if wait.ended] + [state.end for state, _ in states if state.ended]
    findings.extend(_attempt_end_findings(scenario, run_id, ended[0] if ended else None, attempts))
    return findings


def _sighting_findings(
    scenario: str, items: list[Record], wait_by_run: dict[tuple[str, str], list[tuple[WaitOutcome, Record]]],
) -> list[Finding]:
    """An observer sees one end of a run: every sighting of an end equals the run's end in the final `wait` read and every
    other sighting of an end, and a read that began after an end was seen does not find the run open (the end is
    immutable). Two reads that overlap in time can see the run before and after its end: they are not compared."""
    final: dict[str, tuple[WaitOutcome, Record]] = {
        run_id: reads[-1] for (_kind, run_id), reads in wait_by_run.items() if reads
    }
    ends: dict[str, list[Record]] = defaultdict(list)
    opens: list[Record] = []
    for record in items:
        match record.detail:
            case RunSeenEnded(run_id=run_id):
                ends[run_id].append(record)
            case RunSeenOpen():
                opens.append(record)
            case _:
                pass
    findings: list[Finding] = []
    for run_id, seen in sorted(ends.items()):
        findings.extend(_ended_sighting_findings(scenario, run_id, seen, final.get(run_id)))
    for record in opens:
        detail = record.detail
        assert isinstance(detail, RunSeenOpen)
        before = [end for end in ends.get(detail.run_id, []) if isinstance(end.detail, RunSeenEnded) and end.detail.at_ns < detail.started_ns]
        if before:
            findings.append(Finding(
                'one_end_per_run', scenario, f'run {detail.run_id}', 'a run seen ended is never seen open again',
                'seen open by a read that began after an end was seen', (evidence(before[0]), evidence(record)),
            ))
    return findings


def _ended_sighting_findings(
    scenario: str, run_id: str, seen: list[Record], final: tuple[WaitOutcome, Record] | None,
) -> list[Finding]:
    """The sightings of the end of one run name one end, which is the end of the final read when there is one."""
    def end_of(record: Record) -> tuple[str | None, str, str | None]:
        detail = record.detail
        assert isinstance(detail, RunSeenEnded)
        return detail.end, detail.outcome_class, detail.reason_code

    reference = (final[0].end, final[0].outcome_class, final[0].reason_code) if final is not None else end_of(seen[0])
    reference_record = final[1] if final is not None else seen[0]
    return [
        Finding(
            'one_end_per_run', scenario, f'run {run_id}', f'the end {" ".join(str(part) for part in reference)} of every read',
            f'an observer saw {" ".join(str(part) for part in end_of(record))}', (evidence(reference_record), evidence(record)),
        )
        for record in seen if end_of(record) != reference
    ]


def _check_one_end_scenario(scenario: str, items: list[Record]) -> list[Finding]:
    histories, workflow_ids, wait_by_run, state_by_run, attempts_by_run = _collect_run_reads(items)
    findings: list[Finding] = _sighting_findings(scenario, items, wait_by_run)
    for run_id in sorted(workflow_ids):
        findings.extend(_workflow_end_findings(
            scenario, run_id, histories.get(run_id, []),
            wait_by_run.get(('workflow', run_id), []), state_by_run.get(('workflow', run_id), []),
        ))
    task_ids = {run_id for kind, run_id in wait_by_run if kind == 'task'}
    task_ids.update(run_id for kind, run_id in state_by_run if kind == 'task')
    task_ids.update(attempts_by_run)
    for run_id in sorted(task_ids):
        attempts = sorted(attempts_by_run.get(run_id, []), key=lambda pair: pair[0].number)
        findings.extend(_task_end_findings(
            scenario, run_id, wait_by_run.get(('task', run_id), []),
            state_by_run.get(('task', run_id), []), attempts,
        ))
    return findings


def check_one_end_per_run(records: tuple[Record, ...]) -> list[Finding]:
    """Every ended run has one end event and its read surfaces agree."""
    findings: list[Finding] = []
    for scenario, items in sorted(by_scenario(records).items()):
        findings.extend(_check_one_end_scenario(scenario, items))
    return findings


def _body_start_findings(scenario: str, starts_by_body: dict[tuple[str, str], list[tuple[BodyStart, Record]]]) -> list[Finding]:
    findings: list[Finding] = []
    for (body, key), starts in sorted(starts_by_body.items()):
        ordered = sorted(starts, key=lambda pair: pair[0].ledger_id)
        operation_keys = {detail.operation_key for detail, _ in ordered}
        if len(operation_keys) > 1:
            findings.append(Finding(
                'growing_fencing_tokens', scenario, f'body {body} {key}',
                'one operation key across attempts', f'operation keys {sorted(operation_keys)}',
                tuple(evidence(record) for _, record in ordered),
            ))
        previous: tuple[BodyStart, Record] | None = None
        for detail, record in ordered:
            if previous is not None:
                before = previous[0]
                if detail.attempt <= before.attempt:
                    findings.append(Finding(
                        'growing_fencing_tokens', scenario, f'body {body} {key}',
                        f'attempt above {before.attempt}', f'attempt {detail.attempt}',
                        (evidence(previous[1]), evidence(record)),
                    ))
                if detail.fencing_token <= before.fencing_token:
                    findings.append(Finding(
                        'growing_fencing_tokens', scenario, f'body {body} {key}',
                        f'fencing token above {before.fencing_token}', f'fencing token {detail.fencing_token}',
                        (evidence(previous[1]), evidence(record)),
                    ))
            previous = (detail, record)
    return findings


def _attempt_fact_findings(scenario: str, run_id: str, facts_items: list[tuple[AttemptFact, Record]]) -> list[Finding]:
    findings: list[Finding] = []
    ordered = sorted(facts_items, key=lambda pair: pair[1].source_order)
    previous: tuple[AttemptFact, Record] | None = None
    for detail, record in ordered:
        if previous is not None:
            before, before_record = previous
            if detail.number < before.number:
                findings.append(Finding(
                    'growing_fencing_tokens', scenario, f'task run {run_id}',
                    f'attempt above {before.number}', f'attempt {detail.number}',
                    (evidence(before_record), evidence(record)),
                ))
            elif detail.number == before.number and before.state != 'released_at_drain':
                findings.append(Finding(
                    'growing_fencing_tokens', scenario, f'task run {run_id}',
                    f'attempt above {before.number} unless released at drain', f'attempt {detail.number} again',
                    (evidence(before_record), evidence(record)),
                ))
            elif detail.number > before.number and before.state == 'open':
                findings.append(Finding(
                    'growing_fencing_tokens', scenario, f'task run {run_id}',
                    'the previous attempt ended before the next begins',
                    f'attempt {before.number} is open before attempt {detail.number}',
                    (evidence(before_record), evidence(record)),
                ))
            if (
                before.state == 'ended' and before.ended_by == 'RECOVERY'
                and before.end_code in LOSS_END_CODES and detail.worker == before.worker
            ):
                findings.append(Finding(
                    'growing_fencing_tokens', scenario, f'task run {run_id}',
                    'a retry after a recovery loss runs on another worker',
                    f'worker {detail.worker} for attempts {before.number} and {detail.number}',
                    (evidence(before_record), evidence(record)),
                ))
        previous = (detail, record)
    return findings


def _check_growing_scenario(scenario: str, items: list[Record]) -> list[Finding]:
    starts_by_body: dict[tuple[str, str], list[tuple[BodyStart, Record]]] = defaultdict(list)
    starts_by_run: dict[str, list[tuple[BodyStart, Record]]] = defaultdict(list)
    attempts_by_run: dict[str, list[tuple[AttemptFact, Record]]] = defaultdict(list)
    for record in items:
        detail = record.detail
        if isinstance(detail, BodyStart):
            starts_by_body[(detail.body, detail.key)].append((detail, record))
            if detail.task_run_id is not None:
                starts_by_run[detail.task_run_id].append((detail, record))
        elif isinstance(detail, AttemptFact):
            attempts_by_run[detail.task_run_id].append((detail, record))
    findings = _body_start_findings(scenario, starts_by_body)
    for run_id, starts in sorted(starts_by_run.items()):
        facts = {detail.number for detail, _ in attempts_by_run.get(run_id, [])}
        for detail, record in starts:
            if detail.attempt not in facts:
                findings.append(Finding(
                    'growing_fencing_tokens', scenario, f'task run {run_id}',
                    f'attempt {detail.attempt} in the engine attempts read', 'not present',
                    (evidence(record),),
                ))
    for run_id, facts_items in sorted(attempts_by_run.items()):
        findings.extend(_attempt_fact_findings(scenario, run_id, facts_items))
    findings.extend(_fence_findings(scenario, items))
    return findings


def _fence_findings(scenario: str, items: list[Record]) -> list[Finding]:
    """The fence of an operation key is the highest token that took it: at least the token of each apply of that key.
    An apply whose operation key has no fence record is not judged: a ledger may keep no fences."""
    fences = {record.detail.operation_key: record for record in items if isinstance(record.detail, EffectFence)}
    findings: list[Finding] = []
    for record in items:
        match record.detail:
            case EffectApplied(operation_key=operation_key, fencing_token=token) \
                    | EffectRepeat(operation_key=operation_key, fencing_token=token):
                fence_record = fences.get(operation_key)
                if fence_record is None:
                    continue
                fence = fence_record.detail
                assert isinstance(fence, EffectFence)
                if fence.fence < token:
                    findings.append(Finding(
                        'growing_fencing_tokens', scenario, f'operation key {operation_key}',
                        f'a fence of at least {token}', f'fence {fence.fence}',
                        (evidence(fence_record), evidence(record)),
                    ))
            case _:
                pass
    return findings


def check_growing_fencing_tokens(records: tuple[Record, ...]) -> list[Finding]:
    """Fencing tokens strictly grow per body key; attempts are unique, ordered and do not overlap."""
    findings: list[Finding] = []
    for scenario, items in sorted(by_scenario(records).items()):
        findings.extend(_check_growing_scenario(scenario, items))
    return findings


def _signal_order_findings(scenario: str, run_id: str, events: list[Record]) -> list[Finding]:
    findings: list[Finding] = []
    accepted: dict[str, int] = defaultdict(int)
    for record in events:
        detail = record.detail
        if isinstance(detail, SignalAccepted) and detail.delivery != 'DUPLICATE':
            accepted[detail.signal] += 1
        elif isinstance(detail, SignalConsumed):
            if accepted[detail.signal] <= 0:
                findings.append(Finding(
                    'legal_end_order', scenario, f'workflow run {run_id}',
                    f'consumed signal {detail.signal} accepted before', 'no earlier acceptance',
                    (evidence(record),),
                ))
            else:
                accepted[detail.signal] -= 1
        elif isinstance(detail, SignalNotConsumedAtEnd):
            if accepted[detail.signal] <= 0:
                findings.append(Finding(
                    'legal_end_order', scenario, f'workflow run {run_id}',
                    f'left signal {detail.signal} accepted before', 'no earlier acceptance',
                    (evidence(record),),
                ))
            else:
                accepted[detail.signal] -= 1
    unresolved = {name: count for name, count in accepted.items() if count > 0}
    if unresolved:
        findings.append(Finding(
            'legal_end_order', scenario, f'workflow run {run_id}', 'every accepted signal resolved',
            f'unresolved {unresolved}',
            tuple(evidence(record) for record in events if isinstance(record.detail, SignalAccepted)),
        ))
    return findings


def _graph_order_findings(
    scenario: str, run_id: str, events: list[Record], end: Record, steps: list[tuple[StepRead, Record]],
) -> list[Finding]:
    findings: list[Finding] = []
    for record in events:
        detail = record.detail
        if isinstance(detail, StepRecorded) and detail.state in TERMINAL_STEP_STATES:
            if record.source_order > end.source_order:
                findings.append(Finding(
                    'legal_end_order', scenario, f'graph run {run_id}',
                    'node step end before the run end', f'step {detail.step} ended after the run end',
                    (evidence(end), evidence(record)),
                ))
    for detail, record in steps:
        if detail.state not in TERMINAL_STEP_STATES:
            findings.append(Finding(
                'legal_end_order', scenario, f'graph run {run_id}',
                f'node {detail.node or detail.step} terminal at the run end',
                f'node state {detail.state}', (evidence(end), evidence(record)),
            ))
    return findings


def _event_order_findings(
    scenario: str, run_id: str, events: list[Record], form: str | None, steps: list[tuple[StepRead, Record]],
) -> list[Finding]:
    findings: list[Finding] = []
    first = events[0]
    if not isinstance(first.detail, RunStarted):
        findings.append(Finding(
            'legal_end_order', scenario, f'workflow run {run_id}', 'run started first',
            f'{_history_event_name(first)} first', (evidence(first),),
        ))
    starts = [record for record in events if isinstance(record.detail, RunStarted)]
    if len(starts) != 1:
        findings.append(Finding(
            'legal_end_order', scenario, f'workflow run {run_id}', 'one start event',
            f'{len(starts)} start events', tuple(evidence(record) for record in starts) or (evidence(first),),
        ))
    ends = [record for record in events if isinstance(record.detail, HistoryRunEnd)]
    if len(ends) > 1:
        findings.append(Finding(
            'legal_end_order', scenario, f'workflow run {run_id}', 'one end event',
            f'{len(ends)} end events', tuple(evidence(record) for record in ends),
        ))
    if len(ends) == 1:
        end_index = events.index(ends[0])
        late = [record for record in events[end_index + 1:] if _history_event_name(record) not in AFTER_END_EVENTS]
        if late:
            findings.append(Finding(
                'legal_end_order', scenario, f'workflow run {run_id}', 'only end-of-run events after the end',
                f'{len(late)} events after the end',
                tuple([evidence(ends[0])] + [evidence(record) for record in late]),
            ))
        if form == 'graph':
            findings.extend(_graph_order_findings(scenario, run_id, events, ends[0], steps))
    findings.extend(_signal_order_findings(scenario, run_id, events))
    return findings


def _check_legal_order_scenario(scenario: str, items: list[Record]) -> list[Finding]:
    findings: list[Finding] = []
    histories = _history_events(items)
    forms = {
        record.detail.run_id: record.detail.form
        for record in items
        if record.source is Source.ENGINE_WORKFLOW_RUN and isinstance(record.detail, RunForm)
    }
    steps_by_run: dict[str, list[tuple[StepRead, Record]]] = defaultdict(list)
    for record in items:
        if record.source is Source.ENGINE_STEPS and isinstance(record.detail, StepRead):
            steps_by_run[record.detail.run_id].append((record.detail, record))
    for run_id, events in sorted(histories.items()):
        if events:
            findings.extend(_event_order_findings(
                scenario, run_id, events, forms.get(run_id), steps_by_run.get(run_id, [])
            ))
    return findings


def check_legal_end_order(records: tuple[Record, ...]) -> list[Finding]:
    """Each workflow history follows the legal order: start first, signals before their resolution, one end, no work
    after it, and a graph ends only after its nodes are terminal."""
    findings: list[Finding] = []
    for scenario, items in sorted(by_scenario(records).items()):
        findings.extend(_check_legal_order_scenario(scenario, items))
    return findings


def _check_no_steps_scenario(scenario: str, items: list[Record]) -> list[Finding]:
    findings: list[Finding] = []
    for run_id, events in sorted(_history_events(items).items()):
        stop_positions = [
            (index, record) for index, record in enumerate(events)
            if isinstance(record.detail, StateChanged) and record.detail.cause in STOP_CAUSES
        ]
        if not stop_positions:
            continue
        stop_index, stop_record = stop_positions[0]
        seen_steps = {
            record.detail.step for record in events[: stop_index + 1]
            if isinstance(record.detail, StepRecorded)
        }
        for record in events[stop_index + 1:]:
            detail = record.detail
            if isinstance(detail, StepRecorded) and detail.step not in seen_steps:
                findings.append(Finding(
                    'no_steps_after_stop', scenario, f'workflow run {run_id}',
                    f'no new recorded call after the stop at event {stop_record.source_order}',
                    f'step {detail.step} recorded after the stop',
                    (evidence(stop_record), evidence(record)),
                ))
                seen_steps.add(detail.step)
    return findings


def check_no_steps_after_stop(records: tuple[Record, ...]) -> list[Finding]:
    """After an accepted stop, no recorded call of the run creates a new step."""
    findings: list[Finding] = []
    for scenario, items in sorted(by_scenario(records).items()):
        findings.extend(_check_no_steps_scenario(scenario, items))
    return findings


def _check_bounded_wake_ups_scenario(scenario: str, items: list[Record]) -> list[Finding]:
    findings: list[Finding] = []
    for run_id, events in sorted(_history_events(items).items()):
        wake_ups = [
            (index, record) for index, record in enumerate(events) if isinstance(record.detail, WakeUpEnd)
        ]
        previous: tuple[int, WakeUpEnd, Record] | None = None
        for _, record in wake_ups:
            detail = record.detail
            assert isinstance(detail, WakeUpEnd)
            if previous is not None:
                _, before, before_record = previous
                if detail.generation <= before.generation:
                    findings.append(Finding(
                        'bounded_wake_ups', scenario, f'workflow run {run_id}',
                        f'generation above {before.generation}', f'generation {detail.generation}',
                        (evidence(before_record), evidence(record)),
                    ))
            previous = (_, detail, record)
        causes = 1
        for record in events:
            detail = record.detail
            if isinstance(detail, SignalAccepted) and detail.delivery != 'DUPLICATE':
                causes += 1
            elif isinstance(detail, (CommandApplied, StepRecorded, ChildStepKeptRunning, StateChanged)):
                causes += 1
            elif isinstance(detail, WakeUpEnd) and detail.steps_recorded > 0:
                causes += 1
        bound = WAKE_UP_FACTOR * causes + 1
        if len(wake_ups) > bound:
            findings.append(Finding(
                'bounded_wake_ups', scenario, f'workflow run {run_id}',
                f'at most {bound} wake-ups for {causes} wake causes', f'{len(wake_ups)} wake-ups',
                tuple(evidence(record) for _, record in wake_ups[:4]),
            ))
    return findings


def check_bounded_wake_ups(records: tuple[Record, ...]) -> list[Finding]:
    """Wake-up generations strictly grow and the wake-up count stays bounded by the run's wake causes."""
    findings: list[Finding] = []
    for scenario, items in sorted(by_scenario(records).items()):
        findings.extend(_check_bounded_wake_ups_scenario(scenario, items))
    return findings


PREDICATES: Final[dict[str, Callable[[tuple[Record, ...]], list[Finding]]]] = {
    'effects_once': check_effects_once,
    'one_end_per_run': check_one_end_per_run,
    'growing_fencing_tokens': check_growing_fencing_tokens,
    'legal_end_order': check_legal_end_order,
    'no_steps_after_stop': check_no_steps_after_stop,
    'bounded_wake_ups': check_bounded_wake_ups,
    'no_accepted_run_lost': check_no_accepted_run_lost,
    'maybe_resolved_one_way': check_maybe_resolved_one_way,
    'signals_once': check_signals_once,
    'children_end_with_worker': check_children_end_with_worker,
}


def _subjects_of_runs(records: tuple[Record, ...]) -> dict[str, int]:
    """How many subjects the first six predicates check: effect keys, runs with an end read, body keys and task runs
    with attempts, workflow runs with a history, runs with a stop, runs with wake-ups."""
    effect_keys: set[tuple[str, str, str]] = set()
    ended_runs: set[tuple[str, str]] = set()
    token_subjects: set[tuple[str, str, str]] = set()
    histories: set[tuple[str, str]] = set()
    stopped: set[tuple[str, str]] = set()
    woken: set[tuple[str, str]] = set()
    for record in records:
        scenario = record.scenario
        match record.detail:
            case EffectApplied(effect=effect, key=key) | EffectRepeat(effect=effect, key=key) \
                    | EffectRefusal(effect=effect, key=key):
                effect_keys.add((scenario, effect, key))
            case WaitOutcome(run_id=run_id) | StateOutcome(run_id=run_id) | HistoryRunEnd(run_id=run_id):
                ended_runs.add((scenario, run_id))
            case BodyStart(body=body, key=key):
                token_subjects.add((scenario, body, key))
            case AttemptFact(task_run_id=run_id):
                token_subjects.add((scenario, 'task run', run_id))
            case StateChanged(run_id=run_id, cause=cause) if cause in STOP_CAUSES:
                stopped.add((scenario, run_id))
            case WakeUpEnd(run_id=run_id):
                woken.add((scenario, run_id))
            case _:
                pass
        run_id = _history_run_id(record)
        if run_id is not None:
            histories.add((scenario, run_id))
    return {
        'effects_once': len(effect_keys), 'one_end_per_run': len(ended_runs), 'growing_fencing_tokens': len(token_subjects),
        'legal_end_order': len(histories), 'no_steps_after_stop': len(stopped), 'bounded_wake_ups': len(woken),
    }


def check_history(records: tuple[Record, ...]) -> CheckReport:
    """Run every predicate over the whole history, and count the subjects of each."""
    findings: list[Finding] = []
    for name in PREDICATE_NAMES:
        findings.extend(PREDICATES[name](records))
    scenarios = len({record.scenario for record in records})
    counts = _subjects_of_runs(records) | subjects_of_calls(records)
    subjects = tuple(SubjectCount(name, counts[name]) for name in PREDICATE_NAMES)
    return CheckReport(tuple(findings), len(records), scenarios, subjects)
