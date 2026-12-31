"""The history predicates over the history form.

Every predicate reads orders, tokens and counts from the records. No predicate compares wall-clock gaps or instants from
two different sources: the history event order, the ledger row order and the fencing tokens are the facts.
"""

from __future__ import annotations

import dataclasses
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final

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
    HistoryRunEnd,
    Record,
    RunForm,
    RunStarted,
    SignalAccepted,
    SignalConsumed,
    SignalNotConsumedAtEnd,
    Source,
    StateChanged,
    StateOutcome,
    StepRead,
    StepRecorded,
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
)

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

TERMINAL_STEP_STATES: Final[frozenset[str]] = frozenset({
    'SUCCEEDED',
    'FAILED',
    'SKIPPED',
    'CANCELLED',
    'KEPT_RUNNING',
})


@dataclass(frozen=True, slots=True)
class Finding:
    """One broken predicate with its evidence."""

    predicate: str
    scenario: str
    subject: str
    expected: str
    observed: str
    evidence: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CheckReport:
    """The result of one checker run."""

    findings: tuple[Finding, ...]
    records: int
    scenarios: int

    @property
    def clean(self) -> bool:
        return not self.findings

    def lines(self) -> list[str]:
        lines: list[str] = []
        for finding in self.findings:
            lines.append(
                f'{finding.predicate}: {finding.scenario}: {finding.subject}: '
                f'expected {finding.expected}, observed {finding.observed}'
            )
            for item in finding.evidence:
                lines.append(f'  evidence: {item}')
        return lines


def _by_scenario(records: tuple[Record, ...]) -> dict[str, list[Record]]:
    result: dict[str, list[Record]] = defaultdict(list)
    for record in records:
        result[record.scenario].append(record)
    return result


def _evidence(record: Record) -> str:
    detail = record.detail
    values = dataclasses.asdict(detail)
    facts = ', '.join(f'{key}={value!r}' for key, value in values.items() if value is not None)
    return f'{record.source.value}#{record.source_order} {type(detail).__name__}({facts})'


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
                        'two applied effect records', (_evidence(applied[key][1]), _evidence(record)),
                    ))
                else:
                    applied[key] = (effect, record)
            case Effect(detail=EffectRepeat() as repeat):
                repeats.append((repeat, record))
            case Effect(detail=EffectRefusal() as refusal):
                refusals.append((refusal, record))
            case Effect(detail=EffectFence() as fence):
                fences[fence.operation_key] = fence.fence
            case Call() | Answer() | Attempt() | End():
                pass
            case Effect():
                raise AssertionError(f'an effect record with a detail that this check does not know: {record}')
    return (applied, repeats, refusals, fences, starts), findings


def _repeat_findings(
    scenario: str, applied: dict[tuple[str, str], tuple[EffectApplied, Record]],
    repeats: list[tuple[EffectRepeat, Record]], starts: dict[str, list[BodyStart]],
) -> list[Finding]:
    findings: list[Finding] = []
    latest = {key: (effect.attempt, effect.fencing_token) for key, (effect, _) in applied.items()}
    for repeat, record in sorted(repeats, key=lambda pair: pair[0].row_id):
        key = (repeat.effect, repeat.key)
        if key not in applied:
            findings.append(Finding(
                'effects_once', scenario, f'{repeat.effect} {repeat.key}', 'a first apply before the repeat',
                'repeat without an applied effect', (_evidence(record),),
            ))
            continue
        effect, first_record = applied[key]
        if repeat.operation_key != effect.operation_key:
            findings.append(Finding(
                'effects_once', scenario, f'{repeat.effect} {repeat.key}',
                f'operation key {effect.operation_key}', f'operation key {repeat.operation_key}',
                (_evidence(first_record), _evidence(record)),
            ))
        previous_attempt, previous_token = latest[key]
        if repeat.attempt <= previous_attempt:
            findings.append(Finding(
                'effects_once', scenario, f'{repeat.effect} {repeat.key}',
                f'attempt above {previous_attempt}', f'attempt {repeat.attempt}',
                (_evidence(first_record), _evidence(record)),
            ))
        if repeat.fencing_token <= previous_token:
            findings.append(Finding(
                'effects_once', scenario, f'{repeat.effect} {repeat.key}',
                f'fencing token above {previous_token}', f'fencing token {repeat.fencing_token}',
                (_evidence(first_record), _evidence(record)),
            ))
        latest[key] = (max(previous_attempt, repeat.attempt), max(previous_token, repeat.fencing_token))
        key_starts = starts.get(repeat.operation_key, [])
        if key_starts and not any(
            start.attempt == repeat.attempt and start.fencing_token == repeat.fencing_token for start in key_starts
        ):
            findings.append(Finding(
                'effects_once', scenario, f'{repeat.effect} {repeat.key}',
                f'a body start at attempt {repeat.attempt} token {repeat.fencing_token}', 'no matching body start',
                (_evidence(record),),
            ))
    return findings


def _refusal_findings(
    scenario: str, applied: dict[tuple[str, str], tuple[EffectApplied, Record]],
    refusals: list[tuple[EffectRefusal, Record]], fences: dict[str, int],
) -> list[Finding]:
    findings: list[Finding] = []
    for refusal, record in sorted(refusals, key=lambda pair: pair[0].row_id):
        key = (refusal.effect, refusal.key)
        if key not in applied:
            findings.append(Finding(
                'effects_once', scenario, f'{refusal.effect} {refusal.key}', 'a refusal of an applied effect',
                'no applied effect for the refusal', (_evidence(record),),
            ))
            continue
        effect, first_record = applied[key]
        if refusal.operation_key != effect.operation_key:
            findings.append(Finding(
                'effects_once', scenario, f'{refusal.effect} {refusal.key}',
                f'operation key {effect.operation_key}', f'operation key {refusal.operation_key}',
                (_evidence(first_record), _evidence(record)),
            ))
        fence = fences.get(refusal.operation_key)
        if refusal.fencing_token >= effect.fencing_token or refusal.attempt >= effect.attempt:
            findings.append(Finding(
                'effects_once', scenario, f'{refusal.effect} {refusal.key}',
                f'token below {effect.fencing_token} and attempt below {effect.attempt}',
                f'token {refusal.fencing_token}, attempt {refusal.attempt}',
                (_evidence(first_record), _evidence(record)),
            ))
        if fence is not None and refusal.fencing_token >= fence:
            findings.append(Finding(
                'effects_once', scenario, f'{refusal.effect} {refusal.key}',
                f'fencing token below the fence {fence}', f'fencing token {refusal.fencing_token}',
                (_evidence(record),),
            ))
    return findings


def _check_effects_scenario(scenario: str, items: list[Record]) -> list[Finding]:
    (applied, repeats, refusals, fences, starts), findings = _effect_groups(scenario, items)
    findings.extend(_repeat_findings(scenario, applied, repeats, starts))
    findings.extend(_refusal_findings(scenario, applied, refusals, fences))
    return findings


def check_effects_once(records: tuple[Record, ...]) -> list[Finding]:
    """Each business effect is applied once; a repeat or refusal follows the documented fence rule."""
    findings: list[Finding] = []
    for scenario, items in sorted(_by_scenario(records).items()):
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
            f'{len(ends)} end events', tuple(_evidence(record) for record in ends),
        ))
    if len(ends) == 1:
        end_detail = ends[0].detail
        assert isinstance(end_detail, HistoryRunEnd)
        for wait, record in waits:
            if not wait.ended or wait.end != end_detail.end:
                findings.append(Finding(
                    'one_end_per_run', scenario, f'workflow run {run_id}',
                    f'wait ended {end_detail.end}', f'wait ended={wait.ended} end={wait.end}',
                    (_evidence(ends[0]), _evidence(record)),
                ))
        for state, record in states:
            if not state.ended or state.end != end_detail.end:
                findings.append(Finding(
                    'one_end_per_run', scenario, f'workflow run {run_id}',
                    f'state ended {end_detail.end}', f'state ended={state.ended} end={state.end}',
                    (_evidence(ends[0]), _evidence(record)),
                ))
        return findings
    for wait, record in waits:
        if wait.ended:
            findings.append(Finding(
                'one_end_per_run', scenario, f'workflow run {run_id}', 'one end event after an ended wait',
                'no end event', (_evidence(record),),
            ))
    for state, record in states:
        if state.ended:
            findings.append(Finding(
                'one_end_per_run', scenario, f'workflow run {run_id}', 'one end event after an ended state',
                'no end event', (_evidence(record),),
            ))
    return findings


def _task_end_findings(
    scenario: str, run_id: str,
    waits: list[tuple[WaitOutcome, Record]], states: list[tuple[StateOutcome, Record]],
    attempts: list[tuple[AttemptFact, Record]],
) -> list[Finding]:
    findings: list[Finding] = []
    ended_waits = [(detail, record) for detail, record in waits if detail.ended]
    ended_states = [(detail, record) for detail, record in states if detail.ended]
    if ended_waits and states and not ended_states:
        findings.append(Finding(
            'one_end_per_run', scenario, f'task run {run_id}',
            'wait and state agree on the end', 'wait ended, state open',
            (_evidence(ended_waits[0][1]), _evidence(states[0][1])),
        ))
    if ended_states and waits and not ended_waits:
        findings.append(Finding(
            'one_end_per_run', scenario, f'task run {run_id}',
            'wait and state agree on the end', 'state ended, wait open',
            (_evidence(ended_states[0][1]), _evidence(waits[0][1])),
        ))
    if ended_waits and ended_states and ended_waits[0][0].end != ended_states[0][0].end:
        findings.append(Finding(
            'one_end_per_run', scenario, f'task run {run_id}',
            f'wait and state end {ended_waits[0][0].end}', f'state end {ended_states[0][0].end}',
            (_evidence(ended_waits[0][1]), _evidence(ended_states[0][1])),
        ))
    if not (ended_waits or ended_states):
        return findings
    if attempts and attempts[-1][0].state != 'ended':
        findings.append(Finding(
            'one_end_per_run', scenario, f'task run {run_id}', 'last attempt ended',
            f'last attempt state {attempts[-1][0].state}', (_evidence(attempts[-1][1]),),
        ))
    for detail, record in attempts:
        if detail.state == 'open':
            findings.append(Finding(
                'one_end_per_run', scenario, f'task run {run_id}', 'no open attempt at the task end',
                f'attempt {detail.number} is open', (_evidence(record),),
            ))
    return findings


def _check_one_end_scenario(scenario: str, items: list[Record]) -> list[Finding]:
    histories, workflow_ids, wait_by_run, state_by_run, attempts_by_run = _collect_run_reads(items)
    findings: list[Finding] = []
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
    for scenario, items in sorted(_by_scenario(records).items()):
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
                tuple(_evidence(record) for _, record in ordered),
            ))
        previous: tuple[BodyStart, Record] | None = None
        for detail, record in ordered:
            if previous is not None:
                before = previous[0]
                if detail.attempt <= before.attempt:
                    findings.append(Finding(
                        'growing_fencing_tokens', scenario, f'body {body} {key}',
                        f'attempt above {before.attempt}', f'attempt {detail.attempt}',
                        (_evidence(previous[1]), _evidence(record)),
                    ))
                if detail.fencing_token <= before.fencing_token:
                    findings.append(Finding(
                        'growing_fencing_tokens', scenario, f'body {body} {key}',
                        f'fencing token above {before.fencing_token}', f'fencing token {detail.fencing_token}',
                        (_evidence(previous[1]), _evidence(record)),
                    ))
            previous = (detail, record)
    return findings


def _attempt_fact_findings(scenario: str, run_id: str, facts_items: list[tuple[AttemptFact, Record]]) -> list[Finding]:
    findings: list[Finding] = []
    ordered = sorted(facts_items, key=lambda pair: pair[0].number)
    previous: tuple[AttemptFact, Record] | None = None
    for detail, record in ordered:
        if previous is not None:
            before, before_record = previous
            if detail.number < before.number:
                findings.append(Finding(
                    'growing_fencing_tokens', scenario, f'task run {run_id}',
                    f'attempt above {before.number}', f'attempt {detail.number}',
                    (_evidence(before_record), _evidence(record)),
                ))
            elif detail.number == before.number and before.state != 'released_at_drain':
                findings.append(Finding(
                    'growing_fencing_tokens', scenario, f'task run {run_id}',
                    f'attempt above {before.number} unless released at drain', f'attempt {detail.number} again',
                    (_evidence(before_record), _evidence(record)),
                ))
            elif detail.number > before.number and before.state == 'open':
                findings.append(Finding(
                    'growing_fencing_tokens', scenario, f'task run {run_id}',
                    'the previous attempt ended before the next begins',
                    f'attempt {before.number} is open before attempt {detail.number}',
                    (_evidence(before_record), _evidence(record)),
                ))
            if (
                before.state == 'ended' and before.ended_by == 'RECOVERY'
                and before.end_code in LOSS_END_CODES and detail.worker == before.worker
            ):
                findings.append(Finding(
                    'growing_fencing_tokens', scenario, f'task run {run_id}',
                    'a retry after a recovery loss runs on another worker',
                    f'worker {detail.worker} for attempts {before.number} and {detail.number}',
                    (_evidence(before_record), _evidence(record)),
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
                    (_evidence(record),),
                ))
    for run_id, facts_items in sorted(attempts_by_run.items()):
        findings.extend(_attempt_fact_findings(scenario, run_id, facts_items))
    return findings


def check_growing_fencing_tokens(records: tuple[Record, ...]) -> list[Finding]:
    """Fencing tokens strictly grow per body key; attempts are unique, ordered and do not overlap."""
    findings: list[Finding] = []
    for scenario, items in sorted(_by_scenario(records).items()):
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
                    (_evidence(record),),
                ))
            else:
                accepted[detail.signal] -= 1
        elif isinstance(detail, SignalNotConsumedAtEnd):
            if accepted[detail.signal] <= 0:
                findings.append(Finding(
                    'legal_end_order', scenario, f'workflow run {run_id}',
                    f'left signal {detail.signal} accepted before', 'no earlier acceptance',
                    (_evidence(record),),
                ))
            else:
                accepted[detail.signal] -= 1
    unresolved = {name: count for name, count in accepted.items() if count > 0}
    if unresolved:
        findings.append(Finding(
            'legal_end_order', scenario, f'workflow run {run_id}', 'every accepted signal resolved',
            f'unresolved {unresolved}',
            tuple(_evidence(record) for record in events if isinstance(record.detail, SignalAccepted)),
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
                    (_evidence(end), _evidence(record)),
                ))
    for detail, record in steps:
        if detail.state not in TERMINAL_STEP_STATES:
            findings.append(Finding(
                'legal_end_order', scenario, f'graph run {run_id}',
                f'node {detail.node or detail.step} terminal at the run end',
                f'node state {detail.state}', (_evidence(end), _evidence(record)),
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
            f'{_history_event_name(first)} first', (_evidence(first),),
        ))
    starts = [record for record in events if isinstance(record.detail, RunStarted)]
    if len(starts) != 1:
        findings.append(Finding(
            'legal_end_order', scenario, f'workflow run {run_id}', 'one start event',
            f'{len(starts)} start events', tuple(_evidence(record) for record in starts),
        ))
    ends = [record for record in events if isinstance(record.detail, HistoryRunEnd)]
    if len(ends) > 1:
        findings.append(Finding(
            'legal_end_order', scenario, f'workflow run {run_id}', 'one end event',
            f'{len(ends)} end events', tuple(_evidence(record) for record in ends),
        ))
    if len(ends) == 1:
        end_index = events.index(ends[0])
        late = [record for record in events[end_index + 1:] if _history_event_name(record) not in AFTER_END_EVENTS]
        if late:
            findings.append(Finding(
                'legal_end_order', scenario, f'workflow run {run_id}', 'only end-of-run events after the end',
                f'{len(late)} events after the end',
                tuple([_evidence(ends[0])] + [_evidence(record) for record in late]),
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
    for scenario, items in sorted(_by_scenario(records).items()):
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
                    (_evidence(stop_record), _evidence(record)),
                ))
                seen_steps.add(detail.step)
    return findings


def check_no_steps_after_stop(records: tuple[Record, ...]) -> list[Finding]:
    """After an accepted stop, no recorded call of the run creates a new step."""
    findings: list[Finding] = []
    for scenario, items in sorted(_by_scenario(records).items()):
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
                        (_evidence(before_record), _evidence(record)),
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
                tuple(_evidence(record) for _, record in wake_ups[:4]),
            ))
    return findings


def check_bounded_wake_ups(records: tuple[Record, ...]) -> list[Finding]:
    """Wake-up generations strictly grow and the wake-up count stays bounded by the run's wake causes."""
    findings: list[Finding] = []
    for scenario, items in sorted(_by_scenario(records).items()):
        findings.extend(_check_bounded_wake_ups_scenario(scenario, items))
    return findings


PREDICATES: Final[dict[str, Callable[[tuple[Record, ...]], list[Finding]]]] = {
    'effects_once': check_effects_once,
    'one_end_per_run': check_one_end_per_run,
    'growing_fencing_tokens': check_growing_fencing_tokens,
    'legal_end_order': check_legal_end_order,
    'no_steps_after_stop': check_no_steps_after_stop,
    'bounded_wake_ups': check_bounded_wake_ups,
}


def check_history(records: tuple[Record, ...]) -> CheckReport:
    """Run every predicate over the whole history."""
    findings: list[Finding] = []
    for name in PREDICATE_NAMES:
        findings.extend(PREDICATES[name](records))
    scenarios = len({record.scenario for record in records})
    return CheckReport(tuple(findings), len(records), scenarios)
