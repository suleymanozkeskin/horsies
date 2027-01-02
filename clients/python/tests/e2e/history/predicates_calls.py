"""The predicates of a long run over its calls, its answers and its workers: no accepted run is lost, each unknown answer
resolves one way, each signal is taken once, and the children of a worker end with it.

They read the invokes and the answers of the callers (`long_run.calls`), the sightings of the observers, the engine reads
of every run of the database (the recorder reads every run that the database holds), the body starts of the ledger and
the life of the workers. They run on a long-run history only (`form.long_run_scenarios`); a scenario capture gives them
nothing to check.

The keys of the sends and the labels of the starts are unique to one call in a long run (`c<caller>-<sequence>`), except
that a caller makes the same keyed call again with the same key and input. A repeat belongs to the key of the first call
that it repeats. A body records its key with each start, so the body starts tell which task runs carry a key. The keys of
the steps of a flow are `<label>:<name>`.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Final

from tests.e2e.history.findings import Finding, evidence
from tests.e2e.history.form import (
    AcceptedAnswer,
    BodyStart,
    CallAccepted,
    CallRefused,
    CallUnknown,
    FlowResult,
    Record,
    RefusedAnswer,
    RepeatInvoked,
    RunSeenMissing,
    SendForm,
    SendInvoked,
    SignalAccepted,
    SignalConsumed,
    SignalInvoked,
    SignalNotConsumedAtEnd,
    StartInvoked,
    StepRead,
    UnknownAnswer,
    WaitOutcome,
    WorkerExited,
    WorkerKilled,
    WorkerLeftChildren,
    long_run_scenarios,
)

RUN_ANSWERS: Final[frozenset[AcceptedAnswer]] = frozenset({
    AcceptedAnswer.SENT, AcceptedAnswer.ALREADY_SENT, AcceptedAnswer.STARTED, AcceptedAnswer.ALREADY_STARTED,
})
"""The accepted answers that name a run that the call made or found."""

ALREADY: Final[frozenset[AcceptedAnswer]] = frozenset({AcceptedAnswer.ALREADY_SENT, AcceptedAnswer.ALREADY_STARTED})
"""The accepted answers that name the run of an earlier equal call of the key."""

MADE: Final[frozenset[AcceptedAnswer]] = frozenset({AcceptedAnswer.SENT, AcceptedAnswer.STARTED})
"""The accepted answers that say this call made its run."""

FIRST_CALL_NOT_COMMITTED: Final = 'REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED'
"""The reason code of a repeat whose first call did not commit (`ReasonCode` of the engine)."""

KEYED_UNKNOWN: Final[frozenset[UnknownAnswer]] = frozenset({UnknownAnswer.MAYBE_KEYED_SENT, UnknownAnswer.MAYBE_KEYED_STARTED})
"""The unknown answers of keyed calls: their repeat may name the run of an earlier equal call of the key."""

type Invoke = SendInvoked | StartInvoked | SignalInvoked | RepeatInvoked
type Reply = CallAccepted | CallRefused | CallUnknown


@dataclass(frozen=True, slots=True)
class Calls:
    """The calls of one history: each invoke and each answer by op id, and the engine facts that the predicates join."""

    invokes: dict[int, tuple[Invoke, Record]]
    answers: dict[int, tuple[Reply, Record]]
    repeats_of: dict[int, list[int]]
    """The op ids of the repeats of each op."""
    waits: dict[str, tuple[WaitOutcome, Record]]
    """The last `wait` read of each run of the database."""
    runs_of_key: dict[str, dict[str, Record]]
    """The task runs whose body starts carry each key, each with its first body start."""
    steps_of: dict[str, set[str]]
    """The runs that the steps read of each workflow run links."""
    results: dict[str, tuple[FlowResult, Record]]


def calls_of(items: list[Record]) -> Calls:
    """The calls and the joined engine facts of the records of one scenario."""
    calls = Calls({}, {}, defaultdict(list), {}, defaultdict(dict), defaultdict(set), {})
    for record in items:
        match record.detail:
            case SendInvoked() | StartInvoked() | SignalInvoked() as invoke:
                calls.invokes[invoke.op_id] = (invoke, record)
            case RepeatInvoked(op_id=op_id, repeats_op=first) as invoke:
                calls.invokes[op_id] = (invoke, record)
                calls.repeats_of[first].append(op_id)
            case CallAccepted() | CallRefused() | CallUnknown() as reply:
                calls.answers[reply.op_id] = (reply, record)
            case WaitOutcome(run_id=run_id) as wait:
                calls.waits[run_id] = (wait, record)
            case BodyStart(key=key, task_run_id=str() as run_id):
                calls.runs_of_key[key].setdefault(run_id, record)
            case StepRead(run_id=run_id, linked_run=str() as linked):
                calls.steps_of[run_id].add(linked)
            case FlowResult(run_id=run_id) as result:
                calls.results[run_id] = (result, record)
            case _:
                pass
    return calls


def _root_op(calls: Calls, op_id: int) -> int:
    """The first call that `op_id` repeats (itself when it is no repeat). The chain has at most as many links as invokes."""
    for _ in range(len(calls.invokes) + 1):
        invoke = calls.invokes.get(op_id)
        if invoke is None or not isinstance(invoke[0], RepeatInvoked):
            return op_id
        op_id = invoke[0].repeats_op
    raise AssertionError(f'op {op_id}: a chain of repeats longer than the invokes of the history')


def _key_of(calls: Calls, op_id: int) -> tuple[str, SendForm] | None:
    """The key and form of the call `op_id`, or of the first call that it repeats; None for a signal."""
    invoke = calls.invokes.get(_root_op(calls, op_id))
    match invoke:
        case (SendInvoked(key=key, form=form) | StartInvoked(label=key, form=form), _):
            return key, form
        case _:
            return None


def _scenarios(records: tuple[Record, ...]) -> list[tuple[str, list[Record]]]:
    """The records of each scenario that is a long run, by scenario."""
    long_run = long_run_scenarios(records)
    grouped: dict[str, list[Record]] = defaultdict(list)
    for record in records:
        if record.scenario in long_run:
            grouped[record.scenario].append(record)
    return sorted(grouped.items())


def _accepted_runs(calls: Calls) -> dict[str, Record]:
    """Each run that an answer accepted, with the record that says so: a run answer, an unknown answer whose run the
    database holds, and each run that the steps read of an accepted workflow run links."""
    accepted: dict[str, Record] = {}
    for reply, record in calls.answers.values():
        match reply:
            case CallAccepted(answer=answer, run_id=run_id) if answer in RUN_ANSWERS:
                accepted.setdefault(run_id, record)
            case CallUnknown(answer=answer, run_id=run_id) if answer is not UnknownAnswer.MAYBE_SIGNALED:
                if run_id in calls.waits:
                    accepted.setdefault(run_id, record)
            case _:
                pass
    for workflow_run in tuple(accepted):
        for linked in calls.steps_of.get(workflow_run, set()):
            accepted.setdefault(linked, accepted[workflow_run])
    return accepted


def check_no_accepted_run_lost(records: tuple[Record, ...]) -> list[Finding]:
    """Each run that a call accepted is in the database, has ended once the run settled, and is found by every read of
    an observer (an observer reads only runs whose accepting answer it has)."""
    findings: list[Finding] = []
    for scenario, items in _scenarios(records):
        calls = calls_of(items)
        accepted = _accepted_runs(calls)
        for run_id, record in sorted(accepted.items()):
            wait = calls.waits.get(run_id)
            if wait is None:
                findings.append(Finding(
                    'no_accepted_run_lost', scenario, f'run {run_id}', 'the accepted run in the database', 'no such run',
                    (evidence(record),),
                ))
            elif not wait[0].ended:
                findings.append(Finding(
                    'no_accepted_run_lost', scenario, f'run {run_id}', 'an end after the settle',
                    f'open: {wait[0].outcome_class} {wait[0].reason_code}', (evidence(record), evidence(wait[1])),
                ))
        for missing in items:
            if isinstance(missing.detail, RunSeenMissing) and missing.detail.run_id in accepted:
                findings.append(Finding(
                    'no_accepted_run_lost', scenario, f'run {missing.detail.run_id}', 'an accepted run that every read finds',
                    f'a read found no run: {missing.detail.reason_code}',
                    (evidence(accepted[missing.detail.run_id]), evidence(missing)),
                ))
    return findings


def _repeat_resolutions(calls: Calls, op_id: int) -> list[tuple[bool, Record]]:
    """Each repeat of the op that resolved it: (committed, the answer record). A repeat that failed for another reason,
    or that is unknown again, resolves nothing."""
    resolved: list[tuple[bool, Record]] = []
    for repeat in calls.repeats_of.get(op_id, []):
        reply = calls.answers.get(repeat)
        match reply:
            case (CallAccepted(), record):
                resolved.append((True, record))
            case (CallRefused(reason_code=code), record) if code == FIRST_CALL_NOT_COMMITTED:
                resolved.append((False, record))
            case _:
                pass
    return resolved


def _runs_named_by_others(calls: Calls, op_id: int) -> set[str]:
    """The runs that the answers of the other calls of the key of `op_id` name (accepted or unknown); the repeats of
    `op_id` are not other calls."""
    key = _key_of(calls, op_id)
    if key is None:
        return set()
    named: set[str] = set()
    for other, (reply, _record) in calls.answers.items():
        if _root_op(calls, other) != op_id and _key_of(calls, other) == key and isinstance(reply, CallAccepted | CallUnknown):
            named.add(reply.run_id)
    return named


def _unknown_findings(scenario: str, calls: Calls, unknown: CallUnknown, record: Record) -> list[Finding]:
    """One unknown answer: its repeats name its run (or, for a keyed call, the run of another call of its key), the run
    they name is in the database, and the repeats and the database agree on whether the first call committed."""
    findings: list[Finding] = []
    resolutions = _repeat_resolutions(calls, unknown.op_id)
    signal = unknown.answer is UnknownAnswer.MAYBE_SIGNALED
    others: set[str] = _runs_named_by_others(calls, unknown.op_id) if unknown.answer in KEYED_UNKNOWN else set()
    for committed, answer in resolutions:
        reply = answer.detail
        if not committed or signal or not isinstance(reply, CallAccepted):
            continue
        if reply.run_id != unknown.run_id and not (reply.answer in ALREADY and reply.run_id in others):
            findings.append(Finding(
                'maybe_resolved_one_way', scenario, f'op {unknown.op_id}', f'the repeat names run {unknown.run_id}',
                f'the repeat names run {reply.run_id}', (evidence(record), evidence(answer)),
            ))
        if reply.run_id not in calls.waits:
            findings.append(Finding(
                'maybe_resolved_one_way', scenario, f'op {unknown.op_id}', f'run {reply.run_id} of the repeat in the database',
                'no such run', (evidence(record), evidence(answer)),
            ))
    ways = {committed for committed, _ in resolutions}
    if not signal and not all(ways) and unknown.run_id in calls.waits:
        ways.add(True)
    if len(ways) > 1:
        held = 'holds' if unknown.run_id in calls.waits else 'does not hold'
        findings.append(Finding(
            'maybe_resolved_one_way', scenario, f'op {unknown.op_id}', 'one resolution of the unknown answer',
            f'committed and not committed; the database {held} run {unknown.run_id}',
            (evidence(record), *(evidence(answer) for _, answer in resolutions)),
        ))
    return findings


def _second_run_findings(scenario: str, calls: Calls) -> list[Finding]:
    """One key names one task run: a send's key, and each step key of a flow."""
    findings: list[Finding] = []
    for key, runs in sorted(calls.runs_of_key.items()):
        if len(runs) > 1:
            findings.append(Finding(
                'maybe_resolved_one_way', scenario, f'key {key}', 'one task run for one key',
                f'task runs {sorted(runs)}', tuple(evidence(record) for _run, record in sorted(runs.items())),
            ))
    return findings


@dataclass(frozen=True, slots=True)
class KeyCall:
    """One answered call of a key: a call, or a repeat of the first call of the key."""

    op_id: int
    repeat: bool
    reply: Reply
    record: Record


def _calls_by_key(calls: Calls) -> dict[tuple[str, SendForm], list[KeyCall]]:
    """The answered calls of each key, in op order; a repeat is under the key of the call that it repeats."""
    grouped: dict[tuple[str, SendForm], list[KeyCall]] = defaultdict(list)
    for op_id in sorted(calls.answers):
        key = _key_of(calls, op_id)
        invoke = calls.invokes.get(op_id)
        if key is not None and invoke is not None:
            reply, record = calls.answers[op_id]
            grouped[key].append(KeyCall(op_id, isinstance(invoke[0], RepeatInvoked), reply, record))
    return grouped


def _key_call_finding(
    scenario: str, calls: Calls, key: str, form: SendForm, call: KeyCall, others: list[KeyCall], before: tuple[set[str], bool],
) -> Finding | None:
    """The finding of one call of a key, or None. `before`: the runs that the earlier calls of the key named, and whether
    one of them was accepted with a run."""
    named_before, accepted_before = before
    match call.reply:
        case CallRefused(answer=RefusedAnswer.KEY_CONFLICT):
            return Finding(
                'maybe_resolved_one_way', scenario, f'key {key}', 'the run of the key for an equal keyed call',
                'KeyConflict: every call of a key in a long run has the same input', (evidence(call.record),),
            )
        case CallRefused(answer=RefusedAnswer.NOT_SENT | RefusedAnswer.NOT_STARTED) if not call.repeat:
            wrote = any(isinstance(other.reply, CallAccepted | CallUnknown) for other in others if other.op_id != call.op_id)
            if calls.runs_of_key.get(key) and not wrote:
                return Finding(
                    'maybe_resolved_one_way', scenario, f'key {key}', 'no run for a refused call',
                    f'task runs {sorted(calls.runs_of_key[key])}', (evidence(call.record),),
                )
        case CallAccepted(answer=answer, run_id=run_id) if answer in ALREADY:
            if form is SendForm.UNKEYED or run_id not in named_before:
                return Finding(
                    'maybe_resolved_one_way', scenario, f'key {key}', f'{answer.value} naming a run of an earlier call of the key',
                    f'{answer.value} {run_id}; the earlier calls named {sorted(named_before)}', (evidence(call.record),),
                )
        case CallAccepted(answer=answer) if answer in MADE and accepted_before and not call.repeat and form is SendForm.KEYED:
            return Finding(
                'maybe_resolved_one_way', scenario, f'key {key}', 'Already* for a call after an accepted call of the key',
                f'{answer.value}: the call made a run', (evidence(call.record),),
            )
        case _:
            pass
    return None


def _key_findings(scenario: str, calls: Calls, key: str, form: SendForm, key_calls: list[KeyCall]) -> list[Finding]:
    """The calls of one key: no `KeyConflict`; a refused call made no run; an `Already*` answer names a run that an
    earlier call of the key named; a call after an accepted call of a keyed key answers `Already*` (it replays, it does
    not make); a keyed key has one run."""
    findings: list[Finding] = []
    named_before: set[str] = set()
    accepted_before = False
    for call in key_calls:
        found = _key_call_finding(scenario, calls, key, form, call, key_calls, (named_before, accepted_before))
        if found is not None:
            findings.append(found)
        if isinstance(call.reply, CallAccepted | CallUnknown):
            named_before.add(call.reply.run_id)
        accepted_before = accepted_before or (isinstance(call.reply, CallAccepted) and call.reply.answer in RUN_ANSWERS)
    findings.extend(_one_run_of_key(scenario, calls, key, form, key_calls))
    return findings


def _one_run_of_key(scenario: str, calls: Calls, key: str, form: SendForm, key_calls: list[KeyCall]) -> list[Finding]:
    """A keyed key has one run: the accepted answers of its calls name one run, and the database holds at most one of the
    runs that its answers name."""
    if form is SendForm.UNKEYED:
        return []
    accepted = {call.reply.run_id for call in key_calls if isinstance(call.reply, CallAccepted) and call.reply.answer in RUN_ANSWERS}
    named = {call.reply.run_id for call in key_calls if isinstance(call.reply, CallAccepted | CallUnknown)}
    held = {run_id for run_id in named if run_id in calls.waits}
    if len(accepted) <= 1 and len(held) <= 1:
        return []
    return [Finding(
        'maybe_resolved_one_way', scenario, f'key {key}', 'one run for one keyed key',
        f'accepted answers name {sorted(accepted)}; the database holds {sorted(held)}',
        tuple(evidence(call.record) for call in key_calls),
    )]


def _unaccounted_findings(scenario: str, calls: Calls) -> list[Finding]:
    """Each run of the database is named by an answer or linked by the steps read of a workflow run: a run that nothing
    names is a second run of a call, or the run of a call that said it wrote nothing."""
    named = {reply.run_id for reply, _ in calls.answers.values() if isinstance(reply, CallAccepted | CallUnknown)}
    linked = {run for runs in calls.steps_of.values() for run in runs}
    findings: list[Finding] = []
    for run_id in sorted(set(calls.waits) - named - linked):
        wait, record = calls.waits[run_id]
        kind = f'{wait.run_kind} run'
        findings.append(Finding(
            'maybe_resolved_one_way', scenario, f'run {run_id}', f'a {kind} that a call made', f'a {kind} that no answer names',
            (evidence(record),),
        ))
    return findings


def check_maybe_resolved_one_way(records: tuple[Record, ...]) -> list[Finding]:
    """Each unknown answer resolves one way, and each call makes at most one run."""
    findings: list[Finding] = []
    for scenario, items in _scenarios(records):
        calls = calls_of(items)
        for reply, record in sorted(calls.answers.values(), key=lambda pair: pair[0].op_id):
            if isinstance(reply, CallUnknown):
                findings.extend(_unknown_findings(scenario, calls, reply, record))
        findings.extend(_second_run_findings(scenario, calls))
        for (key, form), key_calls in sorted(_calls_by_key(calls).items(), key=lambda pair: pair[0][0]):
            findings.extend(_key_findings(scenario, calls, key, form, key_calls))
        findings.extend(_unaccounted_findings(scenario, calls))
    return findings


@dataclass(frozen=True, slots=True)
class SignalsOfRun:
    """The signal calls to one run, split by what their answers say, and the signal events of its history."""

    committed: dict[str, Record]
    """By signal id: `Signaled`, or unknown and then accepted by a repeat."""
    unknown: dict[str, Record]
    """By signal id: unknown, and no repeat said whether it committed."""
    refused: dict[str, Record]
    """By signal id: `NotSignaled`, or unknown and then refused by a repeat as not committed."""
    events: list[Record]
    """The `SignalAccepted`, `SignalConsumed` and `SignalNotConsumedAtEnd` events of the run, in history order."""


def _signal_call(signals: SignalsOfRun, calls: Calls, op_id: int, signal_id: str) -> None:
    """Puts the answer of the signal call `op_id` in the group that it says."""
    reply, record = calls.answers[op_id]
    match reply:
        case CallAccepted():
            signals.committed[signal_id] = record
        case CallRefused():
            signals.refused[signal_id] = record
        case CallUnknown():
            resolutions = _repeat_resolutions(calls, op_id)
            committed = [answer for done, answer in resolutions if done]
            if committed:
                signals.committed[signal_id] = committed[0]
            elif resolutions:
                signals.refused[signal_id] = resolutions[0][1]
            else:
                signals.unknown[signal_id] = record


def _signals_of(calls: Calls, items: list[Record]) -> dict[str, SignalsOfRun]:
    """Every run that a signal call names, that has a flow value, or that has a signal event."""
    runs: dict[str, SignalsOfRun] = defaultdict(lambda: SignalsOfRun({}, {}, {}, []))
    for run_id in calls.results:
        _ = runs[run_id]
    for record in items:
        if isinstance(record.detail, SignalAccepted | SignalConsumed | SignalNotConsumedAtEnd):
            runs[record.detail.run_id].events.append(record)
    for op_id, (invoke, _record) in calls.invokes.items():
        if isinstance(invoke, SignalInvoked) and op_id in calls.answers:
            _signal_call(runs[invoke.run_id], calls, op_id, invoke.signal_id)
    return runs


def _consumed_findings(scenario: str, signals: SignalsOfRun, result: tuple[FlowResult, Record]) -> list[Finding]:
    """The signals that a completed flow took: each once, and each one that a call may have written."""
    findings: list[Finding] = []
    consumed = result[0].signals_consumed
    for signal_id in sorted({signal for signal in consumed if consumed.count(signal) > 1}):
        findings.append(Finding(
            'signals_once', scenario, f'signal {signal_id}', 'taken once', f'taken {consumed.count(signal_id)} times',
            (evidence(result[1]),),
        ))
    for signal_id in sorted(set(consumed)):
        if signal_id in signals.refused or signal_id not in (signals.committed | signals.unknown):
            cause = signals.refused.get(signal_id)
            findings.append(Finding(
                'signals_once', scenario, f'signal {signal_id}', 'a signal that a call may have written',
                'refused' if cause is not None else 'no call', (evidence(result[1]), *(() if cause is None else (evidence(cause),))),
            ))
    return findings


def _count_findings(scenario: str, run_id: str, signals: SignalsOfRun, result: tuple[FlowResult, Record] | None) -> list[Finding]:
    """The accepted signals of a run in its history: at least the committed ones, at most the committed and unknown ones.
    A completed flow took as many as its history consumed, took or left each accepted one, and took or left each
    committed one."""
    accepted = sum(1 for record in signals.events if isinstance(record.detail, SignalAccepted) and record.detail.delivery != 'DUPLICATE')
    consumed_events = sum(1 for record in signals.events if isinstance(record.detail, SignalConsumed))
    left = sum(1 for record in signals.events if isinstance(record.detail, SignalNotConsumedAtEnd))
    calls_evidence = tuple(evidence(record) for record in (*signals.committed.values(), *signals.unknown.values(), *signals.refused.values()))
    events_evidence = tuple(evidence(record) for record in signals.events)
    findings: list[Finding] = []
    low, high = len(signals.committed), len(signals.committed) + len(signals.unknown)
    if not low <= accepted <= high:
        findings.append(Finding(
            'signals_once', scenario, f'run {run_id}', f'between {low} and {high} accepted signals', f'{accepted} accepted',
            calls_evidence + events_evidence,
        ))
    if result is None:
        return findings
    taken = result[0].signals_consumed
    if len(taken) != consumed_events or len(taken) + left != accepted:
        findings.append(Finding(
            'signals_once', scenario, f'run {run_id}', f'{consumed_events} taken, and taken plus {left} left = {accepted} accepted',
            f'the flow took {len(taken)}', (evidence(result[1]), *events_evidence),
        ))
    missing = set(signals.committed) - set(taken)
    if len(missing) > left:
        findings.append(Finding(
            'signals_once', scenario, f'run {run_id}', f'each committed signal taken, or left ({left} left)',
            f'{len(missing)} committed signals not taken: {sorted(missing)}', (evidence(result[1]), *calls_evidence),
        ))
    return findings


def check_signals_once(records: tuple[Record, ...]) -> list[Finding]:
    """Each committed signal is taken once or left at the end; a refused signal is never taken; the counts of the history
    and of the flow agree."""
    findings: list[Finding] = []
    for scenario, items in _scenarios(records):
        calls = calls_of(items)
        for run_id, signals in sorted(_signals_of(calls, items).items()):
            result = calls.results.get(run_id)
            if result is not None:
                findings.extend(_consumed_findings(scenario, signals, result))
            findings.extend(_count_findings(scenario, run_id, signals, result))
    return findings


def check_children_end_with_worker(records: tuple[Record, ...]) -> list[Finding]:
    """No child process of a worker runs on after the worker ended: the harness found none (`WorkerLeftChildren`)."""
    findings: list[Finding] = []
    for scenario, items in _scenarios(records):
        for record in items:
            if isinstance(record.detail, WorkerLeftChildren):
                findings.append(Finding(
                    'children_end_with_worker', scenario, f'worker {record.detail.name}', 'no child process after the worker ended',
                    f'child processes {list(record.detail.pids)} still ran', (evidence(record),),
                ))
    return findings


def subjects_of_calls(records: tuple[Record, ...]) -> dict[str, int]:
    """How many subjects each predicate of this module checks: accepted runs, answered calls, runs with signals, workers
    that ended."""
    counts = {'no_accepted_run_lost': 0, 'maybe_resolved_one_way': 0, 'signals_once': 0, 'children_end_with_worker': 0}
    for _scenario, items in _scenarios(records):
        calls = calls_of(items)
        counts['no_accepted_run_lost'] += len(_accepted_runs(calls))
        counts['maybe_resolved_one_way'] += len(calls.answers)
        counts['signals_once'] += len(_signals_of(calls, items))
        counts['children_end_with_worker'] += sum(1 for record in items if isinstance(record.detail, WorkerKilled | WorkerExited))
    return counts
