"""The predicates over the calls of a long run and their answers: no accepted run is lost, each unknown answer resolves
one way, and each signal is taken once.

They read the invokes and the answers of the callers (`long_run.calls`), the engine reads of every run of the database
(`engine_read.*`: the recorder reads every run that the database holds) and the body starts of the ledger. A history with
no record of a long run (a scenario capture) gives them nothing to check.

The keys of the sends and the labels of the starts are unique in a long run (`<caller>-<sequence>`), and a body records
its key with each start. So the body starts tell which task runs carry a key: a key of one call in two task runs is a
second run. The keys of the steps of a flow are `<label>:<name>`.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Final

from tests.e2e.history.findings import Finding, evidence
from tests.e2e.history.form import (
    LONG_RUN_SOURCES,
    AcceptedAnswer,
    BodyStart,
    CallAccepted,
    CallRefused,
    CallUnknown,
    FlowResult,
    Record,
    RefusedAnswer,
    RepeatInvoked,
    RunForm,
    SendForm,
    SendInvoked,
    SignalAccepted,
    SignalInvoked,
    SignalNotConsumedAtEnd,
    StartInvoked,
    StepRead,
    UnknownAnswer,
    WaitOutcome,
)

RUN_ANSWERS: Final[frozenset[AcceptedAnswer]] = frozenset({
    AcceptedAnswer.SENT, AcceptedAnswer.ALREADY_SENT, AcceptedAnswer.STARTED, AcceptedAnswer.ALREADY_STARTED,
})
"""The accepted answers that name a run that the call made or found."""

FIRST_CALL_NOT_COMMITTED: Final = 'REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED'
"""The reason code of a repeat whose first call did not commit (`ReasonCode` of the engine)."""

KEYED_UNKNOWN: Final[frozenset[UnknownAnswer]] = frozenset({UnknownAnswer.MAYBE_KEYED_SENT, UnknownAnswer.MAYBE_KEYED_STARTED})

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
    workflow_runs: set[str]
    steps_of: dict[str, set[str]]
    """The runs that the steps read of each workflow run links."""
    results: dict[str, tuple[FlowResult, Record]]


def _invoke_or_reply(record: Record, invokes: dict[int, tuple[Invoke, Record]], answers: dict[int, tuple[Reply, Record]]) -> None:
    match record.detail:
        case SendInvoked() | StartInvoked() | SignalInvoked() | RepeatInvoked() as invoke:
            invokes[invoke.op_id] = (invoke, record)
        case CallAccepted() | CallRefused() | CallUnknown() as reply:
            answers[reply.op_id] = (reply, record)
        case _:
            pass


def calls_of(items: list[Record]) -> Calls:
    """The calls and the joined engine facts of the records of one scenario."""
    invokes: dict[int, tuple[Invoke, Record]] = {}
    answers: dict[int, tuple[Reply, Record]] = {}
    calls = Calls(invokes, answers, defaultdict(list), {}, defaultdict(dict), set(), defaultdict(set), {})
    for record in items:
        _invoke_or_reply(record, invokes, answers)
        match record.detail:
            case RepeatInvoked(op_id=op_id, repeats_op=first):
                calls.repeats_of[first].append(op_id)
            case WaitOutcome(run_id=run_id) as wait:
                calls.waits[run_id] = (wait, record)
            case BodyStart(key=key, task_run_id=str() as run_id):
                calls.runs_of_key[key].setdefault(run_id, record)
            case RunForm(run_id=run_id):
                calls.workflow_runs.add(run_id)
            case StepRead(run_id=run_id, linked_run=str() as linked):
                calls.steps_of[run_id].add(linked)
            case FlowResult(run_id=run_id) as result:
                calls.results[run_id] = (result, record)
            case _:
                pass
    return calls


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
    """Each run that a call accepted is in the database and has ended once the run settled."""
    findings: list[Finding] = []
    for scenario, items in _scenarios_with_calls(records):
        calls = calls_of(items)
        for run_id, record in sorted(_accepted_runs(calls).items()):
            wait = calls.waits.get(run_id)
            if wait is None:
                findings.append(Finding(
                    'no_accepted_run_lost', scenario, f'run {run_id}', 'the accepted run in the database',
                    'no such run', (evidence(record),),
                ))
            elif not wait[0].ended:
                findings.append(Finding(
                    'no_accepted_run_lost', scenario, f'run {run_id}', 'an end after the settle',
                    f'open: {wait[0].outcome_class} {wait[0].reason_code}', (evidence(record), evidence(wait[1])),
                ))
    return findings


def _scenarios_with_calls(records: tuple[Record, ...]) -> list[tuple[str, list[Record]]]:
    """The records of each scenario that is a long run (it holds a record of a `long_run.*` source), by scenario."""
    grouped: dict[str, list[Record]] = defaultdict(list)
    for record in records:
        grouped[record.scenario].append(record)
    return [
        (scenario, items) for scenario, items in sorted(grouped.items())
        if any(record.source in LONG_RUN_SOURCES for record in items)
    ]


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


def _unknown_findings(scenario: str, calls: Calls, unknown: CallUnknown, record: Record) -> list[Finding]:
    """One unknown answer: its repeats name its run, and they agree with each other and with the database."""
    findings: list[Finding] = []
    resolutions = _repeat_resolutions(calls, unknown.op_id)
    for committed, answer in resolutions:
        reply = answer.detail
        if committed and isinstance(reply, CallAccepted) and reply.run_id != unknown.run_id \
                and unknown.answer is not UnknownAnswer.MAYBE_SIGNALED:
            findings.append(Finding(
                'maybe_resolved_one_way', scenario, f'op {unknown.op_id}', f'the repeat names run {unknown.run_id}',
                f'the repeat names run {reply.run_id}', (evidence(record), evidence(answer)),
            ))
    ways = {committed for committed, _ in resolutions}
    if unknown.answer is not UnknownAnswer.MAYBE_SIGNALED:
        ways |= {unknown.run_id in calls.waits} if resolutions else set()
    if len(ways) > 1:
        held = 'holds' if unknown.run_id in calls.waits else 'does not hold'
        findings.append(Finding(
            'maybe_resolved_one_way', scenario, f'op {unknown.op_id}', 'one resolution of the unknown answer',
            f'committed and not committed; the database {held} run {unknown.run_id}',
            (evidence(record), *(evidence(answer) for _, answer in resolutions)),
        ))
    return findings


def _key_of(invoke: Invoke) -> tuple[str, SendForm] | None:
    match invoke:
        case SendInvoked(key=key, form=form) | StartInvoked(label=key, form=form):
            return key, form
        case SignalInvoked() | RepeatInvoked():
            return None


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


def _refused_call_findings(scenario: str, calls: Calls) -> list[Finding]:
    """A refused call wrote nothing: no task run carries its key, unless another call of that key was accepted or is
    unknown; an `AlreadySent` or `AlreadyStarted` names a run of an earlier call of its key; an equal keyed call never
    meets `KeyConflict` (the calls of one key in a long run carry one input)."""
    findings: list[Finding] = []
    answered: dict[str, list[tuple[Reply, Record]]] = defaultdict(list)
    for op_id, (invoke, _record) in sorted(calls.invokes.items()):
        named = _key_of(invoke)
        if named is not None and op_id in calls.answers:
            answered[named[0]].append(calls.answers[op_id])
    for key, replies in sorted(answered.items()):
        wrote = [record for reply, record in replies if not isinstance(reply, CallRefused)]
        for position, (reply, record) in enumerate(replies):
            if isinstance(reply, CallRefused) and reply.answer is RefusedAnswer.KEY_CONFLICT:
                findings.append(Finding(
                    'maybe_resolved_one_way', scenario, f'key {key}', 'the run of the key for an equal keyed call',
                    'KeyConflict: every call of a key in a long run has the same input', (evidence(record),),
                ))
            if isinstance(reply, CallRefused) and reply.answer is RefusedAnswer.NOT_SENT \
                    and calls.runs_of_key.get(key) and not wrote:
                findings.append(Finding(
                    'maybe_resolved_one_way', scenario, f'key {key}', 'no run for a refused send',
                    f'task runs {sorted(calls.runs_of_key[key])}', (evidence(record),),
                ))
            earlier = [item for item in replies[:position] if not isinstance(item[0], CallRefused)]
            if isinstance(reply, CallAccepted) and reply.answer in (AcceptedAnswer.ALREADY_SENT, AcceptedAnswer.ALREADY_STARTED) \
                    and not earlier:
                findings.append(Finding(
                    'maybe_resolved_one_way', scenario, f'key {key}', 'an earlier call of the key for an Already answer',
                    f'{reply.answer.value} with no earlier call', (evidence(record),),
                ))
    return findings


def _unaccounted_findings(scenario: str, calls: Calls) -> list[Finding]:
    """Each run of the database is named by an answer or linked by the steps read of a workflow run: a run that nothing
    names is a second run of a call, or the run of a call that said it wrote nothing."""
    named = {reply.run_id for reply, _ in calls.answers.values() if isinstance(reply, CallAccepted | CallUnknown)}
    linked = {run for runs in calls.steps_of.values() for run in runs}
    findings: list[Finding] = []
    for run_id in sorted(set(calls.waits) - named - linked):
        kind = 'workflow run' if run_id in calls.workflow_runs else 'task run'
        findings.append(Finding(
            'maybe_resolved_one_way', scenario, f'run {run_id}', f'a {kind} that a call made',
            f'a {kind} that no answer names', (evidence(calls.waits[run_id][1]),),
        ))
    return findings


def check_maybe_resolved_one_way(records: tuple[Record, ...]) -> list[Finding]:
    """Each unknown answer resolves one way, and each call makes at most one run."""
    findings: list[Finding] = []
    for scenario, items in _scenarios_with_calls(records):
        calls = calls_of(items)
        for reply, record in sorted(calls.answers.values(), key=lambda pair: pair[0].op_id):
            if isinstance(reply, CallUnknown):
                findings.extend(_unknown_findings(scenario, calls, reply, record))
        findings.extend(_second_run_findings(scenario, calls))
        findings.extend(_refused_call_findings(scenario, calls))
        findings.extend(_unaccounted_findings(scenario, calls))
    return findings


@dataclass(frozen=True, slots=True)
class SignalsOfRun:
    """The signal calls to one run, split by what their answers say."""

    committed: dict[str, Record]
    """By signal id: `Signaled`, or unknown and then accepted by a repeat."""
    unknown: dict[str, Record]
    """By signal id: unknown, and no repeat said whether it committed."""
    refused: dict[str, Record]
    """By signal id: `NotSignaled`, or unknown and then refused by a repeat as not committed."""


def _signals_of(calls: Calls) -> dict[str, SignalsOfRun]:
    runs: dict[str, SignalsOfRun] = defaultdict(lambda: SignalsOfRun({}, {}, {}))
    for op_id, (invoke, _record) in calls.invokes.items():
        if not isinstance(invoke, SignalInvoked) or op_id not in calls.answers:
            continue
        reply, record = calls.answers[op_id]
        signals = runs[invoke.run_id]
        match reply:
            case CallAccepted():
                signals.committed[invoke.signal_id] = record
            case CallRefused():
                signals.refused[invoke.signal_id] = record
            case CallUnknown():
                resolutions = _repeat_resolutions(calls, op_id)
                if any(committed for committed, _ in resolutions):
                    signals.committed[invoke.signal_id] = resolutions[0][1]
                elif resolutions:
                    signals.refused[invoke.signal_id] = resolutions[0][1]
                else:
                    signals.unknown[invoke.signal_id] = record
    return runs


def _consumed_findings(scenario: str, signals: SignalsOfRun, result: tuple[FlowResult, Record]) -> list[Finding]:
    """The signals that a completed flow took: each once, each one that a call may have written, and each committed
    one taken or left at the end."""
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


def _left_findings(scenario: str, run_id: str, signals: SignalsOfRun, items: list[Record], calls: Calls) -> list[Finding]:
    """The accepted signals of a run in its history: at least the committed ones, at most the committed and unknown
    ones; a completed flow took each committed signal or left it at its end."""
    accepted = sum(
        1 for record in items
        if isinstance(record.detail, SignalAccepted) and record.detail.run_id == run_id and record.detail.delivery != 'DUPLICATE'
    )
    left = sum(1 for record in items if isinstance(record.detail, SignalNotConsumedAtEnd) and record.detail.run_id == run_id)
    findings: list[Finding] = []
    low, high = len(signals.committed), len(signals.committed) + len(signals.unknown)
    if not low <= accepted <= high:
        findings.append(Finding(
            'signals_once', scenario, f'run {run_id}', f'between {low} and {high} accepted signals',
            f'{accepted} accepted', tuple(evidence(record) for record in (*signals.committed.values(), *signals.refused.values())),
        ))
    result = calls.results.get(run_id)
    if result is not None:
        missing = set(signals.committed) - set(result[0].signals_consumed)
        if len(missing) > left:
            findings.append(Finding(
                'signals_once', scenario, f'run {run_id}', f'each committed signal taken, or left ({left} left)',
                f'{len(missing)} committed signals not taken: {sorted(missing)}', (evidence(result[1]),),
            ))
    return findings


def check_signals_once(records: tuple[Record, ...]) -> list[Finding]:
    """Each committed signal is taken once or left at the end; a refused signal is never taken."""
    findings: list[Finding] = []
    for scenario, items in _scenarios_with_calls(records):
        calls = calls_of(items)
        for run_id, signals in sorted(_signals_of(calls).items()):
            result = calls.results.get(run_id)
            if result is not None:
                findings.extend(_consumed_findings(scenario, signals, result))
            findings.extend(_left_findings(scenario, run_id, signals, items, calls))
    return findings


def subjects_of_calls(records: tuple[Record, ...]) -> dict[str, int]:
    """How many subjects each predicate of this module checks: accepted runs, answered calls, signal calls."""
    counts = {'no_accepted_run_lost': 0, 'maybe_resolved_one_way': 0, 'signals_once': 0}
    for _scenario, items in _scenarios_with_calls(records):
        calls = calls_of(items)
        counts['no_accepted_run_lost'] += len(_accepted_runs(calls))
        counts['maybe_resolved_one_way'] += len(calls.answers)
        counts['signals_once'] += sum(1 for invoke, _ in calls.invokes.values() if isinstance(invoke, SignalInvoked))
    return counts
