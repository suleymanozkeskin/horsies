# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The checker of the generated programs (design 4): the invariants over `(case, observation, expectation)`.

Every invariant is a pure function of its three inputs. None reads a database, a clock or the product. `judge` is the one
entry that a runner calls: it reads the engine's picks from the observation (`choices.choices_of`), asks the model
(`model.expect`) and runs every invariant. `check` runs the invariants when the expectation is already known.

The report lists every broken invariant in the order of design 4; the first one is the headline. It carries the case text
(the canonical JSON, enough to rerun the case), the smallest window in which the first broken invariant can have broken,
and the assumptions and picks of the model.

Invariants that the observation of package 4 cannot show are named in `UNCHECKED_INVARIANTS` with the surface that they
need; a report never calls them green.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Final, Literal, TypeAlias, cast, get_args

from tests.e2e.generated.case import Case, Durable, Record, RunChild, RunStep, SendSignal, canonical_json
from tests.e2e.generated.choices import choices_of, entries_of
from tests.e2e.generated.model import (
    CRASHED_ITS_CHILD_PROCESS,
    LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
    LOST_WITH_SHARED_CHILD_PROCESS,
    LOST_WITH_WORKER,
    ChoiceRefused,
    ChoicePoint,
    EndCancelled,
    Expectation,
    WAKE_UP_LOSS_POINTS,
    NeverQuarantined,
    PickChoice,
    PublishedAnyPrefix,
    PublishedLatest,
    PublishedNone,
    QuarantinedByRaisedBody,
    QuarantineExpectation,
    RunExpectation,
    ViewCancelled,
    end_json,
    expect,
    loss_code_of_crash_point,
    loss_codes_of_mode,
    view_json,
)
from tests.e2e.generated.validate import durable_bodies, iter_runs
from tests.e2e.generated.views import JsonObject

InvariantName = Literal[
    'engine_clean',
    'faults_fired',
    'model_end',
    'outcome_everywhere',
    'effects_once',
    'bodies_bounded',
    'history_matches_effects',
    'history_consistent',
    'replay_stable_reads',
    'signals_once',
    'choice_allowed',
    'wake_ups_bounded',
    'no_stuck_run',
    'crash_traceable',
    'lineage',
]

CHECKED_INVARIANTS: Final[tuple[InvariantName, ...]] = get_args(InvariantName)
"""The invariants that run, in the order of design 4 (the report order)."""

UNCHECKED_INVARIANTS: Final[dict[str, str]] = {
    'no_overlap': 'needs the fencing token of each attempt; the observation does not carry it',
    'causal_order': 'needs the time of each effect and each start; the observation keeps no time',
}
"""Invariants of design 4 that the observation cannot show yet, with the missing surface."""

PROCESS_LOSS_CODES: Final[frozenset[str]] = frozenset(
    {LOST_WITH_WORKER, CRASHED_ITS_CHILD_PROCESS, LOST_WITH_SHARED_CHILD_PROCESS, LOST_WHEN_REUSED_CHILD_PROCESS_DIED}
)
"""The end codes of an attempt that a process loss ended (the codes that `model.loss_code_of_crash_point` gives)."""

CHILD_DEATH_CODES: Final[frozenset[str]] = frozenset({CRASHED_ITS_CHILD_PROCESS, LOST_WHEN_REUSED_CHILD_PROCESS_DIED})
"""The codes of an attempt whose child process died in its body: a fresh child is blamed, a reused one is not (model docstring)."""

LOST_END_TEXT: Final[str] = 'ended_by_engine'
"""The `end` word of an attempt that the engine ended (a loss, a raise, a cancel): the observation's `_attempt_json`."""

CANCELLED_END_TEXT: Final[str] = 'cancelled'
"""The `end` word of an attempt that a stop request reached (`observe._attempt_json`)."""

CRASH_AT_BODY_POINT: Final[str] = 'CHILD_PROCESS_DIES_IN_BODY'
"""The point whose firing the driver cannot see; the attempts show it."""

EXTRA_START_POINTS: Final[tuple[str, ...]] = ('BEFORE_END_COMMIT', CRASH_AT_BODY_POINT)
"""A fired fault at one of these points loses an attempt whose body ran to its end, so it allows one extra body start of its
step. A live worker kills the child of `CHILD_PROCESS_DIES_IN_BODY` before the effect; the allowance is a bound there."""

EXTRA_DATABASE_START_POINT: Final[str] = 'BEFORE_DATABASE_STEP_COMMIT'
"""Design 3.5: a fired fault at this point allows one extra database-step start."""

UNSTARTED_ATTEMPT_POINT: Final[str] = 'AFTER_BEGIN_COMMIT'
"""Design 3.5: a fired fault at this point loses one attempt whose body never ran. A live child that dies can do the same."""

WAKE_UP_FACTOR: Final[int] = 2
"""Design 4 `wake_ups_bounded`: wake-ups of a run are at most twice the model's wake causes."""

AFTER_END_EVENTS: Final[frozenset[str]] = frozenset(
    {'WakeUpEnded', 'ChildStepKeptRunning', 'SignalNotConsumedAtEnd', 'DuplicateInboxItemDropped'}
)
"""The history events that may follow the end event of a run (design 4 `history_consistent`: only end-of-run events)."""

Eventish: TypeAlias = 'dict[str, Any]'  # SAFETY: an event of the observation is a JSON object: text keys, values of any JSON type


@dataclass(frozen=True, slots=True)
class Finding:
    """One broken invariant at one subject. `window` is the smallest window in which it can have broken, if the model knows."""

    invariant: InvariantName
    subject: str
    expected: object
    observed: object
    window: int | None


@dataclass(frozen=True, slots=True)
class CheckReport:
    """The verdict of one case. `findings` are in invariant order; `faults_not_reached` and `unchecked` are report lines."""

    seed: str
    mode: str
    case_text: str
    findings: tuple[Finding, ...]
    faults_not_reached: tuple[str, ...]
    unchecked: tuple[str, ...]
    choice_points: tuple[ChoicePoint, ...]
    assumptions: frozenset[str]

    @property
    def passed(self) -> bool:
        return not self.findings

    @property
    def first(self) -> Finding | None:
        return self.findings[0] if self.findings else None

    @property
    def broken(self) -> tuple[InvariantName, ...]:
        """The distinct broken invariants, in report order."""
        return tuple(dict.fromkeys(f.invariant for f in self.findings))

    @property
    def smallest_window(self) -> int | None:
        """The smallest window among the findings of the first broken invariant; `None` if the model gave none."""
        first = self.first
        if first is None:
            return None
        windows = [f.window for f in self.findings if f.invariant == first.invariant and f.window is not None]
        return min(windows) if windows else None

    def verdict(self) -> tuple[InvariantName, ...]:
        """What two runs of one seed must agree on: the broken invariants."""
        return self.broken


# --- small readers of the observation ---------------------------------------------------------------------------


def _object(value: object) -> JsonObject:  # SAFETY: the value is read from an observation (JSON data of any type); the function checks its type before it reads it
    assert isinstance(value, dict), value
    return value


def _list(value: object) -> list[object]:  # SAFETY: the value is read from an observation (JSON data of any type); the function checks its type before it reads it
    assert isinstance(value, list), value
    # SAFETY: the check above proves the value is a list; its members are read from an observation (JSON data of any type).
    return cast('list[object]', value)


def _runs(observation: JsonObject) -> JsonObject:
    return _object(observation['runs'])


def _works(observation: JsonObject) -> JsonObject:
    return _object(observation['works'])


def _attempts(work: object) -> list[JsonObject] | None:  # SAFETY: the value is read from an observation (JSON data of any type); the function checks its type before it reads it
    """The attempts of a task run, or `None` when the read failed (the defect is in `read_defects`)."""
    attempts = _object(work)['attempts']
    return None if attempts is None else [_object(a) for a in _list(attempts)]


def _history(run: object) -> list[JsonObject] | None:  # SAFETY: the value is read from an observation (JSON data of any type); the function checks its type before it reads it
    history = _object(run)['history']
    return None if history is None else [_object(e) for e in _list(history)]


def _end_word(end: object) -> str:  # SAFETY: the value is read from an observation (JSON data of any type); the function checks its type before it reads it
    return str(_object(end).get('end'))


# SAFETY: the value is a view read from an observation (JSON data of any type); the function checks its type before it reads it.
def _loosen(value: object) -> object:
    """The cause inside an `outcome_returned` view is read from the text of an end detail (`views.view_of_returned_code`). That
    text gives the code of a system failure, a cancel or an end-join. It gives the code `GEN_ERROR` for a declared error, not
    its own `error_code`, and for a returned outcome that itself returned a failed outcome it names only the code
    `FAILED_OUTCOME_RETURNED`, not the cause beneath: those two causes are compared by class only."""
    if isinstance(value, dict):
        loosened = {str(key): _loosen(item) for key, item in value.items()}
        cause = loosened.get('cause')
        if loosened.get('class') == 'outcome_returned' and isinstance(cause, dict):
            loosened['cause'] = _loosen_cause(_object(cause))
        return loosened
    if isinstance(value, list):
        return [_loosen(item) for item in value]
    return value


def _loosen_cause(cause: JsonObject) -> JsonObject:
    """The cause of an `outcome_returned` view, reduced to what the end detail shows."""
    kind = cause.get('class')
    if kind == 'declared_error':
        return {'class': 'declared_error'}
    if kind == 'outcome_returned' or (kind == 'unmodelled' and '(FAILED_OUTCOME_RETURNED)' in str(cause.get('text'))):
        return {'class': 'outcome_returned'}
    return cause


def _signal_word(name: str) -> str:
    """The history writes a signal name in snake case (`gen_note`); the case writes its type name (`GenNote`)."""
    return re.sub(r'(?<!^)(?=[A-Z])', '_', name).lower()


def fired_faults(observation: JsonObject) -> list[JsonObject]:
    """The faults that fired. A fault at `CHILD_PROCESS_DIES_IN_BODY` leaves no mark in the driver: it fired as often as
    attempts ended with a child-death code (the occupants of a dead shared child count as one), up to the number of such
    faults that were armed."""
    faults = [_object(f) for f in _list(observation['faults'])]
    fired = [f for f in faults if f['fired_at_step'] is not None]
    lost_codes = [
        a['code'] for work in _works(observation).values() for a in (_attempts(work) or []) if a['end'] == LOST_END_TEXT
    ]
    crashed = sum(1 for code in lost_codes if code in CHILD_DEATH_CODES)
    if LOST_WITH_SHARED_CHILD_PROCESS in lost_codes:
        crashed += 1  # the occupants of one dead shared child show one fault; the engine says how many they were
    armed_child = [f for f in faults if f['point'] == CRASH_AT_BODY_POINT and f['armed_at_step'] is not None]
    fired.extend(armed_child[:crashed])
    return fired


# --- the invariants ---------------------------------------------------------------------------------------------


def engine_clean(observation: JsonObject) -> list[Finding]:
    """No read raised a `PerennialDefect` (a worker log has none in the test runtime: it runs in the test process)."""
    return [
        Finding('engine_clean', f'{d["call"]} {d["subject"]}', 'no PerennialDefect', d['text'], None)
        for d in map(_object, _list(observation['read_defects']))
    ]


def faults_not_reached(observation: JsonObject) -> list[str]:
    """Report lines: each armed fault that did not fire, and each fault that was never armed. Not a failure."""
    fired = {id(f) for f in fired_faults(observation)}
    lines: list[str] = []
    for fault in map(_object, _list(observation['faults'])):
        if id(fault) in fired:
            continue
        reason = 'superseded by a later fault' if fault['superseded'] else (
            'armed, never reached' if fault['armed_at_step'] is not None else 'its step was never reached'
        )
        lines.append(f'{fault["point"]} at step {fault["step_index"]}: {reason}')
    return lines


def faults_fired(observation: JsonObject) -> list[Finding]:
    """A fault report is self consistent: a fired fault was armed, before it fired, and was not superseded."""
    found: list[Finding] = []
    for fault in map(_object, _list(observation['faults'])):
        armed, fired = fault['armed_at_step'], fault['fired_at_step']
        subject = f'{fault["point"]} at step {fault["step_index"]}'
        if fired is not None and armed is None:
            found.append(Finding('faults_fired', subject, 'a fired fault was armed', 'fired, never armed', None))
        elif fired is not None and armed is not None and fired < armed:
            found.append(Finding('faults_fired', subject, f'fired at or after step {armed}', f'fired at step {fired}', None))
        elif fired is not None and fault['superseded']:
            found.append(Finding('faults_fired', subject, 'a superseded fault does not fire', 'fired', None))
    return found


def model_end(expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """Each run's end kind and outcome equal the model's; each task run's view equals the model's; the set of runs agrees."""
    runs, works = _runs(observation), _works(observation)
    found: list[Finding] = []
    for path, run in expectation.runs.items():
        seen = runs.get(path)
        if seen is None:
            if not run.possible:
                found.append(Finding('model_end', path, end_json(run.end), 'no such run', run.started_window))
            continue
        observed, expected = _object(_object(seen)['end']), end_json(run.end)
        if observed.get('end') != 'UNREADABLE' and _loosen(observed) != _loosen(expected):
            found.append(Finding('model_end', path, expected, observed, run.end_window))
        found.extend(_version_findings(path, run, _object(seen)))
        found.extend(_published_findings(run, _object(seen)))
    for path, run in runs.items():
        if path not in expectation.runs and path not in expectation.open_runs:
            found.append(Finding('model_end', path, 'no such run', _object(_object(run)['end']), None))
    for path in expectation.open_runs:
        seen = runs.get(path)
        if seen is not None and _end_word(_object(seen)['end']) != 'OPEN':
            found.append(Finding('model_end', path, {'end': 'OPEN'}, _object(_object(seen)['end']), None))
    for path, work in expectation.works.items():
        seen = works.get(path)
        if seen is None:
            if work.attempts_min > 0 and not work.may_not_exist:
                found.append(Finding('model_end', path, view_json(work.view), 'no such task run', work.start_window))
            continue
        if _object(seen)['view'].get('class') != 'unreadable' and _loosen(_object(seen)['view']) != _loosen(view_json(work.view)):
            found.append(Finding('model_end', path, view_json(work.view), _object(seen)['view'], work.start_window))
    for path, work in works.items():
        if path not in expectation.works:
            found.append(Finding('model_end', path, 'no such task run', _object(work)['view'], None))
    return found


def _version_findings(path: str, run: RunExpectation, seen: JsonObject) -> list[Finding]:
    """D40: a run keeps its version unless a version move or a new segment moves it; the observed run version equals the
    model's."""
    if seen.get('version') != run.version:
        return [Finding('model_end', f'{path} version', run.version, seen.get('version'), run.end_window)]
    return []


def _published_findings(run: RunExpectation, seen: JsonObject) -> list[Finding]:
    """What `app.published` gave after the end equals what the run published (DUR-15: readers see the latest published value).
    A graph publishes nothing and is not read."""
    read = seen.get('published')
    if run.form == 'graph':
        return [] if read is None else [Finding('model_end', f'{run.path} published', 'no read of a graph', read, run.end_window)]
    assert isinstance(read, dict), (run.path, read)
    if read['state'] == 'UNREADABLE':
        return []  # the defect is in `read_defects` (`engine_clean`)
    match run.published:
        case PublishedNone():
            allowed: list[JsonObject] = [{'state': 'none'}]
        case PublishedLatest(text=text):
            allowed = [{'state': 'published', 'text': text}]
        case PublishedAnyPrefix(texts=texts, certain=certain):
            allowed = [{'state': 'none'}] if certain == 0 else []
            allowed.extend({'state': 'published', 'text': texts[count - 1]} for count in range(max(certain, 1), len(texts) + 1))
    if read in allowed:
        return []
    return [Finding('model_end', f'{run.path} published', allowed, read, run.end_window)]


def _view_of_end(end: JsonObject) -> JsonObject:
    """How the maker of a run reads its end (the model's `end_view`, in JSON)."""
    match end.get('end'):
        case 'COMPLETED':
            return {'class': 'completed'}
        case 'CANCELLED':
            return {'class': 'cancelled', 'cause': end['cause']}
        case _:
            return _object(end['view'])


def _surface_ends(path: str, run: JsonObject, is_task: bool) -> list[Finding]:
    """The answer of `app.wait`, the state read and the history end event name one end."""
    wait = _end_word(run['end'])
    found: list[Finding] = []
    if wait == 'UNREADABLE':
        return found  # the read raised a defect: `engine_clean` reports it
    state = run.get('state')
    if isinstance(state, dict) and 'end' in state and state['end'] != wait:
        found.append(Finding('outcome_everywhere', path, f'app.state end {wait}', state['end'], None))
    history = None if is_task else _history(run)
    for event in history or []:
        if event['event'] == 'WorkflowRunEnded' and event['end'] != wait:
            found.append(Finding('outcome_everywhere', path, f'history end {wait}', event['end'], None))
    return found


def _recorded_views(case: Case, observation: JsonObject) -> list[Finding]:
    """The view that a durable body recorded for a step or a child equals what the step or the child shows."""
    runs, works = _runs(observation), _works(observation)
    found: list[Finding] = []
    for spec, _ in iter_runs(case.program):
        run = runs.get(spec.path)
        if not isinstance(spec, Durable) or run is None:
            continue
        last_body = durable_bodies(spec)[-1]
        for entry in entries_of(_object(run)):
            index = int(entry['i'])
            if not 0 <= index < len(last_body):
                continue
            statement = last_body[index]
            match statement:
                case RunStep(work=work):
                    other = works.get(work.path)
                    shown = None if other is None else _object(other)['view']
                case RunChild(child=child):
                    other = runs.get(child.path)
                    shown = None if other is None else _view_of_end(_object(_object(other)['end']))
                case _:
                    continue
            if shown is not None and _loosen(entry.get('view')) != _loosen(shown):
                found.append(Finding('outcome_everywhere', f'{spec.path} entry {entry["i"]}', shown, entry.get('view'), None))
    return found


def outcome_everywhere(case: Case, observation: JsonObject) -> list[Finding]:
    """Every surface that shows an end agrees: `app.wait`, `app.state`, the history end event, and the maker's record."""
    found: list[Finding] = []
    for path, run in _runs(observation).items():
        found.extend(_surface_ends(path, _object(run), is_task=False))
    for path, work in _works(observation).items():
        found.extend(_surface_ends(path, _object(work), is_task=True))
    found.extend(_recorded_views(case, observation))
    return found


def _effect_operations(observation: JsonObject) -> dict[tuple[str, str], int]:
    ledger = _object(observation['ledger'])
    return {(e['step_kind'], e['path']): e['operation'] for e in map(_object, _list(ledger['effects']))}


def effects_once(expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """The ledger holds exactly the expected effects; a repeat has the operation key of its first apply, within the allowance."""
    ledger = _object(observation['ledger'])
    effects = [_object(e) for e in _list(ledger['effects'])]
    db_rows = _object(ledger['db_rows'])
    counts = Counter((e['step_kind'], e['path']) for e in effects)
    applied = set(counts) | {('database', path) for path in db_rows}
    found: list[Finding] = []
    for key in sorted(expectation.effects_required() - applied):
        found.append(Finding('effects_once', f'{key[0]} {key[1]}', 'applied once', 'absent', _window_of(expectation, key[1])))
    for key in sorted(applied - expectation.effects_possible()):
        found.append(Finding('effects_once', f'{key[0]} {key[1]}', 'absent', 'applied', _window_of(expectation, key[1])))
    for key, count in sorted(counts.items()):
        if count > 1:
            found.append(Finding('effects_once', f'{key[0]} {key[1]}', 'applied once', f'applied {count} times', _window_of(expectation, key[1])))
    for path, rows in sorted(db_rows.items()):
        if rows != 1:
            found.append(Finding('effects_once', f'database {path}', 'one row', f'{rows} rows', _window_of(expectation, path)))
    found.extend(_repeats(expectation, observation, effects))
    return found


def _window_of(expectation: Expectation, path: str) -> int | None:
    work = expectation.works.get(path)
    return None if work is None else work.start_window


def _repeats(expectation: Expectation, observation: JsonObject, effects: list[JsonObject]) -> list[Finding]:
    ledger = _object(observation['ledger'])
    repeats = [_object(r) for r in _list(ledger['repeats'])]
    original = _effect_operations(observation)
    found: list[Finding] = []
    for repeat in repeats:
        key = (repeat['step_kind'], repeat['path'])
        if original.get(key) != repeat['operation']:
            found.append(
                Finding('effects_once', f'{key[0]} {key[1]}', f'repeat with operation {original.get(key)}', repeat['operation'], _window_of(expectation, key[1]))
            )
    allowed = _fired_at(_fired_count(observation), EXTRA_START_POINTS)
    if len(repeats) > allowed:
        points = ' or '.join(EXTRA_START_POINTS)
        found.append(Finding('effects_once', 'repeated effects', f'at most {allowed} (fired {points})', len(repeats), None))
    return found


def _fired_count(observation: JsonObject) -> Counter[str]:
    """How many faults fired at each crash point."""
    return Counter(str(f['point']) for f in fired_faults(observation))


def _fired_at(fired: Counter[str], points: tuple[str, ...]) -> int:
    """How many of the faults `fired` have one of `points`."""
    return sum(fired[point] for point in points)


def bodies_bounded(expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """Attempts of each task run are within the model's range. Body starts equal the attempts that ran a body, with the
    allowance of the fired faults (design 3.5), counted once over the whole case and per step kind: an extra start of a queued
    or inline step needs a fired `EXTRA_START_POINTS`; an extra start of a database step needs a fired
    `BEFORE_DATABASE_STEP_COMMIT`; an attempt with no start needs a lost attempt (a fired `AFTER_BEGIN_COMMIT` or a child
    death) or a stop request."""
    works = _works(observation)
    starts = Counter(str(s['path']) for s in map(_object, _list(_object(observation['ledger'])['starts'])))
    fired = _fired_count(observation)
    extra: Counter[str] = Counter()
    found: list[Finding] = []
    attempts_without_start = 0
    for path, work in expectation.works.items():
        seen = works.get(path)
        attempts = None if seen is None else _attempts(seen)
        if attempts is None:
            continue
        if not work.attempts_min <= len(attempts) <= work.attempts_max:
            found.append(Finding('bodies_bounded', path, [work.attempts_min, work.attempts_max], len(attempts), work.start_window))
        lost = sum(1 for a in attempts if a['end'] == LOST_END_TEXT and a['code'] in PROCESS_LOSS_CODES)
        unstarted = lost + work.stopped_attempts  # a lost attempt or a stopped one may not have started its body
        if starts[path] < len(attempts) - unstarted:
            found.append(Finding('bodies_bounded', path, f'at least {len(attempts) - unstarted} body starts', starts[path], work.start_window))
        extra['database' if work.effect_key[0] == 'database' else 'body'] += max(0, starts[path] - len(attempts))
        attempts_without_start += max(0, len(attempts) - starts[path] - work.stopped_attempts)
    for kind, points in (('body', EXTRA_START_POINTS), ('database', (EXTRA_DATABASE_START_POINT,))):
        allowed = _fired_at(fired, points)
        if extra[kind] > allowed:
            found.append(
                Finding('bodies_bounded', f'extra {kind} starts', f'at most {allowed} (fired {" or ".join(points)})', extra[kind], None)
            )
    allowed_unstarted = fired[UNSTARTED_ATTEMPT_POINT] + sum(
        1 for f in fired_faults(observation) if f['point'] == CRASH_AT_BODY_POINT
    )
    if attempts_without_start > allowed_unstarted:
        found.append(
            Finding('bodies_bounded', 'attempts with no body start', f'at most {allowed_unstarted} (fired faults that lose an attempt before its body)', attempts_without_start, None)
        )
    return found


def history_matches_effects(expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """Each effect has an attempt of its step that ran the body to its end: a completed one, or, for a step that the model says
    was cancelled with the effect possible, one that the stop reached after the body applied its effect (the stop is
    cooperative: the engine cannot undo a body's effect). A step whose only evidence is a lost attempt needs a fired fault
    that loses an attempt after its body: one of `EXTRA_START_POINTS` for a queued step, a wake-up loss for an inline step, at
    most one step for each fired fault (design 3.5). Each attempt that the engine ended carries its code."""
    works = _works(observation)
    ledger = _object(observation['ledger'])
    kinds = {str(e['path']): str(e['step_kind']) for e in map(_object, _list(ledger['effects']))}
    kinds.update({path: 'database' for path in _object(ledger['db_rows'])})
    fired = _fired_count(observation)
    loss_budget = {
        'queued': _fired_at(fired, EXTRA_START_POINTS),
        'hook': _fired_at(fired, EXTRA_START_POINTS),
        'inline': sum(fired[point] for point in WAKE_UP_LOSS_POINTS),
        'database': 0,
    }
    found: list[Finding] = []
    for path in sorted(kinds):
        seen = works.get(path)
        attempts = None if seen is None else _attempts(seen)
        expected = expectation.works.get(path)
        stopped_after_effect = expected is not None and isinstance(expected.view, ViewCancelled) and expected.effect == 'possible'
        ran_body = [
            a for a in attempts or [] if a['end'] == 'completed' or (stopped_after_effect and a['end'] == CANCELLED_END_TEXT)
        ]
        lost_after_body = [a for a in attempts or [] if a['end'] == LOST_END_TEXT and a['code'] in PROCESS_LOSS_CODES]
        if attempts is None or ran_body:
            continue
        if lost_after_body and loss_budget[kinds[path]] > 0:
            loss_budget[kinds[path]] -= 1
            continue
        found.append(
            Finding(
                'history_matches_effects',
                path,
                'a completed attempt, or one lost after its body ran (a fired fault that allows it), for the effect',
                [a['end'] for a in attempts],
                _window_of(expectation, path),
            )
        )
    for path, work in works.items():
        for attempt in _attempts(work) or []:
            if attempt['end'] == LOST_END_TEXT and not attempt.get('code'):
                found.append(Finding('history_matches_effects', f'{path} attempt {attempt["n"]}', 'an end code', None, _window_of(expectation, path)))
    return found


def _history_problems(events: list[JsonObject], ended: bool) -> list[tuple[str, object, object]]:
    """The breaks of the order automaton in one run's events: `(what, expected, observed)`."""
    problems: list[tuple[str, object, object]] = []
    kinds = [str(e['event']) for e in events]
    if not kinds or kinds[0] != 'WorkflowRunStarted':
        problems.append(('first event', 'WorkflowRunStarted', kinds[:1]))
    if kinds.count('WorkflowRunStarted') > 1:
        problems.append(('started events', 1, kinds.count('WorkflowRunStarted')))
    ends = [i for i, kind in enumerate(kinds) if kind == 'WorkflowRunEnded']
    if len(ends) != (1 if ended else 0):
        problems.append(('end events', 1 if ended else 0, len(ends)))
    if ends:
        late = sorted({kind for kind in kinds[ends[0] + 1 :] if kind not in AFTER_END_EVENTS})
        if late:
            problems.append(('events after the end', 'only end-of-run events', late))
    generations = [e['generation'] for e in events if e['event'] == 'WakeUpEnded']
    if generations != sorted(set(generations)):
        problems.append(('wake-up generations', 'strictly growing', generations))
    return problems


def _signal_order_problems(events: list[JsonObject]) -> list[tuple[str, object, object]]:
    accepted: Counter[str] = Counter()
    problems: list[tuple[str, object, object]] = []
    for event in events:
        if event['event'] == 'SignalAccepted' and event['delivery'] != 'DUPLICATE':
            accepted[event['signal']] += 1
        elif event['event'] == 'SignalConsumed':
            if accepted[event['signal']] <= 0:
                problems.append(('signal consumed', 'accepted before', event['signal']))
            accepted[event['signal']] -= 1
    return problems


def history_consistent(expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """Each run's events follow one order automaton: started first; one end event, after which only end-of-run events;
    growing wake-up generations; each consumed signal accepted before."""
    found: list[Finding] = []
    for path, run in _runs(observation).items():
        events = _history(run)
        if events is None:
            continue
        ended = _end_word(_object(run)['end']) != 'OPEN'
        window = expectation.runs[path].end_window if path in expectation.runs else None
        for what, wanted, seen in _history_problems(events, ended) + _signal_order_problems(events):
            found.append(Finding('history_consistent', f'{path}: {what}', wanted, seen, window))
        if path in expectation.runs:
            found.extend(_quarantine_findings(path, expectation.runs[path].quarantine, events, window))
            found.extend(_segment_findings(path, expectation.runs[path].segments, events, window))
    return found


def _segment_findings(path: str, segments: int, events: list[JsonObject], window: int | None) -> list[Finding]:
    """D45: each new segment seals the old one with a wake-up that ended `NEW_SEGMENT`; a run makes exactly
    `segments - 1` new segments."""
    seen = sum(
        1
        for e in events
        if e['event'] == 'WakeUpEnded' and e.get('ended_how') == 'NEW_SEGMENT'
    )
    if seen != segments - 1:
        return [Finding('history_consistent', f'{path}: new segment wake-ups', segments - 1, seen, window)]
    return []


def _quarantine_findings(path: str, wanted: QuarantineExpectation, events: list[JsonObject], window: int | None) -> list[Finding]:
    """The quarantine events of a run equal the model's (D34: a raising body quarantines its run with `WORKFLOW_CODE_RAISED`;
    R40: a run that the model does not quarantine is never quarantined)."""
    quarantines = [e for e in events if e['event'] == 'WorkflowRunQuarantined']
    match wanted:
        case NeverQuarantined():
            expected: list[object] = []
        case QuarantinedByRaisedBody(reason=reason):
            expected = [reason]
    seen = [e.get('reason') for e in quarantines]
    if seen != expected:
        return [Finding('history_consistent', f'{path}: quarantine events', expected, seen, window)]
    return []


def replay_stable_reads(case: Case, expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """Every context read gives the same answer on every execution of the body at the same position (D29: a replay returns the
    stored value); a `record` gives the text that it was given (DUR-16); each read that the model ran is in the log, unless the
    run may never have started it (a run made in a cancel window, or one that ended cancelled)."""
    found: list[Finding] = []
    logged: set[tuple[str, int, str]] = set()
    for item in map(_object, _list(observation['reads'])):
        key = (str(item['path']), int(item['position']), str(item['kind']))
        logged.add(key)
        subject = f'{key[0]} statement {key[1]} read {key[2]}'
        window = expectation.runs[key[0]].end_window if key[0] in expectation.runs else None
        if item['distinct'] != 1:
            found.append(Finding('replay_stable_reads', subject, 'one answer on every execution', f'{item["distinct"]} answers in {item["executions"]} executions', window))
    for path, run in expectation.runs.items():
        for position, kind in run.reads:
            if not run.possible and not isinstance(run.end, EndCancelled) and (path, position, kind) not in logged:
                found.append(Finding('replay_stable_reads', f'{path} statement {position} read {kind}', 'read at least once', 'never read', run.end_window))
    found.extend(_record_findings(case, expectation, observation))
    return found


def _record_findings(case: Case, expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """Each logged `record` read gives the text of its `Record` statement (DUR-16), whatever the end of its run."""
    texts = _record_texts(case)
    found: list[Finding] = []
    for item in map(_object, _list(observation['reads'])):
        if item['kind'] != 'record':
            continue
        path, position = str(item['path']), int(item['position'])
        wanted = texts.get((path, position))
        window = expectation.runs[path].end_window if path in expectation.runs else None
        if wanted is None:
            found.append(Finding('replay_stable_reads', f'{path} statement {position} record', 'a record statement of the case', item['record'], window))
        elif item['record'] != wanted:
            found.append(Finding('replay_stable_reads', f'{path} statement {position} record', wanted, item['record'], window))
    return found


def _record_texts(case: Case) -> dict[tuple[str, int], str]:
    """The text of each `Record` statement of the case, by run path and statement position."""
    return {
        (spec.path, position): statement.text
        for spec, _ in iter_runs(case.program)
        if isinstance(spec, Durable)
        for position, statement in enumerate(durable_bodies(spec)[-1])
        if isinstance(statement, Record)
    }


def signals_once(case: Case, expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """Each outside signal got the delivery word that the model gives; each accepted signal is consumed once or left."""
    found: list[Finding] = []
    seen = {int(e['index']): e['outcome'] for e in map(_object, _list(observation['events']))}
    for facts in expectation.signals.values():
        for fact in facts:
            if seen.get(fact.event_index) != fact.outcome:
                window = case.events[fact.event_index].window
                found.append(Finding('signals_once', f'event {fact.event_index}', fact.outcome, seen.get(fact.event_index), window))
    found.extend(_signal_counts(case, expectation, observation))
    started = _object(observation['drive'])['started_how']
    if started != expectation.start_answer:
        found.append(Finding('signals_once', 'the answer of the root start', expectation.start_answer, started, 0))
    found.extend(_send_answer_findings(expectation, observation))
    found.extend(_crashed_start_calls(case, observation))
    return found


def _send_answer_findings(expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """The answer of the outside keyed send root equals the model's (question 5, core item 62: a repaired lost reply answers
    `sent`)."""
    if expectation.send_answer is None:
        return []
    sent = _object(observation['drive']).get('send_started_how')
    if sent != expectation.send_answer:
        return [Finding('signals_once', 'the answer of the root send', expectation.send_answer, sent, 0)]
    return []


def _crashed_start_calls(case: Case, observation: JsonObject) -> list[Finding]:
    """Each fault at `AFTER_SEND_COMMIT` is armed once and fires after the commit of one call that creates runs: no more start calls
    (the first start and the repeats of it) answered `maybe_started` than the case has such faults."""
    answers = [str(e['outcome']) for e in map(_object, _list(observation['events']))]
    maybe = answers.count('maybe_started') + (1 if _object(observation['drive'])['started_how'] == 'maybe_started' else 0)
    armed = sum(1 for fault in case.faults if fault.point == 'AFTER_SEND_COMMIT')
    if maybe > armed:
        return [Finding('signals_once', 'start calls that answered maybe_started', f'at most {armed}', maybe, None)]
    return []


def _signal_of(case: Case, event_index: int) -> str:
    """The signal name of event `event_index`. A defect when the event is not a signal."""
    kind = case.events[event_index].kind
    assert isinstance(kind, SendSignal), f'event {event_index} is not a signal'
    return kind.signal


def _signal_counts(case: Case, expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """Per run and signal: the consumed and left counts of the history equal the model's."""
    found: list[Finding] = []
    left_by_run = expectation.left_buffered
    for path, run in _runs(observation).items():
        events = _history(run)
        if events is None or path not in expectation.runs:
            continue
        consumed = Counter(_signal_word(str(e['signal'])) for e in events if e['event'] == 'SignalConsumed')
        left = Counter(_signal_word(str(e['signal'])) for e in events if e['event'] == 'SignalNotConsumedAtEnd')
        want_consumed: Counter[str] = Counter()
        for fact in expectation.signals.get(path, ()):
            if fact.consumed_by is not None:
                want_consumed[_signal_word(_signal_of(case, fact.event_index))] += 1
        want_left = Counter(_signal_word(_signal_of(case, i)) for i in left_by_run.get(path, ()))
        for label, want, got in (('consumed', want_consumed, consumed), ('left at the end', want_left, left)):
            if want != got:
                found.append(Finding('signals_once', f'{path}: signals {label}', dict(want), dict(got), expectation.runs[path].end_window))
        wanted_groups = _consumer_groups(
            (_signal_word(_signal_of(case, f.event_index)), f.consumed_by) for f in expectation.signals.get(path, ()) if f.consumed_by is not None
        )
        seen_groups = _consumer_groups((_signal_word(str(e['signal'])), e['step']) for e in events if e['event'] == 'SignalConsumed')
        if wanted_groups != seen_groups:
            found.append(Finding('signals_once', f'{path}: signals taken by each consumer', wanted_groups, seen_groups, expectation.runs[path].end_window))
    return found


def _consumer_groups(consumed: Iterable[tuple[str, object]]) -> dict[str, list[int]]:
    """Per signal name, how many signals each consumer took, as a sorted list. The model names a consumer by its label or node;
    the history names it by its journal step: the two are compared by how the signals split among consumers, not by name."""
    per_consumer = Counter(consumed)
    groups: dict[str, list[int]] = {}
    for (signal, _), count in per_consumer.items():
        groups.setdefault(signal, []).append(count)
    return {signal: sorted(counts) for signal, counts in groups.items()}


def choice_allowed(refusal: ChoiceRefused | None, expectation: Expectation | None, observation: JsonObject) -> list[Finding]:
    """Each choice read from the run is in the model's allowed set, and the model guessed no choice that the observation could
    show (design 2.3: the model never guesses these). A pick with several options that no surface gave is defaulted by the
    model; that is accepted only when the run or task run that the pick names is not in the observation (a step that a cancel
    or a graph ending kept from being made has nothing to read)."""
    if refusal is not None:
        return [Finding('choice_allowed', refusal.subject, 'an allowed choice', refusal.cause, None)]
    if expectation is None:
        return []
    runs = _runs(observation)
    held = set(runs) | set(_works(observation))
    found: list[Finding] = []
    for point in expectation.choice_points:
        if not isinstance(point, PickChoice) or not point.defaulted:
            continue
        subject = point.key.split(':')[1]
        if subject not in held:
            continue
        if subject in runs and not entries_of(_object(runs[subject])):
            continue  # a run that ended without a summary (cancelled, failed system) shows no entry of a pick
        found.append(Finding('choice_allowed', point.key, 'a choice read from the observation', f'defaulted to {point.taken}', None))
    return found


def wake_ups_bounded(expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """Wake-ups per run: at most twice the model's wake causes, one more for each fired fault, one for the end."""
    fired = len(fired_faults(observation))
    found: list[Finding] = []
    for path, run in _runs(observation).items():
        events = _history(run)
        if events is None or path not in expectation.runs:
            continue
        wake_ups = sum(1 for e in events if e['event'] == 'WakeUpEnded')
        bound = WAKE_UP_FACTOR * expectation.runs[path].wake_causes + fired + 1
        if wake_ups > bound:
            found.append(Finding('wake_ups_bounded', path, f'at most {bound} wake-ups', wake_ups, expectation.runs[path].end_window))
    return found


def no_stuck_run(expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """No run or task run is open, unless the model expects it."""
    found: list[Finding] = []
    for kind, surface in (('run', _runs(observation)), ('task run', _works(observation))):
        for path, item in surface.items():
            if _end_word(_object(item)['end']) == 'OPEN' and path not in expectation.open_runs:
                found.append(Finding('no_stuck_run', f'{kind} {path}', 'ended', 'still open', None))
    for path in observation['open_runs']:
        if path not in expectation.open_runs and not any(f.subject.endswith(path) for f in found):
            found.append(Finding('no_stuck_run', f'open {path}', 'ended', 'listed open', None))
    return found


def crash_traceable(case: Case, observation: JsonObject) -> list[Finding]:
    """Each attempt that a process loss ended carries the code of a fault that fired (the code depends on the point and the
    mode); no fault takes more than one attempt (design 3.5). The codes of a child that died in its body (fresh: blamed;
    reused: not blamed) are one family: the fired faults at that point allow that many attempts of either code together. In a
    live case of a mode with shared children the occupants of a dead shared child end `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`
    (R10); the number of occupants is the engine's, so that code is bounded by the attempts of the case and needs one fired
    child-death fault."""
    fired = fired_faults(observation)
    allowed = Counter(loss_code_of_crash_point(str(f['point']), case.mode) for f in fired)
    shared_allowed = (
        case.runtime == 'live'
        and LOST_WITH_SHARED_CHILD_PROCESS in loss_codes_of_mode(case.mode, (CRASH_AT_BODY_POINT,), case.runtime)
        and any(f['point'] == CRASH_AT_BODY_POINT for f in fired)
    )
    lost: Counter[str] = Counter()
    attempts_of_case = 0
    for work in _works(observation).values():
        for attempt in _attempts(work) or []:
            attempts_of_case += 1
            if attempt['end'] == LOST_END_TEXT and attempt['code'] in PROCESS_LOSS_CODES:
                code = str(attempt['code'])
                lost[CRASHED_ITS_CHILD_PROCESS if code in CHILD_DEATH_CODES else code] += 1
    found: list[Finding] = []
    for code, count in sorted(lost.items()):
        limit = attempts_of_case if code == LOST_WITH_SHARED_CHILD_PROCESS and shared_allowed else allowed[code]
        if count > limit:
            found.append(Finding('crash_traceable', f'attempts ended {code}', f'at most {limit} (fired faults that give it)', count, None))
    return found


def lineage(expectation: Expectation, observation: JsonObject) -> list[Finding]:
    """Each run and task run names the model's maker."""
    found: list[Finding] = []
    for path, run in expectation.runs.items():
        seen = _runs(observation).get(path)
        if seen is not None and _object(seen)['maker'] != run.maker:
            found.append(Finding('lineage', path, run.maker, _object(seen)['maker'], run.started_window))
    for path, work in expectation.works.items():
        seen = _works(observation).get(path)
        if seen is not None and _object(seen)['maker'] != work.maker:
            found.append(Finding('lineage', path, work.maker, _object(seen)['maker'], work.start_window))
    return found


# --- the entries ------------------------------------------------------------------------------------------------

_ORDER: Final[dict[str, int]] = {name: index for index, name in enumerate(CHECKED_INVARIANTS)}


def check(case: Case, observation: JsonObject, expectation: Expectation | ChoiceRefused) -> CheckReport:
    """Every invariant over `(case, observation, expectation)`. A refused choice breaks `choice_allowed`; the invariants
    that compare with the model then have nothing to compare with and are left out of that report."""
    found: list[Finding] = []
    found.extend(engine_clean(observation))
    found.extend(faults_fired(observation))
    points: tuple[ChoicePoint, ...] = ()
    assumptions: frozenset[str] = frozenset()
    if isinstance(expectation, Expectation):
        points, assumptions = expectation.choice_points, expectation.assumptions
        found.extend(model_end(expectation, observation))
    found.extend(outcome_everywhere(case, observation))
    if isinstance(expectation, Expectation):
        found.extend(effects_once(expectation, observation))
        found.extend(bodies_bounded(expectation, observation))
        found.extend(history_matches_effects(expectation, observation))
        found.extend(history_consistent(expectation, observation))
        found.extend(replay_stable_reads(case, expectation, observation))
        found.extend(signals_once(case, expectation, observation))
        found.extend(wake_ups_bounded(expectation, observation))
        found.extend(no_stuck_run(expectation, observation))
    found.extend(
        choice_allowed(
            expectation if isinstance(expectation, ChoiceRefused) else None,
            expectation if isinstance(expectation, Expectation) else None,
            observation,
        )
    )
    found.extend(crash_traceable(case, observation))
    if isinstance(expectation, Expectation):
        found.extend(lineage(expectation, observation))
    ordered = tuple(sorted(found, key=lambda f: _ORDER[f.invariant]))
    return CheckReport(
        seed=case.seed,
        mode=case.mode,
        case_text=canonical_json(case),
        findings=ordered,
        faults_not_reached=tuple(faults_not_reached(observation)),
        unchecked=tuple(f'{name}: {reason}' for name, reason in UNCHECKED_INVARIANTS.items()),
        choice_points=points,
        assumptions=assumptions,
    )


def judge(case: Case, observation: JsonObject) -> CheckReport:
    """The verdict on one observed case: read the engine's picks, ask the model, run the invariants."""
    return check(case, observation, expect(case, choices_of(case, observation)))


def format_report(report: CheckReport) -> str:
    """The failure report (design 4): seed, case text, first broken invariant with the smallest window, then the rest."""
    if report.first is None:
        return f'GENERATED CASE PASSED  seed {report.seed}  mode {report.mode}'
    first = report.first
    lines = [
        f'GENERATED CASE FAILED  seed {report.seed}  mode {report.mode}',
        f'first broken invariant: {first.invariant}',
        f'  subject: {first.subject}',
        f'  expected: {first.expected!r}',
        f'  observed: {first.observed!r}',
        f'  smallest window: {report.smallest_window if report.smallest_window is not None else "not known"}',
        f'also broken: {", ".join(i for i in report.broken if i != first.invariant) or "none"}',
    ]
    lines.extend(f'  {f.invariant} {f.subject}: expected {f.expected!r} observed {f.observed!r}' for f in report.findings[1:6])
    if report.faults_not_reached:
        lines.append('faults not reached: ' + '; '.join(report.faults_not_reached))
    lines.append(f'case: {report.case_text}')
    return '\n'.join(lines)
