# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The choices that the engine took, read from an observation (design 2.4).

Where the promises allow more than one result, the model takes the engine's pick as an input (`model.Choices`) and checks
that the pick is allowed. This module reads the picks from the observation, never from the model:

- lost attempts: the attempts of a task run that ended by a loss code, with that code;
- extra database starts: for a database step, the attempts that ran their body again after a fired
  `BEFORE_DATABASE_STEP_COMMIT` fault (the difference between the counted starts and the attempts);
- start ranks: the position of the first begin of each task run (the start order of siblings, task nodes and child runs, is a pick);
- `wait_first:<path>:<statement>`: the winner that the body recorded in its summary entry;
- `run_exists:<path>`: `never_existed` when the run of the case is not in the observation (its start was refused in a cancel window);
- `cancel_answer:<event>`: the word that an outside cancel got (a cancel of a run that ended cancelled has two allowed words);
- `cancel_race:<path>`: `cancelled` when the step or run ended cancelled, else `natural`;
- `send_limit:<run>:<statement>`: `sent` or `run_limit_full`, the answer that the body recorded for a send of a REFUSE-limited task
  whose place a run of an earlier execution may or may not still have held;
- `ending_attempts:<path>` and `ending_end:<path>`: the attempts of a task node that began, and how the last one ended, when the
  ending of its graph reached the node (a live case may have one more attempt than a test-runtime case);
- `quarantine_attempts:<path>`: the attempts of a step that had begun when the body of its run raised (no attempt begins after);
- `signal_wait:<run>.<node>`: `signal` when the signal-wait node completed, else `timeout`;
- `ended_set:<run>:<node>`: the join members that had ended when a node started, when every member is a bound outcome.

A pick that the observation cannot show (the entries of a body that ended by `OnFailReturnOutcome`) is left out; the model
then takes its first allowed option, and a difference that follows is reported as such.
"""

from __future__ import annotations

from collections import Counter
from typing import Final

from tests.e2e.generated.case import (
    Behaviour,
    CancelRun,
    Case,
    Durable,
    Graph,
    OutcomeOf,
    RepeatStart,
    QuorumOf,
    AnyOf,
    RunStep,
    ScriptDeclaredError,
    ScriptOk,
    ScriptRaises,
    TaskNode,
    Work,
)
from tests.e2e.generated.model import Choices
from tests.e2e.generated.validate import durable_bodies, iter_runs
from tests.e2e.generated.views import JsonObject
from tests.e2e.scenarios.programs.common import LOSS_CODES

LOSS_CODE_TEXTS: Final[frozenset[str]] = frozenset(str(code) for code in LOSS_CODES)
"""The attempt end codes of a lost attempt (the loss family that a retry on loss lists)."""

SIGNAL_WAIT_STEP_KIND: Final = 'SIGNAL_WAIT'
"""The kind that `app.steps` gives to a graph node that waits for a signal."""


def _object(value: object) -> JsonObject:  # SAFETY: the value is read from an observation (JSON data of any type); the function checks its type before it reads it
    assert isinstance(value, dict), value
    return value


def lost_attempts_of(works: JsonObject) -> dict[str, dict[int, str]]:
    """The attempts that ended by a loss code, by task run path: attempt number to end code."""
    found: dict[str, dict[int, str]] = {}
    for path, work in works.items():
        attempts = _object(work)['attempts']
        if attempts is None:
            continue  # the attempts of this task run could not be read: `read_defects` has the defect
        assert isinstance(attempts, list)
        lost = {
            int(a['n']): str(a['code']) for a in attempts if a['end'] == 'ended_by_horsies' and a['code'] in LOSS_CODE_TEXTS
        }
        if lost:
            found[path] = lost
    return found


def _database_works(case: Case) -> dict[str, Work]:
    """The database-step works of a case, by path."""
    found: dict[str, Work] = {}
    for run, _ in iter_runs(case.program):
        if isinstance(run, Durable):
            for body in durable_bodies(run):
                for stmt in body:
                    if isinstance(stmt, RunStep) and stmt.kind == 'database':
                        found[stmt.work.path] = stmt.work
    return found


def _attempt_matches(behaviour: Behaviour, attempt: JsonObject) -> bool:
    """Whether the script entry `behaviour` is how `attempt` of a database step ended."""
    match behaviour:
        case ScriptOk():
            return attempt.get('end') == 'completed'
        case ScriptDeclaredError(code=code):
            return attempt.get('end') == 'failed' and attempt.get('error_code') == code
        case ScriptRaises():
            return attempt.get('end') == 'ended_by_horsies' and attempt.get('code') == 'UNHANDLED_EXCEPTION'


def _extra_start_allocation(script: tuple[Behaviour, ...], attempts: list[JsonObject], total: int) -> dict[int, int]:
    """The extra body starts of each attempt of a database step, from its script and its observed attempt ends. The
    counted body start selects the script entry: a start that is not an attempt's own start is an extra start (a fired
    `BEFORE_DATABASE_STEP_COMMIT`). One allocation that fits the ends is enough: every fit gives the same attempt
    results, and the model reports only those."""

    def search(index: int, start: int, remaining: int, chosen: dict[int, int]) -> dict[int, int] | None:
        if index == len(attempts):
            return chosen if remaining == 0 else None
        attempt = attempts[index]
        number = int(attempt['n'])
        for extra in range(remaining + 1):
            entry = script[min(start + extra, len(script)) - 1]
            if _attempt_matches(entry, attempt):
                next_chosen = {**chosen, number: extra} if extra else dict(chosen)
                found = search(index + 1, start + extra + 1, remaining - extra, next_chosen)
                if found is not None:
                    return found
        return None

    found = search(0, 1, total, {})
    assert found is not None, f'{total} extra database starts do not fit the attempts and script'
    return found


def _database_extra_starts(case: Case, observation: JsonObject) -> dict[str, dict[int, int]]:
    """The extra body starts of each database step, by path: the counted starts of the ledger minus its attempts,
    placed on the attempts that the script and the observed ends put them on."""
    starts = _object(observation['ledger'])['starts']
    assert isinstance(starts, list)
    counts = Counter(
        str(_object(start)['path']) for start in starts if _object(start).get('step_kind') == 'database'
    )
    case_works = _database_works(case)
    seen_works = _object(observation['works'])
    found: dict[str, dict[int, int]] = {}
    for path, count in counts.items():
        work = case_works.get(path)
        seen = seen_works.get(path)
        if work is None or not isinstance(seen, dict):
            continue
        attempts = _object(seen).get('attempts')
        if attempts is None:
            continue  # the attempts of this task run could not be read: `read_defects` has the defect
        assert isinstance(attempts, list)
        observed = [_object(attempt) for attempt in attempts]
        total = count - len(observed)
        if total > 0:
            found[path] = _extra_start_allocation(work.script, observed, total)
    return found


def start_ranks_of(observation: JsonObject) -> dict[str, int]:
    """The position of the first begin of each task run among all first begins (`begin_ranks` of the observation). A task
    run whose first attempt was lost at its begin has a rank; one that never began has none."""
    ranks = _object(observation['begin_ranks'])
    return {path: int(rank) for path, rank in ranks.items()}


def entries_of(run: JsonObject) -> list[JsonObject]:
    """The summary entries that the observation shows for a durable run: its value, or the trail of its declared error."""
    end = _object(run['end'])
    if end.get('end') == 'COMPLETED':
        value = end['value']
        if not isinstance(value, dict):
            return []  # a graph run can complete with the payload of a signal: it has no summary
        entries = value.get('entries')
        return [_object(e) for e in entries] if isinstance(entries, list) else []
    trail = run.get('trail')
    return [_object(e) for e in trail] if isinstance(trail, list) else []


def _cancel_races(runs: JsonObject, works: JsonObject) -> dict[str, str]:
    picks: dict[str, str] = {}
    for path, work in works.items():
        view = _object(_object(work)['view'])
        picks[f'cancel_race:{path}'] = 'cancelled' if view.get('class') == 'cancelled' else 'natural'
    for path, run in runs.items():
        end = _object(_object(run)['end'])
        picks[f'cancel_race:{path}'] = 'cancelled' if end.get('end') == 'CANCELLED' else 'natural'
    return picks


def _ending_races(works: JsonObject) -> dict[str, str]:
    """`ending_attempts:<path>` and `ending_end:<path>`: how many attempts of a task run began, and whether the last of them
    ended cancelled (`stopped`) or by itself (`ran_to_end`). `quarantine_attempts:<path>` is the same count, for a step of a run
    whose body raised."""
    picks: dict[str, str] = {}
    for path, work in works.items():
        attempts = _object(work)['attempts']
        if attempts is None:
            continue
        assert isinstance(attempts, list)
        picks[f'ending_attempts:{path}'] = picks[f'quarantine_attempts:{path}'] = str(len(attempts))
        stopped = bool(attempts) and _object(attempts[-1]).get('end') == 'cancelled'
        picks[f'ending_end:{path}'] = 'stopped' if stopped else 'ran_to_end'
    return picks


def _existence(case: Case, runs: JsonObject) -> dict[str, str]:
    """`exists` for each run of the case that the observation lists, else `never_existed` (a start refused in a cancel window)."""
    return {
        f'run_exists:{spec.path}': 'exists' if spec.path in runs else 'never_existed' for spec, _ in iter_runs(case.program)
    }


def _cancel_answers(case: Case, observation: JsonObject) -> dict[str, str]:
    """`cancel_answer:<event>`: the word that the engine gave to an outside cancel (the model picks it for a cancelled run)."""
    events = {int(e['index']): str(e['outcome']) for e in map(_object, observation['events'])}
    return {f'cancel_answer:{i}': events[i] for i, e in enumerate(case.events) if isinstance(e.kind, CancelRun) and i in events}


def _waits(runs: JsonObject) -> dict[str, str]:
    picks: dict[str, str] = {}
    for path, run in runs.items():
        for entry in entries_of(_object(run)):
            if entry.get('s') == 'wait_first':
                picks[f'wait_first:{path}:{entry["i"]}'] = str(entry['winner'])
    return picks


def _send_limits(runs: JsonObject) -> dict[str, str]:
    picks: dict[str, str] = {}
    for path, run in runs.items():
        for entry in entries_of(_object(run)):
            if entry.get('s') == 'send' and entry.get('answer') in ('sent', 'run_limit_full'):
                picks[f'send_limit:{path}:{entry["i"]}'] = str(entry['answer'])
    return picks


def _signal_nodes(runs: JsonObject) -> dict[str, str]:
    picks: dict[str, str] = {}
    for path, run in runs.items():
        steps = _object(run)['steps']
        if steps is None:
            continue  # the steps of this run could not be read: `read_defects` has the defect
        assert isinstance(steps, list)
        for step in steps:
            if step.get('kind') == SIGNAL_WAIT_STEP_KIND and step.get('node') is not None:
                picks[f'signal_wait:{path}.{step["node"]}'] = 'signal' if step.get('end') == 'COMPLETED' else 'timeout'
    return picks


def _ended_sets(case: Case, observation: JsonObject) -> dict[str, frozenset[str]]:
    starts = _object(observation['ledger'])['starts']
    assert isinstance(starts, list)
    digests = {s['path']: s['input_digest'] for s in starts if s['input_digest'] is not None}
    found: dict[str, frozenset[str]] = {}
    for run, _ in iter_runs(case.program):
        if not isinstance(run, Graph):
            continue
        for node in run.nodes:
            if not isinstance(node, TaskNode) or not isinstance(node.waits_for, (AnyOf, QuorumOf)):
                continue
            digest = digests.get(node.work.path)
            bound = {b.node for b in node.bind if isinstance(b, OutcomeOf)}
            members = {ref.node for ref in node.waits_for.refs}
            if digest is None or not members <= bound:
                continue
            ended = {d['node'] for d in digest if d['bound'] == 'outcome' and d['view']['class'] != 'node_not_ended'}
            found[f'ended_set:{run.path}:{node.id}'] = frozenset(ended & members)
    return found


def _start_answer(case: Case, observation: JsonObject) -> dict[str, str]:
    """`start_answer:<root>`: how the first call of the root start answered (a pick only after a lost reply)."""
    started = _object(observation['drive'])['started_how']
    return {f'start_answer:{case.program.path}': str(started)}


def _repeat_answers(case: Case, observation: JsonObject) -> dict[str, str]:
    """`repeat_answer:<event>`: the word that a repeat of the keyed start got (a crash armed for the call gives `maybe_started`)."""
    events = {int(e['index']): str(e['outcome']) for e in map(_object, observation['events'])}
    return {f'repeat_answer:{i}': events[i] for i, e in enumerate(case.events) if isinstance(e.kind, RepeatStart) and i in events}


def choices_of(case: Case, observation: JsonObject) -> Choices:
    """The engine's picks of a case, read from its observation."""
    runs = _object(observation['runs'])
    works = _object(observation['works'])
    picks = {**_cancel_races(runs, works), **_ending_races(works), **_waits(runs), **_send_limits(runs), **_signal_nodes(runs), **_existence(case, runs), **_cancel_answers(case, observation), **_start_answer(case, observation), **_repeat_answers(case, observation)}
    return Choices(
        lost_attempts=lost_attempts_of(works),
        extra_database_starts=_database_extra_starts(case, observation),
        picks=picks,
        ended_sets=_ended_sets(case, observation),
        start_ranks=start_ranks_of(observation),
    )
