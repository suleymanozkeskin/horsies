# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A first comparison of an observation with the model (the checks `model_end`, `effects_once` and `signals_once` in short).

The checker of design 4 replaces it. It is here so that package 4 can name the cases where the engine and the model differ:
it never changes the model. A difference is data: a subject, what the model says, what the engine did.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from tests.e2e.generated.case import Case
from tests.e2e.generated.choices import choices_of
from tests.e2e.generated.model import (
    ChoiceRefused,
    Expectation,
    expect,
    end_json,
    view_json,
)
from tests.e2e.generated.views import JsonObject


@dataclass(frozen=True, slots=True)
class Difference:
    """One place where the observation differs from the model. `kind` says what was compared."""

    kind: str
    subject: str
    expected: object
    observed: object


def _object(value: object) -> JsonObject:
    assert isinstance(value, dict), value
    return value


def _loosen(value: Any) -> Any:
    """The form that the comparison uses: the cause inside an `outcome_returned` view is read from the text of an end
    detail, which names the class and the class code only. Only the class of that cause is compared."""
    if isinstance(value, dict):
        loosened = {key: _loosen(item) for key, item in value.items()}
        if loosened.get('class') == 'outcome_returned' and isinstance(loosened.get('cause'), dict):
            loosened['cause'] = {'class': loosened['cause'].get('class')}
        return loosened
    if isinstance(value, list):
        return [_loosen(item) for item in value]
    return value


def compare(case: Case, observation: JsonObject) -> list[Difference]:
    """Every difference between the observation and the model that follows the engine's picks."""
    choices = choices_of(case, observation)
    expectation = expect(case, choices)
    if isinstance(expectation, ChoiceRefused):
        return [Difference('pick_outside_allowed_set', expectation.subject, 'an allowed pick', expectation.cause)]
    found: list[Difference] = []
    found.extend(_compare_runs(expectation, observation))
    found.extend(_compare_works(expectation, observation))
    found.extend(_compare_signals(expectation, observation))
    found.extend(_compare_effects(expectation, observation))
    return found


def _compare_runs(expectation: Expectation, observation: JsonObject) -> list[Difference]:
    runs = _object(observation['runs'])
    found: list[Difference] = []
    for path, run in expectation.runs.items():
        seen = runs.get(path)
        if seen is None:
            if not run.possible:
                found.append(Difference('run_missing', path, end_json(run.end), None))
            continue
        observed = _object(_object(seen)['end'])
        expected = end_json(run.end)
        if _loosen(observed) != _loosen(expected):
            found.append(Difference('model_end', path, expected, observed))
    for path in runs:
        if path not in expectation.runs and path not in expectation.open_runs:
            found.append(Difference('run_unexpected', path, None, _object(_object(runs[path])['end'])))
    for path in expectation.open_runs:
        seen = runs.get(path)
        if seen is not None and _object(_object(seen)['end']).get('end') != 'OPEN':
            found.append(Difference('open_run_ended', path, {'end': 'OPEN'}, _object(_object(seen)['end'])))
    return found


def _compare_works(expectation: Expectation, observation: JsonObject) -> list[Difference]:
    works = _object(observation['works'])
    found: list[Difference] = []
    for path, work in expectation.works.items():
        seen = works.get(path)
        if seen is None:
            if work.effect != 'possible' and work.attempts_min > 0:
                found.append(Difference('work_missing', path, view_json(work.view), None))
            continue
        observed = _object(seen)
        if _loosen(observed['view']) != _loosen(view_json(work.view)):
            found.append(Difference('work_view', path, view_json(work.view), observed['view']))
        attempts = observed['attempts']
        assert isinstance(attempts, list)
        if not work.attempts_min <= len(attempts) <= work.attempts_max:
            found.append(
                Difference('work_attempts', path, [work.attempts_min, work.attempts_max], len(attempts))
            )
    for path in works:
        if path not in expectation.works:
            found.append(Difference('work_unexpected', path, None, _object(works[path])['view']))
    return found


def _compare_signals(expectation: Expectation, observation: JsonObject) -> list[Difference]:
    events = observation['events']
    assert isinstance(events, list)
    observed = {int(e['index']): e['outcome'] for e in events}
    found: list[Difference] = []
    for facts in expectation.signals.values():
        for fact in facts:
            if observed.get(fact.event_index) != fact.outcome:
                found.append(Difference('signal_outcome', f'event {fact.event_index}', fact.outcome, observed.get(fact.event_index)))
    return found


def _compare_effects(expectation: Expectation, observation: JsonObject) -> list[Difference]:
    ledger = _object(observation['ledger'])
    effects = ledger['effects']
    db_rows = _object(ledger['db_rows'])
    assert isinstance(effects, list)
    applied = {(e['step_kind'], e['path']) for e in effects} | {('database', path) for path in db_rows}
    found: list[Difference] = []
    for missing in sorted(expectation.effects_required() - applied):
        found.append(Difference('effect_missing', f'{missing[0]} {missing[1]}', 'applied', 'absent'))
    for extra in sorted(applied - expectation.effects_possible()):
        found.append(Difference('effect_unexpected', f'{extra[0]} {extra[1]}', 'absent', 'applied'))
    return found
