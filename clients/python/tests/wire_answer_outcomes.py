"""The recorded outcomes of the core answers, which the tests of the Python and of the TypeScript client both check.

`core/tests/fixtures/wire_answers/outcomes.jsonl` holds one core answer in each line, with the neutral outcome of each
call that reads it (`neutral_outcomes.py`). Together the answers take every choice of form that the core can make in the
answer of an operation (a variant, a member that is there or not, an empty list), and every code of each closed set. So
an answer that one client reads in another way than the other fails the test of that client, and an answer form that is
new in the core fails both until it is recorded.

`refusal_outcomes.json` holds the same for the refusals of `refusals.json`: the neutral reason of each record, and the
outcome of each call for each class of refusal that the spec gives to it.

`context_outcomes.jsonl` holds the replies to a durable body (`context_answer_outcomes.py`).

`python -m tests.wire_answer_outcomes`, run in `clients/python`, writes the three files again. Read their diff.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from functools import cache
from typing import Any, Final, cast

import horsies
from tests.answer_record import OutcomeKinds, RecordWriter, compact, kinds_of, print_never_read, write_record
from tests.context_answer_outcomes import write_context_record
from tests.neutral_outcomes import Json, kind_of_class, neutral
from tests.spec_call_outcomes import LOST_REPLY_REASONS, outcomes_of_calls
from tests.wire_answer_calls import CALLS, WORKFLOW_UUID, Call, CoreStandIn, outcome_on, surface_over
from tests.wire_answer_samples import FIXTURES, AnswerSample, AnswerShapes, SampleValues, WireReplyBytes, event_samples

RECORDED: Final = FIXTURES / 'outcomes.jsonl'
RECORDED_REFUSALS: Final = FIXTURES / 'refusal_outcomes.json'

# --- What the core guarantees and a shape does not state

_EVENTS: Final[dict[str, object]] = event_samples()
_POSITION: Final[str] = horsies.FeedPosition('EVENT', 1, 9).to_text()

_OPTIONS: Final[Mapping[str, Mapping[str, tuple[str, ...]]]] = {
    'send_task_in_caller': {'verb': ('task_send', 'task_send_keyed'), 'definition': ('task',)},
    'send_task_batch_in_caller': {'verb': ('task_send_batch', 'task_send_batch_keyed'), 'definition': ('task',)},
    'rerun_task_run_in_caller': {'verb': ('task_rerun', 'task_rerun_keyed'), 'definition': ('task', 'task_by_id')},
    'start_workflow_in_caller': {'verb': ('workflow_start', 'workflow_start_keyed'), 'definition': ('workflow',)},
    'start_workflow_batch_in_caller': {
        'verb': ('workflow_start_batch', 'workflow_start_batch_keyed'),
        'definition': ('workflow',),
    },
    'rerun_workflow_run_in_caller': {
        'verb': ('workflow_rerun', 'workflow_rerun_keyed'),
        'definition': ('workflow', 'workflow_by_id'),
    },
    'signal_workflow_in_caller': {'verb': ('signal',), 'definition': ('signal_target',)},
    'signal_or_start_workflow_in_caller': {'verb': ('signal_or_start',), 'definition': ('workflow',)},
    # SAFETY: a wire event is `["FeedNotice", [<family>, <notice>]]` (`core/tests/fixtures/event_wire/vectors.json`)
    'read_history': {'notice': tuple(name for name, wire in _EVENTS.items() if cast('Any', wire)[1][0] == 'WorkflowRun')},
    'repeat': {
        'repaired': (
            'send_task',
            'send_task_batch',
            'start_workflow',
            'start_workflow_batch',
            'signal_workflow',
            'rerun_task_run',
            'rerun_workflow_run',
        )
    },
}
"""The members of an answer that hold fewer options for one operation than their shape has."""

_IN_CALLER: Final[tuple[str, ...]] = tuple(name for name in CALLS if name.endswith('_in_caller'))

_ERROR_DATA: Final[bytes] = b'{"why":"x"}'
_RETURNED_OUTCOME: Final[bytes] = (
    b'{"v":1,"kind":"FAILED_OUTCOME","outcome":"NotSent","code":"DATABASE_UNREACHABLE","message":"no route",'
    b'"cause":null,"data_text":null,"ended_at_micros":null}'
)
"""The stored data of an end whose body returned a failed outcome: the core writes it with the code of that end."""

_ONE_RUN: Final[Mapping[str, str]] = dict.fromkeys(('run', 'runs', 'id', 'command_id', 'call'), 'run')
"""A held call names its run in several members: they hold one id."""


def sample_values_of(operation: str) -> SampleValues:
    return SampleValues(
        texts={
            # The answer of `feed.current_position` is the text of a position.
            **dict.fromkeys(('position', 'last_position', 'answer'), (_POSITION,)),
            'timezone': ('UTC',),
            'error_code': ('SAMPLE_ERROR', 'OTHER_ERROR'),
            'code': ('SAMPLE_ERROR', 'OTHER_ERROR', 'FAILED_OUTCOME_RETURNED'),
            'task_name': ('sample_task',),
            'workflow_name': ('sample_flow', 'sample_graph') if operation in _IN_CALLER else ('sample_flow',),
            'name': ('sample_task',),
            'id': (horsies.WorkerId(3).to_text(),),
        },
        slots={
            'data': (_ERROR_DATA, _RETURNED_OUTCOME),
            'error_data': (_ERROR_DATA, _RETURNED_OUTCOME),
            'notice': (b'null',),
        },
        documents={'FeedNotice': _EVENTS},
        options=_OPTIONS.get(operation, {}),
        same_fact=_ONE_RUN if operation in _IN_CALLER else {},
        # The answer of a signal names the run that took it, which the call named.
        ids_of_the_call={'workflow_run_id': WORKFLOW_UUID} if operation in ('signal_workflow', 'repeat') else {},
    )


_OPEN_STATES: Final[frozenset[str]] = frozenset({'PENDING', 'READY', 'STARTED'})

_END_BY_OUTCOME: Final[Mapping[str, str]] = {
    'succeeded': 'COMPLETED',
    'cancelled': 'CANCELLED',
    'deadline_passed': 'DEADLINE_PASSED',
    'failed': 'FAILED',
    'system_failure': 'FAILED',
    'end_join_not_met': 'FAILED',
    'end_join_not_met_erased': 'FAILED',
}
"""The end of a step by its outcome. A step that was skipped or released, or that is open, has no end."""


# SAFETY: the functions below read and complete the JSON of one answer; each member that they name is in the shape of its operation (`shapes.json`).
def _settle_step(step: dict[str, Any]) -> bool:
    """The state, the end and the times of a step follow from its outcome (`broker/workflow_reads.rs`)."""
    outcome: dict[str, Any] = step.get('outcome') or {'kind': 'none'}
    kind: str = outcome['kind']
    match kind:
        case 'none':
            # An ended step with no outcome is a join, or the record of a call whose answer is no value.
            step['state'] = step['state'] if step['state'] in _OPEN_STATES else 'SUCCEEDED'
            step['end'] = None if step['state'] in _OPEN_STATES else 'COMPLETED'
        case 'signal_consumed':
            step.update(state='SUCCEEDED', end='COMPLETED', kind='SIGNAL_WAIT')
            if outcome.get('payload') is None:
                return False
        case 'node_skipped':
            step.update(state='SKIPPED', end=None, node_id=outcome['node'])
        case 'child_step_released':
            step.update(state='RELEASED', end=None, kind='CHILD', child_workflow_run_id=outcome['child'])
            step['ended_at'] = outcome['released_at']
        case _:
            step['end'] = _END_BY_OUTCOME[kind]
            by_end = {'COMPLETED': 'SUCCEEDED', 'FAILED': 'FAILED'}
            # A child step whose run was cancelled is stored as failed; a step that the run stopped, as cancelled.
            step['state'] = by_end.get(step['end'], 'CANCELLED' if step['state'] == 'CANCELLED' else 'FAILED')
    is_open = step['state'] in _OPEN_STATES
    return is_open == (step.get('ended_at') is None)


def _settle_attempt(attempt: dict[str, Any]) -> bool:
    """The end of an attempt follows from its cause, and an ended attempt has a worker and its times."""
    ended = attempt['status']['kind'] == 'final'
    match attempt['cause']['kind']:
        case 'no_cause':
            end = 'COMPLETED'
        case 'cancel':
            end = 'CANCELLED'
        case 'deadline':
            end = 'DEADLINE_PASSED'
        case 'stopped_at_stop_request':
            return False
        case _:
            end = 'FAILED'
    if ended:
        attempt['status']['end'] = end
    return not ended or all(attempt.get(name) is not None for name in ('worker_id', 'claimed_at', 'ended_at', 'ended_by'))


def _settle_listed_run(run: dict[str, Any]) -> bool:
    """The kind of a listed run, its form, its state and its version agree."""
    of_task = run['run']['kind'] == 'task'
    return (
        of_task
        == (run['form'] == 'TASK')
        == (run['state']['kind'] == 'task')
        == (run.get('workflow_version') is None)
    )


def _error_data_fits(value: object, area: bytes) -> bool:
    """Whether each end with error data has the data of its code: only an end whose body returned a failed outcome holds
    a stored outcome, and it always does."""
    match value:
        case dict():
            # SAFETY: a part of the parsed JSON of an answer; a value slot has `offset` and `length`
            members = cast('dict[str, Any]', value)
            code = _end_code_of(members)
            data = members.get('data', members.get('error_data'))
            if code is not None and ('data' in members or 'error_data' in members or code == _RETURNED_CODE):
                slot = data['value'] if data is not None and data['kind'] == 'decoded' else None
                stored = None if slot is None else area[slot['offset'] : slot['offset'] + slot['length']]
                erased = data is not None and slot is None
                if not erased and (stored == _RETURNED_OUTCOME) != (code == _RETURNED_CODE):
                    return False
            return all(_error_data_fits(member, area) for member in members.values())
        case list():
            return all(_error_data_fits(item, area) for item in cast('list[object]', value))
        case _:
            return True


_RETURNED_CODE: Final[str] = 'FAILED_OUTCOME_RETURNED'


# SAFETY: `members` is an object of the parsed JSON of an answer: the end of a run or of a step has `code`, the end of an attempt or of a task run `cause`.
def _end_code_of(members: Mapping[str, Any]) -> str | None:
    """The code of a failed end: its own `code`, or the code of its `cause`. `None`: the object is no failed end."""
    if members.get('kind') == 'failed':
        return members['code']
    cause = members.get('cause')
    if not isinstance(cause, dict) or 'error_data' not in members and 'attempt' not in members:
        return None
    of_cause = cast('dict[str, Any]', cause)
    match of_cause['kind']:
        case 'built_in':
            return of_cause['code']
        case 'declared_error':
            return of_cause['error']['code']
        case _:
            return None


def settle(operation: str, sample: AnswerSample) -> bool:
    """Gives the members of an answer that depend on another member the value that the core gives them. `False`: the core
    never makes such an answer."""
    return _settle_answer(operation, sample.answer) and _error_data_fits(sample.answer, sample.values)


def _settle_answer(operation: str, answer: dict[str, Any]) -> bool:
    match operation:
        case 'read_step':
            return _settle_step(answer)
        case 'read_steps':
            return all(_settle_step(step) for step in answer['items'])
        case 'read_attempts':
            return all(_settle_attempt(attempt) for attempt in answer['attempts'])
        case 'list_runs':
            return all(_settle_listed_run(run) for run in answer['items'])
        case 'list_limit_runs':
            return all(_settle_listed_run(limited['summary']) for limited in answer['runs'])
        case 'check_live':
            return answer['kind'] != 'problems' or bool(answer['problems'])
        case _ if operation in _WORKFLOW_READS:
            return all(_settle_workflow_detail(detail) for detail in _workflow_details(answer))
        case _ if operation in _IN_CALLER:
            return all(_named_runs(answer))
        case _:
            return True


def _named_runs(value: object) -> Iterator[bool]:
    """For each list of the runs of a held call, whether it names one: a held call always names its runs."""
    match value:
        case dict():
            for name, member in cast('dict[str, object]', value).items():
                if name == 'runs':
                    yield bool(member)
                yield from _named_runs(member)
        case list():
            for item in cast('list[object]', value):
                yield from _named_runs(item)
        case _:
            return


def _definitions_in(value: object) -> Iterator[Mapping[str, Any]]:
    """The definition of each held call in an answer."""
    match value:
        case dict():
            # SAFETY: a part of the parsed JSON of an answer
            for name, member in cast('dict[str, Any]', value).items():
                if name == 'definition':
                    yield member
                else:
                    yield from _definitions_in(member)
        case list():
            for item in cast('list[object]', value):
                yield from _definitions_in(item)
        case _:
            return


def _names_the_target(call: str, definition: Mapping[str, Any]) -> bool:
    """Whether a held call of `call` has `definition`: a call by an id names no definition, and the others name the one
    of their target."""
    by_id, graph = 'by id' in call, 'graph' in call
    match definition['kind']:
        case 'workflow':
            fits = (definition['form']['kind'] == 'graph') == graph == (definition['workflow_name'] == 'sample_graph')
            return fits and not by_id
        case 'workflow_by_id':
            return by_id and (definition['form']['kind'] == 'graph') == graph
        case 'task':
            return not by_id
        case 'task_by_id':
            return by_id
        case _:
            return True


_OUTBOX_ANSWERS: Final[frozenset[str]] = frozenset({'queued', 'app_outbox', 'deferred', 'outboxed'})
"""The variants of an answer in a caller transaction that only a transaction on an app database gives."""


_WORKFLOW_READS: Final[frozenset[str]] = frozenset(
    {'read_workflow_state', 'wait_workflow_run', 'wait_change', 'wait_change_after'}
)
"""The operations whose answer holds the facts of one workflow run."""


def _workflow_details(value: object) -> Iterator[dict[str, Any]]:
    """The facts of each workflow run in an answer: the objects that name a form beside a workflow run id."""
    match value:
        case dict():
            # SAFETY: a part of the parsed JSON of an answer
            members = cast('dict[str, Any]', value)
            if 'run' in members and isinstance(members['run'], dict) and 'form' in members['run']:
                yield members
            for member in members.values():
                yield from _workflow_details(member)
        case list():
            for item in cast('list[object]', value):
                yield from _workflow_details(item)
        case _:
            return


def _settle_workflow_detail(detail: dict[str, Any]) -> bool:
    """Only a graph run ends with an unmet end join."""
    if str((detail.get('end') or {'kind': 'open'})['kind']).startswith('end_join_not_met'):
        detail['run']['form'] = 'GRAPH'
    return True


def _form_that_reads(call: str) -> str | None:
    """The form of the runs that `call` reads: the core refuses a run of another definition. `None`: a run by its id."""
    if call == 'app.workflow_run':
        return None
    return 'GRAPH' if call.endswith(('.graph', '(graph)')) else 'DURABLE_FUNCTION'


def can_read(operation: str, call: str, answer: Mapping[str, Any]) -> bool:
    """Whether the core gives `answer` to `call`: another call of the same operation can have other variants."""
    if operation in _WORKFLOW_READS:
        form = _form_that_reads(call)
        return form is None or all(detail['run']['form'] == form for detail in _workflow_details(answer))
    if operation not in _IN_CALLER:
        return True
    if call.startswith('outbox_transaction.') != (answer['kind'] in _OUTBOX_ANSWERS):
        return False
    if not all(_names_the_target(call, definition) for definition in _definitions_in(answer)):
        return False
    written = answer['kind'] == 'written' or answer.get('outcome', {}).get('kind') == 'written'
    may_be_written = answer['kind'] in ('written', 'horsies', 'held') and 'rerun' in call or 'send' in call
    return answer['kind'] in _OUTBOX_ANSWERS or not may_be_written or written != ('_keyed' in call)


# --- The kinds of an outcome


DECLARED_ERROR: Final = OutcomeKinds('SAMPLE_ERROR', None)
"""The declared error of the sample definitions: an outcome of its own."""


@cache
def kinds_of_spec() -> Mapping[str, frozenset[OutcomeKinds]]:
    """The outcomes that the spec gives to each call, with their reasons, by the id of the call."""
    of_calls: dict[str, frozenset[OutcomeKinds]] = {}
    for call, outcomes in outcomes_of_calls().items():
        of_calls[call] = frozenset(
            DECLARED_ERROR
            if outcome == 'DECLARED'
            else OutcomeKinds(kind_of_class(outcome), _REASON_KINDS.get(reason) or kind_of_class(reason) if reason else None)
            for outcome, reasons in outcomes.reasons_of.items()
            for reason in (reasons or (None,))
        )
    return of_calls


_REASON_KINDS: Final[Mapping[str, str]] = dict.fromkeys(LOST_REPLY_REASONS, 'LOST_REPLY')
"""The spec names the lost reply by its two repairs; the outcome holds one kind of reason with its `retry`."""


def spec_id_of(call: str) -> str:
    """The id that the spec gives to `call`: `app.state.workflow` for `app.state.workflow (graph)`. A read of a held call
    has its verb, and the kind of its run in parentheses is part of the id of the table only."""
    return call.split(' (')[0]


# --- The record


def outcomes_of(runner: asyncio.Runner, operation: str, sample: AnswerSample) -> dict[str, Json]:
    """The neutral outcome of each call that reads `sample`. A call that the answer is not for raises a defect: it has
    no entry (a held send does not read the answer of a held start)."""
    found: dict[str, Json] = {}
    for name, call in CALLS[operation].items():
        if not can_read(operation, name, sample.answer):
            continue
        try:
            found[name] = neutral(outcome_on(runner, call(surface_over(CoreStandIn(True, sample.reply())))))
        except horsies.HorsiesDefect:
            continue
    return found


@dataclass(frozen=True)
class AppFamily:
    """The calls of an app, of a caller transaction and of an outbox. `refused`: the outcomes that a refusal gives to each
    call."""

    refused: Mapping[str, frozenset[OutcomeKinds]]

    @property
    def operations(self) -> tuple[str, ...]:
        return tuple(CALLS)

    def answer_type(self, shapes: AnswerShapes, operation: str) -> int:
        return shapes.operations[operation]['answer']

    def sample_values(self, operation: str) -> SampleValues:
        return sample_values_of(operation)

    def settle(self, operation: str, sample: AnswerSample) -> bool:
        return settle(operation, sample)

    def outcomes_of(self, runner: asyncio.Runner, operation: str, sample: AnswerSample) -> dict[str, Json]:
        return outcomes_of(runner, operation, sample)

    def wanted(self, operation: str) -> dict[str, set[OutcomeKinds]]:
        return {
            call: set(kinds_of_spec()[spec_id_of(call)] - self.refused.get(call, frozenset())) for call in CALLS[operation]
        }


# --- The refusals


# SAFETY: a record of `refusals.json` is a JSON object; `field` holds the text of each client family (`answer_fixtures.rs`).
def refusal_records() -> list[dict[str, Any]]:
    """Each refusal record of the core, with the texts of the Python client."""
    fixture = json.loads((FIXTURES / 'refusals.json').read_text(encoding='utf-8'))
    return [
        {**record, 'field': record['field']['PYTHON']} if isinstance(record.get('field'), dict) else record
        for record in fixture['records']
    ]


_REPAIRED_BY_THE_SAME_CALL: Final[frozenset[str]] = frozenset(
    {'register_feed_reader', 'unregister_feed_reader', 'read_feed'}
)
"""The writes whose lost reply the core repairs by the same call (`LostReplyRepair::CallAgain`); a repeat of its record
repairs every other one."""


def _lost_reply_code_of(operation: str) -> str:
    """The code of a lost reply of `operation`. The refusal list of an operation does not name it."""
    return 'OUTCOME_UNKNOWN_CALL_AGAIN' if operation in _REPAIRED_BY_THE_SAME_CALL else 'OUTCOME_UNKNOWN'


_CODES_OF_AN_ATTEMPT: Final[frozenset[str]] = frozenset({'COMMAND_ON_OWN_RUN'})
"""The core gives it only to a command that a body sends (`NoWait` in `core/src/operations/commands/run_commands`)."""


def refusal_codes_of(operation: str, call: str) -> frozenset[str]:
    """The refusal codes that the core can give to `call`, a call of `operation`."""
    fixture = json.loads((FIXTURES / 'refusals.json').read_text(encoding='utf-8'))
    listed = {code for index in fixture['codes_of_operations'][operation] for code in fixture['code_lists'][index]}
    of_attempt = _CODES_OF_AN_ATTEMPT if call.startswith('no_wait_app.') else frozenset[str]()
    return frozenset({*listed, _lost_reply_code_of(operation), *of_attempt})


@dataclass(frozen=True)
class RecordNotForThisCall:
    """The call raises a defect for the record: it names a run of the other kind, or a class that only another call of
    the operation meets."""


def refused_outcome(runner: asyncio.Runner, call: Call, record: Mapping[str, Any]) -> object | RecordNotForThisCall:
    """The outcome of `call` when the core refuses it with `record`."""
    reply = WireReplyBytes(json.dumps(record).encode('utf-8'), b'')
    try:
        return outcome_on(runner, call(surface_over(CoreStandIn(False, reply))))
    except horsies.HorsiesDefect:
        return RecordNotForThisCall()


def refusal_outcomes(
    runner: asyncio.Runner,
) -> tuple[dict[int, dict[str, Json]], dict[str, dict[str, OutcomeKinds]]]:
    """The neutral reason of each record that some call takes, by its index, and the outcomes of each call by the class
    of the refusal. Two codes of one class that a call answers in two ways are an error of the client."""
    records = refusal_records()
    reasons: dict[int, dict[str, Json]] = {}
    of_calls: dict[str, dict[str, OutcomeKinds]] = {}
    for operation, calls in CALLS.items():
        for name, call in calls.items():
            codes = refusal_codes_of(operation, name)
            of_classes = of_calls.setdefault(name, {})
            for index, record in enumerate(records):
                if record['code'] not in codes:
                    continue
                outcome = refused_outcome(runner, call, record)
                if isinstance(outcome, RecordNotForThisCall):
                    continue
                found = neutral(outcome)
                kinds = kinds_of(found)
                if kinds not in kinds_of_spec()[spec_id_of(name)]:
                    continue
                assert of_classes.setdefault(record['class'], kinds) == kinds, (name, record, kinds)
                if kinds.reason is not None:
                    # SAFETY: a neutral outcome with a reason is an object with the object `reason`.
                    reason = cast('dict[str, dict[str, Json]]', found)['reason']
                    assert reasons.setdefault(index, reason) == reason, (name, record, reason)
    return reasons, of_calls


def refusal_record_text(
    reasons: Mapping[int, Mapping[str, Json]], of_calls: Mapping[str, Mapping[str, OutcomeKinds]]
) -> str:
    """The text of `refusal_outcomes.json`: one line for each reason and for each call."""
    lines = [f'{json.dumps(str(index))}:{compact(reason)}' for index, reason in sorted(reasons.items())]
    calls = [
        f'{json.dumps(name)}:{compact({kind: [found.outcome, found.reason] for kind, found in of_classes.items()})}'
        for name, of_classes in of_calls.items()
    ]
    return '{\n"reasons":{\n' + ',\n'.join(lines) + '\n},\n"calls":{\n' + ',\n'.join(calls) + '\n}\n}\n'


def main() -> None:
    with asyncio.Runner() as runner:
        reasons, of_calls = refusal_outcomes(runner)
        refused = {call: frozenset(kinds.values()) for call, kinds in of_calls.items()}
        recorded, never = RecordWriter(AppFamily(refused), runner, print).record()
        write_context_record(runner)
    write_record(RECORDED, recorded)
    print_never_read(RECORDED, len(recorded), never)
    text = refusal_record_text(reasons, of_calls)
    _ = RECORDED_REFUSALS.write_text(text, encoding='utf-8')
    print(f'{len(reasons)} reasons and {len(of_calls)} calls in {RECORDED_REFUSALS} ({len(text):,} bytes)')
    unread = sorted({record['code'] for index, record in enumerate(refusal_records()) if index not in reasons})
    print(f'records whose reason no call gives: {unread}')


if __name__ == '__main__':
    main()
