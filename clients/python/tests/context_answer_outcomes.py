"""The record of the replies to a durable body: what each call of a body makes of each reply of the core.

`context_outcomes.jsonl` is made from the shapes that the core states (`tests/answer_record.py`), as the record of the
app calls is. It has two parts: the answers, and the replies that hold no answer (the run waits, the wake-up stops, the
core refused or failed the call). `python -m tests.wire_answer_outcomes` writes it with the record of the app calls.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Iterator, Mapping
from functools import cache
from typing import Any, Final, cast

import perennial
from tests.answer_record import OutcomeKinds, RecordWriter, kinds_of, print_never_read, write_record
from tests.context_answer_calls import CONTEXT_CALLS, ENCODED, ERASED, ContextCall, MemberKind, context_over
from tests.json_values import Json, JsonObject, object_of, objects_in, objects_of, text_of, whole_number_of
from tests.neutral_outcomes import kind_of_class, neutral
from tests.run_ends import (
    CHILD_ENDS,
    MESSAGE,
    RETURNED_CODE,
    STEP_ENDS,
    TASK_ENDS,
    WORKFLOW_ENDS,
    EndCodes,
    settle_task_end,
)
from tests.spec_call_outcomes import CallOutcomes, outcomes_of_calls
from tests.wire_answer_calls import WORKFLOW_UUID
from tests.wire_answer_samples import FIXTURES, AnswerSample, AnswerShapes, SampleValues, WireReplyBytes, core_texts

RECORDED_CONTEXT: Final = FIXTURES / 'context_outcomes.jsonl'

SUSPENDED: Final = OutcomeKinds('SUSPENDED', None)
"""The body stops at the call: the run waits, or the wake-up ends."""

DEFECT: Final = OutcomeKinds('DEFECT', None)
"""The call raises `PerennialDefect`."""

UNREADABLE_RECORD: Final = OutcomeKinds('UNREADABLE_RECORD', None)
"""A recorded value does not read as the body declares it. The wake-up ends, and the core quarantines the run."""

# --- What the core guarantees and a shape does not state

_ERROR_DATA: Final = b'{"why":"x"}'
_RETURNED_OUTCOME: Final = (
    b'{"v":1,"kind":"FAILED_OUTCOME","outcome":"NotSent","code":"DATABASE_UNREACHABLE","message":"no route",'
    b'"cause":null,"data_text":null,"ended_at_micros":null}'
)
_JOIN_DETAIL: Final = (
    b'{"not_completed_node_ids":["pay"],"total_not_completed":2,"primary_error_code":null,"primary_error_message":null}'
)

_PLAIN: Final = b'\x00'
"""The header of a stored value that no value codec changed."""

_OF_CODEC: Final = b'\x01'
"""The header of a stored value that the value codec of the app wrote."""

_OUTPUTS: Final = (_PLAIN + b'1', _OF_CODEC + ENCODED + b'1', _OF_CODEC + ERASED)
"""The stored forms of an output or of a published value."""

_DATA_OF_CODE: Final[Mapping[str, bytes | None]] = {
    'SAMPLE_ERROR': _ERROR_DATA,
    'OTHER_ERROR': _ERROR_DATA,
    'FAILED_OUTCOME_RETURNED': _RETURNED_OUTCOME,
    'END_JOIN_NOT_MET': _JOIN_DETAIL,
    'RESULT_TOO_LARGE': None,
}
"""The error data that the core stores with each code of a failure. `OTHER_ERROR` is a code that no definition of the
test declares. The one built-in code with no data is a failure of every kind of run and of step."""

_ENDS_OF_FACT: Final[Mapping[str, EndCodes]] = {'task_ended': TASK_ENDS, 'workflow_ended': WORKFLOW_ENDS}
"""The codes that the end of a watched run can have, by the form of the end."""

_ENDED: Final[Mapping[str, str]] = {
    'COMPLETED': 'result',
    'FAILED': 'failure',
    'CANCELLED': 'cancel_cause',
    'EXPIRED': 'deadline_cause',
}
"""The fact that each end of a run has."""

_ENDED_STATES: Final[Mapping[str, str]] = {
    'COMPLETED': 'COMPLETED',
    'FAILED': 'FAILED',
    'CANCELLED': 'CANCELLED',
    'EXPIRED': 'DEADLINE_PASSED',
}

_COMMAND_STATES: Final[Mapping[str, frozenset[str]]] = {
    'run_already_ended': frozenset(_ENDED),
    'not_allowed_in_state': frozenset(
        {'ACTIVE', 'PAUSED', 'QUARANTINED', 'ENDING', 'QUARANTINED_WHILE_ENDING', 'QUARANTINED_WHILE_PAUSED'}
    ),
}
"""The states that a refusal of a command can name."""


_OF_A_NEW_RUN: Final = ('priority', 'retention', 'key', 'key.keep', 'delay')
"""The arguments of a send and of a start that the core can refuse and record."""

_OF_A_START: Final = (*_OF_A_NEW_RUN, 'workflow', 'deadline')

_START_CODES: Final = (
    'COUNT_OUT_OF_RANGE',
    'NAME_INVALID',
    'DURATION_OUT_OF_RANGE',
    'DUE_TIME_OVER_MAXIMUM',
    'DEADLINE_NOT_AFTER_DUE_TIME',
)

_RECORDED_REFUSALS: Final[Mapping[str, Mapping[str, tuple[str, ...]]]] = {
    'send': {'code': (*_START_CODES, 'QUEUE_NAME_INVALID'), 'field': (*_OF_A_NEW_RUN, 'task', 'queue', 'start_by')},
    'start': {'code': _START_CODES, 'field': _OF_A_START},
    'signal_or_start': {
        'code': (*_START_CODES, 'TEXT_SIZE_OUT_OF_RANGE', 'SIGNAL_NAME_RESERVED'),
        'field': (*_OF_A_START, 'payload', 'match_key', 'dedup_key'),
    },
}
"""The codes and the fields of a refused argument that the core records for a send, a start and a signal-or-start:
the ones that the conversions of their refusals give (`core/operations/src/operations/sends/*/convert.rs`,
`SignalValidationError` and `SignalOrStartError` in `core/store/src/workflow_engine/signals`). A send and a start
with a key can also record `TEXT_SIZE_OUT_OF_RANGE` for the key. The record leaves it out: a call with no key reads the
same answers, and its code set does not hold the code."""

_OPTIONS: Final[Mapping[str, Mapping[str, tuple[str, ...]]]] = {
    **_RECORDED_REFUSALS,
    'start_step': {'kind': ('QUEUED_TASK',)},
    'start_steps': {'kind': ('QUEUED_TASK',)},
    'start_child': {'kind': ('CHILD_WORKFLOW',)},
    **{
        operation: {'cancel_cause': tuple(sorted(ends.cancels)), 'deadline_cause': tuple(sorted(ends.deadlines))}
        for operation, ends in (
            ('run_step', STEP_ENDS),
            ('run_inline_step', STEP_ENDS),
            ('run_database_step', STEP_ENDS),
            ('run_child', CHILD_ENDS),
        )
    },
}
"""The members of an answer that hold fewer options for one operation than their shape has."""


def _sample_values(operation: str) -> SampleValues:
    framed = operation in ('wait_first', 'wait_all', 'read_other_run')
    return SampleValues(
        texts={
            'error_code': tuple(_DATA_OF_CODE),
            'code': ('SAMPLE_ERROR', 'OTHER_ERROR'),
            'task_name': ('sample_task',),
            'workflow_name': ('sample_flow', 'sample_graph'),
            'limit_name': ('sample_limit',),
            **{name: (text,) for name, text in core_texts().items()},
        },
        slots={
            'error_data': (_ERROR_DATA, _RETURNED_OUTCOME, _JOIN_DETAIL),
            'data': (_ERROR_DATA, _RETURNED_OUTCOME),
            'payload': (b'{"n":1}',),
            'stored_value': _OUTPUTS,
            'stored_result': (*_OUTPUTS, _PLAIN + _ERROR_DATA, _PLAIN + _RETURNED_OUTCOME, _PLAIN + _JOIN_DETAIL),
            'stored_error_data': (_PLAIN + _ERROR_DATA, _PLAIN + _RETURNED_OUTCOME, _OF_CODEC + ERASED),
            'carry': (b'1',),
        },
        documents={},
        options=_OPTIONS.get(operation, {}),
        # The run that a signal started or reached is its receiver.
        same_fact={'workflow_run_id': 'run'} if operation == 'signal_or_start' else {},
        # The answer of a call on a run names the run that the call named.
        ids_of_the_call={'workflow_run_id': WORKFLOW_UUID} if framed or operation == 'signal' else {},
    )


# The functions below read the JSON of one answer. Each member that they name is in the shape of its call (`shapes.json`), and
# a kind that they do not name fails with its name.


def _slot(slot: Json, values: bytes) -> bytes | None:
    """The bytes of a value slot; `None` for a member with no slot."""
    if slot is None:
        return None
    place = object_of(slot)
    offset = whole_number_of(place['offset'])
    return values[offset : offset + whole_number_of(place['length'])]


def _code_that_fits(code: str, data: bytes | None) -> str:
    """`code`, or the first code whose failures store `data` when `code` stores other data."""
    if _DATA_OF_CODE[code] == data:
        return code
    return next(one for one, stored in _DATA_OF_CODE.items() if stored == data)


def _settle_step_outcome(outcome: JsonObject, values: bytes) -> bool:
    """A step that ended by its deadline has the cause as its code and no error data; another failure has the code of its data.
    Each end has its time, and a cancelled step has one of the two causes. A child step is kept running when its parent run
    ends, and no body of the parent runs after that."""
    match text_of(outcome['kind']):
        case 'failed':
            data = _slot(outcome.get('error_data'), values)
            passed = outcome.get('deadline_cause')
            code = text_of(outcome['error_code'])
            outcome['error_code'] = _code_that_fits(code, data) if passed is None else passed
            if outcome['error_code'] == RETURNED_CODE:
                outcome['error_message'] = MESSAGE
            return outcome.get('ended_at') is not None and (passed is None or data is None)
        case 'cancelled':
            causes = [outcome.get('cancel_cause'), outcome.get('deadline_cause')]
            return outcome.get('ended_at') is not None and causes.count(None) == 1
        case 'kept_running':
            return False
        case 'succeeded':
            return True
        case other:
            raise AssertionError(f'a step has an outcome of the unknown kind {other!r}')


def _settle_ended_fact(fact: JsonObject, end: str, values: bytes) -> bool:
    """The end of a watched run has the one fact of its state: the output, the failure, or the cause."""
    if end not in _ENDED or (_ENDED[end] != 'result' and fact.get(_ENDED[end]) is None):
        return False
    for name in ('failure', 'cancel_cause', 'deadline_cause'):
        if name != _ENDED[end]:
            fact[name] = None
    if end == 'COMPLETED':
        return _slot(fact.get('stored_result'), values) in _OUTPUTS
    if fact['failure'] is None:
        fact['stored_result'] = None
        return True
    failure = object_of(fact['failure'])
    # The error data of a failed task run stands in the failure, the one of a failed workflow run in the result.
    of_task = 'stored_error_data' in failure
    if of_task:
        fact['stored_result'] = None
    stored = _slot(failure['stored_error_data'] if of_task else fact.get('stored_result'), values)
    if stored == _OF_CODEC + ERASED:
        return True
    if stored in _OUTPUTS:
        return False
    failure['error_code'] = _code_that_fits(text_of(failure['error_code']), None if stored is None else stored[1:])
    if failure['error_code'] == RETURNED_CODE:
        failure['message'] = {'kind': 'given', 'text': MESSAGE}
    return True


def _parts_named(answer: Json, tag: str) -> Iterator[JsonObject]:
    """Each object in the JSON of an answer whose `kind` is `tag`."""
    return (part for part in objects_in(answer) if part.get('kind') == tag)


_STEP_ANSWERS: Final = frozenset(
    {'run_step', 'await_step', 'run_inline_step', 'run_database_step', 'run_child', 'record_finish'}
)


def _step_outcomes_in(operation: str, answer: JsonObject) -> Iterator[JsonObject]:
    """The outcome of each step in an answer."""
    if operation in _STEP_ANSWERS:
        yield answer
    for tag in ('recorded', 'step_ended', 'step'):
        for part in _parts_named(answer, tag):
            outcome = part.get('outcome')
            if isinstance(outcome, dict):
                yield outcome


def _started_step_fits(operation: str, answer: Json) -> bool:
    """A started step has the run of its kind. A member with no value is left out. The core itself refuses the start of
    a child, so a refused one has a code of the core, a message and a time."""
    if operation not in ('start_step', 'start_steps', 'start_child'):
        return True
    of_child = operation == 'start_child'
    steps = _started_steps(answer)
    for refused in [object_of(step['refused']) for step in steps if step.get('refused') is not None]:
        refused['error_code'] = 'RUN_LIMIT_FULL'
        if refused.get('error_message') is None or refused.get('ended_at') is None:
            return False
    return bool(steps) and all(
        (step.get('child_workflow_run_id') is not None) == of_child and (step.get('task_run_id') is None) == of_child
        for step in steps
    )


def _started_steps(answer: Json) -> list[JsonObject]:
    """The steps of the answer of a start: one, or the list of `start_steps`."""
    return [object_of(step) for step in answer] if isinstance(answer, list) else [object_of(answer)]


_FORM_OF_WORKFLOW: Final[Mapping[str, str]] = {'sample_flow': 'DURABLE_FUNCTION', 'sample_graph': 'GRAPH'}


def _settle_read_state(operation: str, answer: JsonObject) -> bool:
    """The state of a workflow run has the form of its definition, and the one of an ended task run a whole end."""
    if operation != 'read_other_run' or not text_of(answer['kind']).endswith('_state'):
        return True
    state = object_of(answer['state'])
    run = object_of(state['run'])
    if answer['kind'] == 'workflow_state':
        run['form'] = _FORM_OF_WORKFLOW[text_of(run['workflow_name'])]
        return True
    of_task = object_of(state['state'])
    return of_task['kind'] != 'ended' or settle_task_end(object_of(of_task['end']))


def _read_fits(name: str, answer: JsonObject) -> bool:
    """Whether a read of another run gives `answer` to the call `name`: the fact is one of the kind of its run."""
    kind = text_of(answer['kind'])
    if kind == 'workflow_state':
        definition = object_of(object_of(answer['state'])['run'])['workflow_name']
        return name == ('ctx.state (graph)' if definition == 'sample_graph' else 'ctx.state (durable)')
    return not kind.startswith(('task_', 'workflow_')) or kind.startswith('task_') == name.endswith('(task)')


def _states_fit(answer: Json) -> bool:
    """A refusal of a command names a state that refuses it, and the receiver of an unanswered signal has ended."""
    return all(
        part['state'] in states for tag, states in _COMMAND_STATES.items() for part in _parts_named(answer, tag)
    ) and all(part['receiver_end'] in _ENDED for part in _parts_named(answer, 'reply_not_coming'))


_ONLY_CALL_OF_REFUSAL: Final[Mapping[str, str]] = {
    'not_quarantined': 'ctx.unblock',
    'quarantine_not_current': 'ctx.unblock',
    'version_not_registered': 'ctx.move_to_version',
    'version_move_changes_run_limit': 'ctx.move_to_version',
    'version_move_drops_buffered_signal': 'ctx.move_to_version',
}
"""The refusals of a command that only one command meets (`core/store/src/workflow_engine/lifecycle/decide.rs`, `version_move.rs`)."""

_CHANGES: Final[frozenset[MemberKind]] = frozenset(
    {'TASK_END', 'WORKFLOW_END', 'WORKFLOW_STATE', 'TASK_PUBLISHED', 'WORKFLOW_PUBLISHED'}
)
"""The wait members that watch another run."""

_MEMBERS_OF_ANSWER: Final[Mapping[str, frozenset[MemberKind]]] = {
    'step_ended': frozenset({'STEP'}),
    'step': frozenset({'STEP'}),
    'signal_received': frozenset({'SIGNAL'}),
    'early_signal': frozenset({'SIGNAL'}),
    'end_requested': frozenset({'END_REQUEST'}),
    'early_end_request': frozenset({'END_REQUEST'}),
    'task_ended': frozenset({'TASK_END'}),
    'workflow_ended': frozenset({'WORKFLOW_END'}),
    'ended_value_too_large': frozenset({'TASK_END', 'WORKFLOW_END'}),
    'workflow_state': frozenset({'WORKFLOW_STATE'}),
    'task_published': frozenset({'TASK_PUBLISHED'}),
    'workflow_published': frozenset({'WORKFLOW_PUBLISHED'}),
    'replied': frozenset({'REPLY'}),
    'reply_not_coming': frozenset({'REPLY'}),
    'reply_signal_not_found': frozenset({'REPLY'}),
    'run_not_found': _CHANGES,
    'run_not_found_may_still_commit': _CHANGES,
    'run_dropped_by_retention': frozenset({*_CHANGES, 'REPLY'}),
    'run_dropped_outside_retention': frozenset({*_CHANGES, 'REPLY'}),
    'wait_target_runs_inside_wake_up': frozenset({'TASK_END', 'TASK_PUBLISHED'}),
    'run_of_another_definition': _CHANGES,
    'published_value_not_declared': frozenset({'TASK_PUBLISHED', 'WORKFLOW_PUBLISHED'}),
    'token_of_another_run': frozenset({'WORKFLOW_STATE', 'TASK_PUBLISHED', 'WORKFLOW_PUBLISHED'}),
}
"""The kinds of the wait member that each form of an answer of a wait is for."""


def _members_of(answer: JsonObject) -> frozenset[MemberKind]:
    """The kinds of the wait member that `answer` is for: a change by its fact, a refusal by its code."""
    match text_of(answer['kind']):
        case 'changed' | 'change':
            return _members_of(object_of(answer['answer']))
        case 'observed':
            return _members_of(object_of(answer['fact']))
        case 'refused':
            return _members_of(object_of(answer['refusal']))
        case kind:
            return _MEMBERS_OF_ANSWER[kind]


def _step_ends_fit(name: str, answer: JsonObject) -> bool:
    """Whether each step in the answer of the wait `name` ended by a cause that a step of its member can have."""
    ends = CHILD_ENDS if 'child' in name else STEP_ENDS
    return all(ends.have_causes_of(outcome) for outcome in _step_outcomes_in('wait', answer))


def _answers_the_wait(call: ContextCall, answer: JsonObject) -> bool:
    """Whether the answer of a wait names members that the wait of `call` has."""
    match text_of(answer['kind']):
        case 'time_reached':
            return True
        case 'all_ended':
            answers = objects_of(answer['members'])
            return len(answers) == len(call.members) and all(
                kind in _members_of(one) for kind, one in zip(call.members, answers, strict=True)
            )
        case kind:
            waited = call.early if kind.startswith('early_') else call.members
            member = whole_number_of(answer['member'])
            return member < len(waited) and waited[member] in _members_of(answer)


def can_read(operation: str, name: str, answer: Json) -> bool:
    """Whether the core gives `answer` to the call `name`: another call of the same wire call can have other variants."""
    if operation in ('wait_first', 'wait_all') and not (
        _answers_the_wait(CONTEXT_CALLS[operation][name], object_of(answer)) and _step_ends_fit(name, object_of(answer))
    ):
        return False
    if operation == 'read_other_run':
        return _read_fits(name, object_of(answer))
    if operation in ('send', 'start') and '_keyed' not in name:
        return object_of(answer)['kind'] != 'key_replayed' and not any(_parts_named(answer, 'key_conflict'))
    if operation == 'command_workflow_run':
        members = object_of(answer)
        if members['kind'] != 'refused':
            return True
        return _ONLY_CALL_OF_REFUSAL.get(text_of(object_of(members['refusal'])['kind']), name) == name
    # Only a graph run ends with an unmet end join.
    return 'graph' in name or 'END_JOIN_NOT_MET' not in json.dumps(answer)


class ContextFamily:
    """The answers of the calls of a durable body."""

    @property
    def operations(self) -> tuple[str, ...]:
        return tuple(CONTEXT_CALLS)

    def answer_type(self, shapes: AnswerShapes, operation: str) -> int:
        return shapes.answer_of_context_call[operation]

    def sample_values(self, operation: str) -> SampleValues:
        return _sample_values(operation)

    def settle(self, operation: str, sample: AnswerSample) -> bool:
        answer = sample.answer
        if not isinstance(answer, dict):
            return True
        ends = [(fact, 'state') for fact in _parts_named(answer, 'workflow_ended')]
        ends += [(fact, 'outcome') for fact in _parts_named(answer, 'task_ended')]
        return (
            _started_step_fits(operation, answer)
            and all(_settle_step_outcome(outcome, sample.values) for outcome in _step_outcomes_in(operation, answer))
            and all(_settle_ended_fact(fact, text_of(fact[end]), sample.values) for fact, end in ends)
            and all(_ENDS_OF_FACT[text_of(fact['kind'])].have_causes_of(fact) for fact, _ in ends)
            and _states_fit(answer)
            and _settle_read_state(operation, answer)
        )

    def outcomes_of(self, runner: asyncio.Runner, operation: str, sample: AnswerSample) -> dict[str, Json]:
        """The neutral outcome of each call that reads `sample`. A call that the answer is not for raises a defect: it has
        no entry (`ctx.state` of a task run does not read the state of a workflow run)."""
        found: dict[str, Json] = {}
        for name, call in CONTEXT_CALLS[operation].items():
            if can_read(operation, name, sample.answer):
                outcome = outcome_of_body(runner, call, answered=True, reply=sample.reply())
                if kinds_of(outcome) != DEFECT:
                    found[name] = outcome
        return found

    def wanted(self, operation: str) -> dict[str, set[OutcomeKinds]]:
        return {
            call: {kinds for kinds in kinds_of_spec(call) if cause_of_absence(call, kinds) is None}
            for call in CONTEXT_CALLS[operation]
        }


EVERY_CALL: Final = 'unanswered'
"""The part of the record that holds each reply with no answer, read by every call of a body."""

EVERY_INVALID_CALL: Final = 'invalid_call'
"""The part of the record that holds each code and each field of a refused call, read by one call: the code of the
refusal and its field have one decoder."""


class UnansweredFamily:
    """The replies that hold no answer: the run waits, the wake-up stops, or the core refused or failed the call."""

    @property
    def operations(self) -> tuple[str, ...]:
        return (EVERY_CALL, EVERY_INVALID_CALL)

    def answer_type(self, shapes: AnswerShapes, operation: str) -> int:
        _ = operation
        return shapes.context_unanswered

    def sample_values(self, operation: str) -> SampleValues:
        refused = {'code': ('INPUT_REFUSED',), 'field': ('input',)} if operation == EVERY_CALL else {}
        return SampleValues(texts={}, slots={}, documents={}, options=refused, same_fact={}, ids_of_the_call={})

    def settle(self, operation: str, sample: AnswerSample) -> bool:
        _ = (operation, sample)
        return True

    def calls_of(self, operation: str) -> Mapping[str, ContextCall]:
        every = {name: call for calls in CONTEXT_CALLS.values() for name, call in calls.items()}
        return every if operation == EVERY_CALL else {'ctx.send': every['ctx.send']}

    def outcomes_of(self, runner: asyncio.Runner, operation: str, sample: AnswerSample) -> dict[str, Json]:
        reply = WireReplyBytes(json.dumps(sample.answer).encode('utf-8'), sample.values)
        return {
            name: outcome_of_body(runner, call, answered=False, reply=reply) for name, call in self.calls_of(operation).items()
        }

    def wanted(self, operation: str) -> dict[str, set[OutcomeKinds]]:
        return {name: set() for name in self.calls_of(operation)}


def outcome_of_body(runner: asyncio.Runner, call: ContextCall, *, answered: bool, reply: WireReplyBytes) -> Json:
    """The neutral outcome of `call` when the core gives `reply` to the wire call under test."""
    context = context_over(
        [*((True, earlier) for earlier in call.before), (answered, reply), *((True, later) for later in call.after)]
    )
    # SAFETY: each body of the table is a coroutine of the context
    body = cast('Any', call.body(context))
    try:
        return neutral(runner.get_loop().run_until_complete(body))
    except perennial.PerennialDefect:
        return {'kind': DEFECT.outcome}
    except BaseException as ended:
        # The two ends of a wake-up inside a call are private classes: their names say which one it is.
        match type(ended).__name__:
            case '_UnreadableRecord':
                # SAFETY: the class has the member `record`, the name that the core gives to the record
                return {'kind': UNREADABLE_RECORD.outcome, 'record': str(cast('Any', ended).record)}
            case '_PerennialSuspend':
                return {'kind': SUSPENDED.outcome}
            case _:
                raise


# --- The outcomes of the spec

_SPEC_IDS: Final[Mapping[str, str]] = {
    'ctx.run_child (durable)': 'workflow_context.run_child.durable',
    'ctx.run_child (graph)': 'workflow_context.run_child.graph',
    'ctx.state (task)': 'workflow_context.state.task',
    'ctx.state (durable)': 'workflow_context.state.workflow',
    'ctx.state (graph)': 'workflow_context.state.workflow',
    'ctx.cancel (workflow)': 'workflow_context.cancel.workflow',
    'ctx.cancel (task, stop if running)': 'workflow_context.cancel.task',
    'ctx.cancel (task, only if not running)': 'workflow_context.cancel.task',
    'ctx.record (again)': 'workflow_context.record',
}


@cache
def _spec() -> Mapping[str, CallOutcomes]:
    return outcomes_of_calls()


def spec_id_of(call: str) -> str:
    """The id that the spec gives to a call of a body: `workflow_context.send` for `ctx.send`."""
    return _SPEC_IDS.get(call) or f'workflow_context.{call.removeprefix("ctx.").split(" (")[0]}'


def kinds_of_spec(call: str) -> frozenset[OutcomeKinds]:
    """The outcomes that the spec gives to `call`. A wait gives the answer of its member, which has outcomes of its
    own (`member_kinds_of_spec`); its own outcomes are the place of the member and the time."""
    spec_id = spec_id_of(call)
    if spec_id.startswith('workflow_context.wait'):
        return frozenset()
    return _kinds(_spec()[spec_id])


_MEMBER_SPEC_IDS: Final[Mapping[str, str]] = {
    'task step': 'workflow_context.run_step',
    'durable child': 'workflow_context.run_child.durable',
    'graph child': 'workflow_context.run_child.graph',
    'end of a task run': 'change_of.end.task',
    'end of a durable run': 'change_of.end.durable',
    'end of a graph run': 'change_of.end.graph',
    'state of a durable run': 'change_of.state',
    'state of a graph run': 'change_of.state',
    'published by a task run': 'change_of.published',
    'published by a durable run': 'change_of.published',
    'published by a graph run': 'change_of.published',
    'reply': 'change_of.reply',
}


def member_kinds_of_spec(call: str) -> frozenset[OutcomeKinds]:
    """The outcomes that the spec gives to the members of a wait: `ctx.wait_first (reply)` waits for a reply. A
    `ctx.wait_first` for an arrival waits for the end of a task run too."""
    name, _, member = call.partition(' (')
    spec_id = _MEMBER_SPEC_IDS.get(member.rstrip(')'), 'change_of.end.task' if name == 'ctx.wait_first' else None)
    return frozenset() if spec_id is None else _kinds(_spec()[spec_id])


def _kinds(outcomes: CallOutcomes) -> frozenset[OutcomeKinds]:
    return frozenset(
        OutcomeKinds('SAMPLE_ERROR' if outcome == 'DECLARED' else kind_of_class(outcome), kind_of_class(reason) if reason else None)
        for outcome, reasons in outcomes.reasons_of.items()
        for reason in (reasons or (None,))
    )


IN_ANOTHER_REPLY: Final = 'a reply with no answer holds it'
"""The cause of an outcome that only a refusal of the call gives."""

_NOT_GIVEN: Final[Mapping[str, str]] = {
    r'workflow_context\.(cancel\S*|pause|resume|unblock|fail|request_end|move_to_version|state\S*|published|record) \w+ INVALID_CALL': (
        IN_ANOTHER_REPLY
    ),
    r'workflow_context\.new_segment ERR (NEW_SEGMENT_WITH_OPEN_STEPS|INVALID_CALL)': IN_ANOTHER_REPLY,
    r'workflow_context\.cancel\.task NOT_APPLIED COMMAND_ON_OWN_RUN': 'the own run of a body is a workflow run',
}
"""The outcomes of the spec that no answer gives, with the cause. Each pattern names whole outcomes."""


def cause_of_absence(call: str, kinds: OutcomeKinds) -> str | None:
    """Why no answer of the core gives `kinds` to `call`. `None`: an answer gives it."""
    text = f'{spec_id_of(call)} {kinds.outcome} {kinds.reason}'
    return next((cause for pattern, cause in _NOT_GIVEN.items() if re.fullmatch(pattern, text)), None)


def write_context_record(runner: asyncio.Runner) -> None:
    """Writes `context_outcomes.jsonl` and prints the choices that no call reads."""
    answers, never = RecordWriter(ContextFamily(), runner, print).record()
    unanswered, never_unanswered = RecordWriter(UnansweredFamily(), runner, print).record()
    write_record(RECORDED_CONTEXT, [*answers, *unanswered])
    print_never_read(RECORDED_CONTEXT, len(answers) + len(unanswered), never | never_unanswered)
