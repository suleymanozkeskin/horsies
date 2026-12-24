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
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from functools import cache
from typing import Final, TypeAliasType, get_args

import horsies
from tests.answer_record import OutcomeKinds, RecordWriter, compact, kinds_of, print_never_read, write_record
from tests.context_answer_outcomes import write_context_record
from tests.deferred_call_text import deferred_call_text
from tests.json_values import (
    Json,
    JsonObject,
    list_of,
    object_of,
    objects_in,
    objects_of,
    parsed,
    text_of,
    whole_number_of,
)
from tests.neutral_outcomes import kind_of_class, neutral
from tests.spec_call_outcomes import LOST_REPLY_REASONS, outcomes_of_calls
from tests.wire_answer_calls import CALLS, WORKFLOW_UUID, Call, CoreStandIn, outcome_on, surface_over
from tests.wire_answer_samples import (
    FIXTURES,
    AnswerSample,
    AnswerShapes,
    SampleValues,
    WireReplyBytes,
    core_texts,
    event_samples,
    remedies,
)

RECORDED: Final = FIXTURES / 'outcomes.jsonl'
RECORDED_REFUSALS: Final = FIXTURES / 'refusal_outcomes.json'

# --- What the core guarantees and a shape does not state

_EVENTS: Final[dict[str, Json]] = event_samples()
_POSITION: Final[str] = horsies.FeedPosition('EVENT', 1, 9).to_text()
_WORKER: Final[str] = horsies.WorkerId(3).to_text()
_CORE_TEXTS: Final[Mapping[str, str]] = core_texts()
_REMEDIES: Final[Mapping[str, str]] = remedies()


def _family_of(event: Json) -> str:
    """The family of a wire event: `["FeedNotice", [<family>, <notice>]]` (`core/tests/fixtures/event_wire/vectors.json`)."""
    _, notice = list_of(event)
    return text_of(list_of(notice)[0])


_HISTORY_EVENTS: Final[tuple[str, ...]] = tuple(
    name
    for name, event in _EVENTS.items()
    if _family_of(event) == 'WorkflowRun' and not name.startswith(('form_', 'code_'))
)
"""The events that the record holds in the history of a run. The same decoder reads the events of the feed, and the
record holds each vector there: also the ones that the core makes for one form (`form_...`) or for one code
(`code_...`)."""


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
    'read_history': {'notice': _HISTORY_EVENTS},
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
            **dict.fromkeys(('id', 'worker'), (_WORKER,)),
            **{name: (text,) for name, text in _CORE_TEXTS.items()},
            'app_database': ('orders',),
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


# The functions below read and complete the JSON of one answer. Each member that they name is in the shape of its operation
# (`shapes.json`), and a kind that they do not name fails with its name.


def _settle_step(step: JsonObject) -> bool:
    """The state, the end and the times of a step follow from its outcome (`broker/workflow_reads.rs`)."""
    outcome = object_of(step.get('outcome') or {'kind': 'none'})
    match text_of(outcome['kind']):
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
        case kind:
            end = _END_BY_OUTCOME[kind]
            by_end = {'COMPLETED': 'SUCCEEDED', 'FAILED': 'FAILED'}
            # A child step whose run was cancelled is stored as failed; a step that the run stopped, as cancelled.
            step['end'] = end
            step['state'] = by_end.get(end, 'CANCELLED' if step['state'] == 'CANCELLED' else 'FAILED')
    is_open = step['state'] in _OPEN_STATES
    return is_open == (step.get('ended_at') is None)


def _settle_attempt(attempt: JsonObject) -> bool:
    """The end of an attempt follows from its cause, and an ended attempt has a worker and its times."""
    status = object_of(attempt['status'])
    match text_of(object_of(attempt['cause'])['kind']):
        case 'no_cause':
            end = 'COMPLETED'
        case 'cancel':
            end = 'CANCELLED'
        case 'deadline':
            end = 'DEADLINE_PASSED'
        case 'stopped_at_stop_request':
            return False
        case 'built_in' | 'declared_error':
            end = 'FAILED'
        case other:
            raise AssertionError(f'an attempt has a cause of the unknown kind {other!r}')
    if status['kind'] != 'final':
        return True
    status['end'] = end
    return all(attempt.get(name) is not None for name in ('worker_id', 'claimed_at', 'ended_at', 'ended_by'))


def _settle_listed_run(run: JsonObject) -> bool:
    """The kind of a listed run, its form, its state and its version agree."""
    of_task = object_of(run['run'])['kind'] == 'task'
    return (
        of_task
        == (run['form'] == 'TASK')
        == (object_of(run['state'])['kind'] == 'task')
        == (run.get('workflow_version') is None)
    )


def _error_data_fits(part: JsonObject, area: bytes) -> bool:
    """Whether an end with error data has the data of its code: only an end whose body returned a failed outcome holds a
    stored outcome, and it always does. An object that is no failed end fits."""
    code = _end_code_of(part)
    if code is None or not ('data' in part or 'error_data' in part or code == _RETURNED_CODE):
        return True
    held = part.get('data', part.get('error_data'))
    data = None if held is None else object_of(held)
    slot = object_of(data['value']) if data is not None and data['kind'] == 'decoded' else None
    is_erased = data is not None and slot is None
    return is_erased or (_bytes_of(slot, area) == _RETURNED_OUTCOME) == (code == _RETURNED_CODE)


def _bytes_of(slot: JsonObject | None, area: bytes) -> bytes | None:
    if slot is None:
        return None
    offset = whole_number_of(slot['offset'])
    return area[offset : offset + whole_number_of(slot['length'])]


_RETURNED_CODE: Final[str] = 'FAILED_OUTCOME_RETURNED'
_MESSAGE: Final[str] = 'sample message'


def _end_code_of(part: JsonObject) -> str | None:
    """The code of a failed end: its own `code` (the end of a run or of a step), or the code of its `cause` (the end of an
    attempt or of a task run). `None`: the object is no failed end."""
    if part.get('kind') == 'failed':
        return text_of(part['code'])
    cause = part.get('cause')
    if not isinstance(cause, dict) or ('error_data' not in part and 'attempt' not in part):
        return None
    match text_of(cause['kind']):
        case 'built_in':
            return text_of(cause['code'])
        case 'declared_error':
            return text_of(object_of(cause['error'])['code'])
        case 'no_cause' | 'cancel' | 'deadline' | 'stopped_at_stop_request':
            return None
        case other:
            raise AssertionError(f'an end has a cause of the unknown kind {other!r}')


def _names_the_target(call: str, definition: JsonObject) -> bool:
    """Whether a held call of `call` has `definition`: a call by an id names no definition, and the others name the one
    of their target."""
    by_id, graph = 'by id' in call, 'graph' in call
    match text_of(definition['kind']):
        case 'workflow':
            is_graph = object_of(definition['form'])['kind'] == 'graph'
            return is_graph == graph == (definition['workflow_name'] == 'sample_graph') and not by_id
        case 'workflow_by_id':
            return by_id and (object_of(definition['form'])['kind'] == 'graph') == graph
        case 'task':
            return not by_id
        case 'task_by_id':
            return by_id
        case 'signal_target':
            return True
        case other:
            raise AssertionError(f'a held call has a definition of the unknown kind {other!r}')


_OUTBOX_ANSWERS: Final[frozenset[str]] = frozenset({'queued', 'app_outbox', 'deferred', 'outboxed'})
"""The variants of an answer in a caller transaction that only a transaction on an app database gives."""


_WORKFLOW_READS: Final[frozenset[str]] = frozenset(
    {'read_workflow_state', 'wait_workflow_run', 'wait_change', 'wait_change_after'}
)
"""The operations whose answer holds the facts of one workflow run."""


def _workflow_details(answer: Json) -> Iterator[JsonObject]:
    """The facts of each workflow run in an answer: the objects that name a form beside a workflow run id."""
    for part in objects_in(answer):
        run = part.get('run')
        if isinstance(run, dict) and 'form' in run:
            yield part


def _settle_workflow_detail(detail: JsonObject) -> bool:
    """Only a graph run ends with an unmet end join, and the code of a failure is one of a workflow run."""
    end = detail.get('end')
    if end is None:
        return True
    end = object_of(end)
    if text_of(end['kind']).startswith('end_join_not_met'):
        object_of(detail['run'])['form'] = 'GRAPH'
    return _end_fits(end, _WORKFLOW_ENDS)


def _end_fits(end: JsonObject, codes: _EndCodes) -> bool:
    """Whether the end of a workflow run or of a step has a code of `codes`. A returned failed outcome has its message."""
    match text_of(end['kind']):
        case 'system_failure':
            code = object_of(end['code'])
            # A code of the catalog, or a cause that only a workflow run has (`workflow_failure_cause`).
            return text_of(code['code'] if code['kind'] == 'built_in' else code['cause']) in codes.failures
        case 'cancelled':
            return text_of(end['cause']) in codes.cancels
        case 'deadline_passed':
            return text_of(end['cause']) in codes.deadlines
        case 'failed':
            if end['code'] == _RETURNED_CODE:
                end['message'] = _MESSAGE
            return True
        case 'completed' | 'succeeded' | 'signal_consumed' | 'node_skipped' | 'child_step_released':
            return True
        case 'end_join_not_met' | 'end_join_not_met_erased':
            return True
        case other:
            raise AssertionError(f'a run or a step has an end of the unknown kind {other!r}')


def _settle_held_calls(answer: JsonObject) -> bool:
    """A held call always names its runs, its text holds the facts that stand beside it, and the answer repeats its runs."""
    parts = list(objects_in(answer))
    if not all(bool(part['runs']) for part in parts if 'runs' in part):
        return False
    for part in (part for part in parts if 'call' in part and isinstance(part['call'], dict)):
        call = object_of(part['call'])
        held_by = part.get('caller_transaction_xid')
        call['text'] = deferred_call_text(call, None if held_by is None else int(text_of(held_by)))
        if 'runs' in part:
            part['runs'] = [run.get('run', run.get('call')) for run in objects_of(call['runs'])]
    return True


_NAMED_RECEIVERS: Final[Mapping[str, str]] = {
    'started_with_signal': 'run',
    'run_started_with_signal': 'run',
    'signaled_open_run': 'run',
    'signal_sent': 'receiver',
}
"""The answers that name the receiver of a signal twice: in this member, and inside the sent signal."""


def _settle_receiver(answer: JsonObject) -> bool:
    """The sent signal names the run that the call named, started or found open."""
    for part in (part for part in objects_in(answer) if part.get('kind') in _NAMED_RECEIVERS):
        run = part[_NAMED_RECEIVERS[text_of(part['kind'])]]
        sent = next(object_of(one['sent']) for one in objects_in(part) if 'sent' in one)
        object_of(sent['receiver'])['workflow_run_id'] = run['run'] if isinstance(run, dict) else run
    return True


def _codes_of(code_set: TypeAliasType) -> frozenset[str]:
    """The texts of the codes in an exact set of the client."""
    return frozenset(str(code.value) for code in get_args(code_set.__value__))


@dataclass(frozen=True, slots=True)
class _EndCodes:
    """The codes that the end of one kind of run or of step can have."""

    failures: frozenset[str]
    cancels: frozenset[str]
    deadlines: frozenset[str]


_TASK_ENDS: Final = _EndCodes(
    failures=_codes_of(horsies.TaskRunEndFailure),
    cancels=_codes_of(horsies.TaskRunEndCancel),
    deadlines=_codes_of(horsies.TaskRunEndDeadline),
)
_WORKFLOW_ENDS: Final = _EndCodes(
    failures=_codes_of(horsies.WorkflowRunEndFailure),
    cancels=_codes_of(horsies.WorkflowRunEndCancel),
    deadlines=_codes_of(horsies.WorkflowRunEndDeadline),
)
_CHILD_ENDS: Final = _EndCodes(
    failures=_codes_of(horsies.ChildEndFailure),
    cancels=_codes_of(horsies.ChildEndCancel),
    deadlines=_codes_of(horsies.ChildEndDeadline),
)
_TASK_STEP_ENDS: Final = _EndCodes(
    failures=_codes_of(horsies.NodeEndFailure),
    cancels=_codes_of(horsies.NodeEndCancel),
    deadlines=_codes_of(horsies.NodeEndDeadline),
)


def _settle_task_end(end: JsonObject) -> bool:
    """The kind of the end of a task run follows from its cause, and the code of the cause is one of a task run."""
    cause = object_of(end['cause'])
    match text_of(cause['kind']):
        case 'no_cause':
            end['outcome'] = 'COMPLETED'
            return end.get('result') is not None
        case 'cancel':
            end['outcome'] = 'CANCELLED'
            return text_of(cause['cause']) in _TASK_ENDS.cancels
        case 'deadline':
            end['outcome'] = 'DEADLINE_PASSED'
            return text_of(cause['cause']) in _TASK_ENDS.deadlines
        case 'stopped_at_stop_request':
            return False
        case 'built_in':
            end['outcome'] = 'FAILED'
            if cause['code'] == _RETURNED_CODE:
                end['error_message'] = _MESSAGE
            return text_of(cause['code']) in _TASK_ENDS.failures | {_RETURNED_CODE}
        case 'declared_error':
            end['outcome'] = 'FAILED'
            if object_of(cause['error'])['code'] == _RETURNED_CODE:
                # The core reads the code of a returned failed outcome as a built-in code, not as a declared error.
                end.update(cause={'kind': 'built_in', 'code': _RETURNED_CODE}, error_message=_MESSAGE)
            return True
        case other:
            raise AssertionError(f'a task run has a cause of the unknown kind {other!r}')


def _settle_task_answer(answer: JsonObject) -> bool:
    end = answer.get('end')
    return end is None or _settle_task_end(object_of(end))


def _settle_problems(answer: JsonObject) -> bool:
    """A check that found problems names at least one, and the remedy of a problem follows from its code."""
    if answer['kind'] != 'problems':
        return True
    problems = objects_of(answer['problems'])
    for problem in problems:
        problem['remedy'] = _REMEDIES[text_of(problem['code'])]
    return bool(problems)


def _settle_health(answer: JsonObject) -> bool:
    """The busy seats of a worker are its running attempts and wake-ups."""
    for part in (part for part in objects_in(answer) if 'seats_busy' in part):
        part['seats_busy'] = whole_number_of(part['attempts_running']) + whole_number_of(part['wake_ups_running'])
    return True


_SETTLES: Final[Mapping[str, Callable[[JsonObject], bool]]] = {
    'read_step': _settle_step,
    'read_steps': lambda answer: all(map(_settle_step, objects_of(answer['items']))),
    'read_attempts': lambda answer: all(map(_settle_attempt, objects_of(answer['attempts']))),
    'list_runs': lambda answer: all(map(_settle_listed_run, objects_of(answer['items']))),
    'list_limit_runs': lambda answer: all(
        _settle_listed_run(object_of(limited['summary'])) for limited in objects_of(answer['runs'])
    ),
    'check_live': _settle_problems,
    'read_health': _settle_health,
    **dict.fromkeys(('call_answer', 'signal_or_start_workflow'), _settle_receiver),
    **dict.fromkeys(('wait_task_run', 'wait_output'), _settle_task_answer),
    **dict.fromkeys(_WORKFLOW_READS, lambda answer: all(map(_settle_workflow_detail, _workflow_details(answer)))),
    **dict.fromkeys(_IN_CALLER, _settle_held_calls),
}
"""What gives the members of an answer that depend on another member the value that the core gives them, by operation.
`False`: the core never makes such an answer. In the answers of the other operations each member stands for itself."""

assert _SETTLES.keys() <= CALLS.keys(), 'a name in this table is no operation'


def settle(operation: str, sample: AnswerSample) -> bool:
    """Settles the answer of `sample` in place. `False`: the core never makes such an answer."""
    settles = _SETTLES.get(operation)
    if settles is not None and not settles(object_of(sample.answer)):
        return False
    return all(_error_data_fits(part, sample.values) for part in objects_in(sample.answer))


def _form_that_reads(call: str) -> str:
    """The form of the runs that `call` reads: the core refuses a run of another definition."""
    return 'GRAPH' if call.endswith(('.graph', '(graph)')) else 'DURABLE_FUNCTION'


def _step_reads(call: str, step: JsonObject) -> bool:
    """Whether `step` has the kind and the end of the definition that `call` names: a task, a durable child or a graph
    child. Only a graph ends with an unmet end join, and a graph declares no error."""
    is_child = step['kind'] == 'CHILD'
    if is_child != call.startswith('app.step.graph'):
        return False
    if step.get('outcome') is None:
        return True
    outcome = object_of(step['outcome'])
    kind = text_of(outcome['kind'])
    if kind.startswith('end_join_not_met'):
        return call == 'app.step.graph (graph)'
    if kind == 'failed' and outcome['code'] != _RETURNED_CODE and call == 'app.step.graph (graph)':
        return False
    return _end_fits(outcome, _CHILD_ENDS if is_child else _TASK_STEP_ENDS)


def can_read(operation: str, call: str, answer: Json) -> bool:
    """Whether the core gives `answer` to `call`: another call of the same operation can have other variants."""
    if operation in _WORKFLOW_READS:
        form = _form_that_reads(call)
        return all(object_of(detail['run'])['form'] == form for detail in _workflow_details(answer))
    if operation == 'read_step':
        return _step_reads(call, object_of(answer))
    if operation not in _IN_CALLER:
        return True
    members = object_of(answer)
    kind = text_of(members['kind'])
    if call.startswith('outbox_calls_after_commit.') != (kind in _OUTBOX_ANSWERS):
        return False
    definitions = [object_of(part['definition']) for part in objects_in(answer) if 'definition' in part]
    if not all(_names_the_target(call, definition) for definition in definitions):
        return False
    is_written = kind == 'written' or object_of(members.get('outcome', {})).get('kind') == 'written'
    may_be_written = kind in ('written', 'horsies', 'held') and 'rerun' in call or 'send' in call
    return kind in _OUTBOX_ANSWERS or not may_be_written or is_written != ('_keyed' in call)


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


@dataclass(frozen=True)
class NotForThisCall:
    """The call raises a defect for the reply. An answer: a held send does not read the answer of a held start. A refusal: it
    names a run of the other kind, or a class that only another call of the operation meets."""

    defect: str


def _outcome_of_reply(runner: asyncio.Runner, call: Call, core: CoreStandIn) -> Json | NotForThisCall:
    """The neutral outcome of `call` when `core` answers it."""
    try:
        outcome = outcome_on(runner, call(surface_over(core)))
    except horsies.HorsiesDefect as defect:
        return NotForThisCall(str(defect))
    return neutral(outcome)


def outcomes_of(runner: asyncio.Runner, operation: str, sample: AnswerSample) -> dict[str, Json]:
    """The neutral outcome of each call that reads `sample`. A call that the answer is not for has no entry."""
    core = CoreStandIn(True, sample.reply())
    readers = {name: call for name, call in CALLS[operation].items() if can_read(operation, name, sample.answer)}
    outcomes = {name: _outcome_of_reply(runner, call, core) for name, call in readers.items()}
    return {name: outcome for name, outcome in outcomes.items() if not isinstance(outcome, NotForThisCall)}


@dataclass(frozen=True)
class AppFamily:
    """The calls of an app, of a caller transaction and of an outbox. `refused`: the outcomes that a refusal gives to each
    call."""

    refused: Mapping[str, frozenset[OutcomeKinds]]

    @property
    def operations(self) -> tuple[str, ...]:
        return tuple(CALLS)

    def answer_type(self, shapes: AnswerShapes, operation: str) -> int:
        return shapes.answer_of_operation[operation]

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


@cache
def _refusal_fixture() -> JsonObject:
    """`refusals.json`, which `answer_fixtures.rs` writes."""
    return object_of(parsed((FIXTURES / 'refusals.json').read_text(encoding='utf-8')))


def refusal_records() -> list[JsonObject]:
    """Each refusal record of the core, with the texts of the Python client: `field` holds a text for each client family."""

    def in_python(record: JsonObject) -> JsonObject:
        field = record.get('field')
        return {**record, 'field': field['PYTHON']} if isinstance(field, dict) else record

    return [in_python(record) for record in objects_of(_refusal_fixture()['records'])]


_REPAIRED_BY_THE_SAME_CALL: Final[frozenset[str]] = frozenset(
    {'register_feed_reader', 'unregister_feed_reader', 'read_feed'}
)
"""The writes whose lost reply the core repairs by the same call (`LostReplyRepair::CallAgain`); a repeat of its record
repairs every other one."""


def _lost_reply_code_of(operation: str) -> str:
    """The code of a lost reply of `operation`. The refusal list of an operation does not name it."""
    return 'OUTCOME_UNKNOWN_CALL_AGAIN' if operation in _REPAIRED_BY_THE_SAME_CALL else 'OUTCOME_UNKNOWN'


_CODES_OF_AN_ATTEMPT: Final[frozenset[str]] = frozenset({'COMMAND_ON_OWN_RUN', 'ATTEMPT_LOST_CLAIM'})
"""The core gives them only to a command that a body sends (`NoWait` in `core/src/operations/commands/run_commands`)."""


def refusal_codes_of(operation: str, call: str) -> frozenset[str]:
    """The refusal codes that the core can give to `call`, a call of `operation`."""
    code_lists = list_of(_refusal_fixture()['code_lists'])
    of_operation = map(whole_number_of, list_of(object_of(_refusal_fixture()['codes_of_operations'])[operation]))
    listed = {text_of(code) for index in of_operation for code in list_of(code_lists[index])}
    of_attempt = _CODES_OF_AN_ATTEMPT if call.startswith('no_wait_app.') else frozenset[str]()
    return frozenset({*listed, _lost_reply_code_of(operation), *of_attempt})


def _refused_by(record: JsonObject) -> CoreStandIn:
    """A core that refuses each call with `record`."""
    return CoreStandIn(False, WireReplyBytes(json.dumps(record).encode('utf-8'), b''))


def refusal_outcomes(runner: asyncio.Runner) -> tuple[dict[int, JsonObject], dict[str, dict[str, OutcomeKinds]]]:
    """The neutral reason of each record that some call takes, by its index, and the outcomes of each call by the class
    of the refusal. Two codes of one class that a call answers in two ways are an error of the client."""
    records = refusal_records()
    reasons: dict[int, JsonObject] = {}
    of_calls: dict[str, dict[str, OutcomeKinds]] = {}
    for operation, calls in CALLS.items():
        for name, call in calls.items():
            codes = refusal_codes_of(operation, name)
            of_classes = of_calls.setdefault(name, {})
            for index, record in enumerate(records):
                if text_of(record['code']) not in codes:
                    continue
                outcome = _outcome_of_reply(runner, call, _refused_by(record))
                if isinstance(outcome, NotForThisCall):
                    continue
                kinds = kinds_of(outcome)
                if kinds not in kinds_of_spec()[spec_id_of(name)]:
                    continue
                assert of_classes.setdefault(text_of(record['class']), kinds) == kinds, (name, record, kinds)
                if kinds.reason is not None:
                    reason = object_of(object_of(outcome)['reason'])
                    assert reasons.setdefault(index, reason) == reason, (name, record, reason)
    return reasons, of_calls


def refusal_record_text(reasons: Mapping[int, JsonObject], of_calls: Mapping[str, Mapping[str, OutcomeKinds]]) -> str:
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
    unread = sorted({text_of(record['code']) for index, record in enumerate(refusal_records()) if index not in reasons})
    print(f'records whose reason no call gives: {unread}')


if __name__ == '__main__':
    main()
