"""Reading back stored lost calls and held calls (`to_text()` forms).

The text of a lost call holds the call and its new run ids. The core gives only the kind of the call from a text
(`lost_call_subtag`), not the run ids, so a lost call read back from text has no typed run yet.
WAITS FOR the core: a function of the text form that gives the run ids of the lost call.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import horsies._core as _core
from horsies._outcomes import Err, Ok
from horsies._reasons import CallName, HorsiesDefect, InvalidCall, InvalidCallCode, ReasonSubject

if TYPE_CHECKING:
    from horsies._codes import ParseDeferredInvalid, ParseInvalid, ParseLostInvalid
    from horsies._definitions import AnyTask, AnyWorkflow


def _parse_error(text_error: ValueError, call: CallName) -> InvalidCall[Any]:
    raw = str(text_error)
    code_text, _, detail = raw.partition('|')
    if not detail:
        code_text = InvalidCallCode.TEXT_FORM_MALFORMED.value
        detail = raw
    try:
        code = InvalidCallCode(code_text)
    except ValueError:
        code = InvalidCallCode.TEXT_FORM_MALFORMED
    return InvalidCall(code=code, field='text', subject=ReasonSubject(call=call, target=None), detail=detail)


def _missing_run_ids(call: str) -> HorsiesDefect:
    return HorsiesDefect(
        call,
        'core fact missing: a lost call read back from its text has no run ids, so it has no typed run '
        '(waits for the core function of the text form that gives them)',
    )


def parse_lost_call_text(text: str) -> Ok[Any] | Err[InvalidCall[ParseInvalid]]:
    """`parse_lost_call`: the `Maybe...` outcome of any lost write that `app.repeat` takes."""
    try:
        _ = _core.lost_call_subtag(text)
    except ValueError as err:
        return Err(_parse_error(err, CallName.PARSE))
    raise _missing_run_ids('parse_lost_call')


def parse_lost_send_text(task: AnyTask, text: str) -> Ok[Any] | Err[InvalidCall[ParseLostInvalid]]:
    """`task.parse_lost_send`: the `MaybeSent` of a send of `task` with no key."""
    try:
        subtag = _core.lost_call_subtag(text)
    except ValueError as err:
        return Err(_parse_error(err, CallName.PARSE))
    if subtag != 'TASK_SEND':
        return Err(
            InvalidCall(
                code=InvalidCallCode.TEXT_OF_ANOTHER_KIND,
                field='text',
                subject=ReasonSubject(call=CallName.PARSE, target=None),
                detail=f'expected TASK_SEND lost call, got {subtag}',
            )
        )
    raise _missing_run_ids('parse_lost_send')


def parse_lost_start_text(workflow: AnyWorkflow, text: str) -> Ok[Any] | Err[InvalidCall[ParseLostInvalid]]:
    """`workflow.parse_lost_start`: the `MaybeStarted` of a start of `workflow` with no key."""
    try:
        subtag = _core.lost_call_subtag(text)
    except ValueError as err:
        return Err(_parse_error(err, CallName.PARSE))
    if subtag != 'WORKFLOW_START':
        return Err(
            InvalidCall(
                code=InvalidCallCode.TEXT_OF_ANOTHER_KIND,
                field='text',
                subject=ReasonSubject(call=CallName.PARSE, target=None),
                detail=f'expected WORKFLOW_START lost call, got {subtag}',
            )
        )
    raise _missing_run_ids('parse_lost_start')


def parse_deferred_call_text(text: str) -> Ok[Any] | Err[InvalidCall[ParseDeferredInvalid]]:
    """`DeferredCall.parse`: the text is checked. A valid text is a defect until the core names the verb of a held call
    (the text has no verb, and a per-verb deferred call needs it): WAITS FOR the held-call package of the core."""
    try:
        _ = _core.parse_deferred_call(text)
    except ValueError as err:
        return Err(_parse_error(err, CallName.PARSE))
    raise HorsiesDefect(
        'DeferredCall.parse', 'core fact missing: the stored text does not name the verb of the held call'
    )
