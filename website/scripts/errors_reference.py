"""Generates, or checks, website/src/content/docs/tasks/errors.md from the enums of the Python client.

The codes of the page come from the closed enums of `horsies._reasons` and
`horsies._app.CheckProblemCode`, so the page cannot name a code that the client
does not have, and it cannot lack one that the client has.

Run with the Python of the client (no `uv run`: it would build the extension):

    clients/python/.venv/bin/python website/scripts/errors_reference.py --check
    clients/python/.venv/bin/python website/scripts/errors_reference.py --write --reasons PATH/reasons.toml

`--check` compares the codes of each section of the page, and the number of codes
that the page names, with the enum of the section, and the reason names of the table
with the reason classes of the client.
With `--reasons PATH` it also compares the whole page with the generated text.
`--write` needs `--reasons`: the meanings and the `retry` condition of each reason
come from the `reasons.toml` of the API model. The meanings of the codes of an
enum are in this file; a code of an enum without a meaning stops the script.

Exit codes: 0 the page matches, 1 the page differs, 2 the script cannot run.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from enum import Enum
from pathlib import Path
from typing import Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPOSITORY / 'clients' / 'python'))

from horsies import _app  # noqa: E402  (the client of this checkout, not an installed one)
from horsies import _reasons as r  # noqa: E402

PAGE: Final[Path] = REPOSITORY / 'website' / 'src' / 'content' / 'docs' / 'tasks' / 'errors.md'

# The reasons whose code comes from an end catalog, not from a call catalog.
CODE_SOURCE: Final[dict[str, str]] = {
    'SystemFailure': 'a `BuiltInCode` or a `WorkflowFailureCause`',
    'Cancelled': 'a `CancelCause`',
    'DeadlinePassed': 'a `DeadlineCause`',
    'FailedOutcomeReturned': '`FAILED_OUTCOME_RETURNED` (fixed)',
}

# A meaning in reasons.toml can end with a design note after a marker word; the page shows the meaning only.
DESIGN_NOTE: Final[re.Pattern[str]] = re.compile(r'\s+v\d+ decision:.*', re.DOTALL)

EXIT_MATCHES: Final[int] = 0
EXIT_DIFFERS: Final[int] = 1
EXIT_CANNOT_RUN: Final[int] = 2

BUILT_IN = {
    "UNHANDLED_EXCEPTION": "The body raised an exception that it did not catch.",
    "RETURN_TYPE_MISMATCH": "The body returned a value that does not fit the declared output or error types.",
    "RETURN_NOT_A_TASK_RESULT": "The body returned a value that is not a `TaskResult`.",
    "STORED_INPUT_UNREADABLE": "The stored input could not be decoded into the input type.",
    "RESULT_TOO_LARGE": "The result, or the data of a returned error, is over the size limit of a stored value. The message names the error. The policy does not retry it.",
    "TASK_TIMEOUT": "The attempt ran longer than the `timeout` of the task.",
    "TASK_STUCK": "The body did not stop after its cancel rounds, and its child process was killed. The task is blamed.",
    "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT": "An inline step on the seat of a wake-up was stopped because the time limit of the wake-up passed before the timeout of the step.",
    "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE": "The end of an inline step was not written, because a database call of its wake-up failed.",
    "STEP_TRANSACTION_ABORTED": "The body of a database step went on after a refused call or a failed statement of its transaction, so its writes could only roll back.",
    "ATTEMPT_CRASHED_ITS_CHILD_PROCESS": "The attempt was alone in a fresh child process, and the child died. The attempt is blamed.",
    "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS": "A shared child process died with several runs in it. No run is blamed. The run runs again, alone in an isolated child process, only if its retry policy lists this code.",
    "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED": "A reused child process died with this one run in it. The run is not blamed.",
    "ATTEMPT_LOST_WITH_WORKER": "The worker process was lost.",
    "ATTEMPT_LOST_AT_WORKER_SHUTDOWN": "The drain of the worker at its stop ended the attempt.",
    "ATTEMPT_LOST_SEAT_LEASE_EXPIRED": "The seat lease of the attempt expired.",
    "ATTEMPT_LOST_SEAT_DEFECT": "A defect of the seat ended the attempt. The attempt is not blamed.",
    "NEIGHBOUR_BLOCKED_LOOP": "Another task held the event loop of the shared async child process, and the child was killed with this run in it.",
    "NEIGHBOUR_STUCK": "The child process was killed at `max_drain_time` because another run was stuck. This run is not blamed.",
    "TASK_BLOCKED_EVENT_LOOP": "The body held the event loop of its shared async child process for too long. The task is blamed.",
    "STEP_INPUT_REFUSED": "The input of a workflow step was refused at the call: over the size limit of a stored value, or not readable back.",
    "RUN_LIMIT_FULL": "A step or a child workflow of a workflow run met a full run limit with `WhenFull.REFUSE`.",
    "CHILD_DEPTH_LIMIT_REACHED": "A child workflow was not started: its nesting depth would pass 32.",
    "SIGNAL_WAIT_TIMED_OUT": "The `until` of a signal wait node of a graph passed before the signal came.",
    "UNHANDLED_FAILED_OUTCOME": "The body returned while a failed outcome of one of its calls was never looked at.",
    "FAILED_OUTCOME_RETURNED": "The body returned the failed outcome of one of its calls. `cause` holds the returned outcome.",
    "UNHANDLED_MAYBE_OUTCOME": "The body returned while a `Maybe...` outcome of one of its calls was never looked at.",
    "WORKER_RESOLUTION_ERROR": "The child process has no body for the task.",
    "WORKER_SERIALIZATION_ERROR": "The stored input is not valid JSON, the result could not be written as JSON, or the result is above the limit of a frame between the child process and the worker (1 GiB).",
    "TASK_CANCELLED": "The `error.type` of an attempt span that ended at a stop request. The run itself carries a `CancelCause`.",
    "VALUE_TOO_LARGE_TO_RECORD": "A durable step value is over the size limit of a stored value.",
    "VALUE_TOO_LARGE_TO_PUBLISH": "A value published by a durable function is over the stored size limit. It stands in the detail of the held run; no step records the publish.",
}
# The codes of 0.8 that a retry policy names for a condition that has other codes now. The engine never writes them.
OLD_RETRY_CODES = {
    "WORKER_CRASHED": "`ATTEMPT_CRASHED_ITS_CHILD_PROCESS` and the codes of `PROCESS_LOSS_CODES`",
    "TASK_EXCEPTION": "`UNHANDLED_EXCEPTION`",
    "TASK_BLOCKED_LOOP": "`TASK_BLOCKED_EVENT_LOOP`",
}
# The other codes of 0.8 that the engine never writes.
OLD_CODES = (
    "DATABASE_ERROR",
    "RESULT_DESERIALIZATION_ERROR",
    "RUN_ENQUEUE_FAILED",
    "CHILD_GRAPH_LOAD_FAILED",
    "RUN_RECOVERY_LIMIT_REACHED",
    "CHILD_GRAPH_DEPTH_LIMIT_REACHED",
    "RUN_START_INCOMPLETE",
    "START_REFUSED",
    "GRAPH_CONTEXT_MISSING_ID",
    "NODE_NOT_IN_CONTEXT",
    "NO_TYPE_AVAILABLE",
    "WAIT_TIMEOUT",
    "TASK_NOT_FOUND",
    "RUN_NOT_FOUND",
    "NODE_NOT_FOUND",
    "RESULT_NOT_AVAILABLE",
    "RESULT_NOT_READY",
    "ASYNC_CONTEXT",
    "INVALID_INPUT",
    "WAIT_INSIDE_TASK",
    "UNKNOWN_CUSTOM_CODE",
    "TASK_EXPIRED",
    "RUN_EXPIRED",
    "RUN_FAILED",
    "RUN_CANCELLED",
    "CHILD_RUN_FAILED",
    "RUN_SUCCESS_CASE_NOT_MET",
    "RUN_OUTPUT_SKIPPED",
)
WORKFLOW_FAILURE = {
    "FAILED_BY_OPERATOR": "An operator ended the run with `app.fail`.",
    "FAILED_BY_RUN": "Another run ended it with `ctx.fail`.",
    "END_JOIN_NOT_MET": "A graph: every node ended and `completes_when` did not hold.",
}
CANCEL = {
    "TASK_RUN_CANCELLED_BY_OPERATOR": "An operator cancelled the task run with `app.cancel`.",
    "CANCELLED_BY_WORKFLOW_ENDING": "A step was cancelled because its workflow run was ending.",
    "STOPPED_BY_WORKFLOW_CODE": "The durable body stopped the step with `ctx.stop_steps`.",
    "CANCELLED_BY_OPERATOR": "An operator cancelled the workflow run.",
    "CANCELLED_BY_RUN": "Another run cancelled it with `ctx.cancel`.",
    "CANCELLED_BY_PARENT": "The parent run ended or stopped the child.",
    "END_REQUEST_ACCEPTED_BY_CODE": "The durable body took the end request and returned `end_run_cancelled()`.",
    "END_WINDOW_PASSED": "The window of an end request passed with the run open.",
    "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE": "The window of an end request passed while the run waited for a run limit place.",
    "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED": "The window of an end request passed while the queue was paused.",
    "REFUSED_BY_RUN_LIMIT": "A delayed run, or a run of a caller transaction, arrived at a full limit with `WhenFull.REFUSE`.",
}
DEADLINE = {
    "DEADLINE_PASSED_BEFORE_ATTEMPT": "A task run: the deadline passed before an attempt began.",
    "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE": "A task run: the deadline passed while it waited for a run limit place.",
    "DEADLINE_PASSED_WHILE_QUEUE_PAUSED": "A task run: the deadline passed while its queue was paused.",
    "WORKFLOW_RUN_DEADLINE_PASSED": "A workflow run: the deadline passed while the run was open.",
    "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE": "A workflow run: the deadline passed while it waited for a run limit place.",
    "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED": "A workflow run: the deadline passed while its queue was paused.",
}
QUARANTINE = {
    "WORKFLOW_CODE_RAISED": "The durable body or the graph builder raised an exception, or a `ctx` call was refused for a cause that a deploy can clear (for example, a step input above the stored value limit). The detail names the code of the refusal.",
    "JOURNAL_MISMATCH": "A replay met a call that differs from the record: another kind, name or order. The detail has both calls.",
    "STEP_INPUT_CHANGED": "A replay met a step whose input differs from the recorded input. The detail names the changed fields.",
    "WAKE_UP_CRASH_LIMIT_REACHED": "The wake-ups of the run crashed `wake_up_crash_limit` times in a row.",
    "STEP_NOT_IN_DEFINITIONS": "A step or a child call names a target that is not registered, or that the version does not list: the targets that its body names at the call sites, plus `waits_on`. No step was written.",
    "SENT_RUN_NOT_IN_DEFINITIONS": "A `send`, `start` or `signal_or_start` of the body names a task or a workflow version that is not registered. No run was made.",
    "OBSERVED_RUN_NOT_IN_DEFINITIONS": "A wait or a read of the body names a run of a definition that `waits_on` of the version does not list.",
    "SEGMENT_FULL": "The segment reached `max_steps_per_segment`.",
    "RECORD_UNREADABLE": "A stored record of the run cannot be read, or does not decode into its declared type: the input of the run, a step outcome, a child outcome, a signal payload, a reply or a recorded value; or a row that horsies keeps for the run breaks its contract. The value codec refused the result or the error data that a durable body returned: repair the codec, then unblock the run. The detail names the record and the cause.",
    "GRAPH_BUILD_REFUSED": "The graph that the builder made was refused: it breaks a rule of a graph.",
    "WAKE_UP_END_NOT_RECORDED": "A wake-up ended and its end was not recorded.",
    "END_HOOK_TARGET_NOT_IN_DEFINITIONS": "An end hook names a target that the worker does not have.",
    "NEW_SEGMENT_VERSION_NOT_REGISTERED": "`ctx.new_segment` names a version that is not registered.",
    "DURABLE_SUSPEND_SWALLOWED": "A durable body went on after its suspend began (for example, a call on the context after an `except` that caught the suspend).",
    "STEP_START_DEPLOYMENT_PROBLEM": "A step met a cause of the deployment, and its call recorded nothing. The detail has the number of the step, the call and the `DeployError` code. `VALUE_CODEC_REFUSED`: the value codec refused the input or the output of a step, a recorded value, a published value, a reply, or the input of a send, a start or a signal. Repair the cause, then unblock the run.",
    "DATABASE_STATEMENT_REFUSED": "The database refused a statement of horsies for this run, in `wake_up_crash_limit` wake-ups in a row. The detail names the statement, the SQLSTATE and the text of the server.",
    "NEW_SEGMENT_DROPS_BUFFERED_SIGNAL": "`ctx.new_segment` names a version whose code has no wait for a signal that waits in the buffer of the run. The detail names the signal.",
    "NEW_SEGMENT_CHANGES_RUN_LIMIT": "`ctx.new_segment` names a version with another run limit than the version of the run. A run keeps its limit place.",
}



def check_complete(meanings: dict[str, str], enum: type[Enum]) -> None:
    have = {m.value for m in enum}
    missing = have - set(meanings)
    extra = set(meanings) - have
    if missing or extra:
        sys.exit(f'{enum.__name__}: missing {sorted(missing)} extra {sorted(extra)}')


def table(meanings: dict[str, str], enum: type) -> str:
    rows = ["| Code | Meaning |", "|------|---------|"]
    for member in enum:
        if member.value in meanings:
            rows.append(f"| `{member.value}` | {meanings[member.value]} |")
    return "\n".join(rows)


def old_retry_code_table() -> str:
    rows = ["| Code of 0.8 | Codes of 0.9.0 |", "|-------------|----------------|"]
    rows.extend(f"| `{code}` | {successor} |" for code, successor in OLD_RETRY_CODES.items())
    return "\n".join(rows)


def reason_table(reasons: dict[str, dict[str, object]]) -> str:
    rows = ["| Reason | Code | `retry` | Meaning |", "|--------|------|---------|---------|"]
    for name, body in reasons.items():
        code = body.get("code", CODE_SOURCE.get(name, "from a call catalog"))
        retry = body["retry"]
        if retry == "BY_CALL":
            retry = "`SAME_CALL_AGAIN` with a key, `ONLY_AS_REPEAT` without"
        else:
            retry = f"`{retry}`"
        code_text = f"`{code}`" if "code" in body else code
        meaning = DESIGN_NOTE.sub('', str(body['meaning']))
        rows.append(f"| `{name}` | {code_text} | {retry} | {meaning} |")
    return "\n".join(rows)


def code_list(enum: type) -> str:
    return ", ".join(f"`{m.value}`" for m in enum)


def generate(reasons: dict[str, dict[str, object]]) -> str:
    """Return the text of the page."""
    check_complete({**BUILT_IN, **OLD_RETRY_CODES, **dict.fromkeys(OLD_CODES, '')}, r.BuiltInCode)
    check_complete(WORKFLOW_FAILURE, r.WorkflowFailureCause)
    check_complete(CANCEL, r.CancelCause)
    check_complete(DEADLINE, r.DeadlineCause)
    check_complete(QUARANTINE, r.QuarantineReason)
    return f"""---
title: Errors Reference
section: shared
summary: Every code that a run can end with, every reason of a client call, the retry conditions, and the closed code sets of transient, deployment and invalid-call reasons.
related: [error-handling, retry-policy, ../concepts/result-handling, ../concepts/workflows/workflow-semantics]
tags: [errors, codes, reasons, reference]
---

# Errors Reference

horsies has two kinds of code. A **run end code** says why a task run or a workflow run ended without a value. A **reason code** says why a call of the client did not happen, or may not have happened. Every code is part of a closed set, and a `match` over a set is exhaustive.

A declared error of the author is a third kind: a class that extends `horsies.Error` with its own code. A declared code starts with `A-Z` and then uses `A-Z`, `0-9` and `_` (1 to 64 bytes); another text gives `ERROR_CODE_TEXT_INVALID`. It may not equal a built-in code, `WORKFLOW_STOPPED`, an outcome kind or a reason name or code: the app refuses it with `ERROR_CODE_RESERVED`.

## Run End Codes

A run ends in one of four kinds: `COMPLETED`, `FAILED`, `CANCELLED` and `DEADLINE_PASSED`. The four that carry no value are `SystemFailure(code=...)`, `FailedOutcomeReturned(cause=...)`, `Cancelled(code=...)` and `DeadlinePassed(code=...)`. `NotCompleted(reason)` holds one of them. A graph adds `EndJoinNotMet` and `NodeSkipped`. A child workflow step adds `ChildStepReleased`.

### Failure Codes (`BuiltInCode`)

{table(BUILT_IN, r.BuiltInCode)}

`BuiltInCode` also holds the codes of 0.8 that 0.9.0 never writes. `horsies check` accepts them in a retry policy, but no attempt ends with one, so they never start a retry. A retry policy that names one of these three codes needs the new code:

{old_retry_code_table()}

- The other codes of 0.8 in `BuiltInCode`: {", ".join(f"`{code}`" for code in OLD_CODES)}.

`PROCESS_LOSS_CODES` lists the codes that the attempt itself did not cause: the six `ATTEMPT_LOST_*` codes, `NEIGHBOUR_BLOCKED_LOOP` and `NEIGHBOUR_STUCK`. See [Retry Policy](/horsies/tasks/retry-policy/).

### Workflow Failure Causes (`WorkflowFailureCause`)

{table(WORKFLOW_FAILURE, r.WorkflowFailureCause)}

### Cancel Causes (`CancelCause`)

{table(CANCEL, r.CancelCause)}

### Deadline Causes (`DeadlineCause`)

{table(DEADLINE, r.DeadlineCause)}

### Quarantine Reasons (`QuarantineReason`)

The engine quarantines a workflow run when a wake-up of the run cannot go on. The run waits, and its deadline still counts. An operator unblocks, fails or cancels it. A wake-up that fails after a command moved the run to paused or ending writes no quarantine: the run keeps its state. See [Workflow Semantics](/horsies/concepts/workflows/workflow-semantics/).

{table(QUARANTINE, r.QuarantineReason)}

## Reasons of Calls

Every `Not...` and `NotRead` outcome carries a reason with the facts `code`, `retry`, `subject` and `detail`. See [Outcomes](/horsies/concepts/result-handling/). The reasons:

{reason_table(reasons)}

### The Retry Conditions

| `retry` | Meaning |
|---------|---------|
| `AFTER_CALL_CHANGE` | The same call is refused again. Change the call or its input. |
| `NEVER` | The target is gone for good, or the run ended. A second try never helps. |
| `AFTER_DEPLOYMENT_CHANGE` | The same call can work after a deployment change (registration, grant, schema, setting, build). |
| `LATER` | Nothing was written. The same call later can work with no other change. |
| `AFTER_TARGET_STATE_CHANGE` | Nothing was written. The state of the target refuses the call now. |
| `ONLY_AS_REPEAT` | The write may have happened and the call had no key. After a send, a batch send, a start, a batch start, a signal or a rerun, only `app.repeat(maybe)` is safe: it keeps the run id. `app.repeat` takes no other `Maybe`. A command, a schedule write and a schedule fire set a state, so the same call again is safe, and its answer shows whether the first call was applied (see [The Same Call Again](#the-same-call-again)). A `signal_or_start` with no dedup key cannot be repaired. |
| `SAME_CALL_AGAIN` | The write may have happened and the call had a key (a key, a dedup key, a feed reader name). The same call again is safe. |
| `RECONCILE_BY_IDS` | No call can tell whether the first call committed. Reconcile by the run ids. |
| `AFTER_CALLER_TRANSACTION_RESTART` | The caller transaction can only roll back. Run the whole transaction again. |

### The Same Call Again

A command, a schedule write and a schedule fire have no key. When the reply of such a call is lost, the call gives a `Maybe` outcome with `retry` `ONLY_AS_REPEAT`, and `app.repeat` does not take it. Each of these calls sets a state, so the same call again is safe. Its answer shows whether the first call was applied:

| Call | The same call again, after an applied first call | After a first call that wrote nothing |
|---|---|---|
| cancel of a task run | `NotApplied(RunAlreadyEnded)` with end `CANCELLED` after the end; `AlreadyInTargetState` while the stop of a running task run is under way | `Applied` |
| cancel of a workflow run | `AlreadyInTargetState` while the run is ending; `NotApplied(RunAlreadyEnded)` with end `CANCELLED` after its end | `Applied` |
| pause, resume of a workflow run | `AlreadyInTargetState`. A resume moves a `QUARANTINED_WHILE_PAUSED` run to `QUARANTINED`, so the second resume answers `NotApplied(CommandNotAllowedInState)` | `Applied` |
| unblock | `NotApplied(NotQuarantined)`; `NotApplied(QuarantineNotCurrent)` with the id of the new quarantine when the run was quarantined again. The call never lifts a later quarantine | `Applied` |
| fail | `NotApplied(CommandNotAllowedInState)` with state `ENDING` while the run is ending; `NotApplied(RunAlreadyEnded)` with end `FAILED` after its end | `Applied` |
| request_end | `EarlierEndRequestKept` with the window of the first request while the run is `ACTIVE`; after the run left `ACTIVE`, the refusal of its state | `EndRequestRecorded` |
| move_to_version | `VersionMoveRecorded` with the same version | `VersionMoveRecorded` |
| pause, resume of a queue | `AlreadyInTargetState` | `Applied` |
| set_max_open | `MaxOpenChanged` with the same `max_open` | `MaxOpenChanged` |
| drain_worker | `AlreadyInTargetState`; `NotApplied(WorkerAlreadyDeclaredDead)` once the worker is declared dead | `Applied` |
| schedule create | `ScheduleNameTaken`. A create of the same name by another caller answers the same: read the schedule with `schedules.state` | `Created` |
| schedule change | `Applied` (the call writes the same values again) | `Applied` |
| schedule remove | `NotApplied(ScheduleWasRemoved)` | `Applied` |
| pause, resume of a schedule | `AlreadyInTargetState` | `Applied` |
| schedule fire | `AlreadyFired` with the run of the first fire; `NotFired(FireTimeTakenByAnotherRun)` with that run when the input or the target of the schedule changed since | `Fired` |

A `signal_or_start` with no dedup key cannot be repaired. `app.repeat` does not take `MaybeSignaledOrStarted`, and after an applied first call the same call again signals the open run of the key once more: the run holds the signal twice. Give a dedup key. Then the `Maybe` outcome has `retry` `SAME_CALL_AGAIN`, and after an applied first call the same call again answers `SignaledOpenRun` with delivery `DUPLICATE`.

### The Coded Reasons

`TransientError`, `DeployError` and `InvalidCall` carry a `code` from a closed set. Each call lists the exact subset that it can give; the `detail` of a reason names the cause in words.

- `TransientError` ({len(r.TransientCode)} codes, retry `LATER`): {code_list(r.TransientCode)}.
- `DeployError` ({len(r.DeployCode)} codes, retry `AFTER_DEPLOYMENT_CHANGE`): {code_list(r.DeployCode)}.
- `InvalidCall` ({len(r.InvalidCallCode)} codes, retry `AFTER_CALL_CHANGE`): {code_list(r.InvalidCallCode)}.
- `CallerTransactionFailed` carries one more family: {code_list(r.CallerTransactionCode)}.

## Configuration Problems

`AsyncHorsies.create` and `horsies check` give `InvalidConfig(problems)`. Each problem has a `code`, a `severity`, a `subject`, a `detail` and a `location`: the place in the source, or the cause why there is none (see [CLI Reference](/horsies/cli/#horsies-check)). The codes of `CheckProblemCode` ({len(_app.CheckProblemCode)} codes):

{code_list(_app.CheckProblemCode)}.

### Codes of the Rust Client Only

The Rust client gives three more codes of a configuration problem:

| Code | Meaning |
|------|---------|
| `SCHEDULE_OPTION_NOT_FOR_TARGET` | A schedule names an option that its target does not take: an option of the target call, or `priority` or `deadline_after` on a workflow target. |
| `PANIC_STRATEGY_IS_ABORT` | The program is built with a panic strategy that does not unwind (`panic = "abort"`). A test build always unwinds, so a check in a `#[test]` does not report it. |
| `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND` | The definitions hold a blocking durable function, and the program is built with a panic strategy that does not unwind (`panic = "abort"`). |
"""


def section_text(page: str, heading: str) -> str:
    """Return the lines of the section whose heading starts with `heading`, up to the next heading."""
    start = page.find(heading)
    if start < 0:
        sys.exit(f'errors_reference: the page has no heading "{heading}"')
    rest = page[start + len(heading):]
    following = re.search(r'^#', rest, re.MULTILINE)
    return rest if following is None else rest[: following.start()]


def table_codes(text: str) -> set[str]:
    return set(re.findall(r'^\| `([A-Za-z_]+)` \|', text, re.MULTILINE))


def old_codes(text: str) -> set[str]:
    """The codes of the list item that names the codes of 0.8 without a successor."""
    line = next((l for l in text.split('\n') if l.startswith('- The other codes of 0.8')), None)
    if line is None:
        sys.exit('errors_reference: the page has no list item for the other codes of 0.8')
    return set(re.findall(r'`([A-Z][A-Z0-9_]+)`', line.split(':', 1)[1]))


def list_item(text: str, label: str) -> str:
    """Return the line of the list item of `label`."""
    line = next((l for l in text.split('\n') if l.startswith(f'- `{label}`')), None)
    if line is None:
        sys.exit(f'errors_reference: the page has no list item for `{label}`')
    return line


def line_codes(line: str) -> set[str]:
    return set(re.findall(r'`([A-Z][A-Z0-9_]+)`', line.split(':', 1)[1]))


def client_reason_names() -> set[str]:
    return {
        name
        for module in (r, _app)
        for name, value in vars(module).items()
        if isinstance(value, type)
        and issubclass(value, r.Reason)
        and value.__module__ == module.__name__
        and not name.startswith('_')
        and value is not r.Reason
    }


def compare_codes(problems: list[str], where: str, page_codes: set[str], enum: type[Enum]) -> None:
    have = {m.value for m in enum}
    if page_codes != have:
        problems.append(f'{where}: page lacks {sorted(have - page_codes)}, page has too many {sorted(page_codes - have)}')


def compare_number(problems: list[str], text: str, enum: type[Enum]) -> None:
    """Compare the number of codes that `text` names, as `(30 codes`, with the enum."""
    named = re.search(r'\((\d+) codes', text)
    page_number = 'no number of' if named is None else named.group(1)
    if page_number != str(len(enum)):
        problems.append(f'`{enum.__name__}`: the page says {page_number} codes, the client has {len(enum)}')


def check_structure(page: str) -> list[str]:
    """Compare each code list of the page, and the number of codes that it names, with the enum of the client. Return one
    line per difference."""
    problems: list[str] = []
    sections: list[tuple[str, type[Enum]]] = [
        ('### Failure Codes (`BuiltInCode`)', r.BuiltInCode),
        ('### Workflow Failure Causes (`WorkflowFailureCause`)', r.WorkflowFailureCause),
        ('### Cancel Causes (`CancelCause`)', r.CancelCause),
        ('### Deadline Causes (`DeadlineCause`)', r.DeadlineCause),
        ('### Quarantine Reasons (`QuarantineReason`)', r.QuarantineReason),
    ]
    for heading, enum in sections:
        text = section_text(page, heading)
        codes = table_codes(text)
        if enum is r.BuiltInCode:
            codes |= old_codes(text)
        compare_codes(problems, heading, codes, enum)
    coded = section_text(page, '### The Coded Reasons')
    lists: list[tuple[str, type[Enum]]] = [
        ('TransientError', r.TransientCode),
        ('DeployError', r.DeployCode),
        ('InvalidCall', r.InvalidCallCode),
    ]
    for label, enum in lists:
        line = list_item(coded, label)
        compare_number(problems, line, enum)
        compare_codes(problems, f'`{label}`', line_codes(line), enum)
    one_more_family = list_item(coded, 'CallerTransactionFailed')
    compare_codes(problems, '`CallerTransactionFailed`', line_codes(one_more_family), r.CallerTransactionCode)
    config = section_text(page, '## Configuration Problems')
    compare_number(problems, config, _app.CheckProblemCode)
    compare_codes(problems, '`CheckProblemCode`', set(re.findall(r'`([A-Z][A-Z0-9_]+)`', config)), _app.CheckProblemCode)
    page_reasons = table_codes(section_text(page, '## Reasons of Calls'))
    client_reasons = client_reason_names()
    if page_reasons != client_reasons:
        problems.append(
            f'reasons: page lacks {sorted(client_reasons - page_reasons)}, page has too many {sorted(page_reasons - client_reasons)}'
        )
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description='Generate or check tasks/errors.md.')
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check', action='store_true', help='compare the page with the enums of the client')
    mode.add_argument('--write', action='store_true', help='write the page (needs --reasons)')
    parser.add_argument('--reasons', type=Path, help='path of reasons.toml of the API model')
    arguments = parser.parse_args()
    reasons: dict[str, dict[str, object]] | None = None
    if arguments.reasons is not None:
        reasons = tomllib.loads(arguments.reasons.read_text())['reason']
    if arguments.write:
        if reasons is None:
            print('errors_reference: --write needs --reasons', file=sys.stderr)
            return EXIT_CANNOT_RUN
        PAGE.write_text(generate(reasons))
        print(f'written {PAGE}')
        return EXIT_MATCHES
    page = PAGE.read_text()
    problems = check_structure(page)
    if reasons is not None and generate(reasons) != page:
        problems.append('the page differs from the generated text: run --write')
    for line in problems:
        print(f'errors_reference: {line}', file=sys.stderr)
    if problems:
        return EXIT_DIFFERS
    print('errors_reference: the page matches the enums of the client')
    return EXIT_MATCHES


if __name__ == '__main__':
    sys.exit(main())
