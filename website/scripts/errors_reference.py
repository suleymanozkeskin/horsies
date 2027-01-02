"""Generates, or checks, website/src/content/docs/tasks/errors.md from the enums of the Python client.

The codes of the page come from the closed enums of `perennial._reasons` and
`perennial._app.CheckProblemCode`, so the page cannot name a code that the client
does not have, and it cannot lack one that the client has.

Run with the Python of the client (no `uv run`: it would build the extension):

    clients/python/.venv/bin/python website/scripts/errors_reference.py --check
    clients/python/.venv/bin/python website/scripts/errors_reference.py --write

`--check` compares the whole page with the generated text, so a change by hand that
this file does not hold is a difference. It also names each code that a section of the
page lacks or has too many, against the enum of the section.
The meanings and the `retry` condition of each reason come from the `reasons.toml` of
the API model (`--reasons PATH` names another file). The meanings of the codes of an
enum, and the other text of the page, are in this file; a code of an enum without a
meaning stops the script.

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
sys.path.insert(0, str(Path(__file__).resolve().parent))

from perennial import _app  # noqa: E402  (the client of this checkout, not an installed one)
from perennial import _reasons as r  # noqa: E402
from perennial._catalog.catalog import PROCESS_LOSS_CODES  # noqa: E402
from process_loss_codes import process_loss_text  # noqa: E402

PAGE: Final[Path] = REPOSITORY / 'website' / 'src' / 'content' / 'docs' / 'tasks' / 'errors.md'
REASONS: Final[Path] = REPOSITORY / 'spec' / 'model' / 'reasons.toml'

# The reasons whose code comes from an end catalog, not from a call catalog.
CODE_SOURCE: Final[dict[str, str]] = {
    'BuiltInFailure': 'a `BuiltInCode` or a `WorkflowFailureCause`',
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
    "UNHANDLED_EXCEPTION": "The body raised an exception that it did not catch, also a statement of a database step that the database refused for a cause that stays and that the body did not catch. The message names the error. A raise of the client outside the body has its own code: `ATTEMPT_LOST_BEFORE_BODY_START`, `ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED`, `ATTEMPT_LOST_AFTER_BODY_RETURNED`, `RESULT_ENCODE_RAISED` or `ATTEMPT_LOST_CLIENT_DEFECT`.",
    "RETURN_TYPE_MISMATCH": "The body returned a value that does not fit the declared output or error types.",
    "RETURN_NOT_A_TASK_RESULT": "The body returned a value that is not a `TaskResult`.",
    "RESULT_DOES_NOT_READ_BACK": "The returned value, or the data of a returned error, reads back from its stored form as another value. Nothing is stored. The message names the class and the field. See [A Value Reads Back Equal](/perennial/tasks/defining-tasks/#a-value-reads-back-equal).",
    "RETURN_VALUE_NOT_STORABLE": "The body returned a value, or the data of a declared error, of the declared type that breaks a rule of a stored value: a float that is not finite, a lone surrogate, a repeated or a reserved key, or more than 200 levels. The message names the fault.",
    "RETURN_TEXT_NOT_JSON": "The body ran, but the text that the client writer gave for the returned value is not valid JSON. The retry policy can name this code: each new attempt runs the body again.",
    "STORED_INPUT_UNREADABLE": "The stored input could not be read. The body did not run, and no policy can retry it: each attempt reads the same input. The message names the cause: the input does not fit the input type of this build (deploy a build that reads it, then rerun the run), it is not valid JSON, or its key was destroyed and nothing can read it again.",
    "TASK_RUN_RECORD_UNREADABLE": "The stored record of the task run (its row, its options, its input, or the row of an earlier attempt) could not be read or used. When the record fails at claim or begin, no attempt begins; when stored options are unusable in the child, the attempt fails before task code runs. The message names the broken part.",
    "TASK_RUN_BEGIN_REFUSED": "The database refused each begin of the run for a value of its row, while other runs began. No attempt began. The message names the SQLSTATE and the text of the server. See [Task Lifecycle](/perennial/concepts/task-lifecycle/#a-run-whose-begin-the-database-refuses).",
    "RESULT_TOO_LARGE": "The result, or the data of a returned error, is over the size limit of a stored value, or over the limit of a frame between the child process and the worker (1 GiB). The message names the error. No retry policy can name this code, because the same body returns the same size again. The limit of a stored value is the one that the last worker start registered. A worker that still runs with a higher limit keeps its own until it stops.",
    "TASK_TIMEOUT": "The attempt ran longer than the `timeout` of the task, counted from the begin of its body. On an async seat, the time that the body waits for the event loop does not count.",
    "TASK_STUCK": "The body did not stop after its cancel rounds, and its child process was killed. The task is blamed. With the default `suspected_tasks`, each later attempt of a shared task runs alone in an isolated child until 100 attempts in a row end without a crash, or until `app.tasks.share_again`.",
    "TASK_STUCK_AFTER_RETURN": "The body returned, and the work of Perennial after the return (the encode and the send of the result) made no progress for its time window, so the worker killed the child process. The result is lost. `TIMEOUT_CODES` does not hold this code, because the body did not run out of time.",
    "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT": "An inline step on the seat of a wake-up was stopped because the time limit of the wake-up passed before the timeout of the step.",
    "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE": "The end of an inline step was not written, because its wake-up ended first: a database call failed, the database refused a statement, a stored record could not be read, or the value codec refused the result. A retry helps after the first cause. The others stay until you repair them.",
    "STEP_TRANSACTION_ABORTED": "The body of a database step went on after a refused call or a failed statement of its transaction, so its writes could only roll back.",
    "ATTEMPT_CRASHED_ITS_CHILD_PROCESS": "The attempt was alone in a fresh child process, and the child died for a cause that its body can have caused: a signal, such as a native crash or an out-of-memory kill, an exit code of the body, a frame that breaks the protocol, or a defect of Perennial after a body began in the child (exit 80, 84 or 72; the end keeps the exit). The body ran, and it can have had its effects, so a retry can repeat them. The attempt is blamed. With the default `suspected_tasks`, each later attempt of a shared task runs alone in an isolated child until 100 attempts in a row end without a crash, or until `app.tasks.share_again`.",
    "ATTEMPT_PASSED_CHILD_MEMORY_LIMIT": "No client of 0.10.0 gives this code. The worker reads the memory of a child after a run ends (`recycle_above_memory_bytes`), gives that child no new run and replaces it. A running body is never ended at the limit. The code is for a child that ends itself above its limit, and a match over every code needs it. A policy retries it only when it names this code.",
    "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS": "A shared child process died with several runs in it. No run is blamed. The run runs again, alone in an isolated child process, only if its retry policy lists this code. Each shared task with a run in the child is on test: its next attempts, of new runs too, run alone.",
    "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED": "A reused child process died with this one run in it. The run is not blamed.",
    "ATTEMPT_LOST_WITH_WORKER": "The worker process was lost, or it stopped itself because no beat committed for `self_stop_after` (a database outage of about 85 s with the default times).",
    "ATTEMPT_LOST_NOT_HELD_BY_WORKER": "The database shows the attempt begun, and its worker lives and does not hold it: a failover lost the record of its end. The body has normally run to its end, so `PROCESS_LOSS_CODES` does not hold this code, and a retry policy retries it only when it names the code itself.",
    "ATTEMPT_LOST_AT_WORKER_SHUTDOWN": "The drain of the worker at its stop ended the attempt.",
    "ATTEMPT_LOST_SEAT_LEASE_EXPIRED": "The seat lease of the attempt expired.",
    "ATTEMPT_LOST_SEAT_DEFECT": "A defect of Perennial ended the attempt where no code of a run can have caused it: of the seat in the worker, a frame of another protocol version, or a defect of the child process before any body of a run began in it (exit 86, `DEFECT_BEFORE_ANY_BODY`). The attempt is not blamed.",
    "ATTEMPT_LOST_SEAT_START_TIMED_OUT": "TypeScript: the thread seat of the run did not start within 30 seconds. No body ran, and the attempt is not blamed.",
    "ATTEMPT_LOST_SEAT_START_FAILED": "TypeScript: the thread seat of the run cannot start. No body ran, and the attempt is not blamed.",
    "ATTEMPT_LOST_BEFORE_BODY_START": "The client process could not begin the body: its runtime was ending, or the run could not be handed to the body. No body ran, and the attempt is not blamed.",
    "ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED": "The body began, and the child process that ran it was ending, so its runtime stopped under the body. The body may have run in part, and no result is there. The attempt is not blamed. A retry by `PROCESS_LOSS_CODES` repeats what the body did: calls to other systems use the operation key of the attempt.",
    "ATTEMPT_LOST_AFTER_BODY_RETURNED": "The body returned, and the runtime of the client process stopped before its result went out. The result is lost, and the attempt is not blamed. `PROCESS_LOSS_CODES` does not hold this code: a retry runs a body again that had returned, so a policy names the code itself.",
    "ATTEMPT_LOST_CLIENT_DEFECT": "A defect of the client library or its bridge ended the attempt, for example an answer of a shape that the bridge cannot read. The body can have run. The attempt is not blamed. Report it as a defect.",
    "NEIGHBOUR_BLOCKED_LOOP": "Another task held the event loop of the shared async child process, and the child was killed with this run in it.",
    "NEIGHBOUR_STUCK": "The child process was killed at `max_drain_time` because another run was stuck. This run is not blamed.",
    "TASK_BLOCKED_EVENT_LOOP": "The body held the event loop of its shared async child process for too long. The task is blamed. With the default `suspected_tasks`, each later attempt of a shared task runs alone in an isolated child until 100 attempts in a row end without a crash, or until `app.tasks.share_again`.",
    "STEP_INPUT_REFUSED": "The input of a workflow step, a child or a graph node is over the size limit of a stored value. The step ends as failed at its start: the body, or the nodes after it, decide what follows. A replay gives the same end after the limit was raised.",
    "RUN_LIMIT_FULL": "A step or a child workflow of a workflow run met a full run limit with `WhenFull.REFUSE`.",
    "CHILD_DEPTH_LIMIT_REACHED": "A child workflow was not started: its nesting depth would pass 32.",
    "SIGNAL_WAIT_TIMED_OUT": "The `until` of a signal wait node of a graph passed before the signal came.",
    "UNHANDLED_FAILED_OUTCOME": "The body returned while a failed outcome of one of its calls was never looked at.",
    "FAILED_OUTCOME_RETURNED": "The body returned the failed outcome of one of its calls. `cause` holds the returned outcome.",
    "UNHANDLED_MAYBE_OUTCOME": "The body returned while a `Maybe...` outcome of one of its calls was never looked at.",
    "WORKER_RESOLUTION_ERROR": "The child process has no body for the task, or the kind of the body does not fit the seat. Deploy a worker with the present definitions.",
    "RESULT_REFUSED_BY_VALUE_CODEC": "The body ran, but the app's value codec refused, raised, or panicked on its result. The retry policy can name this code: each new attempt runs the body again.",
    "RESULT_REFUSED_BY_DATABASE": "The body ran, but PostgreSQL refused a field of the attempt end (SQLSTATE class 22 or 23). The retry policy can name this code: each new attempt runs the body again.",
    "RESULT_ENCODE_RAISED": "The body returned, and the encode of its value raised: code of the app that the encode runs, such as a method of a value, raised. The retry policy can name this code: each new attempt runs the body again.",
    "TASK_CANCELLED": "The `error.type` of an attempt span that ended at a stop request. The run itself carries a `CancelCause`.",
    "VALUE_TOO_LARGE_TO_RECORD": "A durable step value is over the size limit of a stored value.",
    "VALUE_TOO_LARGE_TO_PUBLISH": "A value published by a durable function is over the stored size limit. It stands in the detail of the held run; no step records the publish.",
}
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
    "WORKFLOW_CODE_RAISED": "The durable body or the graph builder raised an exception, or a `ctx` call was refused for a cause that a deploy can clear (for example, a step deadline of zero length). The detail names the code of the refusal.",
    "JOURNAL_MISMATCH": "A replay met a call that differs from the record: another kind, name or order. The detail has both calls.",
    "STEP_INPUT_CHANGED": "A replay met a step whose input differs from the recorded input. The detail names the changed fields.",
    "WAKE_UP_CRASH_LIMIT_REACHED": "The count of failed wake-ups of the run reached `wake_up_crash_limit`, and the last one was a crash of its child process alone, a blocked event loop, the wake-up time limit in the code of the run, or a body that did not stop. A worker with a lower limit also gives this reason when it begins a wake-up of a run whose count is at its limit already, whatever counted before. A refused statement and a stored row that breaks its contract count too. A stop, a lost worker and a database failure that can clear (such as 40P01 or 40001) do not count. A wake-up that ran well sets the count to 0. See [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit).",
    "STEP_NOT_IN_DEFINITIONS": "A step or a child call names a target that is not registered, that the version does not list (the targets that its body names, plus `other_targets`), or that the `among` of the call does not list. No step was written.",
    "SENT_RUN_NOT_IN_DEFINITIONS": "A `send`, `start` or `signal_or_start` of the body names a task or a workflow version that is not registered. No run was made.",
    "OBSERVED_RUN_NOT_IN_DEFINITIONS": "A wait or a read of the body names a run of a definition that `other_targets` of the version does not list.",
    "SEGMENT_FULL": "The segment reached `max_steps_per_segment`.",
    "RECORD_UNREADABLE": "A stored record of the run cannot be read, or does not decode into its declared type: the input of the run, a step outcome, a child outcome, a signal payload, a reply or a recorded value; or a row that Perennial keeps for the run breaks its contract. A value that does not decode quarantines the run at once, at every limit. A row that breaks its contract quarantines the run in the wake-up that reaches `wake_up_crash_limit`; before that, the run tries again. The detail names the record and the cause.",
    "GRAPH_BUILD_REFUSED": "The graph that the builder made was refused: it breaks a rule of a graph, or it has a node whose task or workflow is not in the step definitions of the workflow or not registered. The detail names the rule or the node.",
    "WAKE_UP_END_NOT_RECORDED": "A wake-up ended and its end was not recorded.",
    "END_HOOK_TARGET_NOT_IN_DEFINITIONS": "An end hook names a target that the worker does not have.",
    "NEW_SEGMENT_VERSION_NOT_REGISTERED": "`ctx.new_segment` names a version that is not registered.",
    "DURABLE_SUSPEND_SWALLOWED": "A durable body went on after its suspend began (for example, a call on the context after an `except` that caught the suspend).",
    "STEP_START_DEPLOYMENT_PROBLEM": "A step met a cause of the deployment, and its call recorded nothing. The detail has the number of the step, the call and the `DeployError` code. Repair the cause, then unblock the run.",
    "DATABASE_STATEMENT_REFUSED": "The database refused a statement of Perennial for this run, for a cause that stays, in the wake-up that reached `wake_up_crash_limit`. Before that, the run tries again. A failure that can clear, such as a deadlock (40P01) or a serialization failure (40001), does not count. The detail names the statement, the SQLSTATE and the text of the server.",
    "NEW_SEGMENT_DROPS_BUFFERED_SIGNAL": "`ctx.new_segment` names a version whose code has no wait for a signal that waits in the buffer of the run. The detail names the signal.",
    "NEW_SEGMENT_CHANGES_RUN_LIMIT": "`ctx.new_segment` names a version with another run limit than the version of the run. A run keeps its limit place.",
    "RETURN_TYPE_MISMATCH": "The function returned a value that does not fit its declared output or error types. The recorded steps stay: a corrected build and an unblock complete the run.",
    "RETURN_NOT_A_TASK_RESULT": "The function returned a value that is no result of a workflow. The recorded steps stay: a corrected build and an unblock complete the run.",
    "RETURN_VALUE_NOT_STORABLE": "The function returned a value, or the data of a declared error, of the declared type that breaks a rule of a stored value, such as a float that is not finite. The recorded steps stay: a corrected build and an unblock complete the run.",
    "RETURN_TEXT_NOT_JSON": "The text of the value that the function returned is no JSON, so no row can hold it. The value of the function can be good: the writer of the text has a fault. The recorded steps stay: a corrected build and an unblock complete the run.",
    "RESULT_DOES_NOT_READ_BACK": "The function returned a value, or the data of a declared error, that reads back from its stored form as another value. The message names the class and the field. The recorded steps stay: a corrected build and an unblock complete the run. See [A Value Reads Back Equal](/perennial/tasks/defining-tasks/#a-value-reads-back-equal).",
    "RESULT_REFUSED_BY_VALUE_CODEC": "The value codec of the app failed on the value that ends the run, its output or the data of its error, up to `wake_up_crash_limit` times. The run tries again every 30 s, so a limit of `n` gives `(n - 1) x 30 s` before the quarantine. Set a higher limit when an outage of your key service can last longer. The detail names what the codec did. The recorded steps stay. After the repair, list the held runs with `ops.list_runs(RunFilter.quarantined_workflow_runs(reasons=...))` and unblock each one with `app.unblock`.",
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


def reason_table(reasons: dict[str, dict[str, object]]) -> str:
    rows = ["| Reason | Code | `retry` | Meaning |", "|--------|------|---------|---------|"]
    for name, body in reasons.items():
        code = body.get("code", CODE_SOURCE.get(name, "from a call catalog"))
        retry = body["retry"]
        if retry == "BY_CALL":
            retry = "`SAME_CALL_AGAIN`, `ONLY_AS_REPEAT` or `SAME_CALL_READS_THE_STATE`"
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
    check_complete(BUILT_IN, r.BuiltInCode)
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

Perennial has two kinds of code. A **run end code** says why a task run or a workflow run ended without a value. A **reason code** says why a call of the client did not happen, or may not have happened. Every code is part of a closed set, and a `match` over a set is exhaustive.

A declared error of the author is a third kind: a class that extends `perennial.Error` with its own code. A declared code starts with `A-Z` and then uses `A-Z`, `0-9` and `_` (1 to 64 bytes); another text gives `ERROR_CODE_TEXT_INVALID`. It may not equal a built-in code, `WORKFLOW_STOPPED`, another end code of a run (such as `CANCELLED_BY_RUN`), an outcome kind or a reason name or code: the app refuses it with `ERROR_CODE_RESERVED`.

## Run End Codes

A run ends in one of four kinds: `COMPLETED`, `FAILED`, `CANCELLED` and `DEADLINE_PASSED`. The four that carry no value are `BuiltInFailure(code=...)`, `FailedOutcomeReturned(cause=...)`, `Cancelled(code=...)` and `DeadlinePassed(code=...)`. `NotCompleted(reason)` holds one of them. A graph adds `EndJoinNotMet` and `NodeSkipped`. A child workflow step adds `ChildStepKeptRunning`.

### Failure Codes (`BuiltInCode`)

{table(BUILT_IN, r.BuiltInCode)}

The codes of 0.8 that 0.9.0 does not write are not in `BuiltInCode`. The [migration page](/perennial/migrations/migration-to-0-9-0/#codes-of-a-retry-policy) maps each of them to the code of 0.9.0.

A child process is also lost when it sends the worker a frame that does not read: for example, a result whose bytes are not the bytes that the child checked. The worker kills that child, stores nothing of the result, and gives the exit of the child the kind `PROTOCOL_VIOLATION`. The worker reads it as any other death of the child, because a body can have caused it (it shares the socket of the child): a run alone in a fresh child ends `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` and is blamed; the runs of a shared child end `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`.

{process_loss_text([code.value for code in PROCESS_LOSS_CODES], [code.value for code in r.BuiltInCode], '/perennial/tasks/retry-policy/')}

### Workflow Failure Causes (`WorkflowFailureCause`)

{table(WORKFLOW_FAILURE, r.WorkflowFailureCause)}

### Cancel Causes (`CancelCause`)

{table(CANCEL, r.CancelCause)}

### Deadline Causes (`DeadlineCause`)

{table(DEADLINE, r.DeadlineCause)}

### Quarantine Reasons (`QuarantineReason`)

The engine quarantines a workflow run when a wake-up of the run cannot go on. The run waits, and its deadline still counts. An operator unblocks, fails or cancels it. A wake-up that fails after a command moved the run to paused or ending writes no quarantine: the run keeps its state. See [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/).

{table(QUARANTINE, r.QuarantineReason)}

A cancel, a fail or a passed deadline of the run is no quarantine reason. The next `ctx` call that starts a step or records a value suspends the body, and the next wake-up applies the stop. When the wake-up also lost its claim, the call gives the lost claim first. The function of `ctx.record` can run after such a stop, and its value is dropped.

## Reasons of Calls

Every `Not...` and `NotRead` outcome carries a reason with the facts `code`, `retry`, `subject` and `detail`. See [Outcomes](/perennial/concepts/result-handling/). The reasons:

{reason_table(reasons)}

### The Retry Conditions

| `retry` | Meaning |
|---------|---------|
| `AFTER_CALL_CHANGE` | The same call is refused again. Change the call or its input. |
| `NEVER` | The target is gone for good, or the run ended. A second try never helps. |
| `AFTER_DEPLOYMENT_CHANGE` | The same call can work after a deployment change (registration, grant, schema, setting, build). |
| `LATER` | Nothing was written. The same call later can work with no other change. |
| `AFTER_TARGET_STATE_CHANGE` | Nothing was written. The state of the target refuses the call now. |
| `ONLY_AS_REPEAT` | The write may have happened and the call had no key. Only `app.repeat(maybe)` is safe: it keeps the ids of the first call. |
| `SAME_CALL_AGAIN` | The write may have happened and the call had a key (a key, a dedup key, a feed reader name). The same call again is safe. `app.repeat(maybe)` is safe too, for a `MaybeKeyed...` outcome. |
| `SAME_CALL_READS_THE_STATE` | The write may have happened (a command, a schedule write, a schedule fire). The same call again is safe: it finds the state that the first call set, or sets it now, and its answer says which state it found. `app.repeat` does not take it. See [The Same Call Again](#the-same-call-again). |
| `RECONCILE_BY_IDS` | No call can tell whether the first call committed. Reconcile by the run ids. |
| `AFTER_CALLER_TRANSACTION_RESTART` | The caller transaction can only roll back. Run the whole transaction again. |

### When a Repeat Is Refused

`app.repeat(maybe)` can be refused, for example because the task is not registered any more. The repeat itself then wrote nothing. The first call can still write: a send commits by itself, and so does a start of one workflow run, so it can arrive late. The outcome stays unknown until that is impossible, and `reason.why` says which case it is:

| `reason.why` | What it means | What to do |
|---|---|---|
| `ReplyLost` | The reply was lost. | Repeat now: `app.repeat(maybe)`. |
| `WorkEndedWithNoAnswer` | Perennial ended its work on the call before it had the answer. The log of the process that made the call has the cause. | The same as for a lost reply: `app.repeat(maybe)`. |
| `RepeatRefusedFirstMayArrive` | The repeat was refused with the code in `refusal`. The first call did not run then, and it can still arrive. | Repeat at `final_from` or later. That answer is final. |
| `RepeatRefusedFirstStillRuns` | The repeat was refused with the code in `refusal`, while the first call ran. | Repeat again. The first call ends soon. |

`final_from` is five minutes after the first call made its id.

When a fault of the database stops `app.repeat`, the reason is `ReplyLost`, also when the first call had `WorkEndedWithNoAnswer`: the text of a lost call does not hold its cause.

The `refusal` of a repeat can be `DeployCode.OPTIONS_OF_DEFINITION_DIFFER`: the call left an option out, and the definition has another value for it now than when the call was made. The repeat wrote nothing. A send, a send batch and the start of one workflow run can give it. After the time in `final_from`, a repeat of the same lost call answers `REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED`: nothing was written, and the repeat can never send it. Make the call again; it takes the options that the definition has now.

A send with a key has two repairs. `app.repeat(maybe)` keeps the run id of the first call, and its answer can also be `AlreadySent` or `KeyConflict`. While the first call can still arrive, a key that belongs to another request is no final answer: the `refusal` of the repeat is then `KEY_CONFLICT`, and a repeat at `final_from` or later gives the final one.

The other repair is the same call again. That call has a run id of its own, so its refusal says nothing about the first call. To see whether the first call wrote its run, read `app.state(maybe.run)`. It answers `RUN_NOT_FOUND_MAY_STILL_COMMIT` while the first call can still commit.

### The Same Call Again

When the reply of a command, a schedule write or a schedule fire is lost, the call gives a `Maybe` outcome with `retry` `SAME_CALL_READS_THE_STATE`, and `app.repeat` does not take it. Each of these calls sets a state, so the same call again is safe: it finds the state that the first call set, or sets it now. Its answers:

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
| schedule create | `ScheduleAlreadyCreated` with the next fire time; `ScheduleNameTaken` when the definition of the schedule changed since | `ScheduleCreated` |
| schedule change | `Applied` (the call writes the same values again) | `Applied` |
| schedule remove | `NotApplied(ScheduleWasRemoved)` | `Applied` |
| pause, resume of a schedule | `AlreadyInTargetState` | `Applied` |
| schedule fire | `AlreadyFired` with the run of the first fire; `NotFired(FireTimeTakenByAnotherRun)` with that run when the input or the target of the schedule changed since | `Fired` |

A `signal_or_start` with a `dedup_key` has `retry` `SAME_CALL_AGAIN`: after an applied first call the same call again answers `SignaledOpenRun` with delivery `DUPLICATE`. With no `dedup_key` it has `ONLY_AS_REPEAT`: `app.repeat` repairs it.

### The Coded Reasons

`TransientError`, `DeployError` and `InvalidCall` carry a `code` from a closed set. Each call lists the exact subset that it can give; the `detail` of a reason names the cause in words.

`CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED` is a `TransientError` that does not come from the database. One event loop has at most 65,536 async calls of Perennial in flight. The call that passes the limit is refused at once: nothing was sent, and the same call works when calls in flight have ended. Bound the calls that you start together, for example with an `asyncio.Semaphore`, or send many tasks with one `send_batch`. A call in a caller transaction, `attempt.output.write`, `attempt.publish`, `close` and `serve` are never refused by this limit. The Rust client has no such limit, because a call is a future of your own program: your program bounds how many it starts.

- `TransientError` ({len(r.TransientCode)} codes, retry `LATER`): {code_list(r.TransientCode)}.
- `DeployError` ({len(r.DeployCode)} codes, retry `AFTER_DEPLOYMENT_CHANGE`): {code_list(r.DeployCode)}.
- `InvalidCall` ({len(r.InvalidCallCode)} codes, retry `AFTER_CALL_CHANGE`): {code_list(r.InvalidCallCode)}.
- `CallerTransactionFailed` carries one more family: {code_list(r.CallerTransactionCode)}.

`VALUE_CODEC_REFUSED` has one cause that can pass: the codec of the app failed, for example in an outage of its key service. The detail names what the codec did. Make the same call again when the service answers.

Two codes of `DeployError` say that a login failed before the server answered:

- `DATABASE_PASSWORD_MISSING`: the server asks for a password, and the connection has none. Set the password in the URL, in `PGPASSWORD` or in `~/.pgpass`.
- `DATABASE_AUTHENTICATION_FAILED_IN_CLIENT`: the client could not complete the login exchange that the server asked for. Check the login method of the server and the `channel_binding` of the URL. Check the identity of the server and the password.
- `DATABASE_SERVER_CERTIFICATE_REFUSED`: the client refused the certificate of the server. The detail names the cause: an unknown authority, a certificate for another host name, or a time outside its validity. Check the `sslrootcert` and the host name of the URL, and the certificate of the server. A worker does not try again.

## Configuration Problems

`AsyncPerennial.create` and `perennial check` give `InvalidConfig(problems)`. Each problem has a `code`, a `severity`, a `subject`, a `detail` and a `location`: the place in the source, or the cause why there is none (see [CLI Reference](/perennial/cli/#perennial-check)). The codes of `CheckProblemCode` ({len(_app.CheckProblemCode)} codes):

{code_list(_app.CheckProblemCode)}.

### Codes of the Rust Client Only

The Rust client gives three more codes of a configuration problem:

| Code | Meaning |
|------|---------|
| `SCHEDULE_OPTION_NOT_FOR_TARGET` | A schedule names an option that its target does not take: an option of the target call, or `priority` or `start_within` on a workflow target. |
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


def read_reasons(path: Path) -> dict[str, dict[str, object]]:
    """The reasons of the API model, each under its name."""
    return tomllib.loads(path.read_text())['reason']


def check_page(page: str, reasons: dict[str, dict[str, object]]) -> list[str]:
    """Compare the codes of the page with the client, and its whole text with the generated text. Return one line per
    difference."""
    problems = check_structure(page)
    if generate(reasons) != page:
        problems.append('the page differs from the generated text: change the text in this script and run --write')
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description='Generate or check tasks/errors.md.')
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check', action='store_true', help='compare the page with the generated text and the enums of the client')
    mode.add_argument('--write', action='store_true', help='write the page')
    parser.add_argument('--reasons', type=Path, default=REASONS, help='path of reasons.toml of the API model')
    arguments = parser.parse_args()
    try:
        reasons = read_reasons(arguments.reasons)
    except (OSError, tomllib.TOMLDecodeError) as problem:
        print(f'errors_reference: the reasons of the model cannot be read: {arguments.reasons}: {problem}', file=sys.stderr)
        return EXIT_CANNOT_RUN
    if arguments.write:
        PAGE.write_text(generate(reasons))
        print(f'written {PAGE}')
        return EXIT_MATCHES
    problems = check_page(PAGE.read_text(), reasons)
    for line in problems:
        print(f'errors_reference: {line}', file=sys.stderr)
    if problems:
        return EXIT_DIFFERS
    print('errors_reference: the page matches the generated text and the enums of the client')
    return EXIT_MATCHES


if __name__ == '__main__':
    sys.exit(main())
