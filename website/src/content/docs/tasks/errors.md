---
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

| Code | Meaning |
|------|---------|
| `UNHANDLED_EXCEPTION` | The body raised an exception that it did not catch, also a statement of a database step that the database refused for a cause that stays and that the body did not catch. The message names the error. A raise of the client outside the body has its own code: `ATTEMPT_LOST_BEFORE_BODY_START`, `ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED`, `ATTEMPT_LOST_AFTER_BODY_RETURNED`, `RESULT_ENCODE_RAISED` or `ATTEMPT_LOST_CLIENT_DEFECT`. |
| `RETURN_TYPE_MISMATCH` | The body returned a value that does not fit the declared output or error types. |
| `RETURN_NOT_A_TASK_RESULT` | The body returned a value that is not a `TaskResult`. |
| `RESULT_DOES_NOT_READ_BACK` | The returned value, or the data of a returned error, reads back from its stored form as another value. Nothing is stored. The message names the class and the field. See [A Value Reads Back Equal](/perennial/tasks/defining-tasks/#a-value-reads-back-equal). |
| `RETURN_VALUE_NOT_STORABLE` | The body returned a value, or the data of a declared error, of the declared type that breaks a rule of a stored value: a float that is not finite, a lone surrogate, a repeated or a reserved key, or more than 200 levels. The message names the fault. |
| `RETURN_TEXT_NOT_JSON` | The body ran, but the text that the client writer gave for the returned value is not valid JSON. The retry policy can name this code: each new attempt runs the body again. |
| `STORED_INPUT_UNREADABLE` | The stored input could not be read. The body did not run, and no policy can retry it: each attempt reads the same input. The message names the cause: the input does not fit the input type of this build (deploy a build that reads it, then rerun the run), it is not valid JSON, or its key was destroyed and nothing can read it again. |
| `TASK_RUN_RECORD_UNREADABLE` | The stored record of the task run (its row, its options, its input, or the row of an earlier attempt) could not be read or used. When the record fails at claim or begin, no attempt begins; when stored options are unusable in the child, the attempt fails before task code runs. The message names the broken part. |
| `TASK_RUN_BEGIN_REFUSED` | The database refused each begin of the run for a value of its row, while other runs began. No attempt began. The message names the SQLSTATE and the text of the server. See [Task Lifecycle](/perennial/concepts/task-lifecycle/#a-run-whose-begin-the-database-refuses). |
| `RESULT_TOO_LARGE` | The result, or the data of a returned error, is over the size limit of a stored value, or over the limit of a frame between the child process and the worker (1 GiB). The message names the error. No retry policy can name this code, because the same body returns the same size again. The limit of a stored value is the one that the last worker start registered. A worker that still runs with a higher limit keeps its own until it stops. |
| `TASK_TIMEOUT` | The attempt ran longer than the `timeout` of the task, counted from the begin of its body. On an async seat, the time that the body waits for the event loop does not count. |
| `TASK_STUCK` | The body did not stop after its cancel rounds, and its child process was killed. The task is blamed. With the default `suspected_tasks`, each later attempt of a shared task runs alone in an isolated child until 100 attempts in a row end without a crash, or until `app.tasks.share_again`. |
| `TASK_STUCK_AFTER_RETURN` | The body returned, and the work of Perennial after the return (the encode and the send of the result) made no progress for its time window, so the worker killed the child process. The result is lost. `TIMEOUT_CODES` does not hold this code, because the body did not run out of time. |
| `INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT` | An inline step on the seat of a wake-up was stopped because the time limit of the wake-up passed before the timeout of the step. |
| `INLINE_STEP_STOPPED_BY_DATABASE_FAILURE` | The end of an inline step was not written, because its wake-up ended first: a database call failed, the database refused a statement, a stored record could not be read, or the value codec refused the result. A retry helps after the first cause. The others stay until you repair them. |
| `STEP_TRANSACTION_ABORTED` | The body of a database step went on after a refused call or a failed statement of its transaction, so its writes could only roll back. |
| `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` | The attempt was alone in a fresh child process, and the child died for a cause that its body can have caused: a signal, such as a native crash or an out-of-memory kill, an exit code of the body, a frame that breaks the protocol, or a defect of Perennial after a body began in the child (exit 80, 84 or 72; the end keeps the exit). The body ran, and it can have had its effects, so a retry can repeat them. The attempt is blamed. With the default `suspected_tasks`, each later attempt of a shared task runs alone in an isolated child until 100 attempts in a row end without a crash, or until `app.tasks.share_again`. |
| `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT` | No client of 0.10.0 gives this code. The worker reads the memory of a child after a run ends (`recycle_above_memory_bytes`), gives that child no new run and replaces it. A running body is never ended at the limit. The code is for a child that ends itself above its limit, and a match over every code needs it. A policy retries it only when it names this code. |
| `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` | A shared child process died with several runs in it. No run is blamed. The run runs again, alone in an isolated child process, only if its retry policy lists this code. Each shared task with a run in the child is on test: its next attempts, of new runs too, run alone. |
| `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED` | A reused child process died with this one run in it. The run is not blamed. |
| `ATTEMPT_LOST_WITH_WORKER` | The worker process was lost, or it stopped itself because no beat committed for `self_stop_after` (a database outage of about 85 s with the default times). |
| `ATTEMPT_LOST_NOT_HELD_BY_WORKER` | The database shows the attempt begun, and its worker lives and does not hold it: a failover lost the record of its end. The body has normally run to its end, so `PROCESS_LOSS_CODES` does not hold this code, and a retry policy retries it only when it names the code itself. |
| `ATTEMPT_LOST_AT_WORKER_SHUTDOWN` | The drain of the worker at its stop ended the attempt. |
| `ATTEMPT_LOST_SEAT_LEASE_EXPIRED` | The seat lease of the attempt expired. |
| `ATTEMPT_LOST_SEAT_DEFECT` | A defect of Perennial ended the attempt where no code of a run can have caused it: of the seat in the worker, a frame of another protocol version, or a defect of the child process before any body of a run began in it (exit 86, `DEFECT_BEFORE_ANY_BODY`). The attempt is not blamed. |
| `ATTEMPT_LOST_SEAT_START_TIMED_OUT` | TypeScript: the thread seat of the run did not start within 30 seconds. No body ran, and the attempt is not blamed. |
| `ATTEMPT_LOST_SEAT_START_FAILED` | TypeScript: the thread seat of the run cannot start. No body ran, and the attempt is not blamed. |
| `ATTEMPT_LOST_BEFORE_BODY_START` | The client process could not begin the body: its runtime was ending, or the run could not be handed to the body. No body ran, and the attempt is not blamed. |
| `ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED` | The body began, and the child process that ran it was ending, so its runtime stopped under the body. The body may have run in part, and no result is there. The attempt is not blamed. A retry by `PROCESS_LOSS_CODES` repeats what the body did: calls to other systems use the operation key of the attempt. |
| `ATTEMPT_LOST_AFTER_BODY_RETURNED` | The body returned, and the runtime of the client process stopped before its result went out. The result is lost, and the attempt is not blamed. `PROCESS_LOSS_CODES` does not hold this code: a retry runs a body again that had returned, so a policy names the code itself. |
| `ATTEMPT_LOST_CLIENT_DEFECT` | A defect of the client library or its bridge ended the attempt, for example an answer of a shape that the bridge cannot read. The body can have run. The attempt is not blamed. Report it as a defect. |
| `NEIGHBOUR_BLOCKED_LOOP` | Another task held the event loop of the shared async child process, and the child was killed with this run in it. |
| `NEIGHBOUR_STUCK` | The child process was killed at `max_drain_time` because another run was stuck. This run is not blamed. |
| `TASK_BLOCKED_EVENT_LOOP` | The body held the event loop of its shared async child process for too long. The task is blamed. With the default `suspected_tasks`, each later attempt of a shared task runs alone in an isolated child until 100 attempts in a row end without a crash, or until `app.tasks.share_again`. |
| `STEP_INPUT_REFUSED` | The input of a workflow step, a child or a graph node is over the size limit of a stored value. The step ends as failed at its start: the body, or the nodes after it, decide what follows. A replay gives the same end after the limit was raised. |
| `RUN_LIMIT_FULL` | A step or a child workflow of a workflow run met a full run limit with `WhenFull.REFUSE`. |
| `CHILD_DEPTH_LIMIT_REACHED` | A child workflow was not started: its nesting depth would pass 32. |
| `SIGNAL_WAIT_TIMED_OUT` | The `until` of a signal wait node of a graph passed before the signal came. |
| `UNHANDLED_FAILED_OUTCOME` | The body returned while a failed outcome of one of its calls was never looked at. |
| `FAILED_OUTCOME_RETURNED` | The body returned the failed outcome of one of its calls. `cause` holds the returned outcome. |
| `UNHANDLED_MAYBE_OUTCOME` | The body returned while a `Maybe...` outcome of one of its calls was never looked at. |
| `WORKER_RESOLUTION_ERROR` | The child process has no body for the task, or the kind of the body does not fit the seat. Deploy a worker with the present definitions. |
| `RESULT_REFUSED_BY_VALUE_CODEC` | The body ran, but the app's value codec refused, raised, or panicked on its result. The retry policy can name this code: each new attempt runs the body again. |
| `RESULT_REFUSED_BY_DATABASE` | The body ran, but PostgreSQL refused a field of the attempt end (SQLSTATE class 22 or 23). The retry policy can name this code: each new attempt runs the body again. |
| `RESULT_ENCODE_RAISED` | The body returned, and the encode of its value raised: code of the app that the encode runs, such as a method of a value, raised. The retry policy can name this code: each new attempt runs the body again. |
| `TASK_CANCELLED` | The `error.type` of an attempt span that ended at a stop request. The run itself carries a `CancelCause`. |
| `VALUE_TOO_LARGE_TO_RECORD` | A durable step value is over the size limit of a stored value. |
| `VALUE_TOO_LARGE_TO_PUBLISH` | A value published by a durable function is over the stored size limit. It stands in the detail of the held run; no step records the publish. |

The codes of 0.8 that 0.9.0 does not write are not in `BuiltInCode`. The [migration page](/perennial/migrations/migration-to-0-9-0/#codes-of-a-retry-policy) maps each of them to the code of 0.9.0.

A child process is also lost when it sends the worker a frame that does not read: for example, a result whose bytes are not the bytes that the child checked. The worker kills that child, stores nothing of the result, and gives the exit of the child the kind `PROTOCOL_VIOLATION`. The worker reads it as any other death of the child, because a body can have caused it (it shares the socket of the child): a run alone in a fresh child ends `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` and is blamed; the runs of a shared child end `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`.

`PROCESS_LOSS_CODES` holds the 12 codes of an attempt that was lost with its process and that did not cause the loss: `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`, `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED`, `ATTEMPT_LOST_WITH_WORKER`, `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`, `ATTEMPT_LOST_SEAT_LEASE_EXPIRED`, `ATTEMPT_LOST_SEAT_DEFECT`, `ATTEMPT_LOST_SEAT_START_TIMED_OUT`, `ATTEMPT_LOST_SEAT_START_FAILED`, `ATTEMPT_LOST_BEFORE_BODY_START`, `ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED`, `NEIGHBOUR_BLOCKED_LOOP`, `NEIGHBOUR_STUCK`. `ATTEMPT_LOST_NOT_HELD_BY_WORKER`, `ATTEMPT_LOST_AFTER_BODY_RETURNED`, `ATTEMPT_LOST_CLIENT_DEFECT` are not in it: a retry policy names such a code itself. See [Retry Policy](/perennial/tasks/retry-policy/).

### Workflow Failure Causes (`WorkflowFailureCause`)

| Code | Meaning |
|------|---------|
| `FAILED_BY_OPERATOR` | An operator ended the run with `app.fail`. |
| `FAILED_BY_RUN` | Another run ended it with `ctx.fail`. |
| `END_JOIN_NOT_MET` | A graph: every node ended and `completes_when` did not hold. |

### Cancel Causes (`CancelCause`)

| Code | Meaning |
|------|---------|
| `TASK_RUN_CANCELLED_BY_OPERATOR` | An operator cancelled the task run with `app.cancel`. |
| `CANCELLED_BY_WORKFLOW_ENDING` | A step was cancelled because its workflow run was ending. |
| `STOPPED_BY_WORKFLOW_CODE` | The durable body stopped the step with `ctx.stop_steps`. |
| `CANCELLED_BY_OPERATOR` | An operator cancelled the workflow run. |
| `CANCELLED_BY_RUN` | Another run cancelled it with `ctx.cancel`. |
| `CANCELLED_BY_PARENT` | The parent run ended or stopped the child. |
| `END_REQUEST_ACCEPTED_BY_CODE` | The durable body took the end request and returned `end_run_cancelled()`. |
| `END_WINDOW_PASSED` | The window of an end request passed with the run open. |
| `END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE` | The window of an end request passed while the run waited for a run limit place. |
| `END_WINDOW_PASSED_WHILE_QUEUE_PAUSED` | The window of an end request passed while the queue was paused. |
| `REFUSED_BY_RUN_LIMIT` | A delayed run, or a run of a caller transaction, arrived at a full limit with `WhenFull.REFUSE`. |

### Deadline Causes (`DeadlineCause`)

| Code | Meaning |
|------|---------|
| `DEADLINE_PASSED_BEFORE_ATTEMPT` | A task run: the deadline passed before an attempt began. |
| `DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE` | A task run: the deadline passed while it waited for a run limit place. |
| `DEADLINE_PASSED_WHILE_QUEUE_PAUSED` | A task run: the deadline passed while its queue was paused. |
| `WORKFLOW_RUN_DEADLINE_PASSED` | A workflow run: the deadline passed while the run was open. |
| `WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE` | A workflow run: the deadline passed while it waited for a run limit place. |
| `WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED` | A workflow run: the deadline passed while its queue was paused. |

### Quarantine Reasons (`QuarantineReason`)

The engine quarantines a workflow run when a wake-up of the run cannot go on. The run waits, and its deadline still counts. An operator unblocks, fails or cancels it. A wake-up that fails after a command moved the run to paused or ending writes no quarantine: the run keeps its state. See [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/).

| Code | Meaning |
|------|---------|
| `WORKFLOW_CODE_RAISED` | The durable body or the graph builder raised an exception, or a `ctx` call was refused for a cause that a deploy can clear (for example, a step deadline of zero length). The detail names the code of the refusal. |
| `JOURNAL_MISMATCH` | A replay met a call that differs from the record: another kind, name or order. The detail has both calls. |
| `STEP_INPUT_CHANGED` | A replay met a step whose input differs from the recorded input. The detail names the changed fields. |
| `WAKE_UP_CRASH_LIMIT_REACHED` | The count of failed wake-ups of the run reached `wake_up_crash_limit`, and the last one was a crash of its child process alone, a blocked event loop, the wake-up time limit in the code of the run, or a body that did not stop. A worker with a lower limit also gives this reason when it begins a wake-up of a run whose count is at its limit already, whatever counted before. A refused statement and a stored row that breaks its contract count too. A stop, a lost worker and a database failure that can clear (such as 40P01 or 40001) do not count. A wake-up that ran well sets the count to 0. See [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit). |
| `STEP_NOT_IN_DEFINITIONS` | A step or a child call names a target that is not registered, that the version does not list (the targets that its body names, plus `other_targets`), or that the `among` of the call does not list. No step was written. |
| `SENT_RUN_NOT_IN_DEFINITIONS` | A `send`, `start` or `signal_or_start` of the body names a task or a workflow version that is not registered. No run was made. |
| `OBSERVED_RUN_NOT_IN_DEFINITIONS` | A wait or a read of the body names a run of a definition that `other_targets` of the version does not list. |
| `SEGMENT_FULL` | The segment reached `max_steps_per_segment`. |
| `RECORD_UNREADABLE` | A stored record of the run cannot be read, or does not decode into its declared type: the input of the run, a step outcome, a child outcome, a signal payload, a reply or a recorded value; or a row that Perennial keeps for the run breaks its contract. A value that does not decode quarantines the run at once, at every limit. A row that breaks its contract quarantines the run in the wake-up that reaches `wake_up_crash_limit`; before that, the run tries again. The detail names the record and the cause. |
| `GRAPH_BUILD_REFUSED` | The graph that the builder made was refused: it breaks a rule of a graph, or it has a node whose task or workflow is not in the step definitions of the workflow or not registered. The detail names the rule or the node. |
| `WAKE_UP_END_NOT_RECORDED` | A wake-up ended and its end was not recorded. |
| `END_HOOK_TARGET_NOT_IN_DEFINITIONS` | An end hook names a target that the worker does not have. |
| `NEW_SEGMENT_VERSION_NOT_REGISTERED` | `ctx.new_segment` names a version that is not registered. |
| `DURABLE_SUSPEND_SWALLOWED` | A durable body went on after its suspend began (for example, a call on the context after an `except` that caught the suspend). |
| `STEP_START_DEPLOYMENT_PROBLEM` | A step met a cause of the deployment, and its call recorded nothing. The detail has the number of the step, the call and the `DeployError` code. Repair the cause, then unblock the run. |
| `DATABASE_STATEMENT_REFUSED` | The database refused a statement of Perennial for this run, for a cause that stays, in the wake-up that reached `wake_up_crash_limit`. Before that, the run tries again. A failure that can clear, such as a deadlock (40P01) or a serialization failure (40001), does not count. The detail names the statement, the SQLSTATE and the text of the server. |
| `NEW_SEGMENT_DROPS_BUFFERED_SIGNAL` | `ctx.new_segment` names a version whose code has no wait for a signal that waits in the buffer of the run. The detail names the signal. |
| `NEW_SEGMENT_CHANGES_RUN_LIMIT` | `ctx.new_segment` names a version with another run limit than the version of the run. A run keeps its limit place. |
| `RETURN_TYPE_MISMATCH` | The function returned a value that does not fit its declared output or error types. The recorded steps stay: a corrected build and an unblock complete the run. |
| `RETURN_NOT_A_TASK_RESULT` | The function returned a value that is no result of a workflow. The recorded steps stay: a corrected build and an unblock complete the run. |
| `RETURN_VALUE_NOT_STORABLE` | The function returned a value, or the data of a declared error, of the declared type that breaks a rule of a stored value, such as a float that is not finite. The recorded steps stay: a corrected build and an unblock complete the run. |
| `RETURN_TEXT_NOT_JSON` | The text of the value that the function returned is no JSON, so no row can hold it. The value of the function can be good: the writer of the text has a fault. The recorded steps stay: a corrected build and an unblock complete the run. |
| `RESULT_DOES_NOT_READ_BACK` | The function returned a value, or the data of a declared error, that reads back from its stored form as another value. The message names the class and the field. The recorded steps stay: a corrected build and an unblock complete the run. See [A Value Reads Back Equal](/perennial/tasks/defining-tasks/#a-value-reads-back-equal). |
| `RESULT_REFUSED_BY_VALUE_CODEC` | The value codec of the app failed on the value that ends the run, its output or the data of its error, up to `wake_up_crash_limit` times. The run tries again every 30 s, so a limit of `n` gives `(n - 1) x 30 s` before the quarantine. Set a higher limit when an outage of your key service can last longer. The detail names what the codec did. The recorded steps stay. After the repair, list the held runs with `ops.list_runs(RunFilter.quarantined_workflow_runs(reasons=...))` and unblock each one with `app.unblock`. |

A cancel, a fail or a passed deadline of the run is no quarantine reason. The next `ctx` call that starts a step or records a value suspends the body, and the next wake-up applies the stop. When the wake-up also lost its claim, the call gives the lost claim first. The function of `ctx.record` can run after such a stop, and its value is dropped.

## Reasons of Calls

Every `Not...` and `NotRead` outcome carries a reason with the facts `code`, `retry`, `subject` and `detail`. See [Outcomes](/perennial/concepts/result-handling/). The reasons:

| Reason | Code | `retry` | Meaning |
|--------|------|---------|---------|
| `TransientError` | from a call catalog | `LATER` | The database could not serve the call within give_up_after, and no try can have written. |
| `DeployError` | from a call catalog | `AFTER_DEPLOYMENT_CHANGE` | The call is valid and the deployment is not ready. Nothing was written. |
| `InvalidCall` | from a call catalog | `AFTER_CALL_CHANGE` | An argument failed the check at the boundary, or a clock gave no time for a run id (ID_GENERATION_FAILED: correct the clock). Nothing was written. `field` names the argument. |
| `InvalidConfig` | `INVALID_CONFIG` | `AFTER_CALL_CHANGE` | create or check found problems in the configuration or the definitions. |
| `LostReply` | `LOST_REPLY` | `SAME_CALL_AGAIN`, `ONLY_AS_REPEAT` or `SAME_CALL_READS_THE_STATE` | The outcome of a write is unknown after every repeat inside give_up_after: its reply was lost, or Perennial ended its work on the call before it had the answer. The write may have happened. SAME_CALL_AGAIN when the call had a key (a key, a dedup key, a feed reader name); ONLY_AS_REPEAT for a send, a start, a signal, a signal_or_start or a rerun with none; SAME_CALL_READS_THE_STATE for a command, a schedule create and a schedule fire. |
| `OutcomeUnknowable` | `OUTCOME_UNKNOWABLE` | `RECONCILE_BY_IDS` | Retention removed the record of the first call, so no call can tell whether it committed. From app.repeat, app.held_answer and a repeated command. run_ids is empty for a command that names no run: read the state of its target. |
| `CallerTransactionFailed` | `CALLER_TRANSACTION_FAILED` | `AFTER_CALLER_TRANSACTION_RESTART` | A statement failed on the caller connection; the caller transaction can only roll back. |
| `ApplyRefused` | `APPLY_REFUSED` | `AFTER_DEPLOYMENT_CHANGE` | The caller transaction committed a held call, and its apply was refused. The call never applies. |
| `RunLimitFull` | `RUN_LIMIT_FULL` | `AFTER_TARGET_STATE_CHANGE` | The limit key of the run has no free place, and the limit uses WhenFull.REFUSE. Nothing was written. |
| `RunNotFound` | `RUN_NOT_FOUND` | `NEVER` | No run has this id, and its id window is closed: the run never committed and never will. |
| `RunDroppedByRetention` | `RUN_DROPPED_BY_RETENTION` | `NEVER` | Retention removed the run, or a part of its record that this read needs. |
| `RunDroppedOutsideRetention` | `RUN_DROPPED_OUTSIDE_RETENTION` | `NEVER` | Something other than retention dropped the partition of the run; if the run existed, its record is gone. |
| `RunNotFoundMayStillCommit` | `RUN_NOT_FOUND_MAY_STILL_COMMIT` | `AFTER_TARGET_STATE_CHANGE` | No run has this id yet, and its id window is still open. |
| `RunOfAnotherDefinition` | `RUN_OF_ANOTHER_DEFINITION` | `AFTER_CALL_CHANGE` | The ref names a run of another definition, or of the other workflow form. |
| `RunAlreadyEnded` | `RUN_ALREADY_ENDED` | `NEVER` | The run has ended. The one name for an ended run, for commands and signals alike. |
| `SignalRefusedWorkflowRunEnding` | `SIGNAL_REFUSED_WORKFLOW_RUN_ENDING` | `NEVER` | The workflow run is ending and will never read this signal. |
| `SignalBufferFull` | `SIGNAL_BUFFER_FULL` | `AFTER_TARGET_STATE_CHANGE` | The buffer of the run for this signal name is full. Nothing was written. |
| `SignalDedupKeyConflict` | `SIGNAL_DEDUP_KEY_CONFLICT` | `AFTER_CALL_CHANGE` | The run holds a signal with this dedup key and another payload. |
| `CommandNotAllowedInState` | `COMMAND_NOT_ALLOWED_IN_STATE` | `AFTER_TARGET_STATE_CHANGE` | The current state of the run does not allow the command. Nothing was written. |
| `CancelRefusedTaskRunning` | `CANCEL_REFUSED_TASK_RUNNING` | `AFTER_TARGET_STATE_CHANGE` | The task body runs and the scope is ONLY_IF_NOT_RUNNING. Nothing changed. |
| `TaskRunIsStepOfWorkflowRun` | `TASK_RUN_IS_STEP_OF_WORKFLOW_RUN` | `AFTER_CALL_CHANGE` | The task run is a step of a workflow run; command the workflow run. |
| `CommandOnOwnRun` | `COMMAND_ON_OWN_RUN` | `AFTER_CALL_CHANGE` | A run cannot command itself; return or end from its body. |
| `AttemptLostClaim` | `ATTEMPT_LOST_CLAIM` | `NEVER` | Only from attempt.app: the attempt that made the call ended or lost its claim before the call committed. Nothing was written. |
| `NotQuarantined` | `NOT_QUARANTINED` | `NEVER` | The run is not quarantined now. |
| `QuarantineNotCurrent` | `QUARANTINE_NOT_CURRENT` | `NEVER` | The quarantine id is no longer current. |
| `VersionMoveChangesRunLimit` | `VERSION_MOVE_CHANGES_RUN_LIMIT` | `AFTER_CALL_CHANGE` | The target version declares another run limit. |
| `VersionMoveDropsBufferedSignal` | `VERSION_MOVE_DROPS_BUFFERED_SIGNAL` | `AFTER_CALL_CHANGE` | The run buffers a signal that the target version does not declare. |
| `ValueErased` | `VALUE_ERASED` | `NEVER` | The stored value was erased (its codec key was destroyed). |
| `IdRangeClosed` | `ID_RANGE_CLOSED` | `NEVER` | The id window of this call is closed for new writes. |
| `BatchItemRefused` | `BATCH_ITEM_REFUSED` | `AFTER_CALL_CHANGE` | One item failed its check, so the batch wrote nothing. |
| `BatchItemKeyConflict` | `BATCH_ITEM_KEY_CONFLICT` | `AFTER_CALL_CHANGE` | The key of one item names a run of another request, so the batch wrote nothing. A sibling of BatchItemRefused; KeyConflict is an outcome, not a reason inside BatchItemRefused.cause. |
| `BatchItemRunLimitFull` | `BATCH_ITEM_RUN_LIMIT_FULL` | `AFTER_TARGET_STATE_CHANGE` | One item met a full REFUSE run limit, so the batch wrote nothing. |
| `RepeatRefusedFirstCallNotCommitted` | `REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED` | `NEVER` | app.repeat: the first call did not commit and its id window is closed. Make a new call. |
| `RerunSourceIsChild` | `RERUN_SOURCE_IS_CHILD` | `AFTER_CALL_CHANGE` | The source is a child workflow run; rerun its root. |
| `RerunRefusedSourceCompleted` | `RERUN_REFUSED_SOURCE_COMPLETED` | `NEVER` | The source run completed; only a failed, cancelled or deadline-passed run can be rerun. |
| `RerunRefusedSourceNotEnded` | `RERUN_REFUSED_SOURCE_NOT_ENDED` | `AFTER_TARGET_STATE_CHANGE` | The source run has not ended yet. |
| `KeyRunEnding` | `KEY_RUN_ENDING` | `AFTER_TARGET_STATE_CHANGE` | signal_or_start: the run of the key is ending. |
| `KeyRunEndedInsideWindow` | `KEY_RUN_ENDED_INSIDE_WINDOW` | `AFTER_TARGET_STATE_CHANGE` | signal_or_start: the key names an ended run; a new run can start after the window. |
| `KeyRunEndedKeyKeptForever` | `KEY_RUN_ENDED_KEY_KEPT_FOREVER` | `AFTER_CALL_CHANGE` | signal_or_start: Once.forever keeps the key, and the key names an ended run. Only another key can start a run. |
| `TokenOfAnotherRun` | `TOKEN_OF_ANOTHER_RUN` | `AFTER_CALL_CHANGE` | The ChangeToken belongs to another run. |
| `WaitTargetRunsInsideWakeUp` | `WAIT_TARGET_RUNS_INSIDE_WAKE_UP` | `AFTER_CALL_CHANGE` | ChangeOf: the target task run is an inline or database step that runs inside a wake-up. |
| `NewSegmentWithOpenSteps` | `NEW_SEGMENT_WITH_OPEN_STEPS` | `AFTER_CALL_CHANGE` | new_segment: steps or children are still open. |
| `FireTimeTakenByAnotherRun` | `FIRE_TIME_TAKEN_BY_ANOTHER_RUN` | `AFTER_CALL_CHANGE` | schedules.fire: another run holds this fire time. |
| `ScheduleOwnedByCode` | `SCHEDULE_OWNED_BY_CODE` | `AFTER_CALL_CHANGE` | schedules.change, remove: the schedule is owned by code; change it in code. |
| `ScheduleWasRemoved` | `SCHEDULE_WAS_REMOVED` | `NEVER` | The schedule was removed and will never fire again. |
| `StepNotInGraph` | `STEP_NOT_IN_GRAPH` | `NEVER` | The built graph of the run has no node with this id. |
| `StepNotRecordedYet` | `STEP_NOT_RECORDED_YET` | `AFTER_TARGET_STATE_CHANGE` | The durable function has not recorded a step with this number yet. |
| `GraphNotBuiltYet` | `GRAPH_NOT_BUILT_YET` | `AFTER_TARGET_STATE_CHANGE` | The graph waits for its first wake-up to build its nodes. |
| `FeedGap` | `FEED_GAP` | `AFTER_CALL_CHANGE` | feed.acknowledge_and_read: retention dropped unread events; resume from lowest_position. |
| `FeedReaderNotRegistered` | `FEED_READER_NOT_REGISTERED` | `AFTER_TARGET_STATE_CHANGE` | No feed reader has this name. |
| `FeedPositionAheadOfReader` | `FEED_POSITION_AHEAD_OF_READER` | `AFTER_CALL_CHANGE` | feed.acknowledge_and_read: acknowledge_to is a position that the feed does not have: past its last event, or past the last event of its group (a position of another database, or one saved before a restore). |
| `WorkerNotFound` | `WORKER_NOT_FOUND` | `NEVER` | No worker has this id. |
| `WorkerAlreadyDeclaredDead` | `WORKER_ALREADY_DECLARED_DEAD` | `NEVER` | The worker was declared dead; recovery took over its work. |
| `ItemLimitReached` | `ITEM_LIMIT_REACHED` | `AFTER_CALL_CHANGE` | Test runtime: run_until_idle ran max_items items and work is still due. |
| `BuiltInFailure` | a `BuiltInCode` or a `WorkflowFailureCause` | `NEVER` | The run failed with a Perennial cause. Its code is never FAILED_OUTCOME_RETURNED: that code is the separate reason FailedOutcomeReturned. |
| `FailedOutcomeReturned` | `FAILED_OUTCOME_RETURNED` (fixed) | `NEVER` | The body returned the failed outcome of one of its calls. Its fixed code is FAILED_OUTCOME_RETURNED and `cause` is the typed returned outcome. No other reason has this field. |
| `Cancelled` | a `CancelCause` | `NEVER` | The run ended cancelled. Work done before stays done. |
| `DeadlinePassed` | a `DeadlineCause` | `NEVER` | The deadline of the run passed before it ended. |
| `EndJoinNotMet` | `END_JOIN_NOT_MET` | `NEVER` | Graph run: every node ended and completes_when did not hold. |
| `NodeSkipped` | `NODE_SKIPPED` | `NEVER` | Graph node: the node never ran because its waits_for join could no longer hold. |
| `ChildStepKeptRunning` | `CHILD_STEP_KEPT_RUNNING` | `NEVER` | Child workflow step: the parent run ended and left the child run (ChildAtParentEnd.KEEP_RUNNING), which keeps running. |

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

- `TransientError` (32 codes, retry `LATER`): `DATABASE_UNREACHABLE`, `DATABASE_CONNECTION_LOST`, `DATABASE_POOL_WAIT_TIMED_OUT`, `DATABASE_CONNECTION_LIMIT_REACHED`, `DATABASE_SERVER_RESOURCES_EXHAUSTED`, `DATABASE_SERVER_OUT_OF_MEMORY`, `DATABASE_TRANSACTION_CONFLICT`, `DATABASE_TRANSACTION_ROLLED_BACK`, `DATABASE_LOCK_WAIT_TIMED_OUT`, `DATABASE_STATEMENT_TIMED_OUT`, `DATABASE_SERVER_UNAVAILABLE`, `DATABASE_STATEMENT_COMPLETION_UNKNOWN`, `ID_RANGE_NOT_OPEN`, `KEY_MOVED_DURING_CALL`, `APP_DATABASE_UNREACHABLE`, `TEST_DATABASE_IN_USE`, `DATABASE_SERVER_INTERNAL_ERROR`, `DATABASE_CONNECTION_EXCEPTION`, `DATABASE_CONNECTION_REJECTED`, `DATABASE_CONNECTION_CLOSED`, `DATABASE_CONNECTION_DISCARDED`, `DATABASE_PROTOCOL_VIOLATION`, `DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT`, `DATABASE_TRANSACTION_RESOLUTION_UNKNOWN`, `DATABASE_DEADLOCK_DETECTED`, `DATABASE_TRANSACTION_INTEGRITY_VIOLATION`, `DATABASE_SERVER_ADMIN_SHUTDOWN`, `DATABASE_SERVER_CRASH_SHUTDOWN`, `DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE`, `DATABASE_OBJECT_IN_USE`, `DATABASE_STORAGE_FAILED`, `CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED`.
- `DeployError` (79 codes, retry `AFTER_DEPLOYMENT_CHANGE`): `DATABASE_SERVER_DISK_FULL`, `DATABASE_AUTHENTICATION_REFUSED`, `DATABASE_PERMISSION_DENIED`, `DATABASE_SCHEMA_OBJECT_MISSING`, `DATABASE_SCHEMA_NEWER_THAN_CLIENT`, `DATABASE_SCHEMA_OLDER_THAN_CLIENT`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`, `DATABASE_SCHEMA_NOT_OWN_CHAIN`, `DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`, `DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT`, `DATABASE_OF_OTHER_CLIENT_FAMILY`, `DATABASE_READ_ONLY`, `DATABASE_CONFIGURATION_LIMIT_REACHED`, `DATABASE_DROPPED`, `TASK_NOT_REGISTERED`, `WORKFLOW_VERSION_NOT_REGISTERED`, `NAME_NEVER_REGISTERED`, `QUEUE_NOT_REGISTERED`, `QUEUE_NOT_SERVED_FOR_TASK_MODE`, `RETENTION_CLASS_NOT_REGISTERED`, `RUN_LIMIT_NOT_REGISTERED`, `RUN_LIMIT_OF_DEFINITION_DIFFERS`, `OPTIONS_OF_DEFINITION_DIFFER`, `SCHEDULE_NOT_REGISTERED`, `SCHEDULE_TARGET_NOT_REGISTERED`, `CLUSTER_SETTINGS_NOT_REGISTERED`, `SENDS_AND_STARTS_TURNED_OFF`, `CLIENT_CLOCK_SKEW_TOO_LARGE`, `VALUE_OVER_REGISTERED_LIMIT`, `BATCH_TOO_LARGE`, `CALLER_CONNECTION_OTHER_DATABASE`, `APP_DATABASE_READ_REFUSED`, `RUN_VALUE_UNREADABLE`, `RUN_ERROR_CODE_UNKNOWN`, `VALUE_CODEC_REFUSED`, `END_HOOK_TARGET_MAXIMUM_REACHED`, `DATABASE_CONNECTION_SETTINGS_UNREADABLE`, `RUN_LIMIT_DEFINITION_CONFLICT`, `TASK_RUN_LIMIT_CONFLICT`, `RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD`, `WORKFLOW_FORM_CONFLICT`, `VERSION_DEFINITION_CONFLICT`, `SCHEDULE_NAME_OWNED_BY_DATA`, `SCHEDULE_NAME_OWNED_BY_OTHER_SET`, `WORKER_HOST_NAME_INVALID`, `REGISTRY_ID_RANGE_EXHAUSTED`, `WORKER_PLACEMENT_NOT_ON_LINUX`, `WORKER_ALLOWED_CPUS_UNREADABLE`, `WORKER_TOO_FEW_CORES_FOR_OWN_CORE`, `WORKER_CPU_TOPOLOGY_UNREADABLE`, `WORKER_THREADS_UNLISTED`, `WORKER_THREADS_ABOVE_MAXIMUM`, `WORKER_THREAD_CPUS_REFUSED`, `CHILD_START_HOOK_FAILED`, `CHILD_BOOT_ATTEMPTS_EXHAUSTED`, `CHILD_BASELINE_OVER_LIMIT`, `APP_PRELOAD_REFUSED`, `SESSION_URL_KEEPS_NO_SESSION_STATE`, `APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED`, `LISTENER_SUBSCRIPTION_LIMIT_REACHED`, `DATABASE_DATA_CORRUPTED`, `APP_DATABASE_IS_ENGINE_DATABASE`, `APP_DATABASE_OUTBOX_SCHEMA_OLD`, `APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION`, `DATABASE_AUTHORIZATION_SPECIFICATION_INVALID`, `DATABASE_TABLE_MISSING`, `DATABASE_COLUMN_MISSING`, `DATABASE_FUNCTION_MISSING`, `DATABASE_SCHEMA_MISSING`, `DATABASE_INSTALLATION_NOT_RECORDED`, `DATABASE_INSTALLATION_TABLE_MISSING`, `DATABASE_SERVER_VERSION_UNSUPPORTED`, `WAKE_UP_ROUTE_NOT_REGISTERED`, `TASK_NOT_QUEUED`, `DATABASE_CONNECTION_VARIABLE_REFUSED`, `DATABASE_PASSWORD_MISSING`, `DATABASE_AUTHENTICATION_FAILED_IN_CLIENT`, `DATABASE_SERVER_CERTIFICATE_REFUSED`, `DATABASE_PARTITION_MISSING`.
- `InvalidCall` (54 codes, retry `AFTER_CALL_CHANGE`): `INPUT_REFUSED`, `PAYLOAD_REFUSED`, `VALUE_TOO_LARGE`, `DEADLINE_NOT_AFTER_DUE_TIME`, `DUE_TIME_OVER_MAXIMUM`, `COUNT_OUT_OF_RANGE`, `TEXT_SIZE_OUT_OF_RANGE`, `DURATION_OUT_OF_RANGE`, `BYTE_SIZE_OUT_OF_RANGE`, `TIME_ZONE_MISSING`, `NAME_INVALID`, `TEXT_FORM_MALFORMED`, `TEXT_OF_ANOTHER_KIND`, `TEXT_FROM_NEWER_FORMAT`, `TEXT_OF_ANOTHER_DEFINITION`, `SIGNAL_NOT_DECLARED`, `PUBLISHED_VALUE_NOT_DECLARED`, `NOT_A_FIRE_TIME_OF_PATTERN`, `WORKER_CONFIG_MISSING`, `WORKER_ENTRY_NOT_RERUNNABLE`, `TEST_DATABASE_IS_PRODUCTION`, `DURATION_OVER_MAXIMUM`, `STEP_OF_ANOTHER_DEFINITION`, `NODE_ID_ON_DURABLE_FUNCTION_RUN`, `APP_DATABASE_NOT_IN_CONFIG`, `CURSOR_OF_ANOTHER_LIST`, `KEY_REPEATED_IN_BATCH`, `BATCH_ITEM_OF_ANOTHER_DEFINITION`, `CALL_OF_ANOTHER_DATABASE`, `FEED_START_POSITION_OUT_OF_RANGE`, `RUN_LIMIT_HAS_NO_KEY_FIELD`, `RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN`, `STEP_NOT_IN_SEGMENT`, `RUN_LIMIT_KEY_MISSING`, `ERROR_CODE_TEXT_INVALID`, `END_HOOK_TARGET_NOT_QUEUED_TASK`, `RUN_LIMIT_KEY_ON_END_HOOK_TARGET`, `WAIT_NEEDS_UNTIL`, `WAIT_ALL_SIGNAL_NOT_EARLY`, `TIME_BEFORE_MINIMUM`, `TIME_NOT_WHOLE_MICROSECONDS`, `CALLER_TRANSACTION_NOT_OPEN`, `TEXT_NOT_UTF8`, `DURATION_NOT_WHOLE_MICROSECONDS`, `SIGNAL_NAME_RESERVED`, `WINDOW_ENDS_BEFORE_START`, `BATCH_EMPTY`, `QUEUE_NAME_INVALID`, `CALL_STORAGE_MISMATCH`, `INPUT_NOT_JSON`, `ID_GENERATION_FAILED`, `TEXT_HAS_NUL`, `SIGNAL_MATCH_KEY_MISSING`, `SIGNAL_MATCH_KEY_NOT_TAKEN`.
- `CallerTransactionFailed` carries one more family: `TRANSACTION_ALREADY_ABORTED`, `SQLSTATE_NOT_CLASSIFIED`, `CALLER_DRIVER_FAILED`.

`VALUE_CODEC_REFUSED` has one cause that can pass: the codec of the app failed, for example in an outage of its key service. The detail names what the codec did. Make the same call again when the service answers.

Two codes of `DeployError` say that a login failed before the server answered:

- `DATABASE_PASSWORD_MISSING`: the server asks for a password, and the connection has none. Set the password in the URL, in `PGPASSWORD` or in `~/.pgpass`.
- `DATABASE_AUTHENTICATION_FAILED_IN_CLIENT`: the client could not complete the login exchange that the server asked for. Check the login method of the server and the `channel_binding` of the URL. Check the identity of the server and the password.
- `DATABASE_SERVER_CERTIFICATE_REFUSED`: the client refused the certificate of the server. The detail names the cause: an unknown authority, a certificate for another host name, or a time outside its validity. Check the `sslrootcert` and the host name of the URL, and the certificate of the server. A worker does not try again.

## Configuration Problems

`AsyncPerennial.create` and `perennial check` give `InvalidConfig(problems)`. Each problem has a `code`, a `severity`, a `subject`, a `detail` and a `location`: the place in the source, or the cause why there is none (see [CLI Reference](/perennial/cli/#perennial-check)). The codes of `CheckProblemCode` (174 codes):

`NODE_ID_REPEATED`, `NODE_ID_INVALID`, `NODE_INPUT_TYPE_MISMATCH`, `NODE_VALUE_USED_OUTSIDE_INPUT`, `NODE_INPUT_NOT_A_DEPENDENCY`, `NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR`, `NODE_OF_ANOTHER_BUILDER`, `QUORUM_ABOVE_DEPENDENCY_COUNT`, `QUORUM_NOT_ABOVE_ZERO`, `GRAPH_TOO_MANY_NODES`, `GRAPH_TOO_LARGE`, `GRAPH_JOIN_TREE_TOO_DEEP`, `GRAPH_JOIN_TREE_TOO_LARGE`, `GRAPH_BUILDER_READS_CLOCK`, `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`, `SINK_NODE_NOT_IN_END_JOIN`, `OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN`, `RUN_LIMIT_KEY_OF_ANOTHER_INPUT`, `RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER`, `RUN_LIMIT_WAIT_CYCLE`, `LIMITED_WORKFLOW_WITHOUT_DEADLINE`, `SIGNAL_NAME_RESERVED`, `GRAPH_SIGNAL_WAIT_OF_END_REQUEST`, `SIGNAL_MATCH_KEY_MISSING`, `SIGNAL_MATCH_KEY_NOT_TAKEN`, `SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE`, `ERROR_CODE_TEXT_INVALID`, `ERROR_CODE_REPEATED`, `ERROR_CODE_RESERVED`, `TYPE_CANNOT_CROSS_WIRE`, `RETRY_CODE_NOT_DECLARED_BY_TASK`, `RETRY_CODE_NAMED_TWICE`, `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`, `VALUE_OUT_OF_BOUND`, `NAME_INVALID`, `DEFINITION_REFERENCED_NOT_LISTED`, `END_HOOK_TARGET_NOT_QUEUED_TASK`, `SCHEDULE_TARGET_NOT_QUEUED_TASK`, `DEFINITION_LIST_ABOVE_MAXIMUM`, `DATABASE_URL_MALFORMED`, `POOLER_SESSION_URL_EQUALS_DATABASE_URL`, `WORKFLOW_POLICY_MISSING`, `WORKER_HAS_NO_CHILD_PROCESSES`, `WORKER_SERVES_NO_QUEUE`, `WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT`, `SELF_STOP_NOT_ABOVE_BEAT_INTERVAL`, `CLUSTER_CAP_WITH_PREFETCH`, `TASK_NAME_REPEATED`, `WORKFLOW_VERSION_LISTED_TWICE`, `QUEUE_NAME_REPEATED`, `SIGNAL_NAME_REPEATED`, `SIGNAL_BUFFER_LIMIT_CONFLICT`, `SIGNAL_MATCH_KEY_RULE_CONFLICT`, `PUBLISHED_VALUE_NAME_REPEATED`, `RUN_LIMIT_NAME_REPEATED`, `SCHEDULE_NAME_REPEATED`, `WORKFLOW_FORM_MISMATCH`, `SCHEDULE_INPUT_DOES_NOT_FIT`, `DURABLE_BODY_READS_CLOCK`, `DURABLE_BODY_READS_RANDOMNESS`, `DURABLE_BODY_CALLS_NETWORK`, `DURABLE_BODY_CALLS_DATABASE`, `END_HOOK_INPUT_TYPE_MISMATCH`, `END_HOOK_COUNT_ABOVE_MAXIMUM`, `SIGNAL_NOT_DECLARED`, `PUBLISHED_VALUE_NOT_DECLARED`, `SLEEP_LONGER_THAN_DEADLINE`, `NODE_DEFINITION_NOT_IN_DEFINITIONS`, `NODE_DEFINITION_NOT_IN_CANDIDATES`, `NODE_QUEUE_NOT_IN_DEFINITIONS`, `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR`, `CHILD_NESTING_CANNOT_END`, `RUN_LIMIT_KEY_IS_NODE_REFERENCE`, `NODE_INPUT_TOO_LARGE`, `DURATION_NOT_ABOVE_ZERO`, `CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES`, `RETRY_POLICY_HAS_NO_CODES`, `INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`, `INLINE_STEP_OF_LIMITED_TASK`, `DURABLE_BODY_READS_ENVIRONMENT`, `DURABLE_BODY_READS_FILE`, `DURABLE_BODY_UNORDERED_ITERATION`, `DURABLE_BODY_CONCURRENCY_PRIMITIVE`, `DURABLE_BODY_SWALLOWS_SUSPEND`, `STEP_CALL_NOT_IN_DEFINITIONS`, `INLINE_STEP_ISOLATION_REFUSED`, `SENT_RUN_NOT_IN_DEFINITIONS`, `END_HOOK_CYCLE`, `END_HOOK_TARGET_MAXIMUM_REACHED`, `RUN_LIMIT_KEY_ON_END_HOOK_TARGET`, `RECORD_FUNCTION_CALLS_ENGINE`, `RECORD_FUNCTION_DOES_IO`, `PATCH_NOT_DECLARED`, `NEW_SEGMENT_OF_ANOTHER_WORKFLOW`, `INLINE_STEP_TASK_PUBLISHES_VALUE`, `APP_IMPORT_RAISED`, `SCHEDULE_INPUT_TOO_LARGE`, `VERSION_DEFINITION_CONFLICT`, `WORKFLOW_FORM_CONFLICT`, `VERSION_WITH_OPEN_RUNS_REMOVED`, `IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`, `STORED_OUTCOME_TYPE_CHANGED`, `AWAITED_SIGNAL_REMOVED`, `SIGNAL_MATCH_KEY_RULE_CHANGED`, `REFERENCED_TASK_REMOVED`, `BUILDER_WITH_PENDING_CHILD_CHANGED`, `APP_DATABASE_OUTBOX_MISSING`, `APP_DATABASE_OUTBOX_SCHEMA_OLD`, `APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION`, `CONNECTIONS_ABOVE_SERVER_LIMIT`, `WORKERS_DISAGREE_ON_TASK_MODE`, `WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS`, `WAITING_WORK_ON_UNSERVED_ROUTE`, `WORKERS_DISAGREE_ON_CLUSTER_SETTINGS`, `WORKERS_DISAGREE_ON_SCHEDULES`, `RUN_LIMIT_DEFINITION_CONFLICT`, `RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL`, `TASK_RUN_LIMIT_CONFLICT`, `SCHEDULE_NAME_OWNED_BY_DATA`, `SCHEDULE_NAME_OWNED_BY_OTHER_SET`, `CHILD_PROCESS_EXIT_NOT_SEEN`, `SYNCHRONOUS_REPLICATION_OFF`, `STATEMENT_TIMEOUT_OFF`, `POOLED_SESSION_LACKS_PLANNER_SETTINGS`, `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`, `SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED`, `VALUE_COMPRESSION_WITHOUT_LZ4`, `IDLE_TRANSACTION_TIMEOUT_OFF`, `SHARED_LOCK_TABLE_SMALL_FOR_BATCHES`, `VALUE_CODEC_CANNOT_DECODE`, `TASK_RUNS_WITHOUT_LIVE_WORKER`, `TASK_RUNS_ALONE`, `SCHEDULE_STORED_INPUT_DOES_NOT_FIT`, `GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS`, `APP_DATABASE_IS_ENGINE_DATABASE`, `APP_DATABASE_UNREADABLE`, `APP_DATABASE_RELAY_WITHOUT_LISTEN`, `SERVER_CONNECTION_LIMIT_UNREADABLE`, `BODY_SOURCE_NOT_AVAILABLE`, `BODY_SCAN_BOUND_REACHED`, `GRAPH_CHECK_INPUT_DOES_NOT_ENCODE`, `OUTCOME_DISCARDED_WITHOUT_IGNORE`, `DECLARED_ERROR_IS_FINAL`, `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`, `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`, `WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS`, `WORKER_HAS_NO_SCHEDULER`, `TIME_ZONE_UNKNOWN`, `CRON_EXPRESSION_MALFORMED`, `DURATION_NOT_WHOLE_SECONDS`, `GRAPH_JOIN_WITHOUT_MEMBERS`, `GRAPH_JOIN_MEMBER_REPEATED`, `OUTPUT_NODE_HAS_NO_VALUE`, `NODE_VALUE_OF_NODE_WITHOUT_VALUE`, `DURATION_NOT_WHOLE_DAYS`, `TEXT_NOT_UTF8`, `APP_DATABASE_NAME_REPEATED`, `RECORD_UNION_MEMBERS_OVERLAP`, `UNION_MEMBERS_SHARE_JSON_FORM`, `SCHEDULE_LIMIT_KEY_INVALID`, `WAIT_TARGETS_NOT_DECLARED`, `NAME_TEXT_INVALID`, `ON_STOP_REQUEST_ON_SHARED_TASK`, `ERROR_DATA_MEMBER_RESERVED`, `ENDED_NODE_REQUIRED_BY_END_JOIN`, `WAIT_TARGET_NOT_NAMED`, `STOP_REQUEST_NOT_READ`, `WAIT_MEMBER_NAME_REPEATED`, `WAIT_MEMBER_NAME_NOT_LITERAL`, `WAIT_MEMBER_NAME_EMPTY`, `WAIT_MEMBER_NAME_NOT_IDENTIFIER`, `WAIT_MEMBER_COUNT_ABOVE_MAXIMUM`, `WAIT_MEMBER_LIST_NOT_LITERAL`, `HELD_CALLS_REFUSED`.

### Codes of the Rust Client Only

The Rust client gives three more codes of a configuration problem:

| Code | Meaning |
|------|---------|
| `SCHEDULE_OPTION_NOT_FOR_TARGET` | A schedule names an option that its target does not take: an option of the target call, or `priority` or `start_within` on a workflow target. |
| `PANIC_STRATEGY_IS_ABORT` | The program is built with a panic strategy that does not unwind (`panic = "abort"`). A test build always unwinds, so a check in a `#[test]` does not report it. |
| `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND` | The definitions hold a blocking durable function, and the program is built with a panic strategy that does not unwind (`panic = "abort"`). |
