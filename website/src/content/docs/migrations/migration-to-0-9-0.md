---
title: Migrating to 0.9.0
section: site
summary: What to change to move a Python, TypeScript or Rust program from 0.8.2 to 0.9.0 - the new model of definitions, outcomes and workers, the renamed settings, metrics and codes, the commands that are gone, and what happens to the database.
related: [../changelog, migration-to-0-8-2, ../quick-start/getting-started, ../workers/execution-modes, ../configuration/app-config]
tags: [migration, 0.9.0, breaking-changes, renames, database]
---

# Migrating to 0.9.0

0.9.0 is a new API on a new engine. It adds durable functions beside graphs, one engine for both forms, three execution modes per task and workflow, caller transactions with an outbox, and a test runtime. A 0.8.2 program does not run on 0.9.0 without changes. No old name stays as an alias.

## The Model Changes

The names in this table are the names of the Python client. The names of the other clients are in [TypeScript Programs](#typescript-programs) and [Rust Programs](#rust-programs).

| 0.8.2 | 0.9.0 |
|-------|-------|
| One `AppConfig` and a decorated app: `app = Horsies(config)`, `@app.task` | Plain definitions, `Definitions(tasks=..., workflows=...)`, and an app that is built from them: `AsyncHorsies.create(definitions, database=..., worker=...)` |
| `app.discover_tasks([...])` | No discovery. Import each definition and list it in `Definitions`. |
| `@app.task("name", ...)` | `@horsies.task("name", execution=, timeout=)`. The three arguments are required. In 0.8.2, `execution` was `ISOLATED` by default, and a task with no `timeout_ms` had no time limit. |
| Keyword parameters: `def send_email(*, to: str)`, `send_email.send(to="ada")` | One input value of one type: `def send_email(attempt: Attempt, input: Email)`, `app.send(send_email, Email(to="ada"))`. The input is a dataclass or another value type. |
| `TaskRuntime` | The first parameter of the body, an `AsyncAttempt` or an `Attempt`: `attempt.run_id`, `attempt.number`, `attempt.fencing_token`, `attempt.stop_request()`, `attempt.wait_stop_request()` |
| `Result[T, TaskError]`, `TaskError` with a free code | `TaskResult[T, E]` with declared errors: `class CardDeclined(horsies.Error, code="CARD_DECLINED")`. A body returns `Ok(value)` or `Err(error)`. A code starts with `A-Z` and has at most 64 bytes of `A-Z`, `0-9` and `_`: rename a code of another form. |
| `timeout_ms` | `timeout=timedelta(...)`, 1 s to 49.7 days |
| `execution=Execution.SHARED_ASYNC`, `SHARED_THREAD` or `ISOLATED` | `execution=Execution.SHARED` or `Execution.ISOLATED`. The kind of the body (`async def` or `def`) chooses the seat. See [Choosing an Execution Mode](/horsies/workers/execution-modes/). |
| A `SHARED_ASYNC` body gets `asyncio.CancelledError` at its timeout or at a cancel, and a second one after `cancel_grace_ms` | The body gets a stop request (`attempt.stop_request()`) and runs on. `asyncio.CancelledError` comes when `cancel_grace` (default 5 s) passes. See [Shared Async Tasks](/horsies/workers/shared-async-tasks/). |
| An async task whose body left asyncio tasks on the loop waited 1 s for them | It waits up to `cancel_grace`, 5 s by default. See [Tasks That the Body Leaves](/horsies/workers/shared-async-tasks/#tasks-that-the-body-leaves). |
| `cancel_grace_ms`; an `ISOLATED` task with none was never killed after a cancel | `cancel_grace=` (default 5 s) and `on_stop_request=`. An `ISOLATED` task is killed 5 s after a cancel or after its timeout (`OnStopRequest.KILL_AFTER_GRACE`). In 0.8.2 its timeout killed it at once. Set `on_stop_request=OnStopRequest.LEAVE_TO_BODY` to keep the cooperative cancel; the body reads the stop request. |
| `WorkerProfile`, `worker_profiles` | `Worker(name, shared_async=, shared_thread=, isolated=, workflows=)`. `preload=` is now `child_preload=`: see its row |
| `drain_timeout=` of `WorkerProfile`, at most 24 hours | `Worker(shutdown_wait_limit=)`, at most 1 hour. At the start of a drain, each running body now gets a stop request with the cause `WORKER_DRAINING`. In 0.8.2 a drain told the body nothing. A body that ignores the request goes on, as before. |
| `pool=`, `task_send_pool=`, `claim=` and `executor=` of `WorkerProfile` | No 0.9.0 form. The worker derives its pools from its seats: see [Connections of a Worker](/horsies/workers/worker-architecture/#connections-of-a-worker). The threads of `asyncio.to_thread` are the default of Python: see [Shared Async Tasks](/horsies/workers/shared-async-tasks/#what-the-runs-of-a-child-share). |
| `preload=` of `WorkerProfile` | `Worker(child_preload=)`, with the same three values: `ChildPreload.LIBRARY` (default), `ChildPreload.APP` and `ChildPreload.NO_PRELOAD`. An app that the children cannot share is now the refusal `DeployError` `APP_PRELOAD_REFUSED` of `serve`. See [The Preload Process on Linux](/horsies/workers/worker-architecture/#the-preload-process-on-linux). |
| A child process is replaced after 100 tasks, or after 100 tasks for each seat of a shared child | A child process is not recycled by default. Set `recycle_after_count=` or `recycle_above_memory_bytes=` on the group when the task code leaks memory. |
| `.send()` returns a result; `handle.get()` waits | `await app.send(...)` returns `Sent`, `NotSent` or `MaybeSent`. `await app.wait(run, max_wait=)` returns `Completed`, the declared error, `NotCompleted`, `StillOpen` or `NotRead`. `max_wait=` is required: `handle.get()` with no `wait_ms` waited with no limit. |
| A send or a start inside a task body: `other_task.send(...)` | `await attempt.app.send(other_task, input)`, `attempt.app.start(...)`. A call of the app itself inside a worker child process is a defect. A late call of an attempt that lost its claim writes nothing and gives `AttemptLostClaim`. |
| `app.get_result(task_id)`, `app.workflow_handle(workflow_id)` | `definition.ref(run_id)` and `app.wait(ref, max_wait=)`. With no definition at hand: `TaskRunRef.of_id(...)`, `DurableRunRef.of_id(...)`, `GraphRunRef.of_id(...)`. See [Retrieving Results](/horsies/tasks/retrieving-results/#run-refs-made-from-an-id). |
| `handle.status()`, `handle.results()`, `handle.result_for(node)`, `handle.nodes()` | `app.state(run)`, `app.steps(run)` and `app.step(run, "node_id", task)` |
| A stored value with a field that the type does not have: the read ignored the field | The read refuses the value. So a removed field stops the reads of the old values, and in a rolling deploy the workers go before the producers. See [Change a Stored Type](/horsies/operations/deploying-code-changes/#change-a-stored-type). |
| A queued task whose name no worker knows failed with `WORKER_RESOLUTION_ERROR` | The run waits for a worker that knows the name. See [Rename or Remove a Task](/horsies/operations/deploying-code-changes/#rename-or-remove-a-task). |
| `with_options(good_until=, delay_seconds=)` | `app.send(..., start_by=EveryAttempt(...), delay=timedelta(...))`. It bounds every attempt, retries too, as `good_until` did. `FirstAttempt(...)` bounds only the first attempt. |
| `with_options(idempotency_key=...)`, with a reservation window of 24 hours by default | `app.send_keyed(..., key=Once(key, keep=timedelta(hours=24)))` or `Once.forever(key)`. `keep=` is required. The same request again answers `AlreadySent(run)`, and another request with the key answers `KeyConflict(run)`. See [Sending Tasks](/horsies/tasks/sending-tasks/). |
| `start_workflow_async(spec, broker, workflow_id=...)`: a start with the same id returns the first workflow | `app.start_keyed(workflow, input, key=Once(...))`. The same request again answers `AlreadyStarted(run)`, and another request with the key answers `KeyConflict(run)`. See [Start a Workflow Once](/horsies/guides/start-workflow-once/). `keep=` starts at the end of the run. In 0.8.2 an id stayed taken until retention deleted the workflow, 30 days after its end by default: `keep=timedelta(days=30)` is the same time. |
| `resend_on_transient_error`, `resend(error)` | Each call repeats a lost or failed database call for `give_up_after=` (5 s by default). `app.repeat(maybe)` repairs a lost reply. |
| `TaskNode`, `WorkflowSpec`, `start_workflow_async` | `@horsies.graph(...)` with a builder over `GraphBuilder`, and `@horsies.durable_function(...)`. `await app.start(workflow, input)` starts a run. |
| `args_from`, `WorkflowContext` | `node.value()` and `node.outcome()` in the input of a later node |
| `SubWorkflowNode`, `build_with()` | `g.child("node_id", workflow, input)`. The child is a graph or a durable function, and its input is one value. See [Child Workflows](/horsies/concepts/workflows/subworkflows/). |
| `SubWorkflowSummary` | No 0.9.0 form. `app.steps(child_run)` lists the steps of the child run. |
| `allow_failed_dependencies=True`, `join="any"`, `join="quorum"` | `waits_for=AllOf(node.ended())`, `AnyOf(...)`, `QuorumOf(n, ...)`. See [Graphs](/horsies/concepts/workflows/graphs/). |
| `SuccessPolicy`, `SuccessCase` | `g.end(output=, completes_when=)`. One case is `AllOf(...)` of its required nodes. Several cases are `AnyOf(AllOf(...), AllOf(...))`. Every node that no other node waits for must be in `completes_when`: add an optional one as `node.ended()`. Without a `SuccessPolicy`, each failed task failed the workflow: name every such node in `completes_when`. |
| A failed task did not stop the workflow: the other branches and the tasks with `allow_failed_dependencies=True` ran, and then the workflow failed | **The run starts no new node as soon as `completes_when` can no longer hold.** horsies skips the nodes that did not start, and the run ends when its running attempts finish. A recovery node runs only while `completes_when` can still hold: name each node that may fail with `node.ended()` in `completes_when`. See [The End of the Run](/horsies/concepts/workflows/graphs/#the-end-of-the-run). |
| `paused_workflow_cancel_after` | No 0.9.0 form. The `deadline` of the workflow goes on while the run is paused. |
| `on_error=OnError.PAUSE` | No 0.9.0 form. A node that does not complete skips the nodes that need it to complete. To wait for an operator after a failure, write a durable function that waits for a signal after the failed step. `app.pause(run, reason=)` pauses a run. |
| `@app.check_workflow_builder(cases=...)` | `check_inputs=` of `@horsies.graph` |
| `pause_workflow`, `resume_workflow` | `app.pause(run, reason=)`, `app.resume(run, reason=)` |
| `handle.cancel()` of a workflow: the running tasks went on to their end, and the workflow was `CANCELLED` at once | `app.cancel(run, running_steps=, reason=)`. `running_steps=` is required. `RunningSteps.LET_RUNNING_STEPS_FINISH` lets the running steps go on, as 0.8.2 did, but the run is `ENDING` until they finish. `RunningSteps.STOP_RUNNING_STEPS` stops them. |
| `cancel_task(app, task_id, policy=CancelPolicy.INCLUDE_RUNNING)`: a running task was `CANCELLED` at once | `app.cancel(run, scope=CancelScope.STOP_IF_RUNNING, reason=)`. The run is `CANCELLING` until its attempt stops, and then it ends cancelled. A wait gets the end at that time. `scope=` is required. The default of 0.8.2, `PENDING_OR_CLAIMED_ONLY`, is `CancelScope.ONLY_IF_NOT_RUNNING`. |
| `TaskStatus`: `PENDING`, `CLAIMED`, `RUNNING`, `COMPLETED`, `FAILED`, `CANCELLED`, `EXPIRED` | The states `WAITING`, `WAITS_FOR_WORKFLOW_RUN`, `CLAIMED`, `RUNNING`, `CANCELLING` and `ENDED`. The state `ENDED` holds the end: completed, failed, cancelled or deadline passed. See [Task Lifecycle](/horsies/concepts/task-lifecycle/). |
| `rerun_task_in_async`, `app.rerun_task_in` | `app.rerun(run, reason=)`, and `tx.now.rerun(...)` in a caller transaction. `RerunCommand(good_until=)` has no 0.9.0 form: a rerun has no start bound, and it does not take the one of its source. |
| `HORSIES_SUPPRESS_SENDS=1` in the environment, `TaskSendSuppressed` | The variable is gone. **A process that relied on it now sends.** Build the app of such a process with `refuse_sends_and_starts=True`: each send and each start answers `SENDS_AND_STARTS_TURNED_OFF`. In a test, use `TestRuntime`. |
| `PostgresConfig` | `Database(url=, pool_size=, ...)`. `pool_size` is the most connections of the pool: put `pool_size` + `max_overflow` of the old config into it (15 with the old defaults, which is the new default). `pool_timeout_seconds` is `acquire_timeout=`, a `timedelta` above zero: `0`, a checkout that does not wait, has no 0.9.0 form. See [Database Config](/horsies/configuration/broker-config/). `pool_recycle` is `recycle_after=`, and `echo` is `log_statements=`. |
| `pgbouncer_transaction_mode=True` with `session_database` | `Database(url=, pooler_session_url=)`: `url` is the pooled URL, and `pooler_session_url` is the direct one. See [PgBouncer](/horsies/troubleshooting/pgbouncer/). |
| `pool_pre_ping`, `worker_pool_pre_ping`, `tcp_keepalives` | No 0.9.0 form. horsies uses fixed values. |
| `retain_rerun_input_default` and `retain_rerun_input`, off by default: the input was dropped at the end of a task | The record of a run keeps its input until retention removes the record. So each run that did not complete can be rerun. For inputs that must not stay, set a short `retention=`, or use a `value_codec` whose key you destroy. |
| `schema_mode=` (`SchemaMode`): each app installed the schema at its first operation | Only a worker installs the schema. A producer on a database with no schema gets `DATABASE_SCHEMA_OBJECT_MISSING`: start a worker first. A process that only reads needs no setting. |
| `RecoveryConfig` (`running_stale_threshold_ms`, ...) | `Worker(claim_lease=, beat_interval=, self_stop_after=, liveness_margin=)`. With the defaults, the running work of a dead worker is recovered within 310 s of its last beat; the liveness lock of 0.8.2 gave it back after two passes at least 75 s apart. See [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/). |
| `queue_retention`, `AppConfig.retention` | `retention=Retention.days(n)` on a definition or a call, and `Definitions(default_retention=)`. The default is 7 days; 0.8.2 kept records 30 days (`standard_30d`). To keep 30 days, set `Definitions(default_retention=Retention.days(30))`. See [Retention Config](/horsies/configuration/retention-config/). A queue has no retention any more: set it on each definition of the queue. `terminal_record_retention_hours`, the time for workflow records, is gone: a workflow run has the same `retention`. |
| `retention=None`, `queue_retention={"audit": None}`: keep the record forever | `retention=Retention.forever()`. **`None` now means that the call sets no retention**, so the run takes the retention of its definition, 7 days by default. |
| `claim_lease_ms`, `max_claim_renew_age_ms`, `WorkerResilienceConfig` | `Worker(claim_lease=)`, 60 s by default. The other two have no 0.9.0 form: the worker sets these times. |
| `PayloadPolicy`, with no size limit by default | `Cluster(stored_value_limit_bytes=)` in `Definitions`: 8 MiB by default, for inputs and results. The maximum is 256 MiB. **The limit cannot be turned off, and it now holds for results.** `reject_bytes` of 0.8.2 never refused a result. A call above the limit is refused with `VALUE_OVER_REGISTERED_LIMIT`, and a larger result ends the run with `RESULT_TOO_LARGE`. |
| `ScheduleConfig(schedules=[TaskSchedule(...)])` | `Definitions(schedules=ScheduleSet("billing", (Schedule(...),)))`: a set name and a tuple. The worker of an app with `scheduler=Scheduler()` runs them. `timezone=` and `catch_up=` are required; `catch_up` is the number of missed fires that run. See [Schedule Config](/horsies/scheduling/schedule-config/). |
| `catch_up_missed=False` | `catch_up=1`: only the newest missed fire time runs |
| `catch_up_missed=True, max_catch_up_runs=100` | `catch_up=n`, with `n` above the most fire times that you can miss. **`catch_up=100` is not the same.** `max_catch_up_runs` was a limit for one tick, and the other missed runs fired on later ticks. `catch_up` is a limit for the whole gap: the older fire times are skipped and never run. A large `n` does not keep every missed fire: a fire time of a UTC day that retention already deleted is refused with `ID_RANGE_CLOSED` and never runs. With the default retention of 7 days, that is a fire time more than about a week old. `Retention.forever()` has no such refusal. See [After Downtime](/horsies/scheduling/scheduler-overview/#after-downtime-catch_up). |
| `enabled=False` | `app.schedules.pause(name, reason=)` |
| `IntervalSchedule`, `HourlySchedule`, `DailySchedule`, `WeeklySchedule`, `MonthlySchedule`, `CronSchedule` | `SchedulePattern.interval(...)`, `.hourly(...)`, `.daily(...)`, `.weekly(...)`, `.monthly(...)`, and `.cron("...")` with a five-field text. See [Schedule Patterns](/horsies/scheduling/schedule-patterns/). |
| Two schedulers with different schedules on one database | Give each service a `ScheduleSet` name of its own. A worker that starts deletes only schedules of its own set. See [One Schedule Set for Each Service](/horsies/scheduling/scheduler-overview/#one-schedule-set-for-each-service). |
| `QueueMode.CUSTOM`, `CustomQueueConfig(name=, priority=, max_concurrency=)` | `Queue(name, priority=, cap=Cap.at_most(n))`, named by the definition. `priority=` is required. A queue with no `cap=` has no limit; `max_concurrency` was 5 by default. The default queue has the priority 50; it was 100. See [Queues](/horsies/concepts/queue-modes/). A custom queue with no `priority` had 1, the highest: write `priority=1` to keep its place. |
| `max_concurrency=0` | `app.queues.pause(name, reason=)` |
| `cluster_wide_cap` | `Cluster(cluster_cap=Cap.at_most(n))` in `Definitions` |
| `prefetch_buffer` in `AppConfig` | `Worker(prefetch_buffer=n)`. The cap of a queue now always counts the claimed and the running attempts. With a prefetch buffer, 0.8.2 counted only the running tasks, so a queue with a cap can now run fewer at once. **The old rule has no 0.9.0 form.** The nearest is a larger cap, and that also raises how many attempts can run at once. |
| `@app.on_child_start`, `@app.on_shared_async_child_start`, `@app.on_handler_child_start` | `Worker(child_process_start=ChildProcessStart(function, max_duration=))`. See [Child-Process Hooks](/horsies/workers/child-process-hooks/). |
| `@app.on_event(EventType)` | `app.ops.on_notice(handler)` with a `def` function (an `async def` function is refused), and `app.feed` for events that must not be lost. See [Event Handlers](/horsies/workers/event-handlers/). |
| No 0.8.2 form | `app.transaction(connection)`. See [Send in Your Transaction](/horsies/operations/send-in-your-transaction/). |
| `TaskRuntime.for_test`, a direct call of a task | `TestRuntime`. See [Testing](/horsies/operations/testing/). |

## Errors and Retries

| 0.8.2 | 0.9.0 |
|-------|-------|
| `RetryPolicy.exponential(base_seconds=, max_retries=, retry_for=)`, `RetryPolicy.fixed([...], retry_for=)` | `Retry.exponential(max_attempts=, base=, max_delay=, jitter_pct=, on=)`, `Retry.fixed(max_attempts=, delay=, on=)`, `Retry.none()` |
| `max_retries=3` | `max_attempts=4`: `max_attempts` counts the first attempt too |
| A list of different intervals | No 0.9.0 form: `Retry.fixed` has one delay, and `Retry.exponential` doubles it up to `max_delay` |
| `max_delay_seconds`, not set by default: the delay grew with no limit. | `max_delay=` is required. A delay is never longer than `max_delay`, with the jitter too, as before. |
| `jitter=True` (the default) adds up to 25% to a delay | `jitter_pct=` (0 to 100) moves a delay by up to that percentage in both directions. `Retry.fixed` has 0 by default. |
| `retry_for=[...]`, a list of codes | `on=(...)`, a tuple of declared error classes and `BuiltInCode` members. See [Codes of a Retry Policy](#codes-of-a-retry-policy). |
| `exception_mapper`, `default_unhandled_error_code` | No 0.9.0 form. An exception that leaves the body ends the attempt with `UNHANDLED_EXCEPTION`. Catch the exception in the body and return a declared error. |
| Config and definition errors with the numbers `HRS-nnn` | `Err(InvalidConfig)` with one `ConfigProblem` for each problem. Its `code` is a name, for example `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`. |

### Codes of `horsies check`

The new names of ten codes of 0.8.2. The other codes have a new name too, or no 0.9.0 form: `horsies check` prints each code with its place and its fix.

| 0.8.2 | 0.9.0 |
|-------|-------|
| `HRS-004` | `NODE_ID_REPEATED` |
| `HRS-024` | `NODE_INPUT_TYPE_MISMATCH` |
| `HRS-029` | `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT` |
| `HRS-038` | `GRAPH_TOO_MANY_NODES` |
| `HRS-112` | `ERROR_CODE_TEXT_INVALID` |
| `HRS-113` | `ERROR_CODE_REPEATED` |
| `HRS-203` | `DATABASE_URL_MALFORMED`. A database that does not answer is `DATABASE_UNREACHABLE`. |
| `HRS-212` | `ERROR_CODE_RESERVED` |
| `HRS-219` | `CONNECTIONS_ABOVE_SERVER_LIMIT`, from `horsies check --live`. When the limit cannot be read: `SERVER_CONNECTION_LIMIT_UNREADABLE`. |
| `HRS-302` | `NODE_DEFINITION_NOT_IN_DEFINITIONS` |

### Codes of a Retry Policy

Check each code in a retry policy. `BuiltInCode` holds only the codes that 0.9.0 writes, so a type checker reports a name of 0.8.2 that is gone.

| 0.8.2 | 0.9.0 |
|-------|-------|
| `WORKER_CRASHED` | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`: the task was alone in a fresh child process, and the child process died. The eight codes of `PROCESS_LOSS_CODES`: the process was lost for another cause. Write `on=(BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, *PROCESS_LOSS_CODES)`. |
| `TASK_TIMEOUT` | `TASK_TIMEOUT`, and `TASK_STUCK` for a body in a shared child process that did not stop after its timeout. Write `on=(*TIMEOUT_CODES,)` for both: a policy with `TASK_TIMEOUT` alone does not run again after `TASK_STUCK`. |
| `TASK_BLOCKED_LOOP` | `TASK_BLOCKED_EVENT_LOOP` |
| `TASK_EXCEPTION` | `UNHANDLED_EXCEPTION` |
| `WORKER_SERIALIZATION_ERROR` | Split by cause: `STORED_INPUT_UNREADABLE`, `TASK_RUN_RECORD_UNREADABLE`, `RESULT_TOO_LARGE`, `RETURN_VALUE_NOT_STORABLE`, `RETURN_TEXT_NOT_JSON`, `RESULT_REFUSED_BY_VALUE_CODEC`, `RESULT_REFUSED_BY_DATABASE` |
| `UNHANDLED_EXCEPTION`, `RETURN_TYPE_MISMATCH`, `NEIGHBOUR_BLOCKED_LOOP` | The same names |

A cancelled task ended with the code `TASK_CANCELLED`. Its run now ends `Cancelled`, with a `CancelCause`, and a cancel starts no retry. `TASK_CANCELLED` is still in `BuiltInCode`: it is the `error.type` of the span of a stopped attempt.

### Codes That Are Not Failure Codes Any More

These codes of 0.8.2 are not in `BuiltInCode`. A retry policy cannot name them. A program that compared a result with one of them matches the outcome or the reason of the right column.

| 0.8.2 | 0.9.0 |
|-------|-------|
| `WAIT_TIMEOUT`, `RESULT_NOT_READY` | The outcome `StillOpen` of a wait |
| `WORKFLOW_PAUSED` | The outcome `StillOpen` of a wait, with the state `PAUSED`. In 0.8.2 the read of a paused workflow returned at once. In 0.9.0 the wait goes on until `max_wait`, because a resume can continue the run. `app.state(run)` reads the state at once: `WorkflowRunPaused`, with its `pause_reason`. |
| `TASK_NOT_FOUND`, `WORKFLOW_NOT_FOUND` | The reason `RunNotFound`, `RunNotFoundMayStillCommit`, `RunDroppedByRetention` or `RunDroppedOutsideRetention` |
| `NODE_NOT_FOUND` | The reason `StepNotInGraph` |
| `DATABASE_ERROR` | The reason `TransientError` or `DeployError` of the call, with its own code |
| `RESULT_DESERIALIZATION_ERROR` | The reason `DeployError` with the code `RUN_VALUE_UNREADABLE` |
| `UNKNOWN_CUSTOM_CODE` | The reason `DeployError` with the code `RUN_ERROR_CODE_UNKNOWN` |
| `INVALID_INPUT` | The reason `InvalidCall`, with its own code |
| `TASK_EXPIRED`, `WORKFLOW_EXPIRED` | The run end `DeadlinePassed`, with a `DeadlineCause` |
| `WORKFLOW_CANCELLED` | The run end `Cancelled`, with a `CancelCause` |
| `WORKFLOW_FAILED`, `SUB_WORKFLOW_FAILED` | The outcome `NotCompleted`, with the reason of the failed run |
| `WORKFLOW_SUCCESS_CASE_NOT_MET` | The run end `EndJoinNotMet` of a graph |
| `SUBWORKFLOW_DEPTH_LIMIT_REACHED` | `CHILD_DEPTH_LIMIT_REACHED` |
| `UPSTREAM_SKIPPED` | The outcome `NotCompleted` of the skipped node, with the reason `NodeSkipped`. A node that takes `node.outcome()` of a skipped node gets it. |
| `WORKFLOW_OUTPUT_SKIPPED` | No 0.9.0 form. `create` refuses a graph whose end does not require its output node (`OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN`). |
| `WORKFLOW_ENQUEUE_FAILED`, `SUBWORKFLOW_LOAD_FAILED`, `WORKFLOW_RECOVERY_LIMIT_REACHED`, `WORKFLOW_START_INCOMPLETE`, `WORKFLOW_CONTEXT_MISSING_ID`, `NODE_NOT_IN_CONTEXT`, `NO_TYPE_AVAILABLE`, `RESULT_NOT_AVAILABLE`, `ASYNC_CONTEXT`, `WAIT_INSIDE_TASK` | No 0.9.0 form |

The [Errors Reference](/horsies/tasks/errors/#failure-codes-builtincode) lists every code. See [Retry Policy](/horsies/tasks/retry-policy/).

## Monitoring, Logs and Traces

| 0.8.2 | 0.9.0 |
|-------|-------|
| `create_monitoring_app(app, authorization_policy=)` | `app.ops.web_ui(allow_commands=False)`, an ASGI app. It has no authorization policy: put the authentication of your server in front of the mount. The trace link and the custom style sheet are the arguments `trace_link=` (from `TraceLink.parse(template)`) and `style_sheet_url=`. The paths and the JSON of the API are new. See [Web UI Mount](/horsies/monitoring/web-ui-mount/). |
| The reads of the app and of the broker (`list_worker_states_async`, `ping_workers_async`, `ping_database_async`, `get_stale_tasks_async`, `get_task_info`) and of `horsies.monitoring` | `app.ops.health()`, `app.ops.list_runs(...)`, `app.state(run)`, `app.attempts(run)`, `app.queues.state(name)`. See [Health Reads](/horsies/monitoring/health-reads/). |
| `task_status_counts`, `task_facets`, `task_breakdown`, `list_workflow_names` and the timing reads of `horsies.monitoring` | No 0.9.0 call. The metrics `horsies_queue_tasks` and `horsies_workflows` count the open runs by state. They are fleet metrics: read them from `GET <mount>/metrics` of the web UI, not from the metrics port of a worker. A `WAITING` count above the count limit is in `horsies_queue_waiting_more_than`. The metrics port of a worker has `horsies_runs_ended_total`, which counts the ends. No metric gives the list of workflow names, or counts by worker. See [Metric Reference](/horsies/observability/metric-reference/). |
| SQL on the tables `horsies_tasks` and `horsies_task_history` | The tables of the schema `horsies` are new. See [Database Schema](/horsies/internals/database-schema/). |
| `@app.on_event(EventType)` | `app.ops.on_notice(handler)`, and `app.feed` for events that must not be lost. The event types are new. See [Event Handlers](/horsies/workers/event-handlers/). |
| The events of claims, child processes and slots (`TaskClaimed`, `AttemptPlaced`, `ChildStarted`, `ChildReplaced`, `SlotDown`, ...) | No 0.9.0 event. Read the metrics `horsies.worker.children.started`, `horsies.worker.children.replaced`, `horsies.worker.slots.down` and `horsies.task.claims.released`. See [Metric Reference](/horsies/observability/metric-reference/). |
| `log_format=JsonLogs()`, `TaskContextFilter` | `Telemetry(logs=LogFormat.JSON)`. The key `task_id` is `task_run_id`, with the id in the form `tr_...`. The key `task_name` is gone. The keys `workflow_run_id`, `step_seq`, `wake_up_generation` and `worker_id` are new. Put the run on the records of a task body with `extra`. See [Log Setup](/horsies/observability/log-setup/). |
| `tracing=OtelTracing()` with the SDK of your worker | `Telemetry(otlp_trace_endpoint=)`. The core makes the spans and exports them over OTLP/HTTP. Their names and attributes are new. A span that the task body starts is no longer a child of the attempt span. `LinkedToSend()` has no 0.9.0 form: the attempts are in the trace of the send. See [Tracing](/horsies/observability/tracing/). |
| `--metrics-listen HOST:PORT` | `Telemetry(metrics=MetricsEndpoint(port=PORT, host="HOST"))`. TypeScript: `telemetry: { metrics: { port, host } }`. Rust: `Telemetry::new().metrics(MetricsEndpoint::new(port).host(host))`. **Give the host.** The default is `localhost`: a Kubernetes `httpGet` probe does not reach it, and the kubelet then restarts the worker. `0.0.0.0` listens on every IPv4 address. See [Deployment](/horsies/observability/deployment/#where-a-worker-binds). |

These metrics have a new name:

| 0.8.2 | 0.9.0 |
|-------|-------|
| `horsies.finalize.retries` | `horsies.end_path.retries` |
| `horsies.recovery.tasks` | `horsies.recovery.rows` |
| `horsies.queue.pending.more_than` | `horsies.queue.waiting.more_than` |
| `horsies.queue.oldest_pending.age` | `horsies.queue.oldest_waiting.age` |
| `horsies.exporter.collect.duration`, `.errors`, `.failed` | `horsies.fleet.query.duration`, `.errors`, `.failed` |
| `horsies.task.starts.refused`, `horsies.spans.worker_ended.read_failures`, `horsies.schema.version` | No 0.9.0 form |

The metrics that keep their name have other label values: a state is `WAITING` in place of `PENDING`, `horsies.task.attempts` and `horsies.task.run.duration` have no queue label, and `horsies.result` of a send has the values of the [Metric Reference](/horsies/observability/metric-reference/). Take the dashboard and the alert rules of the same release from the repository.

## Commands

| 0.8.2 | 0.9.0 |
|-------|-------|
| `horsies worker <app> --profile <name>` | `horsies worker <app>`. The worker comes from `Worker` of the app. `--profile` and `--log-level` are gone. Set the log format with `Telemetry(logs=LogFormat.JSON)`. Set the log level with the Python `logging` module; see [Logs](/horsies/observability/logs/). |
| `horsies scheduler <app>` | The scheduler runs inside the worker: `AsyncHorsies.create(..., scheduler=Scheduler())`. |
| `horsies web <app>` | `app.ops.web_ui(allow_commands=False)` gives an ASGI app that you mount. |
| `horsies metrics` | The web UI serves the fleet metrics at `GET <mount>/metrics`. See [Fleet Collector](/horsies/observability/fleet-collector/). |
| `horsies check <app>` | `horsies check <app>` and `horsies check <app> --live`. Exit codes: 0 nothing found, 7 findings, 8 problems, 3 the deployment refused the live check, 4 transient, 6 import raised, 64 bad arguments, 70 the check crashed. A CI job that accepts findings accepts 7. The code 1 is never of the check. |
| Worker exit codes | The codes name the cause: 0 stopped, 1 invalid configuration or definition, 2 no worker configuration in the app, 3 a deployment problem (schema, registration, rights), 4 database unreachable, 5 stopped itself before its lease expired, 6 module import failed, 64 wrong command line. A newer schema that refuses a start or stops a running worker exits 3. See [CLI Reference](/horsies/cli/). |

The first worker of a build installs the schema. There is no `upgrade` command.

`horsies get-docs` refuses a `.horsies-docs` folder that 0.8 wrote, because that copy has no list of its files. Remove the folder once, then run the command again.

## The Database

0.9.0 keeps its tables in the PostgreSQL schema `horsies` and uses its own migration chain. It does not read the tables of 0.8.2, and it does not change them. A database that 0.8.2 used holds no `horsies` schema, so the first 0.9.0 worker installs one next to the old tables. The install runs when the database has no `horsies` schema or an empty one.

- Drain the runs of 0.8.2 before you stop its workers. 0.9.0 does not run them.
- Use a new database for 0.9.0 when you want to drop the old tables at once.
- A schema that 0.9.0 refuses names its cause: `DATABASE_SCHEMA_NOT_OWN_CHAIN` (a `horsies` schema that is not the chain of this build), `DATABASE_SCHEMA_NEWER_THAN_CLIENT` (a build that is older than the schema), `DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT` (a migration text that was edited).
- A migration that needs a newer minimum build is refused while older workers are live: `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`. Nothing changes. Stop those workers, then start the new one.
- A PostgreSQL server below version 16 is refused with `DATABASE_SERVER_VERSION_UNSUPPORTED`. 0.8.2 supported 14 and 15.

## Upgrade Order

1. Upgrade PostgreSQL 14 or 15 to 16, 17 or 18.
2. Stop the producers and the schedulers of 0.8.2. A running 0.8.2 scheduler keeps sending while the workers drain.
3. Let the 0.8.2 workers finish the open runs, then stop them.
4. Change the code with the tables above. Start the worker from a script file, a module or the `horsies worker` command: `serve()` refuses `python -c`, a script from standard input and an interactive interpreter (`WORKER_ENTRY_NOT_RERUNNABLE`), because each child process runs the command line of its worker again.
5. Send the exact type that each task declares. The encode refuses a member that the type does not name, and the reader refuses `7.0` for an integer and a repeated key in stored JSON.
6. Set `idle_in_transaction_session_timeout` on the server above 0 and below the wake-up time limit (60 s by default). It ends an idle transaction of your own connections. The transactions of horsies have a bound of their own, 40 s with the defaults, and a shorter value of the server holds in its place.
7. Run `horsies check <app>` and fix each refusal. Run `horsies check <app> --live` and fix each PROBLEM, for example `IDLE_TRANSACTION_TIMEOUT_OFF`.
8. Update each supervisor that reads worker exit codes. Do not restart on 1, 2, 3, 6 or 64 until the configuration, the code, the schema or the build changes. Replace each `httpGet` probe of a worker with a command that runs in its container, and give the supervisor more time to stop the worker than `shutdown_wait_limit` (300 s by default).
9. Start the 0.9.0 workers. The first one installs the schema.
10. Start the 0.9.0 producers.

## TypeScript Programs

The model changes above apply to TypeScript too. The names of the TypeScript client:

| 0.8.2 | 0.9.0 |
|-------|-------|
| `Horsies.create({ database: { databaseUrl }, tasks, workflows, ... })`, `created.ok` | `Horsies.create(definitions, { database: { url }, worker, ... })`; switch on `created.kind`: `"OK"` or `"ERR"` |
| `tasks: [contract]` and `app.implement(contract, body)` | `Definitions({ tasks: [implement(definition, body)], workflows, schedules })` |
| `defineTask({ input: { orderId: h.uuid() }, errorCodes: ["EMPTY"], timeoutMs, cancelGraceMs, retryPolicy })` | `defineTask({ input: h.object({ orderId: h.uuid() }), errors: [Empty], execution, timeout, cancelGrace, retry })`. `execution` and `timeout` are required. A length is a `Duration`. |
| A body `(input, runtime)` with `runtime.ok(...)`, `runtime.err({ code, message, data })` | A body `(attempt, input)` that returns `ok(value)` or `err(Empty({ ... }))`. `defineError(code, dataSchema)` declares the error. |
| `runtime.signal`, an `AbortSignal` of the run | `attempt.stopSignal`, an `AbortSignal`. It aborts at a cancel, at the timeout and at a drain of the worker. `attempt.stopRequest()` gives the cause: the `reason` of the signal is an `AbortError`. See [Cancellation](/horsies/typescript/tasks/cancellation/). |
| `runtime.spawn` | No 0.9.0 form. Await the work in the body. An async attempt ends after the timers that its body started. |
| `exceptionMapper` | No 0.9.0 form. Catch the error in the body and return a declared error. |
| zod schemas, `horsies/zod` | The `h` schemas only |
| `h.null()`, `h.boolean()`, `h.bigint()`, `h.enum([...])`, `h.record(value)`, `h.taskOutcome(contract)`, `.optional()`, `h.Infer` | `h.none()`, `h.bool()`, `h.int64()` (64 bits), `h.enumOf([...])`, `h.map(value)` (a `ReadonlyMap`), `h.nodeOutcome(definition)`, `h.optional(value)`, `h.infer` |
| `h.union` of any schemas, `h.lazy` | `h.union([...])` of two or more records, and `h.recursive<T>(name, build)`. See [Unions](/horsies/typescript/tasks/wire-types/#unions). |
| `h.literal`, `h.tuple`, `h.offsetDateTime`, `.nullable()`, `.default(value)` | No 0.9.0 form. Build the value from the other kinds. See [Wire Types](/horsies/typescript/tasks/wire-types/). |
| `Temporal` values for instants, dates and times; the class `Decimal` | `Instant` (`Instant.fromDate(date)`, `instant.toDate()`), plain objects such as `{ year, month, day }`, and a decimal as its text |
| A `Date` for each time of a run, an event, a schedule or a reason | An [`Instant`](/horsies/typescript/tasks/wire-types/#times) with microseconds. Use `toDate()` for a `Date`, and `epochMicroseconds` for arithmetic. A time argument takes both. `instanceof Date` is false for such a value, and the compiler does not report it |
| `app.send(contract, input, { delaySeconds, goodUntil, idempotencyKey })`, `sent.ok`, `handle.get({ waitMs })` | `app.send(task, input, { delay, startBy: EveryAttempt(time) })`, `app.sendKeyed(task, input, { key: Once(...) })`, `app.wait(run, { maxWait })`. Switch on `kind`: `"SENT"`, `"NOT_SENT"`, `"MAYBE_SENT"`. A keyed send also gives `"ALREADY_SENT"` and `"KEY_CONFLICT"`, and its lost reply is `"MAYBE_KEYED_SENT"`. |
| `defineWorkflow({ definitionKey, parameters, checkCases }, build)`, `w.task(...)` | `defineGraph({ name, version, input, output, execution, deadline })` and `implement(graph, { checkInputs, build })`, `g.task(id, task, input, { waitsFor })` |
| `workerProfiles: { default: { isolated: { kind: "isolatedChildren", count } } }` | `worker: { name, isolated: { count }, sharedAsync, sharedThread, workflows }` |
| `process.exitCode = await cli.run(app)`, then `node main.ts worker --profile default` | `horsies worker ./app.ts` and `horsies check ./app.ts [--live]`; the module exports `app`, and the command takes the definitions from it. A program can call `app.serve()`. See [CLI Reference](/horsies/typescript/cli/). |
| `app.provide(factory)`, `runtime.state(key)`, `app.onChildStart(hook)` | `worker: { childProcessStart: { run, maxDuration } }`, and state of the module |
| `taskSchedule({ task, pattern: { kind: "daily", time } })`, `catchUpMissed` | `Schedule({ name, target, input, pattern: SchedulePattern.daily({ hour, minute }), timezone, catchUp })` in `Definitions({ schedules: ScheduleSet({ name, schedules }) })` |
| `app.rerunTask(command, policy)`, `horsies/rerun/pg`, `horsies/rerun/postgres` | `app.rerun(run, { reason })`, and `tx.now.rerun(...)` in `app.inTransaction(connection, body)`. A rerun takes the stored input, as in 0.8.2: for another input, send a new run. |
| `retainRerunInput`, `RerunInputChoice` | No 0.9.0 form. The record of a run keeps its input until retention removes the record. |
| `createMonitoringHandler(app, { authorizationPolicy, basePath })` | `app.ops.webUi({ allowCommands })` and `webUi.handle({ method, path, headers, body, basePath })` behind your own authentication. The trace link and the custom style sheet are the options `traceLink` and `styleSheetUrl` of `webUi`. |
| `app.monitoring.*`, `app.pingDatabase()`, `app.pingWorkers()` | `app.ops.health()`, `app.ops.listRuns(...)`, `app.state(run)` |
| `app.monitoring.taskStatusCounts`, `taskFacets`, `taskBreakdown`, `listWorkflowNames` | No 0.9.0 call. The metrics `horsies_queue_tasks` and `horsies_workflows` count the open runs by state. They are fleet metrics: read them from `GET <mount>/metrics` of the web UI, not from the metrics port of a worker. A `WAITING` count above the count limit is in `horsies_queue_waiting_more_than`. The metrics port of a worker has `horsies_runs_ended_total`, which counts the ends. No metric gives the list of workflow names, or counts by worker. See [Metric Reference](/horsies/observability/metric-reference/). |
| `app.onEvent("AttemptEnded", ...)` | `app.ops.onNotice(handler)`, and `app.feed` |
| `tracing: { kind: "otelTracing" }`, `logFormat: { kind: "jsonLogs" }` | `telemetry: { otlpTraceEndpoint, logs: "JSON" }` |
| `configureLogging({ levels, sink })` | `configureLogging({ levels, sink })`. The kinds of a sink are `"STDERR"` and `"FUNCTION"`, and the kinds of a record are in capitals. `record.time` is an `Instant`. |
| `--log-level` | No 0.9.0 form. Set the threshold with `configureLogging` where your program loads. |
| `TaskRuntime` of a test | `TestRuntime` |
| `CoreError`, `CoreDefect` and their classes | `HorsiesDefect` |

The lint rule `horsies/no-dropped-result` flags a dropped outcome.

## Rust Programs

The model changes above apply to Rust too. The names of the Rust client:

| 0.8.2 | 0.9.0 |
|-------|-------|
| `AppConfig::from_database_url(url)`, `Horsies::new(config)`, `send_receipt::register(&mut app)` | `Definitions::new().task::<SendReceipt>()`, `Config::new(Database::new(url))`, `Client::create(definitions, config)` |
| `#[task("send_receipt", execution = shared_async, timeout_ms = 30_000)] async fn send_receipt(...)` | `#[horsies::task] impl Task for SendReceipt` with `NAME`, `Input`, `Output`, `Error`, `spec()` and `run(attempt, input)` |
| `#[blocking_task(...)] fn ...` | `#[horsies::task] impl BlockingTask for ...` |
| `Result<T, TaskError<Code>>`, `#[derive(CustomErrorCode)]` | `Result<T, AttemptStop<E>>`, `#[derive(HorsiesError)]` with `#[horsies(code = "CARD_DECLINED")]` on each variant |
| `RetryPolicy::fixed(vec![...], jitter)`, `retry_for = [...]` | `Retry::fixed(max_attempts, delay).on(ChargeError::CARD_DECLINED).on_built_in(PROCESS_LOSS_CODES)` |
| `receipt.send(input)`, `send_with_options(TaskSendOptions::new()...)` | `app.send(SendReceipt::call(input).delay(..).start_by(StartBy::EveryAttempt(..)))`, `app.send_keyed(call, Once::keep(key, window))` |
| `handle.get(WaitLimit::Within(d))`, `TaskOutcome` | `app.wait(&run, d)`, `WaitAnswer` and `WaitError` |
| `impl WorkflowDefinition`, `WorkflowSpecBuilder`, `WorkflowFunction::start()` | `#[horsies::workflow] impl Graph for ...` with `spec()` and `build(g, input)`, `app.start(DailyReport::call(input))` |
| `TaskRuntime`: `rt.state::<T>()`, `rt.cancelled()`, `rt.spawn(name, future)` | `Attempt`: `attempt.wait_stop_request()` is the future of `rt.cancelled()`, and it gives the `StopRequested`; `attempt.stop_request()` is a read. Keep shared state in a `static`. `rt.spawn` has no 0.9.0 form: horsies does not wait for a task that a body starts with `tokio::spawn`, so await it in the body. |
| `AppConfig { worker_profiles, .. }`, `WorkerProfile` | `Worker::new(name).shared_async(..).shared_thread(..).isolated(..).workflows(..)` in `Config::worker` |
| `horsies::child_mode()`, `serve_child`, `run_worker`, `run_scheduler` | `client.serve()`, or `horsies::cli::run(client)` from `fn main`. Both serve the child processes too. |
| `worker --profile <name>`, `scheduler`, `metrics` of `horsies::cli::run(app)` | `worker` and `check [--live]` of `horsies::cli::run(client)` |
| The binary `horsies` of the crate (`web`, `get-docs`, `skills install`) | The crate has no binary. The docs are on the site, and the skill files are in the crate and in the repository. |
| `ScheduleConfig`, `TaskSchedule::new(...)` | `Schedule::new(name, BuildReport::call(input), SchedulePattern::daily(3, 0), zone, catch_up)` in `Definitions::schedules(ScheduleSet::new(name).schedule(..))` |
| `app.rerun_task(...)`, `horsies::rerun::rerun_task_in`, `SqlxCaller` | `app.rerun(&run, reason)`, and `app.transaction(&mut connection).now().rerun(...)` |
| `horsies::web::router(app, config, policy)` (axum) | `app.ops().web_ui(allow_commands)` and `web.handle(WebUiRequest { method, path, headers, body, base_path })` behind your own route and authentication. The trace link and the custom style sheet are the builders `trace_link` and `style_sheet_url` of `WebUi`. See [Web UI Mount](/horsies/rust/monitoring/web-ui-mount/). |
| `app.on_event::<AttemptEnded>(name, handler)`, `app.on_child_start(hook)` | `app.ops().on_notice(handler)`, `app.feed()`, `Worker::child_process_start(..)` |
| Cargo features `cli` (default), `web`, `otel` | Gone. The features are `tokio-postgres` and `sqlx`, and none is on by default. |
| `TestRun` | `TestRuntime::run` |
| `list_tasks`, `get_task_detail`, `list_workflow_runs`, `get_workflow_run`, `get_workflow_node`, `list_schedules`, `cancel_task` and the pause, resume and cancel actions of `horsies::monitoring` | `app.ops().list_runs(filter, page)`, `app.state(&run)`, `app.attempts(&run)`, `app.steps(&run, page)`, `app.step(&run, step, definition)` and `app.ops().health()`. The commands are `app.cancel(&run, how, reason)`, `app.pause(&run, reason)` and `app.resume(&run, reason)`. `app.schedules().state(name)` reads one schedule; 0.9.0 has no call in Rust that lists the schedules; the web UI lists them (`GET <mount>/api/schedules`). See [Monitoring Queries](/horsies/rust/monitoring/monitoring-queries/). |
| `task_status_counts`, `task_facets`, `task_breakdown`, `list_workflow_names` of `horsies::monitoring` | No 0.9.0 call. The metrics `horsies_queue_tasks` and `horsies_workflows` count the open runs by state. They are fleet metrics: read them from `GET <mount>/metrics` of the web UI, not from the metrics port of a worker. A `WAITING` count above the count limit is in `horsies_queue_waiting_more_than`. The metrics port of a worker has `horsies_runs_ended_total`, which counts the ends. No metric gives the list of workflow names, or counts by worker. See [Metric Reference](/horsies/observability/metric-reference/). |

Every outcome is `#[must_use]`. Write a deliberate discard as `let _ = ...`. `#[horsies::task]` and `#[horsies::workflow]` are required, and they refuse a body that drops an outcome.

## Next Steps

- [Getting Started](/horsies/quick-start/getting-started/)
- [Choosing an Execution Mode](/horsies/workers/execution-modes/)
- [Changelog](/horsies/changelog/)
