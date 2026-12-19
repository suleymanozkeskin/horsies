---
title: Changelog
section: site
summary: >-
  Notable changes per release. 0.8.2 adds the TypeScript client (the npm package `horsies`) and the npm package `@horsies/eslint-plugin`, puts the wheel, the four crates and the npm packages on one version, and renames many Python, Rust and CLI names to full words (most changes are breaking). 0.8.1 needs a stop-all upgrade (stop every worker, scheduler and producer, upgrade them all together), moves the schema from the 0.8.0 baseline through migrations 1001 to 1006 (1005 refuses an existing CLAIMED or RUNNING row with no `claimed_at` and stops with a named message), adds the cancel of a running task and a fencing token for task code, records the phase timing of each attempt and workflow run and draws it in the web UI, records the worker profile name, refuses a repeat workflow start with another start command (`WORKFLOW_COMMAND_CONFLICT`), and sends exact monitoring durations. 0.8.0 runs the Python and Rust clients on one core written in Rust, adds opt-in observability (metrics, traces, logs, events, a Grafana dashboard and Prometheus alert rules), takes the `HRS-nnn` error codes of both clients from one list, and starts on a new database with a new baseline schema (the core does not upgrade a 0.7 database). 0.7.0 runs tasks in three execution modes (isolated, shared async and shared thread children), starts each worker with a named profile (`--profile`), and takes fewer round trips per task (schema v61). 0.6.1 identifies a retention class by its period (`standard_<days>d`; queues with one period share one class; `retention_classes` becomes `retention_periods` and `with_options(retention_class_key=...)` becomes `with_options(retention=...)`; a period is whole days from 1 to 1825; no schema change) and makes the windowed monitoring reads take a bounded `MonitoringWindow`; 0.6.0 runs each task in a child process that the worker owns (a crash, an out-of-memory kill or a timeout ends only that task, and on Linux a preload parent forks each child in milliseconds), holds every value to its declared type from definition to read, makes the JSON boundary strict, closes the error types of the public API into unions of frozen variants, bounds `timeout_ms` at 4,294,967,295 ms, gives each startup error a code and a fix, and advances the schema to v52 (stop every process before the upgrade); 0.5.5 gives each open event loop its own broker resource set (at most 5 open loops besides the sync runner loop; a call from one more returns `EVENT_LOOP_LIMIT`), runs sync workflow calls on the broker's own sync runner, and replaces `PostgresBroker.session_factory`, `.async_engine` and `.listener` with `select_resources()`; 0.5.4 advances the schema from v36 to v51 (stop every process before the first 0.5.4 start; v37 refuses unknown workflow node statuses) — a FAILED workflow stores no result, enqueue validates the whole `retry_policy`, `tcp_user_timeout_ms` (default 30 s) bounds writes to a dead connection, partition maintenance works under any session time zone, a pause that races a resume no longer strands a node, worker start no longer fails on uneven child start times, and the claim, recovery, result-read, finalize and history-move paths run fewer and cheaper statements; 0.5.3 uses the session-capable database path for partition maintenance, bounds its lock waits, reduces healthy coverage to at most three statements, verifies exact partition and index conformance, bounds global recovery work with durable cursors and schema v36 indexes, and reduces fresh unkeyed enqueue to one SQL round trip; 0.5.2 requires an OFFLINE schema v35 upgrade for existing 0.5.0/0.5.1 databases (stop every unit; `forever` converts from an unbounded LIST leaf to a RANGE-partitioned parent, and the cutover attestation must commit before restart) — it also sets retention per queue (`AppConfig.retention.queue_retention`, resolved on every enqueue path and snapshotted at send), stops one missing history leaf from failing every finalize, bounds partition detach and finalize, and fixes monitoring pagination, facet totals and nullable sorting; 0.5.1 lets a deployment declare its own finite retention classes (`RecoveryConfig.retention_classes`, key plus duration, registered by the worker maintenance pass, immutable once registered, duration a minimum at daily partition granularity) and widens send-time retention validation to the declared set; 0.5.0 is the live/history split (schema v34) — terminal task records move to a partitioned history archive at terminalization, the live table holds only live rows, retention drops whole partitions driven by the worker maintenance pass, task and workflow identity become native UUIDv7, `retention_class_key` at enqueue chooses the retention class (30-day default; explicit None for forever), manual terminal retry is replaced by the rerun API with recorded lineage, monitoring reads resolve across live and history behind a bounded terminal window, `WorkflowStatus.EXPIRED` and opt-in paused-workflow auto-cancel land, and existing deployments require an offline cutover (or a fresh database); 0.4.7 makes terminal writers own the complete final-attempt summary (schema v26) — a stale `failed_reason` left by automatic retry is no longer carried onto completed, failed, or expired rows, effective fleet-wide once the first upgraded process migrates the schema; 0.4.6 consolidates terminal task transitions behind fifteen typed database functions (schema v25), records the operation that ended each task, enforces terminal timestamps after the required per-deployment 0.4.5 rolling rollout, and honors sub-second staleness thresholds exactly; 0.4.5 is a task lifecycle release (schema v17, additive) — workflow pause and cancellation stop terminalizing a task whose claim has been replaced (the abandon or cancel now applies only to the claim generation it was issued against, fenced per task on batches), and `horsies_tasks.terminal_at` records the canonical terminal instant on every terminal transition from this release forward, with the CHECK constraint tying it to terminal status deferred to 0.4.6 so a rolling restart cannot fail a pre-0.4.5 worker's finalize; 0.4.4 is a workflow-retention performance release — workflow-batched retention deletes with a once-per-statement live-task guard (a full backlog drain drops ~24x), clearer finalize logs, and a typed-path fix in the agent skill; 0.4.3 is a monitoring read-path performance release (schema v16) — task-list sort and facet indexes (`idx_horsies_tasks_enqueued_at`, `idx_horsies_tasks_task_name`), list pages stop fetching task payload columns, the unfiltered list total becomes a planner estimate, and the web UI refreshes aggregates on timers instead of per task event; 0.4.2 is a retention and payload-path performance release (schema v15) — per-queue terminal retention windows (`queue_terminal_record_retention_hours`, validated against declared queues), a payload-size guardrail (`AppConfig.payload`: warn at 1 MiB by default, optional enqueue reject with `PAYLOAD_TOO_LARGE`), configurable retention sweep cadence and batch size (defaults change from hourly/5,000-row to 5-minute/500-row), set-wise `task_attempts` purge replacing the per-row FK cascade in retention, a narrowed result-wait terminal fetch that stops shipping args/kwargs with result polls, and a ~60 s cadence for the scheduler's missing-row existence check; 0.4.1 stops a timeout kill during process-pool warmup from failing the executor restart and exiting the worker (a backlog of timeout-prone tasks could crash-loop it), publishes replacement pools only after they are fully warm, splits ensure-vs-replace so a dispatch request can no longer destroy a freshly built pool, and bounds kill-shaped warmup interruptions with a typed retry; 0.4.0 ships the web monitoring dashboard — the `horsies[web]` extra with a mountable FastAPI app and `horsies web` CLI (bundled SPA, fail-closed auth, no-DDL schema probing, SSE live updates), the typed `horsies.monitoring` query API with registry-free task cancel/retry, the Acme Clothing showcase application, and a codec fix so `args_from` envelopes decode for `TaskResult | None` targets under any/quorum joins; 0.3.1 makes the workflow retention deletes plan onto their index via whole-table expression statistics (schema v14) and raises the documented PostgreSQL floor to 14+; 0.3.0 fails sync send/schedule closed inside a running event loop (`ASYNC_CONTEXT`, payload-carrying, completable via `retry_*_async`), adds `schedule_async`/`retry_schedule_async`, makes service-loop death process-fatal, fixes the TASK_EXPIRED workflow finalize gap and the recycle spawn-failure pool wedge, and adds the workflows retention index (schema v13); 0.2.9 fixes the cancel/completion lock-order deadlock (40P01 under concurrent cancel) and fences finalize/recovery/ownership-confirm statements to the claim generation so a stale attempt cannot clobber a re-claimed one, schema v12 (`horsies_claim` returns `claimed_at`, heartbeat retention index); 0.2.8 replaces the latest-per-worker `DISTINCT ON` scan with a recursive skip-scan, adds retention eligibility indexes (schema v11), batches retention deletes, makes the worker-state snapshot cadence configurable (`worker_state_snapshot_interval_ms`, default 30s, was hardcoded 5s), enforces per-queue `max_concurrency` without `queue_priorities`, and accepts EXPIRED rows in workflow finalization phase-2 replay; 0.2.7 collapses the worker claim critical section into one server-side statement (the `horsies_claim` function, schema v10) so the cap-serialization advisory lock is held only across a single statement plus commit, removing the client-stall-while-holding-lock freeze, and changes the equal-queue-priority tie-break from configured queue order to a priority-then-FIFO band; 0.2.6 binds subworkflow tasks to their queue's configured priority so a parameterized child no longer claims at the default priority 100 on a CUSTOM queue; 0.2.5 adds default-on TCP keepalives for remote/pooled Postgres and gives the workflow reaper a grace window so it stops racing in-flight finalizers; 0.2.4 adds per-child memory recycling (`--max-memory-per-child-mb`, off by default), fixes a latent count-recycle hang (CPython gh-115634), and gates worker log color to TTYs; 0.2.3 recycles worker child processes (`--max-tasks-per-child`, default 100) to bound memory and adds per-child `children_memory_mb` telemetry, schema v9; 0.2.2 enforces keyword-only task parameters and validates producer values before serializing, makes schedules kwargs-only with app.check validation, and self-heals orphaned workflow tasks; 0.2.1 stops a failed outputless subworkflow from wedging its parent and isolates workflow recovery per candidate; 0.2.0 halves the worker hot-path statement budget and fixes the reaper-breaker misclassification; 0.1.10 eliminates round trips across the workflow completion, promotion, and child-start hot paths; 0.1.9 batches workflow start and scopes the claim lock per queue; 0.1.8 brings the workflow-completion performance redesign, supervisor-contract fixes, and scheduler state self-healing.
related: [./migrations/migration-to-0-8-0, ./migrations/migration-to-0-7-0, ./migrations/migration-to-0-6-0, ./migrations/migration-to-0-5-0, ./monitoring/worker-health, ./migrations/migration-to-0-1-2, ./internals/serialization]
tags: [changelog, releases, breaking-changes, 0.8.2, 0.8.1, 0.8.0, 0.7.0, 0.6.1, 0.6.0, 0.5.5, 0.5.4, 0.5.3, 0.5.2, 0.5.1, 0.5.0, 0.4.7, 0.4.6, 0.4.5, 0.4.4, 0.4.3, 0.4.2, 0.4.1, 0.4.0, 0.3.1, 0.3.0, 0.2.9, 0.2.8, 0.2.7, 0.2.6, 0.2.5, 0.2.4, 0.2.3, 0.2.2, 0.2.1, 0.2.0, 0.1.10, 0.1.9, 0.1.8, 0.1.7, 0.1.6, 0.1.5, 0.1.4, 0.1.3, 0.1.2]
---

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
horsies is pre-1.0: breaking changes may land in minor or patch releases, and
there is no migration contract between pre-1.0 versions.

## 0.9.0 — DRAFT, not released

> Draft. The entries of `[Unreleased]` below are the detailed list of this
> release; they fold into this section when the release is cut.

0.9.0 runs graphs and durable functions on one engine, with one run model, in
the Python, TypeScript and Rust clients. A task runs in one of three
execution modes. Every call gives its outcome as a value: a call does not
raise. The release is breaking in all three clients and starts on a new
schema. The wheel, the crates and the npm packages carry one version.
Read the migration steps of each breaking change before you upgrade a 0.8
deployment.

### The model

- **One engine, two workflow forms.** A graph is a DAG of tasks and child
  workflows that a builder makes from the input of a run. A durable function
  is code that calls steps, waits for signals and sleeps; a replay rebuilds
  its state from the record. Both are runs with the same states, the same
  reads, the same commands and the same limits. A graph can run a durable
  function as a node, and a durable function can run a graph as a child.
  Nesting goes both ways, to depth 32. `check` refuses a run that waits for
  a run of the same definition in a cycle.
- **Three execution modes.** `Execution.SHARED` with an `async` body is an
  async seat of a shared child process. `Execution.SHARED` with a blocking
  body is a thread seat. `Execution.ISOLATED` is a child process of its own.
  All three clients run all three modes. In TypeScript a worker-thread seat
  runs a `"SHARED_THREAD"` task body in a `worker_threads` worker on Node or
  a `Worker` on Bun; a TypeScript workflow wake-up on `"SHARED_THREAD"` is
  refused (`EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`). A shared child that dies without a known culprit has
  each attempt that ran in it run again alone in an isolated child.
- **Outcomes are facts.** A write gives one of three facts: it happened
  (`Sent`, `Started`, `Signaled`, `Rerun`), it did not happen and nothing
  will be written (`NotSent`), or it may have happened because the reply was
  lost (`MaybeSent`). A `Maybe...` outcome is repaired, never repeated
  blind. A reason has a closed code and a `retry` value that says what must
  change before a second try can work. A keyed call that lost its reply is
  the same call again (`SAME_CALL_AGAIN`); an unkeyed one is repaired only
  by a repeat with the same run id (`ONLY_AS_REPEAT`).
- **Declared errors.** A task declares its expected failures as error types
  with a code (Python `horsies.Error` with `code=`, TypeScript
  `defineError`, Rust `#[derive(HorsiesError)]`). A task body returns
  `Ok(value)` or `Err(declared_error)`. A body that never looks at a failed
  outcome of a call ends as failed; `ignore(outcome)` is the one deliberate
  discard.
- **One registry.** `Definitions` lists every task, workflow and code
  schedule. The same `Definitions` value builds the sender and the worker.
  `horsies check` validates it with no database; `horsies check --live`
  adds the checks against the database (for example
  `SYNCHRONOUS_REPLICATION_OFF`).
- **The test runtime.** `TestRuntime` runs tasks, graphs and durable
  functions in the test process, on a real PostgreSQL test database, with a
  clock that the test moves. It runs retries, timers, signals, child runs,
  lost workers and lost replies without a worker process.

### Breaking changes and their migration

- **A new schema; no upgrade from 0.8.** Every 0.9.0 object lives in the
  PostgreSQL schema `horsies`. The core installs it into an empty database or
  an empty schema, and refuses a target that holds horsies objects of
  another build. There is no migration of 0.8 data. Migration: provision a
  new database, let the 0.8 runs end or cancel them, then start the 0.9.0
  workers on the new database.
- **Results instead of raises, in every client.** A call returns an
  outcome. It does not raise for an expected failure, so a `try` around a
  horsies call catches nothing. Only a defect of the program raises
  `HorsiesDefect`, with subject and cause. Migration:
  replace each `try` or `.catch` around a horsies call with a match on the
  outcome (`Sent`, `NotSent`, `MaybeSent`, `Ok`, `Err`). The TypeScript lint
  rule `horsies/no-dropped-result` and the Python and Rust type checkers
  flag a dropped outcome.
- **One registry and `create`.** The app is built from `Definitions` with
  `AsyncHorsies.create`, `Horsies.create` (Python), `Horsies.create`
  (TypeScript) or `Client::create` (Rust). `create` does no I/O. It checks
  the settings and the definitions and gives `Ok(app)` or
  `Err(InvalidConfig)` with every problem at once. A refusal that a 0.8
  deployment met at the first call or at worker start now comes at
  `create`. Migration: list every task, workflow and schedule in
  `Definitions`, build the app with `create`, and handle `InvalidConfig`.
  A definition that another one uses (a step, a child, an end hook, a
  schedule target) must be listed.
- **TypeScript: `h.date()` is removed; new value kinds.** `h.instant()`
  replaces it and reads and writes an `Instant` with microseconds
  (`Instant.fromDate(date)`, `instant.toDate()`). The stored form is
  `YYYY-MM-DDTHH:MM:SS[.ffffff]Z`. New kinds: `h.int64()` (`bigint`),
  `h.plainDate()`, `h.plainTime()`, `h.plainDateTime()`, `h.bytes()`
  (`Uint8Array`, base64), `h.uuid()`, `h.decimal()` (the exact text),
  `h.json()`, `h.map(value)` (a `ReadonlyMap`, entry order kept) and
  `h.intEnumOf([...])`. Migration: replace `h.date()` with `h.instant()` and
  convert at the boundary with `Instant.fromDate` and `toDate()`. A
  `Date` is not accepted by `h.instant()`.
- **Stored values are read strictly, in every client.** `h.int()` refuses
  `7.0` and `1e2` (the core refuses a float for an integer). A repeated key
  in stored JSON is refused when the value is read; before, the last one
  won. A value that does not fit its declared type is refused at the call
  (`INPUT_REFUSED`, `VALUE_DOES_NOT_FIT`). A task whose stored input cannot
  be read ends with `STORED_INPUT_UNREADABLE`. Migration: send the exact
  type that the task declares. Add a field to a stored type with a default
  (Python, Rust) or with `h.optional` (TypeScript). Never rename a stored
  field, a task name, a signal name or a declared error code.
- **TypeScript: `"SHARED_THREAD"` runs on a worker thread.** A `"SHARED_THREAD"`
  task body runs in a worker thread of a shared child process (`worker_threads`
  on Node, `Worker` on Bun). It takes no `cancelGrace` or `onStopRequest`: a
  thread cannot be cancelled. A workflow with `"SHARED_THREAD"` is refused
  (`EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`). Migration: a body that blocks
  the event loop can use `"SHARED_THREAD"` for a shared seat, or `"ISOLATED"`
  for a child process of its own.
- **Exit codes of `horsies worker`.** The exit code names the cause. The
  list of causes is `WorkerExitCode`: 0 stopped
  after a signal or a drain request, 1 configuration or definition check
  failed, 2 no worker profile configured, 3 incompatible schema,
  registration or permissions, 4 database unreachable at startup, 5 the
  worker stopped itself before its lease expired. The TypeScript command
  exits 0 stopped, 2 configuration missing, 3 deployment, 4 transient and 1
  for any other refusal. Migration: a supervisor that restarts on every
  non-zero code should treat 2 and 3 as "do not restart until the
  configuration or the schema changes".
- **Python and TypeScript: a child process re-runs the command line of its
  worker.** A worker child starts with the same interpreter, runtime flags, script and
  arguments as the worker, plus the child marker. `serve()` refuses an entry
  that cannot be re-run (`WORKER_ENTRY_NOT_RERUNNABLE`), for example
  `python -c`, a script from standard input or an interactive interpreter.
  Migration: start the worker from a script file, a module or the
  `horsies worker` command.
- **Names.** Task, graph and durable-function definitions use the
  decorators and builders of the new model (`@horsies.task`,
  `@horsies.graph`, `@horsies.durable_function` in Python; `defineTask`,
  `defineError` and the `h` schemas in TypeScript; the `Task`,
  `DurableFunction` and `Graph` traits in Rust). The 0.8 workflow specs and
  read errors are replaced by graphs and outcomes. Migration: the
  docs have the pages of the three clients, and each client ships agent
  skill files with a working example for every call.

### Added

- **Caller transactions.** `app.transaction(connection)` joins a send,
  a start, a signal and the other writes to the transaction that the caller
  owns on the horsies database. The writes take effect with the caller's
  commit (`SentOnCommit`) or not at all (`NotSent` with
  `CallerTransactionFailed`). A caller transaction gives no `Maybe...`
  outcome.
- **The outbox for a separate application database.** `AppDatabase(name,
  url=..., relay_wake=...)` names a database that is not the horsies
  database. A caller transaction on it writes one outbox row, and a worker
  relays the row in order after the commit. `relay_wake` is required:
  `listen_on_database_url()`, `listen_on_session_url(url)` or `poll(every)`
  with `every` at least 100 ms. A worker refuses to start with a LISTEN on a
  URL that goes through a transaction pooler.
- **Durable functions.** Steps, child runs, parallel steps, signals with
  replies, sleep (`ctx.sleep(until)` holds no worker seat), published
  values, versions and patches, end hooks and crash points. A durable
  function and a graph share the commands: start, wait, cancel, rerun,
  signal and keyed send.
- **Keyed sends and starts.** A send or a start with a key gives one run for
  the key. A second call with the same key gives the same run.
- **Run limits.** `RunLimit(name, initial_max_open=, when_full=WAIT|REFUSE,
  place_reuse_delay=)` limits the open runs of a key. A run that waits for a
  place is visible in the reads and the feed.
- **Monitoring and operations.** Reads of one run and its attempts, run
  lists, the event feed, queue and limit control, worker health, quarantine
  of a workflow run that cannot go on, the web UI (`app.ops.web_ui(...)`,
  mountable, with `allow_commands=False` for a read-only UI), Prometheus
  metrics, OTLP traces and JSON logs.
- **`value_codec`.** A `ValueCodec` with `encode` and `decode` encrypts or
  compresses stored values. A value whose key was destroyed reads as
  `ValueErased`.
- **Commands of the TypeScript and Python packages.** `horsies --version`,
  `horsies skills install --target DIR [--force]` (copies the agent skill
  folder to `DIR/horsies/`) and `horsies get-docs [--output DIR] [--ref
  main]` (fetches the docs of the release). The TypeScript commands start no
  native addon.
- **Agent skill files for the three clients.** Each client ships the skill
  folder `horsies` with five files. The Python and TypeScript skill examples
  are type-checked and run on the test runtime by a test.
- **`horsies check` for each client.** Python and TypeScript read
  definitions from a module (`horsies check <module>`); Rust calls
  `horsies::check(&definitions)`. The check scans each durable body for
  calls that a replay cannot repeat.

### Fixed

- **A TypeScript child process keeps the runtime flags of the worker**
  (`execArgv`).
- **The TypeScript command `horsies worker <module>` starts its children.**
  A child finds the module of the command in the arguments that come before
  the child marker.
- **Stored JSON reads exactly.** The TypeScript reader no longer rounds an
  integer above 2^53, reads `7.0` as `7`, or moves integer-like object keys
  first; it follows the core.
- **A graph node input is written by the schema of the node** in the
  TypeScript client. Before, a static member that is an instant or a
  `bigint` was written without its schema.

## Unreleased

- **Breaking: three span attributes are renamed, in every client.** The span
  attributes `horsies.workflow.id`, `horsies.workflow.node` and
  `horsies.workflow.root_id` are now `horsies.run.id`, `horsies.run.node` and
  `horsies.run.root_id` in the Python, Rust and TypeScript clients.
  `horsies.workflow.name` is unchanged. A trace query or a dashboard that
  filters on an old name must use the new name. During a rolling deploy, one
  trace can hold both names until every process runs this build.

- **The texts of a stored exception record are cut, in every client.** The
  `type`, `module`, `message` and `repr` of a stored exception record are at
  most `MAX_EXCEPTION_TEXT_BYTES` (16 KiB) of UTF-8 and the `traceback` at most
  `MAX_TRACEBACK_BYTES` (64 KiB). The Python client had no cut. The Rust and
  TypeScript clients had the same two sizes, private to each client; all three
  now take them from the core. One mark rule: a cut text is cut at a
  character boundary, and the kept text and `EXCEPTION_CUT_MARK` (`[cut]`)
  together are at most the bound. The mark follows a kept head and precedes a
  kept tail. The Python client keeps the tail of a traceback, which holds the
  final exception and the newest frames; the Rust and TypeScript clients keep
  the head, which prints the newest frame first. The cut applies in the Python
  child and wherever a `TaskError` with a live exception is serialized, to the
  exception text and the type name in the message and in
  `data.exception_type` of an unhandled exception, and to the function name in
  that message. A text that was whole is unchanged. New public names, in the
  `horsies-core` crate (`core::task`): `MAX_EXCEPTION_TEXT_BYTES`,
  `MAX_TRACEBACK_BYTES`, `EXCEPTION_CUT_MARK` and `MIN_STORED_SIZE` (2 MiB,
  the least bound of a stored result envelope: it holds the largest error
  envelope that the library writes from a cut exception record; an error
  text with a validation summary is not cut yet). The Python and
  TypeScript clients render these constants into internal modules
  (`horsies._catalog.exception_bounds`, `_catalog/codec_bounds.ts`) that are
  not part of their public API.

- **An error above the result bound keeps its code.** An error envelope above
  the frame body bound is stored as `WORKER_SERIALIZATION_ERROR` as before, and
  its `data` now has `refused_outcome` (`"value"` or `"error"`) and, for
  `"error"`, `refused_error_code`, the stored code of the refused error. The
  over-bound error of an ok value has `refused_outcome` = `"value"`. The
  retry rule reads the stored code, so a run with this error is not retried
  for the refused code. In the Python client, the attempt span of a run whose
  envelope is above the bound now ends with the stored code,
  `WORKER_SERIALIZATION_ERROR`; before, it ended with the outcome of the
  refused envelope (a success for a value, the error code for an error). New
  public names, in the `horsies-core` crate (`core::task`):
  `REFUSED_OUTCOME_KEY`, `REFUSED_ERROR_CODE_KEY`, `REFUSED_OUTCOME_VALUE`,
  `REFUSED_OUTCOME_ERROR`, `RefusedOutcome` and the second argument of
  `result_over_bound_envelope_text`. The Python bridge function
  `horsies._core.error_over_bound_envelope_text` is internal.

- **Web UI: run states and task origin.** The run list filter and the run views
  use the run states `ACTIVE`, `PAUSED`, `BLOCKED`,
  `RUNNING_IF_NOT_COMPLETE_ACTIONS`, `COMPLETED`, `FAILED`, `CANCELLED` and
  `EXPIRED`; `ACTIVE` takes the place of `PENDING` and `RUNNING` for a run. The
  task views read the field `task_origin` in place of `is_workflow_task`.

- **Breaking: the TypeScript run states `PENDING` and `RUNNING` are
  `ACTIVE`.** `WorkflowStatus` and `WORKFLOW_STATUSES` lose `PENDING` and
  `RUNNING` and gain `ACTIVE`. `handle.status()` follows. An exhaustive
  `switch` on `WorkflowStatus` needs the new arm.

- **Breaking: a task row stores its origin in place of a boolean
  (migration 1037).** The column `is_workflow_task` of `horsies_tasks` and
  `horsies_task_history` is `task_origin`, a text: `PLAIN` (was false) or
  `GRAPH_NODE` (was true); the CHECK of the live table also admits
  `RUN_ACTION`, `RUN_REACTION`, `DURABLE_TURN` and `QUEUED_STEP`, and the
  CHECK of the history table admits the same values except `DURABLE_TURN`.
  The column `workflow_id` of `horsies_task_history` is `run_id`. New
  columns of `horsies_tasks`: `run_id` (the run of a task of these four
  origins, with a foreign key to `horsies_runs` that refuses the delete of
  a run that a live task names), and the pair `schedule_name` and
  `scheduled_for` (both set or both NULL). `input` is NULL exactly on a
  `DURABLE_TURN` row. The send fingerprint is set exactly on a `PLAIN` row,
  and a history row keeps a rerun input only on `PLAIN` and `RUN_REACTION`
  (the core writes no `RUN_REACTION` row yet). The terminalization
  kinds `PAUSE_ABANDON_WORKFLOW`, `WORKFLOW_CANCEL_CLAIM`,
  `WORKFLOW_CANCEL_CLAIM_BATCH` and `WORKFLOW_CANCEL_WORKFLOW` are
  `PAUSE_ABANDON_SWEEP`, `RUN_CANCEL_CLAIM`, `RUN_CANCEL_CLAIM_BATCH` and
  `RUN_CANCEL_SWEEP`, in every history row and every `TASK_MOVED` event;
  the history kind CHECK also admits `RUN_CANCEL_RUNNING`. The answer
  `WORKFLOW_TASK` of a refused rerun or cancel is `NOT_A_PLAIN_TASK`, also
  in every stored rerun answer. Client names: Python
  `NotEligibleReason.NOT_A_PLAIN_TASK`, `GuardKind.NOT_A_PLAIN_TASK`, the
  four `TerminalizationKind` members, and `task_origin` (`'PLAIN'` or
  `'GRAPH_NODE'`) on `TaskSummary`, `TaskDetail` and `ClaimedRowRecord` in
  place of `is_workflow_task`; Rust `horsies_core::TaskOrigin` (`Plain`,
  `GraphNode`), `UnknownTaskOrigin`, `NotEligibleReason::NotAPlainTask`,
  `GuardKind::NotAPlainTask` and the four `TerminalizationKind` variants;
  TypeScript `TaskOrigin`, `taskOrigin` on the task summary and detail in
  place of `isWorkflowTask`, and `"NOT_A_PLAIN_TASK"` in
  `RerunNotEligibleReason`. The monitoring routes answer `task_origin` in
  place of `is_workflow_task`. The migration is `Exclusive`: it rewrites
  `horsies_tasks` and every history leaf under an ACCESS EXCLUSIVE lock,
  and it runs in the advance to release line 3, with migrations 1035 and
  1036. In the same pass it writes the new text of each of the 14 renamed
  built-in codes stored in the task tables: the code objects of a live
  task input and of a history result, each `retry_for` element of the live
  task options and of a stored rerun input, the code of each attempt row
  and of each attempt in a history attempt archive, and the history
  `error_code`. A digest of a rewritten value is the digest of the new
  value, and a phase-2 pending record that named a rewritten history
  result takes its new digest; a digest that did not match its value
  stays as it was. A stored value that holds an old code in a form that no
  writer writes stops the migration (SQLSTATE 22000) with the task and the
  place. After the codes, the same pass writes the new stored keys of a
  live task input and of a history result (the engine keys of a graph node
  task input and the keys in them, the keys of a child failure, and the
  keys and values of the error data of an engine code), with the digests as
  for the codes. So a graph node task that 0.8.2 enqueued is read with its
  context by a worker of this build. Before the first write, a value that
  must change and is not in the compact form that horsies writes stops the
  migration (SQLSTATE 22000) with each place and its row count; after the
  rewrite, an old engine key that the rewrite leaves stops it (SQLSTATE
  22000) with the task and the place. A rerun of a history row of origin
  `RUN_ACTION`, `RUN_REACTION` or `QUEUED_STEP` answers not eligible with
  `NOT_A_PLAIN_TASK`, as a `GRAPH_NODE` row does. **Breaking:**
  the error code of the two orphan cancels
  (`CANCEL_ORPHAN`, `CANCEL_ORPHAN_SWEEP`) is `RUN_CHECK_FAILED` (was
  `WORKFLOW_CHECK_FAILED`), in new rows and in the history rows of these
  two kinds; the same text on another kind is a custom code and stays.

- **Breaking: the keys that the engine writes into stored values take run
  names, and the advance to release line 3 rewrites them (Python, Rust,
  TypeScript).** The engine keys of a graph node task input:
  `__h_workflow_ctx__` is `__h_graph_context__` and `__h_workflow_meta__`
  is `__h_graph_meta__`; in their values `workflow_id` is `run_id` and
  `task_index` is `node_index`. The keys of a child failure
  (`CHILD_RUN_FAILED`): `sub_workflow_id` is `child_run_id` and
  `sub_workflow_summary` is `child_run_summary`. In the error data that the
  engine writes (`RUN_OUTPUT_SKIPPED`, `RESULT_DESERIALIZATION_ERROR` of a
  child result, `CHILD_GRAPH_DEPTH_LIMIT_REACHED`, `RUN_ENQUEUE_FAILED`,
  `WORKER_SERIALIZATION_ERROR` of a child start,
  `RUN_RECOVERY_LIMIT_REACHED`, `RUN_START_INCOMPLETE`), `workflow_id` is
  `run_id`, `task_index` is `node_index` and `output_task_index` is
  `output_node_index`. The `policy` of a `RUN_EXPIRED` error is
  `paused_run_cancel_after`. The recovery cases
  `ready_subworkflow_not_started` and `terminal_workflow_running` are
  `ready_child_graph_not_started` and `all_nodes_terminal_run_active`, in
  the `case` of a `RUN_RECOVERY_LIMIT_REACHED` error and in the stored
  recovery failures. These do not change: the Python fields
  `SubWorkflowFailure.sub_workflow_id` and `sub_workflow_summary`, the
  `workflow_context` member that a task reads (`workflow_id`,
  `task_index`), the config field `paused_workflow_cancel_after`, and the
  message texts. A user key that starts with `__h_` stays refused. Upgrade:
  the run-table migration writes the new keys and values of a run result, a
  run error, a node result and a phase-2 quarantine record (with the
  digests, as for the codes), and the new case of each recovery failure. It
  changes a data key only in the data of a built-in code that the engine
  writes with that key, when the data has the members of the engine's
  form in their order; an `ok` value and the data of a custom code keep
  their keys. A user value under a built-in engine code, in the engine data
  form, takes the new keys too: the rewrite cannot tell it from engine
  data. A value that must change and is not in the compact form that
  horsies writes makes the migration roll back before it writes anything.
  Breaking: code that reads these keys or values from a stored value reads
  the new texts.

- **Breaking: 14 built-in error codes that name the workflow take new
  names, and the advance to release line 3 rewrites the stored codes
  (Python, Rust, TypeScript).** The new texts: `WORKFLOW_ENQUEUE_FAILED` is
  `RUN_ENQUEUE_FAILED`, `SUBWORKFLOW_LOAD_FAILED` is
  `CHILD_GRAPH_LOAD_FAILED`, `WORKFLOW_RECOVERY_LIMIT_REACHED` is
  `RUN_RECOVERY_LIMIT_REACHED`, `SUBWORKFLOW_DEPTH_LIMIT_REACHED` is
  `CHILD_GRAPH_DEPTH_LIMIT_REACHED`, `WORKFLOW_START_INCOMPLETE` is
  `RUN_START_INCOMPLETE`, `WORKFLOW_CONTEXT_MISSING_ID` is
  `GRAPH_CONTEXT_MISSING_ID`, `WORKFLOW_NOT_FOUND` (the retrieval code) is
  `RUN_NOT_FOUND`, `WORKFLOW_PAUSED` is `RUN_PAUSED`, `WORKFLOW_EXPIRED` is
  `RUN_EXPIRED`, `WORKFLOW_FAILED` is `RUN_FAILED`, `WORKFLOW_CANCELLED` is
  `RUN_CANCELLED`, `SUB_WORKFLOW_FAILED` is `CHILD_RUN_FAILED`,
  `WORKFLOW_SUCCESS_CASE_NOT_MET` is `RUN_SUCCESS_CASE_NOT_MET`, and
  `WORKFLOW_OUTPUT_SKIPPED` is `RUN_OUTPUT_SKIPPED`. The catalog members
  take the same names (Python and TypeScript `RUN_ENQUEUE_FAILED`, ...;
  Rust `RunEnqueueFailed`, ...). The Python exception
  `WorkflowContextMissingId` is `GraphContextMissingId`, and the Python
  read error `ReadWorkflowContextMissingId` is `ReadGraphContextMissingId`.
  The start-miss reasons of a paused, cancelled or expired run are
  `RUN_PAUSED`, `RUN_CANCELLED` and `RUN_EXPIRED`. The handle error code
  `WORKFLOW_NOT_FOUND` and the
  monitoring event kinds do not change. Upgrade: the run-table migration
  writes the new text of each stored built-in code of a run result, a run
  error, a node result, a node `retry_for` list and a phase-2 quarantine
  record, and the digests of the quarantine record and of the pending
  record that names it, in the same statements. Before any write,
  `horsies upgrade` reads the stored custom codes: a stored custom code
  whose text is one of the 14 new texts (an error code, an attempt code, a
  history code, a `retry_for` element), or an attempt archive of a version
  that the check does not read, ends the run with
  `CUSTOM_CODE_CHECK_REFUSED`, which names each code or archive
  version, its place and its row count; nothing is written. The migration
  runs the same check as its first step. A custom code written after the
  check of the command makes the migration refuse with SQLSTATE 23514, and
  the run ends `INSTALL_FAILED`: in the advance from line 2 the failure is
  recorded and the line stays `MIGRATING`; in the first upgrade of a 0.8.2
  database, migrations 1010 to 1029 stay applied. Change or remove the
  rows, then run `horsies upgrade` again. A keyed send,
  or a send with a given task id, sent before the upgrade with a
  `retry_for` that names one of the 14 codes, and sent again after it,
  answers `KEY_CONFLICT` or `PAYLOAD_MISMATCH`: its fingerprint holds the
  old text, and nothing runs twice. Breaking: code that matches an error
  code by its text, and a `retry_for` list, take the new texts.

- **Breaking: the SQL functions, their row type and the notify channels of
  workflows take run names (migration 1036).** Each function
  `horsies_workflow_<rest>` is `horsies_run_<rest>` (for example
  `horsies_run_start`, `horsies_run_pause`, `horsies_run_resume`,
  `horsies_run_cancel`). The other renamed functions:
  `horsies_finish_workflow_success` is
  `horsies_finish_graph_node_task_success`;
  `horsies_monitoring_workflow_run`, `horsies_monitoring_workflow_runs` and
  `horsies_monitoring_workflow_node` are `horsies_monitoring_run`,
  `horsies_monitoring_runs` and `horsies_monitoring_graph_node`;
  `horsies_notify_workflow_status_change` is
  `horsies_notify_run_status_change`;
  `horsies_abandon_nodes_of_paused_workflows` is
  `horsies_abandon_nodes_of_paused_runs`;
  `horsies_cancel_nodes_of_cancelled_workflow` is
  `horsies_cancel_nodes_of_cancelled_run`;
  `horsies_find_non_runnable_workflow_tasks` is
  `horsies_find_non_runnable_graph_node_tasks`;
  `horsies_node_downstream_subworkflow` is
  `horsies_node_downstream_child_graph`; `horsies_cancelled_runs` is
  `horsies_cancelled_claims` and `horsies_run_claim_states` is
  `horsies_claim_states` (their "run" is a claim of a task). The row type
  `horsies_workflow_step_row` is `horsies_run_advance_row`.
  `horsies_monitoring_workflow_names` keeps its name. The notify channels
  `workflow_done` and `horsies_workflow_status` are `horsies_run_done` and
  `horsies_run_status`: a `LISTEN` on an old channel gets no notification.
  The Rust constant `horsies_core::web::CHANNEL_TOPICS` names
  `horsies_run_status`. The lineage kind of a send that is not a rerun
  (`p_lineage_kind` of `horsies_enqueue_task`) is `ORIGINAL` in place of
  `FIRST_RUN`; the function refuses `FIRST_RUN` as an unknown lineage
  kind. The migration renames each function in place and creates again
  each function whose text names a renamed function, the type, a channel
  or the lineage kind. It runs in the advance to release line 3, with
  migration 1035; it reads and writes no table row.
- **Breaking: a run that is `PENDING` or `RUNNING` is now `ACTIVE`
  (Python, Rust, TypeScript).** A run has one state while it is in
  progress. The run state types hold `ACTIVE` in place of `PENDING` and
  `RUNNING`: Python `WorkflowStatus.ACTIVE`; Rust `WorkflowStatus::Active`
  (the core crate names the type `horsies_core::RunState`; the client
  crate keeps the name `WorkflowStatus`); TypeScript
  `WorkflowStatus.ACTIVE`. A handle status read, the status of a child
  summary and the monitoring run reads give `ACTIVE`. A pause goes from
  `ACTIVE` to `PAUSED`, and a resume from `PAUSED` to `ACTIVE`. The status
  filter of the run list read (`list_workflow_runs(status=...)` in Python,
  `WorkflowRunsQuery::with_status` in Rust, `WorkflowRunsQuery.status` in
  TypeScript) matches the stored state: a filter of `PENDING` or `RUNNING`
  now matches no run. Node and task states do not change. Upgrade: the
  migration that maps each stored `PENDING` and `RUNNING` run to `ACTIVE`
  runs in the advance to release line 3 (`horsies upgrade` with this
  build). Breaking: an exhaustive `match` or `switch` on the run state
  needs the `ACTIVE` arm in place of the two, and code that compares a
  run state with `PENDING` or `RUNNING` compares with `ACTIVE`.
  The run list status filter takes the run state type in Python
  (`WorkflowStatus`) and Rust (`RunState`; `WorkflowStatus` in the client
  crate), so a string cannot be passed. The web route `GET /api/workflows`
  refuses a `status` that is no run state with 400 `INVALID_INPUT` and the
  accepted values.
- **Core: a write owes its notices, and a drain sends them after the commit
  (migration 1034).** PostgreSQL holds one lock for the whole server from
  the `pg_notify` of a transaction to the end of its commit, and with a
  synchronous standby the commit ends after the round trip to the standby.
  Each send, task end, workflow advance, worker snapshot and cancel called
  `pg_notify` in its own transaction, so these commits of all databases of
  the server completed one at a time: with a round trip of `R` seconds, at
  most `1 / R` each second. Now a write calls the new SQL function
  `horsies_owe_notice`, which stores the notice in the new `UNLOGGED` table
  `horsies_notice_outbox` in the writing transaction. The new
  `horsies_send_owed_notices` (the drain) takes committed rows in a
  transaction of its own, deletes them, calls `pg_notify` for each, and
  commits with `synchronous_commit` off: it writes no WAL before its commit
  record and does not wait for the standby. Each horsies process drains
  when a write ends, at each turn of a worker's claim loop, when it reads
  the commit of a send in the caller's transaction, and at the close of a
  handle on which a write ended. A notice comes about one client round trip
  after the commit of its write. There is no order across tasks. The outbox
  holds at most 65,536 rows (read at each id that is a multiple of 1024).
  Above the bound a notice is not stored, the new `UNLOGGED` table
  `horsies_notice_overflow` records its channel, and the next drain sends a
  notice with an empty payload on that channel: every horsies listener reads
  it as a gap and reads its state again. A crash or a failover empties both
  tables, and each listener reads a gap at its reconnect. The eleven
  functions and triggers that called `pg_notify` are replaced in place with
  `horsies_owe_notice`, and no other change. The statements that only send a
  notice (a worker ping and its pong, the session check of a worker boot,
  the wake of a queue after a retry or a release, a phase-2 wake) set
  `synchronous_commit` off for their own transaction. Rust
  (`horsies-core`): `SendInStatement::answer` and `RerunInWrite::answer`
  give a `#[must_use]` `CallerCommit` for a queued send, and the new
  `PostgresBroker::watch_caller_commit` takes it, starts the watch of the
  caller's transaction, and gives the answer. The clients (Python, Rust,
  TypeScript) have no new name: a send or a rerun in the caller's
  transaction wakes the workers a few round trips after the commit, and the
  caller's transaction runs no `NOTIFY`. The role of a caller's connection
  that sends needs `SELECT` and `INSERT` on the two new tables and `USAGE` on
  the sequence `horsies_notice_outbox_id`. Migration 1034 runs in the
  advance to release line 3.
- **Core: a claimed task that no live worker can run waits for one for a
  grace (Python, Rust, TypeScript).** A claim selects rows by queue,
  execution class and due time, not by task name. Before, a worker that
  claimed a row of a task name that no live, not stopping worker registers
  (with its queue and class) ran it, and the row failed with
  `WORKER_RESOLUTION_ERROR`: when producers or schedules sent a new task
  name before the first worker of the new build was live, each such row
  failed. Now the row goes back to its queue with no attempt charged for
  the grace `RecoveryConfig.no_capable_worker_grace_ms` (0 to 86,400,000
  ms; default 900,000, 15 minutes), counted from its first such return; the
  start of the row ends its wait, so a retry gets a full grace. Each wait
  of the row is as long as the time that it waited so far, at least its
  reclaim delay of 1 to 2 s and at most 30 s, so a row is claimed and
  returned at most about 35 times in a 15-minute grace. After the grace the
  row fails with `WORKER_RESOLUTION_ERROR`, as before. `0` keeps the
  behaviour before this change. The release counts under the new reason
  `awaiting_capable_worker` of `horsies_task_claims_released_total`, and
  the `ClaimReleased` event has the reason `AWAITING_CAPABLE_WORKER`
  (event contract version 16). Rust: `NoCapableWorkerGraceMs` (a
  `BoundedU32`), `DEFAULT_NO_CAPABLE_WORKER_GRACE_MS`,
  `MAX_NO_CAPABLE_WORKER_GRACE_MS` and `OutOfBounds`. TypeScript:
  `recovery.noCapableWorkerGraceMs`. Migration 1033 adds the nullable
  column `horsies_tasks.no_capable_worker_since`, gives
  `horsies_release_unregistered_claims` the arguments
  `p_no_capable_worker_grace_ms` and `p_awaiting_delay_cap_ms`, the outcome
  `AWAITING_CAPABLE_WORKER` and the result column `awaiting_since`, and
  makes `horsies_start_attempt` clear the column; it runs in the advance to
  release line 3. Breaking: an exhaustive
  `match` or `switch` on `ReleaseReason` needs the new arm. Each worker
  logs one warning when a task name starts to wait, with the task name,
  the queue and the grace that is left, and no warning for the other rows
  or passes of the same wait. The worker that returns a row applies its own
  grace: in the deploy that needs the grace, the returning workers are the
  old workers, so their setting decides it, and a worker of a release
  before this change has no grace.

- **A step that starts many child workflows commits them in units (Python,
  Rust, TypeScript).** A step that promotes sub-workflow nodes started every
  owed child in its own transaction, under one deadline
  (`runner_heartbeat_interval_ms` on a worker, `pool_timeout_seconds` on a
  producer). When the child starts took longer than the deadline, the
  transaction was cut and rolled back at each try, and the workflow did not
  advance. A step that owed more than 10,000 child starts failed at each try
  too. Now one unit of work takes at most 32 child starts, and a child start
  after its first only while more than half of its deadline is left. The
  `SubWorkflowNode`s that a unit does not start go back to `READY` with no
  child in the same transaction, and the same call starts them in later
  units, each with its own deadline. After a crash, workflow recovery starts
  them; a paused workflow starts them at its resume. One child start (the
  build of the child and the insert of its child tree) must still fit in one
  deadline. A start, a resume or a worker's phase 2 returns after the last
  unit, so it takes longer for a large fan-out; workflow recovery and phase-2
  recovery start units after the commit for at most one deadline and leave
  the rest `READY` for the next pass. Migration 1032 adds the function
  `horsies_workflow_child_starts_defer`; it runs in the advance to release
  line 3.

- **Core: a history or heartbeat partition dropped outside the library is
  created again by the next coverage pass (migration 1030).** A leaf whose
  relation is gone while its catalog row records it as attached stopped
  coverage until an operator deleted the catalog row: from the next pass on,
  each terminal write of that class and day failed with `55H01`, the class
  gained no new partition, and a lost heartbeat partition stopped the
  heartbeat partitions after it (a worker start with no heartbeat partition
  for the present hour was refused). Now the coverage pass (worker start, reaper, schema install)
  creates the partition again when it is inside the coverage horizon: under
  the leaf lock and the lock of the class partition, the catalog row moves to
  the new table `horsies_task_history_leaf_losses` (one row per loss, with
  `found_at`), and the partition, its catalog row and its indexes are created
  in the same transaction; a history partition is analyzed and the readers
  are published. A lock that is not granted rolls back all of it. The rows
  that the dropped relation held are not recovered. The pass logs a warning
  for each such partition and names it under `recreated_lost_leaves` in the
  coverage health payload (`partition_coverage`) and in the Python records
  `CoverageEnsuredRecord` and `CoverageEnsureFailedRecord`; the created
  partition counts leave it out. `horsies_create_history_leaf` and
  `horsies_create_heartbeat_leaf` have the new outcome `RECREATED_AFTER_LOSS`.
  The library never deletes or changes a row of the loss table. Every other
  disagreement between the catalog and the database is still reported and
  left for an operator, also a lost partition whose index name another
  relation holds (`FOREIGN_INDEX`). A partition older than the horizon stays
  under `absent_leaves`. Migration 1030 is `Online` and is the first
  migration of release line 3: it runs in the advance to line 3, with
  migrations 1031 to 1037.
  Until that pass, the published readers refuse the dropped partition with
  the retryable `55H01`, and a worker that meets the refusal runs the pass
  early (migration 1031, next entry).

- **Core: a published history reader refuses a dropped partition with the
  retryable SQLSTATE `55H01`, and a worker that meets the refusal runs the
  coverage pass early (migration 1031).** Each published reader names each
  partition of its manifest. A partition dropped outside the library stays in
  the readers until the next publication. A probe of it failed with `42P01`,
  which every client reads as permanent: each terminal write of every class
  failed at the duplicate guard, and a repeat send, a send or a rerun in the
  caller's transaction, a cancel, and the result and detail reads of an id
  that the live table does not hold failed too, until the next coverage pass
  (up to `partition_maintenance_interval_seconds`, 900 s by default). Now the
  partition probes of each reader run in one block that turns
  `undefined_table` into `55H01` (history leaf missing). The message names the
  reader; the DETAIL names the partition. The live probe and the read of the
  clock exceptions stay outside the block, so a `42P01` there keeps its
  meaning. The reader stamp carries renderer version 3. The migration
  publishes the readers in its transaction and is `Online`.
  A worker sends an end write that `55H01` refused again within its span: a
  held end within `min(RB, F)`. An end that the worker does not hold
  (`database_outage_tolerance` `None`) is sent again within its one span
  (`min(I, F)`) for this refusal only; a send that was not sent or whose
  outcome is unknown is never sent again. The refusal starts an early
  coverage pass on that worker, outside the reaper gate. Each reaper pass
  reads `horsies_history_readers_current()` first: readers that are not
  current run the coverage pass in that reaper pass, before its recovery
  steps. A worker runs at most one early pass per spacing. The spacing starts
  at 5 s. It doubles after a pass that does not end `Ensured`, and after a
  pass that another refusal follows within the spacing. It stops at
  `partition_maintenance_interval_seconds`, and goes back to 5 s only after
  one spacing with no refusal. With N workers, up to N reaper reads per check
  interval and up to N early passes per spacing run; the per-leaf locks of
  the pass serialize the repairs.
  `retryable` is true for these refusals in Python, Rust and TypeScript (a
  repeat send, a cancel, the command result reads, the result and detail
  reads, a rerun). A send or a rerun in the caller's transaction that meets
  `55H01` is a statement failure (not `HORSIES_SCHEMA_MISSING`) with the retry
  rule `WHEN_CAUSE_CLEARS`: roll back, and send again in a new transaction
  after the next coverage pass. The monitoring API answers 503 in place of
  500. Migration 1031 runs in the advance to release line 3.

- **Python, Rust and TypeScript: a lab bench measures the end path of a
  returned result.** `tools/end-path-bench/` runs the worker of each client in
  Docker, with a memory cap on each container, and measures the end of large
  results: kills by the worker, the gap of the event loop, the longest slice,
  the lateness of the deadline of the other runs of the child, and the RSS
  growth of the child. It writes one table per pass rule. The TypeScript
  `SHARED_ASYNC` docs now state the time of one read of the keys of a large
  record.

- **A worker that stops while its reaper holds the cluster-wide reaper gate
  holds the gate for a bounded time (Python, Rust, TypeScript).** The gate
  transaction sets `idle_in_transaction_session_timeout` to the idle bound `T`
  for itself only, and the reaper sends `SELECT 1` on it every 5 s while its
  pass runs. A worker process that stops (SIGSTOP, a stopped container) sends
  nothing, so the server ends its gate session after `T`, and the next reaper
  interval of another worker takes the gate. Before, the gate stayed held
  until the process ended, and no reaper of the cluster ran a recovery step.
  `T` is `5 s + 2 × min(D, 5 s) + U + 5 s + 1 s`: `D` is the runner heartbeat
  interval, and `U` is the longest unit of a pass (the longest of a partition
  leaf creation of `D + 10 s` and a leaf detach statement of 15 s). `T` is 28 s
  for `D` = 1 s and 151 s for `D` = 120 s. With the default configuration `T`
  is 61 s, and recovery resumes within `T` plus one check interval, 91 s. The
  class coverage read and the client family read of the reaper now run within
  `D`, as its other statements, and not within `pool_timeout_seconds`. On a
  pool with no worker loops (`horsies-core` used directly), `D` is
  `pool_timeout_seconds`; when that gives a `T` above the largest
  `idle_in_transaction_session_timeout` that the server accepts, the reaper
  passes of that worker run with no gate, with one WARN. A pass runs a unit of
  work only when the bound of the unit ends before the lease of the gate; a
  failed keep-alive, or a lease that ends with no reply, stops the pass before
  its next unit (best effort: each recovery statement still judges its rows
  under its own locks). New counters: `horsies.recovery.gate.lost` (a pass
  lost its gate; one WARN), and `horsies.recovery.gate.busy_past_bound` (a run
  of intervals in which another session held the gate past `T` plus one check
  interval; one INFO, and one INFO when the gate is free again). A pass that
  holds the gate past that bound logs one WARN from its own worker, with the
  step it is in. The gate serializes the passes of a cluster; it does not give
  one pass per interval.

- **Python, Rust and TypeScript: the deadline of an `ISOLATED` task stops at
  the return of the body.** The child now sends a new frame, `isolated_end_path`
  (protocol version 10), at the latch of the end path, before the encode of the
  result starts. The worker then holds no deadline for the run: a result that
  the body returned before `timeout_ms` is kept, and the encode does not count
  toward `timeout_ms`. While the end path works, the child reports its work
  count at most once per second. The worker kills the child, and the run ends
  as `TASK_TIMEOUT`, when the count does not grow for one `SHARED_BACKSTOP_MARGIN`
  (10 s), counted from the latest report or from the deadline when that is
  later. An operator cancel or a lost claim during the end path still ends the
  run as cancelled. A child that sends no such frame keeps the earlier rule: the
  deadline applies. The stored result bytes do not change. A child and a worker
  of different builds are a protocol mismatch, as for each earlier version. New
  public names: `IsolatedEndPathFrame`, `ChildFrame::IsolatedEndPath`, the wire
  kind `isolated_end_path`, and, in Python, `EndPathReport`, `NoEndPathReport`,
  `IsolatedEndPath` and the `end_report` argument of `RunCancel`.

- **TypeScript shared thread: a seat sends its result to the main thread as
  moved buffers, after the core's latch.** A seat isolate posted the whole
  stored text of a result as one string. The main thread received it with a
  structured clone that Node runs before any JavaScript and that no loop mark
  covers, and then copied it into the core. Now the seat asks the main thread
  for the core's latch (`bodyReturned`) and waits for the answer before it
  encodes. When a stop came first (`alreadyStopped`), the seat drops the value
  and encodes nothing. After `latched`, the seat walks the result in slices and
  sends the text as `ArrayBuffer` pieces of at most 1 MiB in the transfer list
  of the post, so no buffer is copied and no string of the result is cloned. At
  most 2 pieces are in transit for each seat: the seat waits for an
  acknowledgement before it sends the next. The main thread appends one piece
  to the core for each turn of its loop, as a `Uint8Array` that the new addon
  call `appendResultBytes` copies into the result blocks before it returns: the
  main thread decodes nothing, and the core checks the UTF-8 of the whole text
  at the settle (the addon takes a piece that ends inside a multi-byte character; a seat never cuts one). The seat posts its work at most twice
  per second, which keeps the end path of a long unit alive in the parent, and
  it ends the walk when a stop (an operator cancel or a lost claim) reaches it.
  The deadline does not stop an end path after the latch. The result message
  `value` of a seat is replaced by `blocks`, sent after the last acknowledgement.
  A blocking run of the TypeScript bridge (a `SHARED_THREAD` run) answers
  `bodyReturned` and `endPathWork` on its seat thread of the core. A latch
  that answers `latched` opens the result blocks of the run, as for an async
  run, and `appendResultPiece` and `appendResultBytes` append to them. New
  public names: in the addon, `appendResultBytes` and `ResultBytesAppend`; in
  the seat protocol, the messages `latch`, `piece`, `work`,
  `latchAnswer`, `pieceAck` and `workAck`, and the constants
  `END_PIECES_IN_FLIGHT`, `END_PROGRESS_INTERVAL_MS` and
  `END_WORK_POSTS_PER_INTERVAL`.

- **Python: the over-bound error of a result is written by the core.** A
  Python task whose result passed `MAX_BODY_BYTES` stored the message
  `result of task <name> is <size> bytes, above the 1073741823 byte bound` and
  the error data `task_name` and `result_bytes`, built by the Python child.
  Now the core writes the error: `WORKER_SERIALIZATION_ERROR` with the message
  `the result is above the 1073741780 byte bound` and the error data
  `task_name` and `result_bytes_above`, the text that the Rust and TypeScript
  clients store. The error data of Python no longer holds `result_bytes`. New
  public name: `horsies_core::core::task::result_over_bound_envelope_text`.

- **Rust and TypeScript: the text of a result goes into result blocks in the
  core, and the core writes the over-bound error.** A task body gave the core
  its result as one `Vec<u8>`. Now `RawTaskResult` is an enum: `Ok` holds the
  text in `ResultBlocks` (an append-only sequence of blocks of 1 MiB),
  `OverBound` holds `ResultOverBound` (the text passed the bound of its
  blocks), and `Err` holds the task error. The bound of the value text of a
  result is `MAX_RESULT_VALUE_BYTES`: `MAX_BODY_BYTES` less the 43 bytes of
  the ok result envelope, 1,073,741,780 bytes. The core checks the length of
  a value text against this bound before it reads a byte of it, so the bound
  of the blocks of a client does not change the outcome. A value text above
  the bound ends the task with `WORKER_SERIALIZATION_ERROR`, the message
  `the result is above the 1073741780 byte bound`, and the error data
  `task_name` and `result_bytes_above` (the value of
  `MAX_RESULT_VALUE_BYTES`). The core builds this error; no client builds
  its text. The data of this error holds only `task_name` and
  `result_bytes_above`. What holds on each path:
  - Rust: the encode writes into the blocks as it runs, so no buffer
    doubles. The peak memory of a plain 64 MiB `String` is its text plus one
    block.
  - TypeScript, a task in a `SHARED_ASYNC` or `ISOLATED` child: the text of
    each slice of the encode goes into the blocks in pieces of at most 1 MiB.
    The addon transcodes each piece into a Rust string, and copies its bytes
    into the blocks. A value with a read-back (a `conversion`, a `checked`
    rule, a `lazy` kind, an object with a default) is written, parsed and
    compared in pieces too. No step joins the text into one JavaScript
    string, so the JavaScript string limit (V8: 2^29 - 24 UTF-16 code units)
    does not change the outcome.
  - TypeScript, `implementation.run`: the same walk in pieces, with the
    pieces kept in JavaScript under `MAX_RESULT_VALUE_BYTES`. A value text
    above the bound ends with the core's error. Its message and its data
    keys come from the core through the generated catalog.
  - TypeScript, a run of a blocking body of the core (a `SHARED_THREAD`
    task in a seat isolate, and a blocking run on the main thread of a
    child): the same walk in slices. A seat isolate sends the pieces to the
    main thread as `ArrayBuffer` pieces of at most 1 MiB, by transfer, and
    the main thread copies their bytes into the blocks with
    `appendResultBytes`. A blocking run on the main thread appends its
    pieces with `appendResultPiece`, as an async run does. No step joins the
    text into one JavaScript string.

  New public names: `ResultBlocks`, `ResultOverBound`, the variants of
  `RawTaskResult`, `MAX_RESULT_VALUE_BYTES`, `RESULT_OVER_BOUND_TASK_NAME_KEY`,
  `RESULT_OVER_BOUND_BYTES_KEY`, `result_over_bound_message`, and, in the
  TypeScript addon, `appendResultPiece`, `settleBodyBlocks` and
  `ResultAppend`. The answer `latched` of `bodyReturned` opens the result
  blocks of the run. A piece of `appendResultPiece` or `appendResultBytes`
  for a run whose latch has not answered `latched` is `notLatched`, a piece
  of a run that settled is `unknownRun`, and the core keeps neither.

- **Rust: a plain result is encoded once, and each pass of the end path
  counts its work and reads the stop.** The output types `bool`, the integer
  types up to 64 bits, `f32`, `f64`, `String`, `()`, `serde_json::Value`,
  and `Option`, `Vec`, `Box` and `BTreeMap<String, _>` of these are encoded in
  one pass, with the rules of a stored value (at most 200 levels, no engine
  key; bytes count one level, as in the text) checked while the value is
  written. They are not decoded and not
  encoded a second time. Any other output type, such as a struct of your own,
  keeps the read-back: the encode, the rule check, the decode and a second
  encode compared byte for byte with the first, in that order. The rule check
  and the decode read the text in blocks of at most 64 KiB, and the second
  encode compares each byte as it is written. Each write and each block adds
  its bytes to the work count of the run and reads the run's stop, so an
  operator cancel or a lost claim ends the end path at its next write or
  block, and the parent keeps a run whose count grows. When the latch finds
  that a stop came first, the body's value is not encoded. A result above
  `MAX_RESULT_VALUE_BYTES` ends the encode at the bound. New public names:
  `check_json_reader_with`, `ReaderCheckError`, `to_json_writer_strict`,
  `to_json_writer_user_value`, `UserValueEncodeError`, `ValueRuleRefused`.

- **Rust: the strict encode writes the numbers of `serde_json` with
  `arbitrary_precision` as the other clients write them.** The strict encode (`to_json_bytes_strict`, `to_json_writer_strict`
  and `to_json_writer_user_value`) is the one encode of task inputs, task
  results, workflow node values and the end path. When `serde_json` runs with `arbitrary_precision` (any crate
  of the build can turn it on), the encode now does this for each number of a
  `serde_json::Value`: a float is written as every other float (`1e-05`, not
  the text `0.00001`; `100000.0`, not `1E5`). An integer that 64 bits hold is
  written as an integer, and `-0` is `0`. A longer integer keeps its digits.
  An integer of more than 4300 digits, a float that is not finite (`1e400`),
  and text that is not a JSON number are refused at the encode. Before, the
  encode wrote the text of each number as it was, so the stored bytes of an
  app with the flag on change. The result of a Rust task that is refused
  this way ends `WORKER_SERIALIZATION_ERROR`, with a message that names the
  reason (`a number is refused: ...`) and no digit of the number. Without the
  flag, no stored byte changes. The encode finds out at run time how
  `serde_json` writes a number, so the same code gives the right bytes in
  both builds.

- **Rust: the end path of a run has one decision point and reports its
  progress.** When a body returns, the child latches the run in one atomic
  step. If the body returned first, the deadline no longer applies to the
  run, and an operator cancel or a lost claim still stops the end path at its
  next block. If the deadline, an operator cancel or a lost claim came first,
  the end path does not encode and sends no progress. While the end path
  works, the child sends at most one `end_progress` frame per second for each
  run, only with a larger work count than the frame before. The frame writer
  keeps a body lane, a control lane and a progress slot behind one lock: a
  progress entry replaces the entry of its run, never waits, and never
  follows a later frame of its run. New public names: `enter_end_path`,
  `end_path_step`, `EndPathEntry`, `EndPathStep`, `EndPathRefused`.

- **Rust and TypeScript: a result above the frame body bound ends
  `WORKER_SERIALIZATION_ERROR`.** A result above `MAX_BODY_BYTES` (1 GiB
  less one byte) ended as a worker failure. Now a result whose value text is
  above `MAX_RESULT_VALUE_BYTES` (`MAX_BODY_BYTES` less the 43 bytes of the
  ok result envelope) ends the task with `WORKER_SERIALIZATION_ERROR`, and
  its error data holds `task_name` and `result_bytes_above`, the bound that
  the value text is above. The value is a lower bound of the size of the
  result, not its size. A value text above the bound is refused by its
  length before it is read.

- **Rust: the encode of a returned result no longer holds a runtime thread
  of a shared async child.** After an async body returned, the child
  encoded the value, read it back, and wrapped it in the result envelope on
  a runtime worker thread. For a large result that work held the thread: the
  poll watch could report it as `TASK_BLOCKED_LOOP`, and the timers and
  deadlines of the other runs on that thread waited for it. Now the encode
  of `async_task_fn!` and `#[horsies::task]` bodies, and the envelope of
  the result, run under `block_in_place` on a multi-thread runtime: the
  worker hands its other tasks to another thread, and the poll watch does
  not time the poll in which the result is encoded. The rest of that poll
  is timed again. A body that is polled on a current-thread runtime (a unit
  test) runs the encode in place. Blocking bodies are unchanged: they run
  on a thread of their own. The result envelope is no longer built as one
  text: the frame carries the bytes that the body returned as one block,
  between the envelope prefix and suffix, and the frame writer writes the
  blocks in order with no copy of the result. The stored text and the
  deadline rule are unchanged: the deadline still covers the encode.

- **Python: a shared child encodes the result of a run in slices, after its
  body returned.** A shared async child encoded a returned result in one
  step on its event loop, and a shared thread child on its seat thread, so a
  large result delayed the deadline and the report of every other run in the
  child. The walk of the result now runs in slices of at most 10,000 value
  credits and 1 MiB of text. A value that goes to pydantic costs 50 credits.
  The loop turns between two slices (the seat thread gives the GIL to the
  other threads), so a neighbour deadline is late by one slice, one call of a
  validator or serializer of the result type, or the read of the entries of
  one dict or record. A list that changes its length during the walk ends
  the run with `WORKER_SERIALIZATION_ERROR`. The deadline of a run covers its
  task up to its return: when the body returns before any stop, a latch
  answers `Latched`, the deadline no longer applies, and the encode keeps the
  result. An operator cancel or a lost claim still stops the encode at its
  next slice. When a stop came first, the latch answers `AlreadyStopped`, and
  the result is not encoded. A shared thread child reports `cancel_fired`
  after the encode stopped. While the encode works, the child sends
  `end_progress` at most once per second, and only with a larger count of
  work. The writer thread keeps one progress entry for each run and writes
  the control frames (`deadline_fired`, `cancel_fired`, `second_cancel`,
  `run_stuck`) and the progress entries before the next result frame, so a
  frame of a large result delays a control frame by one frame at most.

- **Python: a task result is encoded in one pass in the core.** The
  worker walks the returned value by a plan that it builds once from the
  declared ok type, and writes the JSON text of the result in one step. The
  text is byte for byte the text of the earlier path, and a value that the
  earlier path refuses is refused with the same error class and code. The
  text of the refusal names the first position that fails, for example
  `$[2].c`. A type with no plan uses the earlier path. A refusal of the walk
  is the answer: the walk does not run the earlier path again, so the task
  code of a value runs once. The output stays in blocks of at most 1 MiB,
  and the frame writer writes the blocks in order with `writev`, with no
  join. A result that passes `MAX_BODY_BYTES` stops the walk early and ends
  with `WORKER_SERIALIZATION_ERROR`; the error data holds
  `result_bytes_above`, the bound that the result is above. The walk reads
  each dict and each record whole before it writes, so a task that changes
  its own result while it is encoded cannot make the walk write a key twice.

- **Python: the end of a shared async task no longer counts toward the
  loop block limit, and the writer thread writes a result frame without
  the GIL.** The watchdog of a shared async child charged the time that
  horsies spends on a returned result (the validation read-back, the scans
  of the dump, `to_json` and the JSON text) to the task, so a large result
  could end the child as `TASK_BLOCKED_LOOP`. Now that time is excluded, and
  the time of a validator or serializer of the result type, which is task
  code, still counts. `blocked_ms` is the time charged to task code. The
  child writes a result frame from the text that the frame holds, with the
  GIL released and with no copy of an ASCII result text in Python or in the core. The
  loop watchdog keeps the run mark of a sampled task, not the task, so a
  result is freed once its frame is written (#2868). The encode runs in
  slices (the entry above).

- **Breaking: the Python codec refuses six more values and types at the
  boundary (Python).** Each refusal replaces a result that was wrong, or
  that depended on the value and not on the type.
  - A dataclass field with `init=False` and a default is refused at
    registration, as an argument type and as a return type. The write carries
    the field, and the read builds the dataclass without it, so a reader got
    the default. A field with `init=False` and no default, set in
    `__post_init__`, is not written and stays accepted.
  - A dataclass or model value whose read-back differs from the written value
    in any field is refused with `FieldsLost`, and the text names the class
    and the field. The comparison reaches every field of every record, models
    included, through nesting. It finds a changed class, a `bool` that becomes
    an `int`, a tuple that becomes a list, and a field that the reader does
    not set. This covers a `__post_init__` or a `model_post_init` that changes
    a field. A validator that gives the same value when it runs again, such as
    lowercasing or stripping, still passes.
    A value of a model that the declared type reads as another model class is
    refused, also at the top of the value. A `Decimal` NaN compares equal to
    the same NaN, and a signalling NaN gives a result and not an arithmetic
    error.
  - A model or dataclass config with `ser_json_temporal='seconds'` or
    `ser_json_temporal='milliseconds'` is refused at registration when the
    type holds a `datetime`, `date` or `time` that the setting reaches, and the
    text names the setting. These settings write a number, and the strict read
    refuses a number there, so every return of the type failed. A nested model
    keeps its own config; a nested plain dataclass takes the config of its
    parent. A config with the setting and no such field registers.
  - A `computed_field` of a model or of a pydantic dataclass is checked at
    registration like a field. A computed field that returns `bytes` is
    refused, where before the result depended on whether the bytes were
    UTF-8. A computed field typed `JsonValue` goes through the `JsonValue`
    check at a send or a return.
    A model or pydantic dataclass with `defer_build=True`, and a computed
    field on a `functools.cached_property`, are checked the same way. A
    property whose type cannot hold a `JsonValue` runs once at a send or a
    return, not twice.
  - The `JsonValue` check at a send or a return reads every dataclass field
    that the wire carries. A field with a leading `_` was skipped, so `bytes`,
    `Decimal` and `tuple` passed in it. They are refused now, as in any other
    field.
  - A read-back refusal of an invalid JSON text names the parse error, for
    example `number out of range` for an `int` of 4,301 digits. The text
    `nested deeper than 200 levels` appears only for a value nested deeper
    than 200 levels.
  - The adapter cache keeps the order of the members of a union, so `A | B`
    and `B | A` have separate adapters. No registered task reached this
    path.

- **TypeScript: the encode of a returned result no longer counts toward
  the block limit of a shared async child.** After a body returned, the
  child encoded the value, read it back, and copied its text into the core
  on the JavaScript thread. For a large result the loop did not turn for
  that time, and the loop watch could report it as `TASK_BLOCKED_LOOP`
  (`NEIGHBOUR_BLOCKED_LOOP` for the other runs of the child) and the worker
  killed the child. Now the child marks the encode, the read-back and the
  copy of the text as end-path work, and the watch leaves its time out of
  the block. A `conversion`, a `checked` rule or a default function of the
  result kind runs inside that work and stays counted, also when it calls
  the codec itself. The same holds for the copy of a result that a
  `SHARED_THREAD` seat sent to the main thread. The receive of that
  message (the structured clone, which Node runs before any JavaScript)
  is not marked and still counts. A turn of the loop while
  such a mark is open, and a mark that is not paired, end the child as a
  defect of the package. The loop still does not turn while the encode
  runs, the stored text and the deadline rule are unchanged, and the
  deadline still covers the encode.

- **TypeScript: a shared async child writes a returned result in slices and
  turns the event loop between them.** The encode, the read-back and the copy
  of a result ran in one synchronous step that the loop could not interrupt.
  Now the child asks the core whether the body returned first (`bodyReturned`).
  If a deadline, an operator cancel or a lost claim came first, the child does
  not walk the result. Otherwise it writes the result in slices of at most
  10,000 values (an array, a record and an object count as one value each,
  each declared member of an object counts as one value present or absent, and
  a value that needs a read-back counts as 50), or 1 MiB of text for a long
  string, and the loop turns once after each slice. Each slice
  is one end-path mark, closed before the loop turns, and one `endPathWork`
  call that adds the slice's work to the run's count and returns an operator
  cancel or a lost claim: the walk stops at the next slice. A deadline after
  the return keeps the result. The read-back runs per unit instead of over the
  whole result, and it is skipped for the kinds that the writer already
  writes in their stored form (null, boolean, string, int, and a nullable,
  array, record or object of them). A `conversion`, a `checked` rule and an
  object with a default stay read back. An optional member that the value
  leaves out adds no work. A result whose value text passes
  `MAX_RESULT_VALUE_BYTES` ends the task with `WORKER_SERIALIZATION_ERROR`,
  with the data `task_name` and `result_bytes_above`, and a list that changes
  length during the walk ends it with `WORKER_SERIALIZATION_ERROR` too. The
  text of the result and the stored forms are unchanged. The child sends the
  text of the result to the result blocks of the core in pieces of at most
  1 MiB, and never joins it. New public names: `bodyReturned`,
  `endPathWork`, `BodyReturnedRecord`, `EndPathStepRecord`.

- **Core: the worker protocol version is 9; a child reports the progress of
  the end path of a run, and the worker holds a due backstop for the frames
  that the child is writing.** The new child frame `end_progress` names the
  run and a count of the work of its end path (`work`, at most
  `16 x (MAX_BODY_BYTES + 1)`). A run that has reported it is in the stop
  report `EndPathReported`: its deadline no longer applies, and its first
  backstop is due no earlier than the end-path window after each report (an
  async run: the cancel grace and 10 s; a thread run: 10 s). A count that is
  not larger than the last one is a protocol violation. The inbox keeps one
  `end_progress` frame for each run and merges a new one into it, so the
  mailbox bound is 5 frames for each seat and 2 for the child. A run in its
  end path whose own backstop kills the child ends `TASK_TIMEOUT` and is
  retried isolated; the cancel of an operator or of a lost claim moves the
  first backstop to the same window. A backstop that comes due while a frame
  of the child is in reception waits for that frame and one second after it
  (the wait ends when no byte arrives for 10 s). A worker and a child of
  different protocol versions refuse each other. The child side that sends
  `end_progress` is not part of this change.

- **Breaking: `RELEASE_LINE_ADVANCED` is removed; every call gives
  `RELEASE_LINE_NEWER` or `RELEASE_LINE_SUPERSEDED` (Python, Rust,
  TypeScript).** A send, a workflow start, a send in the caller's
  transaction and a rerun in it gave one code, `RELEASE_LINE_ADVANCED`, for
  two states; the schema install call already gave two. Now every call
  gives the same two codes, and neither is retryable for this build:
  `RELEASE_LINE_NEWER` (the database is at a release line above the line of
  this build; the error carries `stored`, the stored line, and `own_line`)
  and `RELEASE_LINE_SUPERSEDED` (an advance away from the line of this
  build is migrating; the error carries `own_line` and `to_line`, the
  target line, and has no `stored`; run a build of the target line).
  `RELEASE_LINE_NOT_YET_ADVANCED` is unchanged. The resend methods refuse
  both new codes. Python classes: `TaskSendReleaseLineNewer` and
  `TaskSendReleaseLineSuperseded`, `TaskSendInReleaseLineNewer` and
  `TaskSendInReleaseLineSuperseded`, `RerunInReleaseLineNewer` and
  `RerunInReleaseLineSuperseded`, `WorkflowStartReleaseLineNewer` and
  `WorkflowStartReleaseLineSuperseded`, `DatabaseReleaseLineNewer` and
  `DatabaseReleaseLineSuperseded`; the `...ReleaseLineAdvanced` classes
  are removed. Rust variants `ReleaseLineNewer` and `ReleaseLineSuperseded`
  on `TaskSendError`, `TaskSendInError`, `RerunInError`,
  `WorkflowStartError` and `DatabaseOperationError`. TypeScript error kinds
  `releaseLineNewer` and `releaseLineSuperseded`. In the core crate
  (`horsies-core`), the variant `ReleaseLineAdvanced` of `BrokerError`,
  `RerunError`, `ScheduleFireError` and `CallerStatementFailure` is split
  the same way: `ReleaseLineNewer` carries `stored` (the stored stage) and
  `own_line`, and `ReleaseLineSuperseded` carries `own_line` and `to_line`;
  the field `past` is removed. Breaking: an exhaustive `match` or `switch`
  on these types needs the new arms.

- **Breaking: the lease of a child that holds a run is the run lease
  (Python, Rust, TypeScript).** The names change: `ClaimLease` is
  `RunLease`; the exit code constant `CLAIM_LEASE_ENDED_EXIT_CODE` is
  `RUN_LEASE_ENDED_EXIT_CODE` (the value stays 83); the field and the
  parent frame tag `claim_lease` of the child frames are `run_lease`; the
  worker protocol version is 8; the crash reason of exit code 83 reads
  `exit code 83 (the run lease ended)` (core constant
  `RUN_LEASE_ENDED_TEXT`). A worker and a child of different protocol
  versions refuse each other. The setting `claim_lease_ms` is unchanged:
  it sets the claim lease of a claimed row that has not started, a
  different lease from the run lease of a child.
- **Core: a pooled connection that carried more than 8 MiB is closed when
  it goes back to its pool.** The database driver keeps the buffers of a
  connection at their largest size until the connection closes: after a
  statement of `S` bytes, the connection kept about `2 x S` until
  `pool_recycle` (1800 s by default), also when the statement committed and
  no result was held. Now a connection on which one statement sent more than
  8 MiB of parameters (the bytes that the driver encodes for the values), or
  read a row of more than 8 MiB, leaves its pool when its checkout ends: the
  pool takes it out, ends its client and its driver task at once, and a later
  checkout opens a new connection. A row read before an error counts. Inside
  a transaction, every later statement and the commit or rollback run as
  before; the connection leaves when its checkout ends. A payload of exactly
  8 MiB, and a result of many rows of at most 8 MiB each, keep the
  connection; such a connection keeps up to 2 x 8 MiB until it closes. A
  connection that a failure discards, or whose statement was dropped before
  its end, now also leaves its pool at once with its buffers; before, it
  waited in the pool until a checkout replaced it. The finalize batcher caps
  a batched plain-success write by the bytes that its statement encodes (the
  results with the ids and the framing of each row), not by the sum of the
  results, so a batch of several rows never encodes more than 8 MiB and
  keeps its connection: 63 results of 128 KiB, or 7 of 1 MiB, share one
  statement, where 64 and 8 did before. New worker counter
  `horsies.db.pool.oversized_evictions`, read at each worker snapshot: the
  connections that the worker parent's pools closed for their size. A
  connection that a failure discards is not counted. The pools of producers,
  of task children and of the runner heartbeat close such connections the
  same way, and no metric counts them.
- **Core: the read of a reported result holds at most two copies of the
  result at one time.** The worker writes the stored envelope of a success
  value into a buffer of its exact length, drops the envelope that the child
  reported, and then makes the shared copy that the end keeps. The strict
  JSON check no longer copies the string values of a text; it keeps only the
  text of the object keys. Before, the check copied each string value into a
  buffer that grew while it was read, the envelope buffer grew to about two
  times the result while the value was written, and the shared copy was made
  while the reported envelope was still in memory: the read of a result of
  `S` bytes held up to `4 x S`, now `2 x S`. The stored bytes do not change.

- **Core: a held end sends again inside the last seconds of its span.** A held end is sent again within its end-write span. Before, the wait after a failed send was the backoff (up to 5 s) capped at the time left in the span: with a backoff at or above the time left, the end slept to the span end and gave up with no further send, even when the database returned during that sleep. Now, with at least 1 s left after a failed send, the wait is at most half of the time left, so a send follows inside the span. With less than 1 s left the end still waits to the span end, and a confirmation of the liveness lock after a loss still wakes it. A database that never answers gets at most 5 sends in the last 10 s, each with a statement deadline inside the span. Waits while 10 s or more of the span is left are unchanged.

- **Core: the waits between the sends of a held end start again after the
  liveness lock is confirmed after a loss.** A held end is sent again within
  its end-write span. The wait between two sends starts at 0.5 s and doubles
  up to 5 s. Before, the count of failed sends of the outage carried over
  past the confirmation of the liveness lock after the loss: a send that
  failed after the database answered again (for example, a batch statement
  cancelled at its deadline, `runner_heartbeat_interval_ms`, on a database
  host short of CPU) waited 5 s, and no later confirmation cut that wait.
  With a span of 21 s, an outage of 15 s, the confirmation at 15.5 s and the
  first send after it cancelled at 16.5 s, the wait passed the span end: the
  end ended `EndWriteSpanEnded`, and recovery recorded the attempt
  `WORKER_CRASHED`. Now each confirmation of the liveness lock after a loss
  starts the waits again: the wait after the next failed send of each held
  end is 0.5 s, and it doubles from there. This holds for an end that the
  confirmation woke in its wait and for an end that was in a send at the
  confirmation. An end listens for the confirmation from before it reads
  the record of the last one, so a confirmation that lands just before a
  wait starts wakes that wait. In the example, the next send starts at
  17 s. With no confirmation during the sends of an end, the waits are
  unchanged. The deadline of each send is unchanged.
- **Release line: a recorded failed migration of an advance is its own
  refusal, `RELEASE_LINE_MIGRATION_FAILED` (core, Python, Rust, TypeScript).
  Breaking: a match over these errors has one more class.** While the stored
  line is `MIGRATING` and records an advance migration that the server
  refused with a permanent SQLSTATE, a process was refused as
  `RELEASE_LINE_NOT_YET_ADVANCED` (retryable; a worker start exits 1). That
  code tells the operator to run `horsies upgrade`, which meets the same
  failure again. Now the refusal names the record: the lines of the advance
  (`from_line`, `to_line`), the line of the build (`own_line`), the
  migration (`version`), its SQLSTATE (`sqlstate`; a `SqlStateCode` in
  Rust), its text (`failure`) and the time of the record (`failed_at`, UTC,
  as text). It is not retryable, and the resend methods refuse it. Fix the
  cause that it names, then run `horsies upgrade` with a build of `to_line`:
  its settle clears the record. These paths read the record: the check at
  the first operation (the schema install, a producer, a worker start), the
  install under the install lock, the finish of an abandoned advance by a
  worker, the take of the liveness lock at a worker start, and the write
  fence (`55H02`) of a send, a workflow start and a schedule fire. A read
  of the record that fails keeps `RELEASE_LINE_NOT_YET_ADVANCED`. A worker start ends with the
  boot cause `RELEASE_LINE_MIGRATION_FAILED`, exit 1. A schedule fire stays
  due and logs the refusal. The `result` label of the send metric has the
  new value `RELEASE_LINE_MIGRATION_FAILED`. New classes:
  `DatabaseReleaseLineMigrationFailed`, `TaskSendReleaseLineMigrationFailed`
  and `WorkflowStartReleaseLineMigrationFailed` (Python and TypeScript; the
  TypeScript `kind` is `releaseLineMigrationFailed`), the Rust variants
  `ReleaseLineMigrationFailed` of `DatabaseOperationError`, `TaskSendError`
  and `WorkflowStartError` with their codes, and
  `WorkerBootCause::ReleaseLineMigrationFailed`; in the core,
  `BrokerError::ReleaseLineMigrationFailed` and the struct
  `ReleaseLineMigrationFailed`. A send or a rerun in the caller's
  transaction that the write fence refuses as not yet advanced, while an
  advance from a line below this build's line migrates, returns the record
  in the same statement and the same snapshot as the stage: `horsies_send_in`,
  `horsies_rerun_in_read`, `horsies_rerun_in` and `horsies_rerun_in_refusal`
  have the four new columns `migration_failed_at`, `migration_failed_version`,
  `migration_failed_sqlstate` and `migration_failure`. The call reads
  nothing more, opens no second connection and takes no second lock, and
  gives `RELEASE_LINE_MIGRATION_FAILED`; the statement wrote nothing, and
  the transaction stays usable. New classes: `TaskSendInReleaseLineMigrationFailed`
  and `RerunInReleaseLineMigrationFailed` (Python), the TypeScript kind
  `releaseLineMigrationFailed` of the send-in and rerun-in errors, and the
  Rust variants `ReleaseLineMigrationFailed` of `TaskSendInError` and
  `RerunInError`, with the code `RELEASE_LINE_MIGRATION_FAILED` in
  `TaskSendInErrorCode` and `RerunInErrorCode`. The line watch of a running
  worker that reads its line as not yet advanced reads the record too: the
  worker drains and fails with the new cause `RELEASE_LINE_MIGRATION_FAILED`
  (`WorkerFailCause::ReleaseLineMigrationFailed`), exit 1.

- **Release line: a refusal of a send or a rerun in the caller's
  transaction names the stage that the write fence answered from (core).**
  `horsies_send_in`, `horsies_rerun_in_read`, `horsies_rerun_in` and
  `horsies_rerun_in_refusal` read the stored line from the snapshot of the
  caller's transaction. In a `REPEATABLE READ` or `SERIALIZABLE`
  transaction whose snapshot is older than a transition, the refusal named
  the stage before the transition: for example the refusal of the fence
  for a migrating advance named the stage `ADVANCE_REQUESTED`. Now each
  function reads the stage from `horsies_release_line_fence_stage()`, whose
  body the transitions replace together with the body of the fence, under
  ACCESS EXCLUSIVE on `horsies_release_line`. The new internal function
  `horsies_release_line_fence_migrating(p_from_line, p_to_line)` builds both
  bodies for a migrating advance; `horsies_begin_line_migration` calls it.
  Migrations 1012, 1019, 1021 and 1024 change in place. A refusal of
  `RELEASE_LINE_NEWER` whose stage is not above the line of this build is
  refused as a row that does not fit the statement.
- **Observability: a run stopped for a lost claim has its own replace
  reason and span end (core, Python, Rust, TypeScript).** When a worker
  loses the claim of a running attempt, it stops the run. The replace of
  the child was counted as `killed_by_parent` (an isolated child killed at
  the end of the grace) or `at_deadline` (a thread child closed for the
  stop), and the attempt span ended as an operator cancel
  (`TASK_CANCELLED`). Now the replace reason is `claim_lost`, a new value
  of the `reason` label of the child replace metric, and the attempt span
  ends with ERROR and `error.type` = `CLAIM_LOST`. A run that reaches its
  deadline still records `at_deadline` and `TASK_TIMEOUT`. An operator
  cancel still records `killed_by_parent` and `TASK_CANCELLED`. The event
  contract version is 15: the `ReplaceReason` choice of the events has the
  new value `CLAIM_LOST`.
- **A first `horsies upgrade` from 0.8.x that stops after migration 1010 or
  1011 is completed by the next installing process (Python, Rust,
  TypeScript).** The first upgrade from a build before the release line
  runs each migration in its own transaction. A stop after migration 1010
  or 1011 committed left no release line table and a newest migration that
  no release applies. Every process of the new build read it as a schema of
  a build before the release line and was refused with
  `RELEASE_LINE_NOT_YET_ADVANCED`. The 0.8.x workers refuse the newer
  schema at their start. So no worker ran until `horsies upgrade` ran
  again. Now the next process whose schema mode installs
  (`MIGRATE_AND_VALIDATE` at its first operation, or the install call)
  completes the chain under the install lock and settles the line of its
  build. It runs the steps of the install of `horsies upgrade` on a
  database with no release line: the read of the stored line under the
  lock, the read of the live workers of a build before the release line,
  the pending migrations, and the settle in the transaction of the last
  migration. A live worker of a build before the release line refuses it
  with `RELEASE_LINE_NOT_YET_ADVANCED`, and nothing is written. A stop
  whose newest migration is 1009 or lower looks like a database of a
  release before the release line: it is still refused, and a rerun of
  `horsies upgrade` completes it. A process that does not install is
  refused as before.
- **A first install that stops before migration 1012 commits no longer needs
  `horsies upgrade` (Python, Rust, TypeScript).** A first install into an
  empty database ran each migration in its own transaction. A first install
  that stopped between migrations 1000 and 1012 (the process died, its
  connection was cut, or a statement failed) left the bookkeeping table
  `horsies_migrations` without the release line table. Every later process
  read it as a schema of a build before the release line and was refused
  with `RELEASE_LINE_NOT_YET_ADVANCED`, and only `horsies upgrade`
  completed it. Now the first transaction of a first install runs
  migrations 1000 through 1012, each with its bookkeeping row. A stop
  before that transaction commits leaves the database empty; a stop after
  it leaves the release line table with no row. In both cases the next
  process whose schema mode installs completes the install at its first
  operation. A database with the bookkeeping table and no release line
  table is a database of a build before the release line (or of a first
  upgrade from one that stopped), and it is refused as before, except a
  first upgrade that stopped after migration 1010 or 1011. An install
  into a database that holds migrations runs each pending migration in its
  own transaction, as before.
- **Core: `horsies upgrade` tries the step that writes `MIGRATING` again
  after a lock wait.** The step takes the lock on `horsies_release_line`
  after every open transaction of a producer that called the write fence.
  Its transaction waits for that lock at most `pool_timeout_seconds`
  (`lock_timeout`), and now has a deadline of that lock wait plus
  `pool_timeout_seconds`. The server ends the wait first (SQLSTATE
  `55P03`), the transaction rolls back on the holder session, which keeps
  the advance holder lock, and the run reads the drain again 5 s later and
  tries again, at most 3 tries; then it ends
  `LINE_TABLE_LOCK_WAIT_EXHAUSTED` and the request stays. Before, the
  deadline was the lock wait itself and started before `BEGIN`, so it
  ended first: the session was cancelled or its `ROLLBACK` was not sent,
  and the run ended `DATABASE_UNAVAILABLE` at its next read. The advance
  wait no longer ends the run during these tries (before, a run with no
  older worker seen ended `OLDER_LINE_WORKERS_LIVE` with no worker after
  its second try): the drain had ended. A `ROLLBACK` that fails after a
  lock wait still discards the holder session; the run then ends
  `DATABASE_UNAVAILABLE` at that step, with the failure of the
  `ROLLBACK`. The settle that runs alone takes the same deadline.

- **Python: an idle task child frees the last result it wrote and the last
  run frame it took, in the isolated, the shared async and the shared thread
  mode.** The writer thread of a shared child (async or thread) kept the last
  result frame that it wrote until the frame of the next result, and the
  loop of an isolated child kept the return of its last run until the next
  run, so an idle child held its last result in memory, at its full size.
  The serve loop of each mode, and the control thread that reads the parent
  frames, also kept the last run frame that they took until the next one.
  Each now drops the result after its write and the run frame after its run.

- **Core: a first operation that meets an install in progress waits for
  it.** A first install holds the install lock from migration 1000, which
  creates `horsies_migrations`, to the transaction of its last migration,
  which settles the release line. The release line check at the first
  operation reads the line before the install lock. A reading there that
  finds no settled line and refuses the process (the bookkeeping table and
  no release line table; or, for an `ObserveOnly` or `AssumeInitialized`
  handle, no settled line) no longer decides: the check reads the line again
  in one transaction that holds the install lock in share mode
  (`pg_try_advisory_xact_lock_shared`), and that reading decides. The check
  waits only while an install holds the lock. The pause between two tries
  backs off with jitter: its ceiling starts at 25 ms and doubles after each
  pause up to 250 ms, and each pause is drawn at random between half its
  ceiling (at least 25 ms) and its ceiling, so the tries of processes that
  start together spread apart. A handle that installs (`MigrateAndValidate`)
  waits at most `INSTALL_LOCK_WAIT` (300 s, the wait of an installer); a
  handle that does not install (`ObserveOnly`, `AssumeInitialized`) waits at
  most its `pool_timeout_seconds`. Then the check fails with
  `BrokerError::InstallLock` (`WaitBoundReached`, retryable). The lock lives
  in that transaction only, so the read works through a pooler in
  transaction mode and leaves no lock behind.
  - Admitted: an installing process in every order (before, one that read
    the catalog while another process ran its chain was refused with
    `RELEASE_LINE_NOT_YET_ADVANCED`); a process that does not install and
    reads while an install holds the lock (admitted when that install
    settles the line within its `pool_timeout_seconds`).
  - Still refused: a process that does not install and reads before any
    install holds the lock (an empty database or no settled line); and,
    when no install holds the lock, a schema before the release line (every
    process; `horsies upgrade` installs into it) and a line table with no
    row (a process that does not install).
  - A stored stage still refuses at once.
- **A workflow's recovery count resets after a pass that recovers it
  (Python, Rust, TypeScript).** A workflow fails with
  `WORKFLOW_RECOVERY_LIMIT_REACHED` after `workflow_recovery_failure_limit`
  reaper passes (default 25) in which its recovery raised a persistent
  error. The count had no reset: a workflow that raised in some passes, was
  repaired, and raised again much later reached the limit with fewer raises
  in a row. Now a reaper pass in which a repair of the workflow finished and
  no repair of it raised a persistent error deletes its count, so only
  raises in passes with no recovery between them reach the limit. A pass
  that does not select the workflow, or whose repairs of it raised only
  transient errors, keeps the count. A workflow that raises on every pass
  still reaches the limit, also when another of its nodes recovers in the
  same pass.
- **A slow claim statement no longer fails the worker liveness probe
  (Python, Rust, TypeScript).** `GET /livez` answered 503 when one claim
  pass took longer than 30 seconds. One statement of a pass on a slow
  database may run to its deadline, one runner heartbeat interval (default
  30 seconds), plus 10 seconds of cancel grace, and a pass runs up to five
  such steps. A liveness probe could then restart a worker whose loop was
  slow, not stuck, and kill its running tasks. Now the loop sets the deadline again before each database
  step of a pass (the claim, the workflow filter, the two returns of claims
  and the start check of a capped queue): the bound of the longest step of
  a pass plus 30 seconds. A step that has not ended by then still turns
  `/livez` to 503.
- **A schedule slot that the database refuses stays due until its third
  refused fire (Python, Rust, TypeScript; migration 1028).** When the
  database refused the fire of a schedule slot with a permanent error (for
  example a CHECK violation of the task row), the scheduler moved the
  schedule past the slot at the first refusal, and the slot was lost with no
  run recorded. Now the scheduler counts each refused fire of a slot in the
  state row of the schedule: migration 1028 adds the nullable columns
  `refused_slot_at` (the slot) and `refused_fires` (the count) to
  `horsies_schedule_state`. Every scheduler counts on the same row, and the
  count stays after a restart. The slot stays due and fires again at the
  next tick; at the third refused fire of the same slot the scheduler moves
  the row past the slot and records no run, as before. A count belongs to
  its slot: a refusal of a later slot starts again at 1. A refusal of the
  release line, and a failure whose cause may clear, are not counted and
  keep the schedule due.
- **A send in the caller's transaction after an installation reset sends
  once more on the new id (Python, Rust, TypeScript).** A process keeps the
  installation id that its app's handle read. After `horsies installation
  reset` (Rust: `<binary> installation reset`), the statement of each send
  in a caller's transaction found the new id, wrote nothing, and the send
  ended with `TransactionOnOtherDatabase` (retry `NEVER`) until the process
  restarted. Now, after such a statement, the handle reads its own id again.
  When the handle's database stores the id that the statement found, the
  handle keeps that id, and the send runs its statement once more, on the
  new id, in the same caller's transaction; the answer of that second
  statement is final. The send still ends with `TransactionOnOtherDatabase`
  when the handle's database stores another id (the transaction is on
  another database), or when a second reset came between the two
  statements. When the second read fails, the send ends with
  `HandleConnectFailed` (nothing written; the retry rule of its cause). The
  core adds `PostgresBroker::recheck_installation` and
  `InstallationRecheck`. The reset command now prints that a process keeps
  its id until a send in a caller's transaction finds the new id. A rerun in
  the caller's transaction does not read the id again: it uses the new id
  after a send of the same process found it, or after a restart.
- **Core: a command read that finds no answer and no task writes nothing
  (migration 1029).** Migration 1027 made each answer of
  `horsies_command_result` and `horsies_rerun_command_result` commit with a
  wait for synchronous replication, `NOT_RECORDED` included. That answer
  reports no commit, so it has nothing to wait for, yet each read of a
  command id that no source holds took a transaction id, wrote one WAL
  record and waited one round trip to the synchronous standby. Migration
  1029 calls `horsies_commit_waits_for_replication()` only in the answers
  that found a commit (`ANSWER` and `TASK`), after the read that found it.
  `NOT_RECORDED` takes no transaction id and writes no WAL. Both functions
  keep their arguments and results, and stay `VOLATILE`.
- **An older build of a release line is refused beside a newer migration of
  its line that is recorded as failed (Python, Rust, TypeScript).** The
  schema install admitted an older build beside the newer migrations of its
  line also when a bookkeeping row above the build's chain was recorded as
  failed (`success` false), while the build that ships that migration
  refuses the database. Now the install of the older build refuses it in
  the same way: `schema migration N is recorded as failed`
  (`MigrationIncomplete`), with the oldest failed version, and nothing
  changes. The schema probe of the web UI applies the same rule when its
  highest successful version is above the expected one, and answers
  `MISMATCH`. `OBSERVE_ONLY` and `ASSUME_INITIALIZED` read no bookkeeping
  row and do not change.
- **Core: the rows of a batch cancelled at its end-write deadline are sent
  alone afterwards.** The worker writes the plain successes of several tasks
  in one statement, up to 64 rows and 8 MiB of results. Each send of a task
  end has a deadline: `runner_heartbeat_interval_ms`, cut to the time left in
  the end-write span. When the worker cancels a statement of more than one
  row at that deadline (the server answers `57014` to the cancel request of
  the worker), it writes each row alone at once, as before. Now each later
  send of each of these rows within its end-write span is also a statement of
  that row alone. Before, a later send put the rows in one statement again,
  and on a database that needed more than the deadline to write that
  statement, every send of the end started with a statement that was
  cancelled. A refusal, a `57014` that the worker did not ask for (for
  example a role-level `statement_timeout`), a statement that was not sent,
  an unknown outcome, and a cancelled statement of one row keep the batching
  of their rows. Rows of other ends batch as before. The deadline is
  unchanged. The docs state the precondition of the end path:
  `runner_heartbeat_interval_ms` must be long enough for the database to
  write one task result at peak load; with a shorter interval, each send of a
  large result can be cancelled until the end-write span ends.

- **An older build of a release line starts beside the newer migrations of
  its line (Python, Rust, TypeScript).** A release that keeps the release
  line may add `Online` migrations. A process of an older build of the same
  line that started after them was refused by its schema install ("database
  schema version N is newer than this build supports (M)"); a worker exited
  with `SCHEMA_REFUSED` and code 1. In a rolling deploy, a pod of the old
  build that restarted before the rollout replaced it did not start. The web
  UI of the old build answered `MISMATCH` and refused its actions
  (`SCHEMA_INCOMPATIBLE`). Now a database whose stored release line is the
  line of the build and does not migrate (settled at it, or an advance from
  it requested), and whose migrations up to the newest version of the build
  are its own chain, admits the build in every schema mode. The install does
  not apply, change or check the newer migrations, and `horsies upgrade` of
  the old build on a settled line ends `ALREADY_SETTLED`. The web UI answers
  `MATCH`, with the newer stored version in `schema_version`, and serves its
  actions. During a drain the release line check still decides first: a
  producer of the old build starts, a worker exits 82. With no settled line,
  the newer migrations are refused as before; a database at another line,
  or with an advance that migrates, is refused at once by the release line
  check.
- **Core: an answer that reports an earlier commit commits with a wait for
  synchronous replication (migration 1027).** PostgreSQL waits for the
  synchronous standbys at a commit only when the transaction took a
  transaction id and wrote WAL. A write sent again after an unknown outcome
  that found its own earlier commit wrote no row, so its commit returned at
  once. With a synchronous standby whose round trip (2.5 s) is longer than
  the end-write deadline (1 s), the deadline cancel ended the commit wait of
  a task end (the server warns `canceling wait for synchronous replication`,
  and the core reads that reply as `OutcomeUnknown`), the next send answered
  `ALREADY_APPLIED` with no wait, and the worker recorded the end as written
  and dropped the held result: a failover to the standby lost that end. The
  new SQL function `horsies_commit_waits_for_replication()` writes one WAL
  record, a transactional logical decoding message with the prefix
  `horsies`, and each answer that reports an earlier commit and writes no
  row calls it: the miss classifier of the terminal writes (each answer for
  a task with no live row), the admin cancel, the workflow node finish with
  no phase-2 record, a repeated send (found in history or at the task row
  insert), the command reads `horsies_command_result` and
  `horsies_rerun_command_result` (now `VOLATILE`), the settle of the first
  release line, and the refusals of pause and resume. A schema install that
  finds the schema ready answers only after one such commit
  (`confirm_ready_install`), so a ready answer never rests on an install
  commit that is on the primary only. WAL is one sequence, so the wait of
  that commit covers the earlier commit. `pg_logical_emit_message` is
  granted to every role and needs no superuser and no `REPLICATION`; a
  server that revokes it is not supported. A logical decoding consumer that
  asks for messages receives one message per such answer.
  Deployment Topology states the bound: each statement deadline
  (`runner_heartbeat_interval_ms` for the end of a task) must be longer than
  the round trip of a commit to the standby, or the worker holds the end and
  sends it again until one send commits with the wait complete or the
  end-write span ends.
- **Core (Linux): every child process of a worker raises its own
  `oom_score_adj` to 1000 before its program runs, so an out-of-memory kill
  takes a child before the worker.** Each task child of each mode and
  client, the preload parent and the handler child write
  `/proc/self/oom_score_adj` in the forked process, before `exec`. A child
  that the preload parent forks inherits the value. The worker process keeps
  its own value. The kernel adds `oom_score_adj / 1000` of the usable memory
  to the memory use of each process when it picks a victim, so 1000 ranks
  every child above the worker, whatever their sizes; among the children,
  the largest still goes first. One out-of-memory event can kill a second
  process when the first victim leaves the process list of its cgroup before
  its memory is free; that second victim is another child, never the
  worker. A child whose write fails runs on with the value of the worker,
  and the worker logs the first such child once, as a warning that starts
  with `Child pid=`. Other platforms have no `oom_score_adj` and do not
  change. Deployment: give the worker a memory limit of its own; under
  systemd set `OOMPolicy=continue`; on Kubernetes nodes with cgroup v2 set
  `singleProcessOOMKill: true` in the kubelet configuration, else one kill
  ends every process of the container.
- **Core (Linux): the worker warns at start when its own `oom_score_adj`
  weakens the preference for its children.** The worker reads
  `/proc/self/oom_score_adj` once, and logs one warning that starts with
  `The worker has oom_score_adj` when the value is above 500: a child at 1000
  then outranks the worker by under half of the memory limit. A Kubernetes
  `Burstable` pod gets a value that nears 1000 (992 for a request of 512 MiB
  on a node with 64 GiB), a `BestEffort` pod gets 1000, and a `Guaranteed`
  pod gets -997. Set `requests.memory` equal to `limits.memory` for the
  worker pod. The worker logs a warning that starts with `The worker could
  not read its own oom_score_adj` when it cannot read the file. The docs
  state the `Guaranteed` QoS precondition, and that the beat writer thread
  protects the database heartbeat only: the claim-lease renewals of the
  children run on the worker runtime.

- **Core: a claim counts the children and seats that are taken on the
  worker, and never takes a task that a child of the worker runs or may
  still run (migration 1026).** A claim budget was taken by the count of the
  worker's RUNNING and live CLAIMED rows of its classes. When stale recovery
  or another worker moved the row of a run whose body still ran, that count
  dropped while the child or seat stayed busy: a worker with 2 `ISOLATED`
  slots running 2 recovered tasks claimed 2 more rows, which stayed CLAIMED
  with no free slot until their claim lease ended, while an idle worker had
  room for them. A budget is now taken by the greater of that count and the
  children or seats of the budget that are taken on the worker: a busy
  isolated child, a run on a seat of a shared child (closing or not), a task
  that waits for a child or a seat, a row that waits for the start check of
  its queue cap, and a child that left its slot with a task until its exit
  is seen. The worker is taken by the greater of its rows in flight and the
  sum. A claim pass also takes no row of a task that a child of the worker
  runs or may still run: during the grace of its stop, while the code that
  it left on its loop runs, and until the exit of a killed or lost child is
  seen. So the next attempt of a recovered task never starts on the worker
  that may still run the earlier one; another worker takes it.
  `horsies_claim` takes `p_local_taken` (one count per budget, integers of
  0 to 2147483647) and `p_live_task_ids` (at most 1287168 ids, the most
  seats of one worker profile); `horsies_claim_plan` and
  `horsies_claim_candidates` take `p_live_task_ids` and leave the ids out
  through one hashed lookup per statement. `ClaimPassRequest` of
  `horsies-core` gains the field `local_taken` (`LocalTaken`;
  `LocalTaken::none()` for a caller that runs no task), a breaking change
  for code that builds the request. The claim pass of the Python binding
  sends `LocalTaken::none()`.
- **Core: the runner heartbeats are written from a thread of their own
  (Python, Rust, TypeScript).** The heartbeat writer and the heartbeat
  connection run on an OS thread of their own, with a tokio runtime of
  their own. They ran as tasks on the runtime of the worker (two threads),
  with the claim loop, the reaper and the connection opens of the worker
  pool, so a stall of that runtime held the heartbeats too. No work on the
  runtime of the worker delays a heartbeat now. The renewal of the claim
  leases of the children stays on the runtime of the worker, which drives
  the sockets of the children. A CPU limit of the whole container still does:
  the section For CPU-Heavy Tasks of Heartbeats & Recovery gives the margin
  to add to `running_stale_threshold_ms`. The same page states the bound of
  one heartbeat attempt: one
  `runner_heartbeat_interval_ms` for its connect and its statement, then a
  cancel request (within 5 s) and 5 s for the reply. No config or API
  change.

- **One schema install call (Python, Rust, TypeScript). Breaking: the Rust
  database ping no longer installs the schema,
  `PostgresBroker.ensure_schema_initialized` is removed, and two new error
  variants widen the database error types.**
  `app.install_schema()` and `await app.install_schema_async()` (Python),
  `app.install_schema().await` and `app.blocking().install_schema()` (Rust),
  `await app.installSchema()` (TypeScript)
  run the schema step of the app's handle now: the step that the first send
  runs otherwise (the core call `CoreConnection::install_schema`). Call it
  once at process start, before the first send. In
  `MIGRATE_AND_VALIDATE` it reads the stored release line, applies the
  pending migrations of the build, settles the build's line on an empty
  database, records or checks the client family and runs the coverage pass,
  and answers `SchemaInstalled(version)` (Rust
  `SchemaInstall::Installed { version }`). In `OBSERVE_ONLY` and
  `ASSUME_INITIALIZED` it reads the release line only and answers
  `SchemaInstallNotRun()` (Rust `SchemaInstall::NotRun`). It never advances
  the release line. A success is kept for the handle; a failure is not. A
  refusal of the stored release line is its own failure class, not
  `SCHEMA_INIT_FAILED`: `RELEASE_LINE_NOT_YET_ADVANCED`
  (`DatabaseReleaseLineNotYetAdvanced`, retryable: run `horsies upgrade`
  with the build), the new `RELEASE_LINE_NEWER` (`DatabaseReleaseLineNewer`,
  with `stored` and `own_line`, not retryable) and the new
  `RELEASE_LINE_SUPERSEDED` (`DatabaseReleaseLineSuperseded`, with
  `own_line` and `to_line`, not retryable). Every other failure is
  `SCHEMA_INIT_FAILED`. Python: the failure union is
  `DatabaseSchemaInstallError`, the answer union `SchemaInstall`; the sync
  form answers `ASYNC_CONTEXT` on a thread that runs an event loop. Rust:
  the failure is `DatabaseOperationError`. TypeScript: the answer is
  `SchemaInstall` (`{ kind: "installed", version }` or
  `{ kind: "notRun" }`), the failure union `InstallSchemaError`
  (`releaseLineNotYetAdvanced`, `releaseLineNewer`, `releaseLineSuperseded`
  with `ownLine` and `toLine`, `schemaInitFailed`, and `seatRelayFull` in a
  `SHARED_THREAD` body, where the call goes through the seat relay).
  `horsies scheduler` installs in the core start of the scheduler
  (`SchedulerService::start_with_retries`, the same schema step), which
  retries a retryable failure.
  Breaking: Rust `Horsies::ping_database` connects and runs one `SELECT 1`,
  with no release line read and no schema statement; code that used it to
  install the schema calls `install_schema`. Python
  `PostgresBroker.ensure_schema_initialized` is removed, with no
  replacement on the broker: call `app.install_schema_async()`. Breaking:
  the new variants widen closed types, so an exhaustive `match` on them
  needs the new arms: in Python, `DatabaseErrorCode` (`RELEASE_LINE_NEWER`,
  `RELEASE_LINE_SUPERSEDED`) and the unions `DatabaseCoreError` and
  `DatabaseOperationError` (`DatabaseReleaseLineNewer`,
  `DatabaseReleaseLineSuperseded`); in Rust, `DatabaseErrorCode` and
  `DatabaseOperationError` (`ReleaseLineNewer`, `ReleaseLineSuperseded`);
  in TypeScript, `DatabaseErrorCode` (`RELEASE_LINE_NEWER`,
  `RELEASE_LINE_SUPERSEDED`).
  A send and a workflow start give the same two codes.

- **Breaking: a database failover heals itself (Python, Rust,
  TypeScript).** Breaking in each client: a URL with no
  `target_session_attrs` connects only to a server that takes writes; three
  SQLSTATEs become retryable, with the changes of behaviour below; a move
  into a detached history leaf answers `55H01`.
  - Breaking: `read_only_sql_transaction` (25006, a standby or a demoted
    primary during a failover), `idle_in_transaction_session_timeout`
    (25P03) and `io_error` (58030) are transient in every catalog, from one
    table in the core. Before, only the start of a claimed task read 25006
    as transient, and every other path read the three codes as permanent.
    - Breaking: `retryable` (Python, TypeScript) and `is_retryable()`
      (Rust) are true for them.
    - Breaking: the `retry` of a statement failure of a send or a rerun in
      the caller's transaction is `WHOLE_TRANSACTION` for them (it was
      `DRIVER_RULE`). After 25006, close that connection before the retry:
      the caller's pool keeps it, and the retry must reach the horsies
      primary. A transaction that the caller opened `READ ONLY`, or one on a
      replica, meets 25006 at every retry.
    - Breaking: the monitoring routes answer 503 for them (it was 500).
    - Breaking: a claim pass that meets one of them backs off; before, the
      worker stopped and exited.
    - The worker sends the end of a task again within its end-write span
      (before, the end stopped its sends), a schedule fire keeps the
      schedule due (before, it skipped its slot), workflow recovery does not
      count the failure, and the start of a claimed task is unconfirmed and
      not charged.
  - A pooled connection that answers 25006 is closed, not handed out again.
  - Breaking: a process that writes asks for `read-write` when its URL has
    no `target_session_attrs`: every app handle whatever its schema mode,
    every worker, scheduler and worker child, and `horsies upgrade`,
    `horsies installation reset` and `check --live`. The driver reads
    `SHOW transaction_read_only` once per new connection, refuses a standby
    or a primary whose transactions are read-only with a transient connect
    failure, and tries the next host of the URL. The `horsies web` and
    `horsies metrics` commands of the three clients connect to the first
    host that answers, as before, so a read replica still serves them. A
    value in the URL is kept; `target_session_attrs=any` connects to the
    first host that answers. A process that writes refuses
    `target_session_attrs=read-only` when it loads its URL, with a permanent
    error. Rust: `ConnectionSettings::target_session` returns the new
    `TargetSessionParameter` (`NotGiven` or `Given(TargetSession)`),
    `ConnectPlan::load` takes the new `ConnectPurpose` (`Writes` or
    `MonitoringReads`), `PoolProfile` has the new variant `Monitoring`, and
    `ConnectPlanError` has the new variant `ReadOnlyTargetForWrites`.
  - The probe of the worker liveness lock and the probe of the listener read
    whether the server of their session takes writes
    (`pg_is_in_recovery()` and `transaction_read_only`). A server that takes
    none is a lost session: the worker takes its lock again on a new
    connection, and the listener connects again (each subscriber reads a
    gap). The listener of `horsies web` follows its pools: only a standby
    makes it connect again.
  - Breaking: migration 1023: `horsies_require_history_leaf` refuses a move
    to history whose leaf is detached, or whose detach is pending, with
    `55H01` (history leaf missing, retryable) before the insert. Partition
    routing refused such a row with `23514` (permanent).
  - A refused login (`28000`, `28P01`) stays permanent: a process reads its
    password and TLS files once, at its start. A worker and a scheduler end,
    and their supervisor starts them again with the rotated secret; a
    producer in an application server returns the permanent error to its
    callers and runs on until its own restart.

- **Core: a worker start no longer gives up on a fault that can clear.**
  The 30 s limit of a start attempt now applies only to the checks that
  run no DDL: the client family read, and the release line read of a
  handle that installs no schema. The schema install has no limit of the
  start: each of its steps keeps its own (the install lock wait of 300 s,
  the lock wait of each migration, the deadline of each statement other
  than the migration text), and a migration or an index build runs as long
  as it needs. A concurrent index build also waits, with no limit, for
  every older transaction of other sessions. Before, a migration longer
  than 30 s was cut and tried again at each attempt. A stop request during
  a start attempt now ends the start at once. When the stop cuts a running
  schema change, the worker sends a cancel request (within 5 s), so the
  server ends the statement, rolls back the migration and releases the
  install lock; the next install replaces an index build that the stop
  cut. The message of `WorkerError::StartTimedOut` is now
  `a worker start check did not finish within ...` (before:
  `worker start attempt did not finish within ...`). A heartbeat
  partition whose lock another session holds at the start is tried again
  with the start backoff (the log line
  `Worker start waits for the heartbeat leaf ...`), and a database error
  while the start creates a heartbeat partition follows its own retry
  rule. Before, both refused the start as a config error (exit 1). Only a
  conflict between the partition catalog and the tables still refuses the
  start. A heartbeat partition that stays locked past the retry budget
  ends the start with the new `WorkerError::HeartbeatLeafBusy` (boot cause
  `DATABASE_UNAVAILABLE`). An install whose connection lost the install
  lock (`InstallLockFailure::OwnershipLost`) is now retryable, also for a
  send (`ENQUEUE_FAILED` with `retryable` true): each migration commits
  with its record, so the next install runs only what did not commit.

- **Core: a child whose connection pool setup fails, or that is not ready
  in time, takes only its slot down after the first start while another
  child of the same execution class serves (breaking).** Such a slot takes
  no task and boots again after the slot-down wait (1 s, doubling, at most
  60 s). The worker and its other slots go on, and these failures no
  longer count toward the three boot attempts. At the first start, and
  when only children of another execution class serve (their pool
  settings differ), both causes still count, and the third failure stops
  the worker as before. A down slot can now hold the causes
  `ChildPoolSetupFailed` and `NotReadyInTime`: `ClearableBootCause` gains
  both variants (Python: `ChildPoolSetupFailed()` and the new
  `NotReadyInTime()`, both exported from `horsies`; TypeScript:
  `{ kind: "childPoolSetupFailed" }` and `{ kind: "notReadyInTime" }`);
  the Python `ModelBootCause` gains `NotReadyInTime`; the `slots_down`
  column stores them as `child_pool_setup_failed` and `not_ready_in_time`;
  the `SlotDown` event carries them as `SlotDownCause` variants, and the
  event contract version is 14. A match on `ClearableBootCause`,
  `ModelBootCause` or `SlotDownCause` needs the new arms.

- **Scheduler: the start retries a database error that can clear
  (breaking for the core, Python and Rust APIs).** The scheduler command
  of the Python, Rust and TypeScript clients starts through one core
  function, `SchedulerService::start_with_retries`. It first checks the
  schedules with no database call, so a refused schedule now ends the
  start before the connect, and a scheduler with no schedule connects to
  nothing. Then it connects, installs the schema, checks the client family
  and writes the state rows of new and changed schedules. One rule applies
  to every step: an attempt that fails with an error that can clear is
  tried again after the backoff of the `resilience` section
  (`database_retry_initial_ms`, `database_retry_max_ms`,
  `database_retry_max_attempts`; no limit by default), with one error line
  per try. A database that does not admit this build's release line yet
  is such an error: the scheduler waits until the advance to its line
  settles, as the Python command did before. An error that does not clear
  (a newer release line, or an advance away from this build's line among
  them), or the last error after the budget, ends the start with exit 1.
  A stop signal during the start exits 0; the stop writes no state. A
  failed read or write of the state rows at start is now an error of the
  start; before, it was logged and the start went on. A state write whose
  outcome is unknown may have committed; the next try reads the rows
  again. Before, the Rust and TypeScript commands exited 1 at the first
  failed connect, and the Python command retried only the schema install.
  The programmatic calls change the same way: Python `Scheduler.start()`
  and `Scheduler.run_forever()`, Rust `PreparedScheduler::run` (and
  `Horsies::run_scheduler`), and TypeScript `runScheduler` now wait
  through a database outage (no limit by default) instead of returning
  `StartFailed` with `retryable` true at once. The scheduler manifest has
  the new member `resilience` (the resilience section of the app config,
  in the form of the worker manifest); `SchedulerStartError` has the new
  variants `Connect` and `ScheduleSync` and the method `is_retryable`;
  `SchedulerStartEnd` is new; `CoreScheduler.start_async` answers
  `SchedulerStopped` when a stop request ends the start.

- **Release line: an abandoned advance recovers by itself (core, Python,
  Rust).** A worker of the older line that restarts while an advance request
  of its line has no holder (the `horsies upgrade` run ended) is refused as
  superseded (exit 82) and records the first read that found no holder
  (`holder_free_seen_at`, on the database clock). Once 10 minutes passed
  from that read with no holder, a restarting worker withdraws the request
  and starts; a run of `horsies upgrade` that holds the request again, or a
  read that finds a live holder, clears the record, so only a span with no
  holder counts. Supervisors restart a worker that exits 82 with backoff.
  New `horsies upgrade --withdraw` (Python, Rust; core
  `PostgresBroker::withdraw_advance`, report `withdraw_report`, outcome
  `AdvanceWithdrawn` and error `WithdrawError`, re-exported by the Rust
  client) withdraws a request that no running `horsies upgrade` holds at
  once, with the outcome `WITHDRAWN`, or refuses with `NOT_REQUESTED`, `ADVANCE_IN_PROGRESS`,
  `MIGRATION_STARTED`, `LINE_CHANGED`, `POOL_SETTINGS_REFUSED`,
  `DATABASE_UNAVAILABLE` or `ROW_DECODE` (exit 1). A run of `horsies upgrade`
  never withdraws its own request. A worker of the newer line whose start
  finds `MIGRATING` to its own line with no holder finishes the advance under
  the advance holder lock and the install lock: the rest of the chain, or
  the settle alone when no migration is pending; then, as a worker that
  finds the advance already settled, it runs its own install (the client
  family check and the pending migrations of the line). `ADVANCE_IN_PROGRESS`
  names any session that holds the advance: a running `horsies upgrade`, or
  a worker that finishes it. A statement of an advance migration that the
  server refuses with a permanent SQLSTATE is recorded on the release
  line (`migration_failed_at`, `migration_failed_version`,
  `migration_failed_sqlstate`, `migration_failure`); while it is recorded,
  no worker tries the advance again (the start is refused as
  `RELEASE_LINE_MIGRATION_FAILED`, exit 1), `horsies upgrade` still tries it,
  and its settle clears the record. Migration 1012 creates the four failure columns with
  the table `horsies_release_line`, with the CHECK
  `horsies_release_line_failure_record`. Migration 1024 adds the column
  `holder_free_seen_at`, the CHECK `horsies_release_line_advance_records`
  (`NOT VALID`) and the functions `horsies_release_line_records`,
  `horsies_withdraw_abandoned_line_advance` and
  `horsies_record_line_migration_failure`, and replaces
  `horsies_request_line_advance`, `horsies_begin_line_migration`,
  `horsies_settle_line_advance` and `horsies_withdraw_line_advance` in place;
  migration 1025 validates the CHECK. Both are `Online`.

- **Worker: one fault gives one exit code.** The fail-closed exits of a
  worker have a fixed order: 82 (the database moved past the worker's
  release line) before 79 (the liveness lock not held past its regain bound
  with a task held) before 1 or 77 (the runner heartbeats). The runner
  heartbeat watchdog reads the decision of the liveness watchdog before it
  closes the registry of held tasks, and ends the process with 82 or 79 when
  that decision gives one; during its 120 s grace the liveness watchdog
  still ends the process with 82 or 79. A worker that holds no task never
  exits 79. The log line of an exit 79 names both `unconfirmed_s` and
  `uncovered_s` (or `runner_beats = "not started"`). The process exits once,
  with the code of the first exit: a second watchdog that ends it at the
  same time runs no second host drain, and past 3 s ends the process itself
  with that first code.

- **Breaking: the mint failure of a plain rerun is `ValidationFailed`.** A
  rerun in the app's transaction whose new task id cannot be minted fails
  with `RerunError::ValidationFailed { message, cause }`, the name of a send
  and of a rerun in the caller's transaction for the same failure, in place
  of `RerunError::Identity`; the rerun code `ID_MINT_REFUSED` is replaced by
  `VALIDATION_FAILED` (Python `RerunErrorCode.VALIDATION_FAILED`).

- **Breaking (TypeScript): the mint failure of a plain rerun is
  `RerunValidationFailed`.** The rerun refusal `RerunIdMintRefused`
  (`kind: "idMintRefused"`, `code: "ID_MINT_REFUSED"`) is replaced by
  `RerunValidationFailed` (`kind: "validationFailed"`,
  `code: "VALIDATION_FAILED"`) in `RerunStepRefused`.

- **TypeScript: `<entry> upgrade --withdraw`.** The command withdraws an
  advance request that no running `upgrade` holds, at once: the outcome
  `WITHDRAWN` ends with exit code 0, and `NOT_REQUESTED`,
  `ADVANCE_IN_PROGRESS`, `MIGRATION_STARTED`, `LINE_CHANGED`,
  `POOL_SETTINGS_REFUSED`, `DATABASE_UNAVAILABLE`, `ROW_DECODE` and
  `CONNECT_FAILED` end with exit code 1 and write nothing. The report text is
  the core's, as in Python and Rust.

- **Breaking (TypeScript): a superseded worker run is an orderly end, not
  an error.** The run of `<entry> worker` returns `ok` with
  `{ kind: "superseded", toLine, reason, exitCode }` next to
  `{ kind: "stopped", exitCode }` (the type `WorkerEnded`, which replaces
  `WorkerStopped`), and the `superseded` variant is removed from
  `WorkerRunError`. The command still writes its line, waits for the core
  log records, and exits with the `exitCode` of the run end (82).

- **Core: the finalize batcher bounds the bytes of a batch and its queue,
  and the held ends flush with a jitter after a reconnect.** One batched
  plain-success statement carries at most 64 rows and at most 8 MiB of
  result envelopes; a row above 8 MiB is written alone, never refused and
  never split. The queue of the batcher is bounded by
  `max(2 x claim budget, seats + claim budget + 1)`, strictly above the held
  ends plus the tasks in flight; the earlier bound, `2 x claim budget`, was
  full with 16 held ends and 16 tasks in flight on a worker of 16 seats with
  no prefetch buffer and a claimed limit at most the seats, and the next
  submit stopped the worker. A submit on a full queue no longer stops the
  worker: the row is not queued and not sent, a held end sends it again
  within its span, an end that is not held ends its span, and the new
  counter `horsies.finalize.queue_full` (Prometheus
  `horsies_finalize_queue_full_total`) counts it. A row joins a batch when
  at least `runner_heartbeat_interval_ms` less 250 ms of its span is left,
  so a batch statement's deadline is cut by at most 250 ms; before, the one
  send of an end that is not held (every end under
  `OutageTolerance.none()`) always had less than that left at the take and
  was written in a statement of its own. When the liveness lock is
  confirmed again after a loss, each held end that waits between two sends
  waits a random time from 0 to `min(5 s, half of the time left in its
  span)` before its send, and for 5 s the batcher runs its steady flushers
  only: no surge flusher starts, and a running surge flusher takes no new
  batch.

- **Release line: run end, exit code 82, send and start errors, web
  code (Python, Rust).** A worker whose release line an advance superseded
  no longer ends the process in the core: its run returns
  `WorkerRunEnd::Superseded { to_line, reason }`, where `to_line` is the
  line that superseded it (Python `WorkerSuperseded`; Rust
  `WorkerEnded::Superseded`, an orderly end in the `Ok` of `run_worker`;
  `SupersededReason` is `ADVANCE_REQUESTED` or `ADVANCED_WHILE_RUNNING`),
  and `horsies worker` writes its logs, then exits 82 ("superseded, do not
  restart"). A worker that finds the database
  moved past its line while it runs exits 82 at once from its liveness
  watchdog, with no drain; when its stop ends first, the run ends
  `Superseded` with `ADVANCED_WHILE_RUNNING`, also after a stop error. New
  start causes `RELEASE_LINE_NEWER` and `RELEASE_LINE_SUPERSEDED` (exit 82)
  and `RELEASE_LINE_NOT_YET_ADVANCED` (exit 1) replace `DATABASE_REFUSED`
  for a start that the release line refuses; a line that moved back while
  the worker ran ends it with the new fail cause
  `RELEASE_LINE_NOT_YET_ADVANCED` (exit 1). The core gives the exit code
  of each run end (`WorkerRunEnd::exit`, `WorkerExit`; Python
  `exit_code` on each run end record), and each CLI exits with it;
  `RELEASE_LINE_SUPERSEDED_EXIT_CODE` (82) is in the exit-code catalog. A
  send or a workflow start that the release line refuses is
  `RELEASE_LINE_NEWER` (the database moved past this build; never
  retryable; the resend methods refuse it), `RELEASE_LINE_SUPERSEDED` (an
  advance away from this build is migrating; never retryable; refused by
  the resend methods) or `RELEASE_LINE_NOT_YET_ADVANCED` (retryable;
  `resend` and `resend_start` accept it). `NEWER` and `NOT_YET_ADVANCED`
  carry `stored` (the stored line that the refusal read: `StoredLine` in
  Rust, its text in Python) and `own_line`; `SUPERSEDED` carries `own_line`
  and `to_line`:
  `TaskSendError::ReleaseLineNewer` / `ReleaseLineSuperseded` /
  `ReleaseLineNotYetAdvanced`,
  `WorkflowStartError::ReleaseLineNewer` / `ReleaseLineSuperseded` /
  `ReleaseLineNotYetAdvanced`,
  Python `TaskSendReleaseLineNewer`, `TaskSendReleaseLineSuperseded`,
  `TaskSendReleaseLineNotYetAdvanced`, `WorkflowStartReleaseLineNewer`,
  `WorkflowStartReleaseLineSuperseded`,
  `WorkflowStartReleaseLineNotYetAdvanced`, `DatabaseReleaseLineNewer`,
  `DatabaseReleaseLineSuperseded` and `DatabaseReleaseLineNotYetAdvanced`. A producer write or a schedule
  fire that the write fence refuses (`HR001`, `55H02`) reads the stored
  stage once within the deadline of the write (`horsies_release_line_stage()`,
  no `pg_locks` read) and is `BrokerError::ReleaseLineNewer`,
  `BrokerError::ReleaseLineSuperseded` or the new
  `BrokerError::ReleaseLineNotYetAdvanced`; a failed read keeps the
  statement refusal. A refused schedule fire keeps the schedule due; it no
  longer moves the schedule past its slot. A line that the database does
  not admit yet is retryable wherever it is found; a worker start still
  refuses it at once. The monitoring app refuses an action with HTTP 503
  and code `RELEASE_LINE_INCOMPATIBLE` when the stored release line does not
  admit this build, and `/api/meta` shows the actions disabled with that
  reason; the schema version and the line are read in one probe read
  (kept for 60 s, a failed read for 5 s). Breaking: new variants in
  `WorkerRunEnd`, `WorkerBootCause`, `WorkerFailCause`, `TaskSendError`,
  `TaskSendErrorCode`, `WorkflowStartError`, `WorkflowStartErrorCode`,
  `DatabaseOperationError`, `DatabaseErrorCode`, `ScheduleFireError` and
  `BrokerError`; `BrokerError::ReleaseLineNewer`
  carries `stored: StoredLine` and `own_line`, and
  `BrokerError::ReleaseLineSuperseded` carries `own_line` and `to_line`; `Worker::run` returns
  `WorkerRunCompleted`; Rust `Horsies::run_worker` returns
  `Result<WorkerEnded, WorkerRunError>` (`WorkerEnded::Stopped` or
  `WorkerEnded::Superseded`), and `WorkerStopped` is removed; the documented exit contract of `horsies worker`
  was 0 or 1. Start the worker again after exit code 82, with a wait. An
  abandoned advance request (the upgrade run died during the drain) has no
  holder: a restarted older worker withdraws it, or an operator runs the
  upgrade again.

- **`horsies upgrade`: the operator command that advances the release line
  (Python, Rust). Breaking: an install into a schema before the release line
  is refused.** `horsies upgrade` (Python) and `<binary> upgrade` (Rust)
  advance the release line of the app's database to the line of the build
  (the core operation `PostgresBroker::upgrade`). The run needs two
  connections of the session pool at once (`pool_size + max_overflow` below
  2 ends with `SESSION_POOL_TOO_SMALL` before any write). It holds the
  advance holder lock on a session of its own (a second run ends with
  `ADVANCE_IN_PROGRESS`), reads the stored line and:
  - no release line (an empty database, a schema before migration 1012, or
    the line table with no row) and no live worker: installs the chain and
    settles the build's line (`FIRST_LINE_SETTLED`); with a live worker of an
    earlier build, read before the install and again under the install lock:
    `WORKERS_WITHOUT_RELEASE_LINE`, nothing installed;
  - at the build's line: applies the pending migrations of the line
    (`ALREADY_SETTLED`);
  - at an older line: writes the advance request, waits while the workers of
    the older line drain (one read every 5 s; a worker whose lock is free is
    waited its owner-gone span, also after its row is gone), writes
    `MIGRATING`, runs the pending migrations under the install lock and
    settles in the transaction of the last one, or alone when the advance has
    no migration (`SETTLED`). The wait ends at the largest, over the waited
    workers, of the sum of 5 s, the recorded lock release bound and the
    owner-gone span, plus 10 s and `pool_timeout_seconds`
    (`OLDER_LINE_WORKERS_LIVE`, the request stays). At default bounds with
    one host that sum is 747.5 s. A live worker of a build before the release
    line ends the drain with `WORKERS_WITHOUT_RELEASE_LINE`; `MIGRATING` that
    meets its lock wait on the line table 3 times ends it with
    `LINE_TABLE_LOCK_WAIT_EXHAUSTED`. Each end in the drain names both ways
    out: run `horsies upgrade` again, or start one worker of the older line,
    which withdraws the request;
  - an abandoned request of the build's line continues the drain; an
    abandoned request to another line is withdrawn and replaced;
    `MIGRATING` to the build's line continues at the install;
  - a database ahead of the build: `RELEASE_LINE_NEWER`; `MIGRATING` to
    another line: `ADVANCE_CONFLICT`. Neither writes.

  The other ends are `LOCK_WAIT_EXHAUSTED`, `INSTALL_FAILED`, `LINE_CHANGED`,
  `DATABASE_UNAVAILABLE`, `POOL_SETTINGS_REFUSED`, `ROW_DECODE` and
  `INTERRUPTED`. `SIGTERM` and
  `SIGINT` cancel a run at its next safe point (an install that started runs
  to its end); `INTERRUPTED` names what stays: nothing written, the request
  (a rerun continues the drain, an older worker that starts withdraws it), or
  `MIGRATING` (a rerun installs and settles). Exit status 0 with the report
  on stdout for `SETTLED`, `FIRST_LINE_SETTLED` and `ALREADY_SETTLED`, 1 with
  the report on stderr otherwise. The process install at the first
  operation of a worker or a producer now refuses a database that holds the
  migration bookkeeping table and no release line table (a schema before
  migration 1012) with `ReleaseLineRefusal::NotYetAdvanced`, in every schema
  mode; an empty database still installs and settles the build's line. This
  also refuses a fresh install that stopped before migration 1012 (for
  example a lost connection during the first install): `horsies upgrade`
  completes it. `StoredLine::NoLineTable` is replaced by `NoSchema` and
  `SchemaBeforeLine`, and the refusal text names `horsies upgrade`.

- **TypeScript: `<entry> upgrade`.** `cli.run(app)` runs `horsies upgrade` as
  the command `upgrade [--log-level LEVEL]` (default `INFO`): the core
  operation on a core handle of its own (schema mode `OBSERVE_ONLY`; the run
  does its own install), closed at the end. The command prints the core's
  report: on stdout with exit code 0 for `SETTLED`, `FIRST_LINE_SETTLED` and
  `ALREADY_SETTLED`, on stderr with exit code 1 for every other outcome, and
  `CORE_CALL_REFUSED` with exit code 1 when the core of the process refuses
  the run. The core writes the outcome name in the last record of the run
  (logger `horsies.cli`). The first `SIGTERM` or `SIGINT` cancels the run at
  its next safe point; a later signal writes one line and changes nothing. The
  `horsies` bin refuses `upgrade` and names the entry.

- **TypeScript: release line run end, exit code 82, send and start
  errors.** The worker run of `<entry> worker` ends `superseded` (with the
  target line and the reason `ADVANCE_REQUESTED` or `ADVANCED_WHILE_RUNNING`) when
  an advance of the release line superseded it, and a start can fail with
  `RELEASE_LINE_NEWER`, `RELEASE_LINE_SUPERSEDED` or
  `RELEASE_LINE_NOT_YET_ADVANCED`. Each run end carries `exitCode`, the
  exit code that the core gives to the end, and `<entry> worker` exits with
  it after the bounded wait of `cli.run` for the core log records: 0 for a
  stop, 82 ("superseded") for a superseded run and for the
  start causes `RELEASE_LINE_NEWER` and `RELEASE_LINE_SUPERSEDED`, 1 for
  each other end. `RELEASE_LINE_SUPERSEDED_EXIT_CODE` (82) is in the
  generated exit-code catalog. `TaskSendError` gains
  `TaskSendReleaseLineNewer`, `TaskSendReleaseLineSuperseded` and
  `TaskSendReleaseLineNotYetAdvanced`, and `WorkflowStartError` gains
  `WorkflowStartReleaseLineNewer`, `WorkflowStartReleaseLineSuperseded` and
  `WorkflowStartReleaseLineNotYetAdvanced`, each with `stored` (the stored
  line as text; none on `Superseded`, which carries `toLine`) and `ownLine` (a `number`, 1 to 65535; a core value outside
  that range is a defect of the bridge and throws). `app.resend` takes
  `RELEASE_LINE_NOT_YET_ADVANCED` (`RetryableSendError`), and
  `app.resendStart` takes it as `RetryableStartError<R>`; the automatic
  resend of `resendOnTransientError` does not send it again. The web
  handler gives the core's 503 `RELEASE_LINE_INCOMPATIBLE` unchanged.
  Breaking: new members in `TaskSendError`, `SendFailure`,
  `RetryableSendError`, `WorkflowStartError` and `DatabaseErrorCode`; the
  parameter of `app.resendStart` is `RetryableStartError<R>`; the
  documented exit codes of `<entry> worker` were 0, 1 and 2; the field `own`
  of the `app.sendIn` errors `releaseLineNewer`, `releaseLineSuperseded` and
  `releaseLineNotYetAdvanced` is now `ownLine`.

- **Rerun in the caller's transaction is a command (Python, Rust).** A rerun
  in a transaction that the caller owns now has the shape of a send in it,
  and its answer is read after the commit. Rust:
  `horsies::rerun::rerun_task_in(&app, &mut AppTransaction::new(&mut caller,
  &core), &command, &policy)`; Python: `app.rerun_task_in(AppTransaction(
  connection, database="core"), command, policy)` and
  `rerun_task_in_async(...)` (the transaction is positional-only). The call
  returns `Queued` with the command id, the id of the new task (Rust
  `RerunCommandId`, a `CommandId<RerunApplied, RerunRefused>`; Python
  `CommandId[RerunApplied, RerunRefused]`), which is not the command id of a
  task send. It never commits, rolls back or changes a setting. Two
  statements run on the caller's transaction: `horsies_rerun_in_read` (the
  write fence, the installation check, then the source read) and, decided
  from its row, `horsies_rerun_in` (the new task, lineage `RERUN`) or
  `horsies_rerun_in_refusal` (the refusal of the source, recorded). Each
  checks the release line and the installation before it reads or writes,
  and each answer is a row, so a refusal leaves the transaction usable. A
  refusal that the statements know returns at the call
  (`RerunInError::Refused` / `RerunInRefused`, with the command id) and is
  recorded as a `horsies_command_answers` row of kind `TASK_RERUN`:
  `SourceLive`, `SourceAbsent`, `SourceCorrupt`, `NotEligible`,
  `InputUnavailable`, `InputCorrupt`, `KeyConflict`. Every refusal carries
  the source task id; the detail of a corrupt source or input is a
  `RefusalDetail` (control characters escaped, at most 1024 bytes,
  `REFUSAL_DETAIL_MAX_BYTES`), and the disposition of an unavailable input
  is the generated catalog `InputDisposition` (`OVER_BOUND`,
  `DECLINED_BY_POLICY`, `NEVER_ELIGIBLE`). A retention class that is not
  registered (`RetentionClassNotRegistered`) writes nothing and reads as not
  recorded. `command_result` reads a rerun's answer: `RerunApplied`
  (`Enqueued` with the source and the root of the new task, also after the
  task moved to history, or `KeyReplayed`), `RerunRefused`, or not recorded;
  a recorded answer lives for the retention period of the rerun's class.
  Rust `horsies::rerun::parse_rerun_command_id` and Python
  `app.parse_rerun_command_id` read a stored id back. Every `RerunInError`
  states the caller's transaction after it and its retry rule, and has a
  code of the new generated catalog `RerunInErrorCode` (module `send_in`); a
  command id that cannot be minted is `ValidationFailed`, as for a send. The
  client family is the generated catalog `ClientFamily` (module `send_in`;
  Python `StrEnum`; members `PYTHON`, `RUST` and `TYPESCRIPT`). Rust
  `TaskSendInFailure` and `RerunInFailure` are both public. Breaking:
  - A rerun in the caller's transaction needs the app database of the
    transaction declared in `app_databases`; without it the call is
    `AppDatabaseNotDeclared`.
  - It connects the app's handle: the schema install by the schema mode,
    the client family check and the read of the installation id run on the
    handle's own connections before the statements (`HandleConnectFailed`).
    Before, the Python rerun ran only on the caller's connection.
  - A transaction on a horsies database of another installation (for
    example a restored copy) is refused (`TransactionOnOtherDatabase`).
  - Rust: `rerun_task_in(transaction, &command, &policy, &codes, sent_at)`
    and `CallerRerunError` are removed; the codes of the stored retry list
    come from the app's registry and the send time from the clock.
  - Python: the module functions `horsies.rerun_task_in_async(connection,
    ...)`, `rerun_with_trace` and `rerun_with_trace_async` are removed;
    `app.rerun_task_in` / `rerun_task_in_async` take an `AppTransaction` and
    return a `Result`; `RerunOutcome`, `RerunKeyReplay` and
    `TransactionNotUsable` are removed; the refusal classes
    (`RerunSourceLive`, `RerunSourceAbsent`, ..., `RerunKeyConflict`) carry
    `source_task_id` in place of `task_id`, `RerunEnqueued` loses `task_id`,
    and the hand-written `ClientFamily` is replaced by the generated one.
  - The Rust `app.rerun_task` (the app's own transaction) keeps its
    immediate outcome.
  Schema: migration 1021 adds the columns `answer_detail` (at most 1024
  bytes) and `source_task_id` to `horsies_command_answers`, admits the
  answers of kind `TASK_RERUN` in its CHECK (added `NOT VALID`), and adds
  `horsies_rerun_in_read`, `horsies_rerun_in`, `horsies_rerun_in_refusal`
  and `horsies_rerun_command_result`; migration 1022 validates the CHECK.
  Both are online. The core's `PostgresBroker::caller_statement_failure`
  classifies a driver error of a statement of either command.

- **TypeScript: rerun in the caller's transaction is a command.**
  `app.rerunTaskIn({ transaction, database }, command, policy)` takes an
  `AppTransaction`, as `app.sendIn` does, and returns `Queued` with the
  command id, the id of the new task (`RerunCommandId`, a
  `CommandId<RerunApplied, RerunRefused>`, which is not the command id of a
  task send). It runs `horsies_rerun_in_read` and, decided from its row,
  `horsies_rerun_in` or `horsies_rerun_in_refusal` in the caller's
  transaction, and never commits, rolls back or changes a setting. A refusal
  that the statements know returns at the call (`refused` with the command
  id and a `RerunRefused`: `sourceLive`, `sourceAbsent`, `sourceCorrupt`,
  `notEligible`, `inputUnavailable`, `inputCorrupt`, `keyConflict`,
  `retentionClassNotRegistered`, each with its `sourceTaskId`; the
  disposition of `inputUnavailable` is the generated `InputDisposition`); the
  transaction stays usable. A command id that cannot be minted is
  `validationFailed`, as for a send. Every `RerunInError` (told apart by
  `kind`; `invalidCommand`, `invalidPolicy`, `validationFailed` and
  `seatRelayFull` come before any statement) has a code of the generated
  catalog `RerunInErrorCode`, the caller's transaction after it
  (`transactionAfter`) and its retry rule (`retry`). `app.commandResult`
  reads the answer of a rerun id: `commandApplied` with `RerunApplied`
  (`enqueued` or `keyReplay`), `commandRefused` with `RerunRefused`, or
  `commandNotRecorded`; `app.parseRerunCommandId(text)` gives the typed id of
  a stored text. In a `SHARED_THREAD` body the rerun goes through the seat
  relay; the caller's transaction stays in the isolate. Breaking: the old
  `app.rerunTaskIn(transaction, command, policy)` with its
  `Result<RerunOutcome, CallerRerunError>` is replaced; `CallerRerunError`,
  `RerunDriverFailed`, `RerunNoOpenTransaction` and `RerunResultNotText` are
  removed; an app that reruns in a caller's transaction declares
  `appDatabases`. `app.rerunTask` (the app's own transaction) keeps its
  outcome.

- **Rerun: the source task is `source_task_id` in every refusal of a rerun
  in the app's transaction (Rust, TypeScript). Breaking.** The refusals of
  Rust `app.rerun_task` (`RerunOutcome::SourceLive`, `SourceAbsent`,
  `SourceCorrupt`, `NotEligible`, `InputUnavailable`, `InputCorrupt` and
  `KeyConflict`) carry `source_task_id` in place of `task_id`, and the same
  kinds of TypeScript `app.rerunTask` carry `sourceTaskId` in place of
  `taskId`, as the refusals of a rerun in the caller's transaction do.

- **Core: the three rerun steps for a caller's transaction are no longer
  public. Breaking.** `rerun_read`, `prepare_rerun_write`,
  `decode_rerun_write`, `RerunPreparation`, `RerunRefusal`, `RerunWrite`
  and `RerunWriteOutcome` leave the public API of `horsies-core`: no client
  runs them, and a rerun in the caller's transaction is the command of
  `rerun_in_read` (`RerunInRead`). The core's own rerun in the app's
  transaction still runs the same steps. `RerunRowError` stays public.

- **TypeScript: send a task in the caller's transaction.** `appDatabases` in
  the config of `Horsies.create` declares the databases whose transactions a
  send joins (`{ core: AppDatabase.sameAsHorsiesDatabase() }`; the core's
  check refuses a name outside 1 to 63 bytes of `[a-z][a-z0-9_]*`, or more
  than 64 entries, with `HRS-235` `CONFIG_INVALID_APP_DATABASES` before it
  reads the config text, and a value that no `AppDatabase` constructor made
  is a `TypeError`); the config writes them as the core's
  `app_databases`, so the producer manifest of the app's handle, and of each
  worker child, carries them. `app.sendIn({ transaction, database },
  contract, input, options?)` runs one statement in a transaction that the
  caller owns and returns `Queued` with the command id, the id of the task
  that the send creates; it never commits, rolls back or changes a setting.
  The call checks `database` against the app's names, and the handle that
  sends checks it again (`appDatabaseNotDeclared`). A refusal that the
  statement knows returns at the call (`refused` with `taskKeyConflict`, the
  transaction usable). Every `TaskSendInError` (told apart by `kind`) has
  `code` and `message`; each error of the send-in catalog has the core's
  code of its class (the generated `TaskSendInErrorCode`) and carries
  `transactionAfter` and `retry` (the generated catalogs
  `CallerTransactionAfter` and `SendInRetry`); a connection that
  cannot hold the statement is `transactionNotUsable` (`NO_OPEN_TRANSACTION`,
  `FAILED_TRANSACTION`, `NOT_CONNECTED`, `RESULT_NOT_TEXT`; the generated
  `TransactionNotUsableReason`). A refused send carries the core's command
  id of the refused command; `CommandId` is a type that only the package
  makes. A throw from the call states no after-state: roll back.
  `app.commandResult(commandId)` reads the answer after the commit
  (`commandApplied` with `taskEnqueued` or `taskKeyReplayed` and a typed task
  handle, `commandRefused`, `commandNotRecorded`); a `CommandReadError` has
  `code` (the generated `CommandReadErrorCode`), `message` and `retry` (the
  core's `CommandReadError::retry`: `WHEN_CAUSE_CLEARS` or `NEVER`), and
  `app.parseCommandId(contract, text)` reads a stored command id back. In a
  `SHARED_THREAD` body the statement and its row cross the seat relay; the
  transaction object stays in the seat, and a send holds its place of the
  relay until it ends, so `SEAT_RELAY_FULL` comes only before the
  statement. The root `sql` of `postgres.js`, passed at run time, runs
  nothing (`NO_OPEN_TRANSACTION`; `CallerConnectionState` gains
  `notATransaction`). Breaking: the adapter entries
  `horsies/rerun/pg` and `horsies/rerun/postgres` are now
  `horsies/caller/pg` and `horsies/caller/postgres`, and a `driverFailed`
  failure of a `CallerTransaction` carries `sqlState` (`SqlStateOf`): an
  adapter written by a user sets it. A driver error with no SQLSTATE after
  which the driver reports its connection gone is `connectionLost` (`pg`:
  `ECONNRESET`, `EPIPE`, `Connection terminated`;
  `postgres.js`: `CONNECTION_CLOSED`, `CONNECTION_ENDED`,
  `CONNECTION_DESTROYED`, `ECONNRESET`, `EPIPE`), and a send gives
  `statementFailed` with `ABORTED` and `WHOLE_TRANSACTION`; a SQLSTATE wins.
  The new page "Send in Your Transaction" states the semantics.

- **Python: send a task in the caller's transaction.** The new
  `AppConfig.app_databases` declares the databases whose transactions a
  send joins (`{"core": SameAsHorsiesDatabase()}`; a name outside 1 to 63
  bytes of `[a-z][a-z0-9_]*`, or more than 64 entries, is `HRS-235`
  `CONFIG_INVALID_APP_DATABASES`, the code that the core's check gives);
  the app's producer manifest carries them.
  `task.send_in(AppTransaction(connection, database="core"), **inputs)` and
  `send_in_async`, also after `with_options(...)`, run one statement in the
  open transaction of a SQLAlchemy `Connection` / `AsyncConnection` or a
  psycopg 3 `Connection` / `AsyncConnection`, and return
  `Ok(Queued(command_id))`; they never commit, roll back or change a
  setting. The transaction is a positional-only parameter, so a task input
  named `transaction` is a keyword argument of the task. On psycopg 3,
  directly or under SQLAlchemy, the statement runs unnamed
  (`prepare=False`); SQLAlchemy over asyncpg runs it through the dialect,
  which prepares named statements (behind PgBouncer in transaction mode the
  engine needs `prepared_statement_cache_size=0`). A connection that cannot
  hold the statement is refused before any statement
  (`TaskSendInTransactionNotUsable` with a `TransactionNotUsableReason`:
  `NO_OPEN_TRANSACTION`, `FAILED_TRANSACTION`, `AUTOCOMMIT`,
  `AUTOCOMMIT_NOT_READABLE`, `NOT_CONNECTED` (also a SQLAlchemy connection
  that was invalidated), `NOT_POSTGRESQL`). A refusal that the statement
  knows returns at the call with the typed command id
  (`TaskSendInRefused(command_id, TaskKeyConflict(holder_task_id))`, the
  transaction usable; `app.command_result(command_id)` reads the refusal
  after the commit and `CommandNotRecorded()` after a rollback), so
  `TaskSendInError` and `TaskSendInRefused` take the task function's types
  (`TaskSendInError[T, C]`). Every class of `TaskSendInError` has `code`
  (`TaskSendInErrorCode`; the four `TaskSend...` classes keep their
  `TaskSendErrorCode` of the same text), `message` and `failure_cause()`;
  every `TaskSendIn...` class carries `transaction_after` (a
  `CallerTransactionAfter`) and `retry` (a `SendInRetry`), as the core
  decides them. A driver error keeps its SQLSTATE (psycopg `sqlstate`;
  through SQLAlchemy the driver error's `sqlstate` or `pgcode`, asyncpg
  included); a driver error with no SQLSTATE whose driver reports the
  connection gone (psycopg `closed`, SQLAlchemy `connection_invalidated`)
  is `ConnectionLostSqlState`, retried as the whole transaction.
  `app.command_result(command_id)` and `command_result_async` read the
  answer after the commit (`CommandApplied(TaskEnqueued(handle))`,
  `CommandApplied(TaskKeyReplayed(handle))`, `CommandRefused(...)`,
  `CommandNotRecorded()` before the commit or after a rollback); a read
  error has `code` (`CommandReadErrorCode`), `message`, `retry` (a
  `SendInRetry`) and `failure_cause()`. `task.parse_command_id(text)` reads a
  stored id back. The rerun's `TransactionNotUsableReason` is now the core's
  generated catalog (`horsies._catalog.send_in`): a `StrEnum`, not an
  `Enum` (`str(reason)` is the member's text, a member equals its text), in
  the core's member order, with three more members (`FAILED_TRANSACTION`,
  `NOT_POSTGRESQL`, `RESULT_NOT_TEXT`) that the rerun does not give. The
  new page "Send in Your Transaction" states the semantics.

- **Core and Rust: one rule for a lost connection, and the codes of a send in
  the caller's transaction.** Breaking (Rust): `SqlStateOf` gains
  `ConnectionLost`: the driver gave no SQLSTATE and reports its connection
  gone. Its retry rule is `SendInRetry::WholeTransaction`, as for SQLSTATE
  class `08`; the caller's transaction is aborted. `SqlxCaller` gives it
  for an I/O error and a crashed connection worker, `TokioPostgresCaller`
  for an error on a closed connection, and the core's own transaction for a
  lost, closed or discarded connection. `AppDatabasesRefused::code()` is
  `HRS-235` for every refusal. New code catalogs of the clients (module
  `send_in`): `TaskSendInErrorCode` (one member per class of
  `TaskSendInError`, `TaskSendInError::code()`) and `CommandReadErrorCode`
  (`CommandReadError::code()`, and `ASYNC_CONTEXT` for a blocking read);
  `CommandReadError::retry()` gives the retry rule of a read in the
  `SendInRetry` catalog. The server shutdown SQLSTATEs `57P01`
  (`admin_shutdown`, the state after `pg_terminate_backend`), `57P02` and
  `57P03` have the rule of class `08`: `WholeTransaction`, the caller's
  transaction is aborted. `57014` keeps `DriverRule`.

- **Rust: send a task in the caller's transaction.** The new
  `AppConfig::app_databases` declares the databases whose transactions a
  send joins (`AppDatabases::new([("core",
  AppDatabase::same_as_horsies_database())])`); the app's producer manifest
  carries them, so the handle of a worker child declares the same names.
  `app.app_database(name)` resolves one once (`DeclaredAppDatabase`, or
  `AppDatabaseNotDeclared` with the declared names).
  `AppTransaction::new(&mut caller, &database)` wraps a `SqlxCaller`, a
  `TokioPostgresCaller` or any other `CallerTransaction`.
  `TaskFunction::send_in`, `send_in_with_options`,
  `TaskFunctionWithOptions::send_in` and the generated
  `task_name::send_in(&app, &mut transaction, ...)` and
  `task_name::with_options(options).send_in(...)` run one statement in that
  transaction and return `Queued` with the command id, the id of the task
  that the send creates; they never commit, roll back or change a setting.
  A refusal that the statement knows returns at the call with the typed
  command id: `TaskSendInError::Refused { command_id, refusal:
  TaskSendRefused::KeyConflict { holder_task_id } }` leaves the transaction
  usable with only the answer written, and `app.command_result(&command_id)`
  reads that answer after the commit. The app that
  sends checks the database name again on its own handle, so a
  `DeclaredAppDatabase` of another app is `AppDatabaseNotDeclared`.
  `app.command_result(&command_id)` reads the answer after the commit
  (`CommandResult::Applied(TaskSendApplied::Enqueued(handle))` or
  `KeyReplayed(handle)` with typed task handles, `Refused`, `NotRecorded`
  before the commit or after a rollback), through the sealed trait
  `CommandAnswer`; `TaskFunction::parse_command_id` reads a stored command
  id back. The client re-exports the catalogs of the core and the caller
  types at the crate root (`CallerTransaction`, `SqlStateOf`,
  `SqlStateCode`, and `SqlxCaller` and `TokioPostgresCaller` with their
  features). Core: `AppConfig` gains `app_databases` (default none; the
  JSON and TOML form is the manifest map `{"core": {"kind":
  "SAME_AS_HORSIES_DATABASE"}}`), `AppDatabases` reads and writes that
  form, `AppDatabases::new` takes any location value that converts into
  `AppDatabaseLocation`, `SendInHandleError` gains `Connect(BrokerError)`
  for a handle whose settings were refused at open, `TaskSendInError`
  gains the command id type `I` (default `CommandId`, mapped by
  `map_command_id`) and its refusal becomes `Refused { command_id, refusal
  }`, and `CommandReadError::HandleConnectFailed` takes the closed cause
  `CommandReadHandleError` (`Open(BrokerError)` or
  `PoolsNotReopened(PoolSettingsError)`). `TokioPostgresCaller` runs its
  statement in one round trip (`query_typed_one`), for a rerun too. The new page "Send in Your Transaction" states the semantics:
  isolation and `40001`, locks, the release-line fence, delay and wake-up
  timing, the database role, the installation id after a reset, the cost
  of answer rows, and sends from task bodies.

- **Core: a draining node of a cancelled or expired workflow ends (migration
  1017).** A workflow cancel leaves a `RUNNING` node running until its task
  ends. When the retry policy retried that task (for example a crash with
  `WORKER_CRASHED` in `retry_for`), the claim of the retry, or the stop before
  its start, cancelled it and left the node `RUNNING` with no task: no
  recovery case read nodes of a workflow that is not `RUNNING`. A `RUNNING`
  sub-workflow node of a cancelled parent stayed `RUNNING` the same way. The
  reaper's global workflow pass has a new case, after the count of workflows
  over the recovery failure limit: for each such node of a `CANCELLED` or
  `EXPIRED` workflow, at most 200 per pass, the new function
  `horsies_workflow_settle_ended_node` writes the node. A task node, and a
  sub-workflow node whose child is `CANCELLED` or `EXPIRED`, goes `SKIPPED`,
  with the end time of its cancelled task, or of its child workflow, as
  `completed_at` (the statement time when the task's record is past its
  retention). A sub-workflow node whose child is `COMPLETED` or `FAILED` gets
  the status, result and summary that the parent advance writes, at the
  child's completion time, with no failure policy and no promotion. It never
  writes a node whose task is live, whose child workflow is not terminal, or
  whose phase-2 record exists. A task that ended with a kind that leaves no
  such node raises `data_corrupted` (XX001), which the pass logs and counts
  in the errors of the case, never toward the workflow recovery failure
  limit. The `workflow_recovery` health snapshot of a worker has the new
  counter `case5_ended_workflow_node_settled` and the per-case metrics
  `case5`; the Python `RecoveryPassRecord` has the new field `case_5`.

  The same migration replaces four functions in place, with the same
  arguments and results. Phase-2 recovery at its attempt bound on a workflow
  that has ended (`COMPLETED`, `FAILED`, `CANCELLED` or `EXPIRED`) wrote
  nothing and read the record again on every pass; it now writes the node
  `FAILED` with `WORKFLOW_RECOVERY_LIMIT_REACHED`, adds the attempt and
  quarantines the evidence (`horsies_workflow_phase2_record_raise`, limit
  outcome `WORKFLOW_ENDED`), and leaves the workflow row as it is. A
  `PENDING` or `PAUSED` workflow still answers `NOT_RECORDED`. A retried task
  of an `EXPIRED` workflow ran: the claim-time check
  (`horsies_workflow_claimed_tasks_settle`) and the stop before start
  (`horsies_workflow_task_stop_before_start`) now cancel it as a task of a
  `CANCELLED` workflow, and the start (`horsies_start_attempt`) misses with
  the new reason `WORKFLOW_EXPIRED` (Rust `StartMiss::WorkflowExpired`,
  Python `AttemptMissed.reason`), which the worker handles as
  `WORKFLOW_CANCELLED`.

- **Core: a start refused for good charges an attempt (migration 1018).** A
  start is refused for good when the server ran the start statement (or the
  stop of a workflow task whose start missed) and refused it with a permanent
  SQLSTATE, or when its answer does not decode or breaks the function's
  contract. One core function decides this for the Rust, TypeScript and
  Python children. Such a start ends the run with the new stop reason
  `START_REFUSED`, and the worker charges the attempt with the new error code
  `START_REFUSED` under the retry policy of the task. No task code ran. What
  changes against 0.8.2:
  - A task with no retry policy, or whose `retry_for` does not name
    `START_REFUSED` (`retry_for=[WORKER_CRASHED]` included), ends `FAILED`
    at the first refused start: history status `FAILED` with
    `terminalization_kind` `FAIL_RUNNING`; the result is a `TaskError` with
    the code `START_REFUSED` and `data` `{task_id, worker_id}`; one `FAILED`
    attempt row, with the worker process that holds the claim as its host
    and pid; a workflow node fails, and its workflow follows its failure
    rules. In 0.8.2 the row went back to the queue with no attempt charged,
    and the next claim took it again at once, with no bound.
  - A task whose `retry_for` names `START_REFUSED` retries after the
    policy's backoff (at least 1 s), and the attempts count against
    `max_retries`.
  - A start that committed and whose answer does not decode: in 0.8.2 stale
    RUNNING recovery charged it `WORKER_CRASHED` after the stale threshold,
    so `retry_for=[WORKER_CRASHED]` retried it. It is now charged
    `START_REFUSED` at once, and that policy does not retry it.
  - A failure that never reached the server (no connection; a refused login
    such as 28P01, 28000 or 3D000; a refused TLS certificate; a closed pool;
    a statement-pooled URL; refused pool settings), a lost reply, a cause
    that may clear (SQLSTATE classes 08, 40, 53, 55, 57) and
    `read_only_sql_transaction` (25006, the answer of a standby or a demoted
    primary during a failover) are not refusals: the start is unconfirmed,
    and the row goes back to the queue with no attempt charged, as in 0.8.2.
    The row is now not claimed again for 1 s to 1.25 s (1 s and a jitter of
    up to 25 %): `horsies_release_unstarted_attempt` takes a fourth argument,
    the reclaim wait, and sets `next_retry_at`; `enqueued_at` and
    `retry_count` are kept. The worker wakes the queue when the wait ends, at
    most once per queue per 1.25 s.

  The charge is one statement, the new function
  `horsies_charge_refused_start`, fenced on the worker, the claim generation
  and, for a retry, the retry count: it charges the row from `CLAIMED` (it
  records the hostname and process id of the worker that holds the claim,
  since no start wrote a child's) or from `RUNNING`, through
  `horsies_finish_failed_attempt` with the new claimed-row rule `CHARGE`. The
  charge is an end of the attempt, held and sent again within the end-write
  span. A charge that the database refuses for good too releases nothing: a
  `CLAIMED` row waits until its claim lease ends (the claimer heartbeat
  renews the lease until `claimed_at` + `max_claim_renew_age_ms`, then the
  lease runs out: about 4 minutes with the defaults of 180 s and 60 s), a
  `RUNNING` row for stale RUNNING recovery. In a `SHARED_ASYNC` or
  `SHARED_THREAD` child only the refused run ends; the other runs of the
  child go on. An isolated child sends the end, then ends itself with exit
  code 1; the worker replaces it as a child that died. The stop reason is
  the new value `START_REFUSED` of the event `AttemptNotStarted` (event
  contract version 12), followed by the attempt record, and the new value
  `start_refused` of the label `reason` of `horsies.task.starts.refused`. The
  charged attempt counts in `horsies.task.attempts` with the outcome `FAILED`
  and the code `START_REFUSED`, and a retry it schedules in
  `horsies.task.retries` under that code. Protocol version 7: a version-6
  child and a version-7 worker refuse each other by the protocol check. The
  migration declares `Online`. Breaking: exhaustive matches on the stop
  reason and on the operational error codes see one more value.

- **Core: the send of a task in the caller's transaction (migration 1019).**
  The new function `horsies_send_in` sends one task inside a transaction that
  the caller owns, on the caller's connection: the task commits or rolls back
  with the caller's own writes, and the call never commits, rolls back or
  changes a setting. The statement calls the release-line fence first, then
  checks that the database holds the installation id of the caller's handle,
  then that the command id is new, then that the retention class is
  registered, and only then sends the task as `horsies_enqueue_task` does,
  with the command id as the task id. Every answer is a returned row, never
  an SQL error, so a refusal leaves the caller's transaction usable:
  `ENQUEUED`, `KEY_REPLAYED`, `REFUSED_KEY_CONFLICT`,
  `REFUSED_RETENTION_CLASS_NOT_REGISTERED`, `RELEASE_LINE_NEWER`,
  `RELEASE_LINE_SUPERSEDED`, `RELEASE_LINE_NOT_YET_ADVANCED` (`NEWER` and
  `NOT_YET_ADVANCED` with the stored line), and
  `OTHER_INSTALLATION` (with the stored id). A key replay and a key conflict
  write one row of the new table `horsies_command_answers`; a send that
  enqueued has its task row as its answer; a class that is not registered
  writes nothing, so a new transaction can send the same command once the
  class is registered. An answer row expires after the retention period of
  the send's class (never for `forever`); the reaper's key reservation
  cleanup also deletes expired answers (`horsies_command_answer_cleanup`,
  same batch bounds), and the worker health of the pruning pass reports it
  under `command_answers`. `horsies_command_result` reads the answer of a
  command after the caller's commit: an unexpired answer row, else a live or
  history task with the command id, else `NOT_RECORDED` (not committed,
  rolled back, nothing written, or past its retention). A command id that a
  live task, a history task or an answer row (expired or not) holds already
  is refused with `23505` before any write; two transactions that use one
  command id at once are refused the same way when both write a task row or
  both write an answer row. `horsies_key_reservation_claim` now reads a
  found reservation `FOR KEY SHARE` (it read it `FOR UPDATE`): a send that
  replays a key or is refused by it, in a caller's transaction or in a plain
  send, no longer makes the end of the key's task or another send of the key
  wait; a send that claims a key still holds its new reservation until its
  transaction ends. The core builds the statement from a checked send
  (`CheckedSend::send_in_statement`), maps its row
  (`SendInStatement::answer`), classifies a driver error by its SQLSTATE
  (`42883`/`42P01` read the stored line on the app's handle:
  `ReleaseLineNewer`, `ReleaseLineSuperseded`, `HorsiesSchemaMissing`, or `ReleaseLineNotRead`
  when that read fails; class `40` and `08` retry the whole transaction),
  installs the schema on the app's handle by its schema mode before the
  first send (`PostgresBroker::send_in_installation`, as a plain send does),
  and reads answers (`PostgresBroker::task_send_command_result`). The
  catalogs of the send are defined once in the core: `TaskSendInError` (each
  variant states the caller's transaction after it and its retry rule),
  `CommandResult`, `TaskSendApplied`, `TaskSendRefused`, `CommandReadError`,
  `LineReadFailure`, `TransactionNotUsableReason`, `CommandId` (a UUIDv7 in
  canonical text). The producer manifest gains the required field
  `app_databases`, a map from an app database name (1 to 63 bytes of
  `[a-z][a-z0-9_]*`, at most 64 entries) to its location
  (`SAME_AS_HORSIES_DATABASE`); every client sends an empty map until its
  send in the caller's transaction exists. Breaking: a hand-written producer
  manifest without `app_databases` is refused, and
  `horsies_core::manifest::producer_manifest` takes the declared app
  databases as a third argument. The migration adds one table and three
  functions, replaces `horsies_key_reservation_claim` in place and changes no
  table: `Online`.

- **Core: the release line check at the first operation, and the line watch
  of a running worker. Breaking.** Every handle reads the stored release line
  once, before any migration, in every schema mode. For a Rust or TypeScript
  handle the read runs at its first send, workflow start, result read, task
  or workflow info read, or health read; for a Python handle at
  `ensure_schema_initialized` or its first operation; for a worker at its
  start. A database at a newer line, an older line, an advance from an older
  or a newer line, or (for a handle that does not install) no line refuses
  the process at once with `BrokerError::ReleaseLine`
  (`ReleaseLineRefusal::Newer`, `NotYetAdvanced` or `Superseded`), not
  retryable; an advance from the build's line that migrates refuses every
  process as `Superseded`. A requested advance from the build's line refuses
  a worker while the advance holder lock is held; when no session holds it
  (the advance was abandoned) the worker withdraws the request
  (`horsies_withdraw_line_advance`) and starts; producers continue during the
  drain and withdraw nothing. A stored line that changes during the check
  gives `BrokerError::ReleaseLineChanged` (retryable).
  - `ObserveOnly` and `AssumeInitialized` handles still run no schema
    statement, but they now read the line: such a handle is now refused on an
    empty database, on a database before migration 1012, on a database of
    another line, and while an advance from its line migrates, where before
    it ran. The Python and TypeScript `install_schema` of those modes now
    connect: a database that cannot be reached gives `SCHEMA_INIT_FAILED`
    (retryable) where it gave `SchemaInstallNotRun` / `notRun`. The Python
    scheduler with `ASSUME_INITIALIZED` now waits for the database at its
    start (`horsies scheduler` retries the schema step with the worker
    resilience settings), where before it started at once.
  - An install reads the line before it waits for the install lock, and again
    under the lock before its first migration: an install that waited while
    another installer settled another line is refused and applies nothing. An
    install into an empty database or a database with no settled line runs and
    settles the build's line; a schema before migration 1012 is refused (only
    `horsies upgrade` installs into it).
  - The liveness probe of a running worker reads the stored line (one
    statement every 5 s, in place of `SELECT 1`; the new function
    `horsies_release_line_stage()` of migration 1012 reads no `pg_locks`). A
    server refusal of that read keeps the lock confirmed; a connection failure
    or a timeout is a lost lock, as before. An advance requested from the
    worker's line stops the worker: it stops claiming, drains, deletes its own
    liveness row while it holds the lock (only after a clean stop: every end
    written, no claimed row left, the runner heartbeats not failed closed;
    `horsies_end_worker_liveness` now answers `OWNS_ROWS` and keeps the row of
    a worker that owns a CLAIMED or RUNNING row), releases the lock and exits
    with code 82 ("superseded"); a stop that ends with an
    error exits with that error. A database at no settled line or at a line
    below the worker's (the line moved back, for example a restore) stops the
    worker the same way: it stops claiming, drains, keeps its liveness row and
    ends with `BrokerError::ReleaseLine` (`NotYetAdvanced`), exit code 1. A
    database that moved past the worker's line while it ran (it missed the
    request) makes the worker fail closed with exit code 82: every child that
    holds a task is killed and the process ends with no drain. A worker
    refused at its start still ends with the boot cause `DATABASE_REFUSED` and
    exit code 1.

- **A claim of a task name that the worker does not register waits for a
  worker that can run it.** A claim selects rows by queue and class, not by
  task name, so during a rolling deploy (or with worker images that register
  different task sets) a worker can claim a row of a name that it does not
  register. Before, it ran the row and the row failed with
  `WORKER_RESOLUTION_ERROR` also while another live worker could run it. Now
  each worker publishes its capability with each take of its liveness lock,
  before its first claim: the task names it registers, the queues it claims
  and the execution classes it serves (migration 1020: the table
  `horsies_worker_capabilities`, one row per distinct capability, and the
  columns `capability_hash`, `draining` and `lock_free_seen_at` on
  `horsies_worker_liveness`; `horsies_take_worker_liveness` takes three more
  arguments, at most 100,000 task names and 100,000 queues). A row of an
  unregistered name goes back to its queue with no attempt charged and is
  not claimed again for one to two seconds (a random wait per row), while a
  live worker that is not draining registers the name, claims the row's
  queue and serves the row's class (`horsies_release_unregistered_claims`).
  The returning worker then skips that task name in its claims for 30
  seconds (`horsies_claim`, `horsies_claim_plan` and
  `horsies_claim_candidates` take `p_skip_task_names`, at most 256 names),
  so the rows go to the workers that can run them. The wait of such a row
  is not bounded by the one to two seconds: it ends when a worker that can
  run it claims it. A worker whose liveness lock is free counts for its
  regain bound from the first return or sweep of ended workers that found
  the lock free; the sweep deletes such a liveness row only after that
  bound. With no such worker the claiming worker runs the row, and it fails
  with `WORKER_RESOLUTION_ERROR` as before. A worker marks its liveness row
  draining when its stop begins (`horsies_mark_worker_draining`), and its
  stop waits for that write before it frees the lock. A return does not
  make the claim pass run again at once. A failed return statement does not
  hold back the registered rows of the pass: they are dispatched. New
  release reason `registered_elsewhere` (`ReleaseReason::RegisteredElsewhere`,
  event value `REGISTERED_ELSEWHERE`; event contract version 13). Docs:
  Deploying Code Changes describes the rolling deploy, the skip and the
  costs, and gives worker images with different task sets their own queues.

- **Python: repr and equality of a workflow node stay linear in the chain
  length.** `repr` and `==` of a `TaskNode`, a `SubWorkflowNode` and a
  `WorkflowSpec` read the linked nodes of `waits_for`, `args_from` and
  `workflow_context_from` by value, so the work doubled with each chained
  node (a chain of 16 nodes gave a repr of 42 MB; a chain of 20 gave 674 MB
  and an `==` of 6 s). A node now shows a linked node by target name and
  `node_id`, and `==` compares the links by the same pair, one level deep.
  Two nodes with different links, or with different `args_from` keys, are
  still not equal. The repr text of a node changes: a linked node appears as
  `task_name[node_id='...']` and no longer as a full nested repr. Nodes stay
  unhashable.

- **The worker stop waits for every end write (breaking for process
  supervisors).** After the pools stop, the stop waits for the end writes
  for the outcome write drain, in place of a fixed 30 s: the longer of the
  end-write span of a held end (the smaller of the regain bound and
  `finalizing_stale_threshold_ms`) and `runner_heartbeat_interval_ms`, plus
  10 s for the cancel of the last statement; with no outage tolerance,
  `runner_heartbeat_interval_ms` plus 10 s. Each end write stops by itself
  within it: a held end at the end of its end-write span, and an end that is
  not held after its one send. That one send must start and end within the
  smaller of `runner_heartbeat_interval_ms` and
  `finalizing_stale_threshold_ms` after the end is read: a plain success
  that waits longer in the finalize batcher queue is answered as not sent,
  and stale recovery ends its row. So a database outage during a stop no
  longer drops a held end with no settlement. A write still running after
  the drain is cancelled, and each cancelled end write is logged with its
  task; when an end whose write did not settle is among them, the stop logs
  a defect at error level. The finalize batcher close keeps 10 s, the cancel
  end of a statement. A claim pass that runs at the stop now ends after the
  statement it is in: the workflow filter, the class return and the start
  count do not run, and no row of the pass is dispatched. After the outcome
  write drain, the stop returns every row still claimed by the worker to
  its queue, with a `ClaimReleased` event (`PoolStopping`) per row and one
  wake per queue: the rows of a cut claim pass, of a claim statement whose
  commit was unknown and that committed by then, and of a release that
  failed. These rows no longer wait for their claim lease. A claim
  statement whose cancel did not reach the server can still commit after
  this release (core statements carry no server `statement_timeout`); its
  rows wait for their claim lease (`claim_lease_ms`, 60 s by default), after
  which any claim pass takes them again. The lock release bound that each
  worker records in its liveness row is the claim statement in flight
  (`runner_heartbeat_interval_ms` + 10 s for a claim budget up to 1,000
  tasks) + `drain_timeout` + 60 s (a slot still running after the drain
  timeout gets two kill waits of 30 s) + the outcome write drain + 10 s +
  the release of the claimed rows (`runner_heartbeat_interval_ms` + 10 s for
  a claim budget below 10,000 tasks) + 77.5 s (the handler child stop with
  its two kill waits, the stop of the two watchdogs and the stop of the lock
  holder); the worker stop bound adds 30 s for the reap of the children. The
  worker logs both at start. Set the stop grace of the process supervisor
  (for example Kubernetes `terminationGracePeriodSeconds`) to at least the
  worker stop bound. With the default `drain_timeout` and recovery config it
  is 597.5 s with no outage tolerance, 662.5 s with a 60 s tolerance on one
  host, and at most 717.5 s for any tolerance. Breaking (Rust):
  `worker::worker::OUTCOME_WRITE_DRAIN` is removed;
  `finalize_batch::stop::drain_then_close` and `OutcomeWritesStopped` are no
  longer public; `worker::claim_pass::claim_for_dispatch` takes the stop
  token and returns `ClaimPassEnd` (`Ran` or `CutAtStop`).

- **Worker: host suspend detection on Linux.** With `fail_stale_running` on,
  the runner beat watchdog of a worker on Linux reads `CLOCK_BOOTTIME` next
  to the monotonic clock at each watch (every 250 ms). When the boot clock
  moved more than the monotonic clock by at least one watch interval, the
  worker's kernel went through a suspend (suspend to RAM, suspend to idle,
  hibernate): the beat writer runs one pass at once, so the runs whose
  claims were recovered during the suspend are found and stopped without
  waiting for the next beat interval. Every suspend arms a check in two
  stages. A pass that started after the suspend must get an answer from the
  beat statement by the end of the fail-closed window counted on the boot
  clock (half of `running_stale_threshold_ms`), and never sooner than two
  beat attempts plus the first retry wait (2 x (interval + 10 s) + 250 ms:
  22.25 s at a 1 s interval, 80.25 s at 30 s). The claim-state read of its
  misses must then end within two reads (2 x (2 s + 5 s + 10 s) = 34 s) of
  that answer; a pass with no misses ends the check at its answer. When
  that read fails, the watchdog asks the writer for one more pass at once,
  one time per suspend, and the read of that pass is the second read.
  Otherwise the worker fails closed with exit code 77, as when its beats
  stop; the log line names the cause (`reason` = `beats_overdue`,
  `resume_unanswered` or `resume_unconfirmed`). The windows and the child
  claim leases still count on the monotonic clock: a suspend alone stops no
  run whose claim holds. A hypervisor pause, a live-migration stop or a
  stop of the VM process does not go through the kernel's suspend path:
  both clocks stop or move together, and no suspend is seen. On other
  platforms, and when the boot clock cannot be read (logged at startup),
  the watchdog reads the monotonic clock only and sees no suspend; after a
  resume, the next regular beat pass finds the lost runs.

- **Worker: the run lease of a child.** With `fail_stale_running` on, each
  child that holds a run has a run lease: the run frame carries the first
  one, computed when the frame is sent, and after each covered runner beat
  pass the worker sends each child that holds a run a renewal. The lease is
  the fail-closed window (half of `running_stale_threshold_ms`) less the time
  since the coverage start of the newest covered pass, so it ends when the
  worker's beat watchdog would fail closed, before the reaper may recover
  the rows. A child counts the lease on its monotonic clock from the receipt
  of its frame; when it ends while the child holds a run, the child ends
  itself with the new exit code 83 (`RUN_LEASE_ENDED_EXIT_CODE`) and every
  run it holds. That exit waits at most 100 ms for its log line, then ends
  the process at once: it runs no exit handler and flushes no buffered
  output, so a log stream that blocks (a full pipe) cannot delay it. This
  covers a worker process that cannot act (stopped with SIGSTOP, or
  stalled), also before its first beat pass. The worker writes
  the crash end of each run of such a child, as for any lost child; its
  crash reason reads `exit code 83 (the run lease ended)`, and the claim
  fence decides whether it applies. A child with no run ignores the lease;
  with `fail_stale_running` off no lease is enforced. Across a host suspend
  the child's monotonic clock stops with it, so a suspend alone never ends a
  child. The Python child reads the worker's frames on a native thread of the
  core (`horsies._core.ChildFrameLink`), where the lease of each frame is
  recorded at its receipt, and its lease watch and exit are native too: a
  task body that holds the GIL, for example in a C call, delays none of them.
  That exit flushes no Python buffer. Protocol version 6: the run frames
  carry `run_lease`, and the parent frame `run_lease` renews it (a
  version-5 child and a version-6 worker refuse each other by the protocol
  check). Breaking: log and alert rules that read child exit codes see code
  83.

- **Core: a lost start reply goes back to the queue (migration 1016).** When
  a child cannot confirm the start of its attempt (the reply of the start is
  lost or late), it runs no task code and the worker releases the attempt with
  the new function `horsies_release_unstarted_attempt`. The function returns
  the row to `PENDING` in its class, fenced on the worker and the claim
  generation, from `CLAIMED` (`RELEASED_CLAIMED`: the start did not commit) or
  from `RUNNING` with no finalizing marker (`RELEASED_STARTED`: the start
  committed and its reply was lost). It writes no attempt row and keeps the
  retry count; a workflow node stays `RUNNING` with its first start time. Any
  other row is `NOT_HELD` and is not touched. Before, a start that committed
  left the row `RUNNING`, and stale recovery ended it `WORKER_CRASHED` with no
  body run (`FAILED` without `WORKER_CRASHED` in `retry_for`). The release is
  an end of the attempt: it is held and sent again within the end-write span,
  and a span that ends settles as `EndWriteSpanEnded`; each send again counts
  in `horsies.finalize.retries` with the new stage value `unstarted_release`.
  The release of a claim that no child took keeps `horsies_release_claims` and
  its three sends. A Rust or TypeScript child no longer releases the claim
  itself after a failed start: the worker's release is the only write, as for
  a Python child. A start that fails with an error that no resend clears (an
  answer that does not decode, a row outside the function's contract, a
  refusal that the same statement meets again) is not an unconfirmed start:
  the worker charges its attempt (see the entry of migration 1018). New
  counter `horsies.finalize.unstarted_released` with
  the label `from` (`claimed`, `running`; Prometheus
  `horsies_finalize_unstarted_released_total`). An added function is not a
  contract change: the contract snapshot gains one line and the release line
  stays 2. The migration declares `Online`.

- **TypeScript: the idempotency key horizon. Breaking: `idempotencyKeyHorizon`
  is required in `AppConfigInput`.** The horizon is a `Temporal.Duration` in
  days and smaller units, a whole number of microseconds, from 1 microsecond
  to 1825 days. A task declares its own with `defineTask({ ...,
  idempotencyKeyHorizon })`, and a send names one for its key with
  `idempotencyKey: { key, horizon }` (`IdempotencyKey`; a plain string key
  stays valid). A keyed send takes the key's horizon, else the task's, else
  the app's; `resend` sends the horizon of the first send
  (`TaskSendPayload.idempotencyKeyHorizonMicros`). `Horsies.create` refuses a
  horizon outside its bounds with `HRS-233` (`KEY_HORIZON_INVALID`), and the
  horizon of a task above the retention period of its queue's class with
  `HRS-234` (`KEY_HORIZON_ABOVE_RETENTION`). A send whose horizon is above the
  period of its own class is `VALIDATION_FAILED`, and nothing is written.
  `check` prints the app's horizon and the horizon of each task with its
  source, in the core's words.
- **The idempotency key horizon (Python, Rust; migrations 1014 and 1015).
  Breaking: `idempotency_key_horizon` is required in
  `AppConfig`.** The key horizon is how long an idempotency key holds its
  task after the task ends. It is declared at three levels, and a send takes
  the key's, else the task's, else the app's: `AppConfig.idempotency_key_horizon`
  (required, no default); the task (Python `@app.task(...,
  idempotency_key_horizon=timedelta(...))`, Rust attribute
  `idempotency_key_horizon = KeyHorizon::from_days(n)`, evaluated at compile
  time); the key (Python `with_options(idempotency_key=IdempotencyKey(key,
  horizon=timedelta(...)))`, Rust `IdempotencyKey::new(key)?.with_horizon(...)`).
  Each horizon is 1 microsecond to 1825 days: Python `timedelta`, Rust
  `KeyHorizon` (`from_micros`, `from_seconds`, `from_minutes`, `from_hours`,
  `from_days`, `from_duration`; refusal `KeyHorizonInvalid`, code
  `KEY_HORIZON_INVALID`, HRS-233). The horizon of a task (its own, else the
  app's) above the retention period of its queue (`queue_retention`, else the
  30-day default) is refused when the task is defined or registered
  (`KEY_HORIZON_ABOVE_RETENTION`, HRS-234). A send whose horizon is above the
  period of its own class is `VALIDATION_FAILED`, and nothing is written; a
  record kept forever caps the horizon at 1825 days. The send payload of a
  resend carries the horizon (Python `TaskSendPayload.idempotency_key_horizon_micros`).
  `check` prints the app's horizon and the horizon of each task with the
  level that declares it. Removed: the 24-hour default, the Python
  `PostgresBroker(idempotency_reservation_window=...)` argument, the
  `idempotency_reservation_window` field of the manifests, the core broker's
  window constructors (`connect_with_idempotency_reservation_window`) and
  `BrokerError::InvalidIdempotencyReservationWindow`. Rust
  `TaskSendOptions::idempotency_key` takes an `IdempotencyKey` (refusal
  `IdempotencyKeyInvalid`, which converts into `TaskSendError::ValidationFailed`
  with `?`), not a `String`. A JSON or TOML config needs the key
  `idempotency_key_horizon_micros` (a number of microseconds; a refused value
  names `KEY_HORIZON_INVALID`). Migration 1014 raises the
  bound of `horsies_key_reservation_claim` and of the CHECK
  `horsies_key_reservations_window_range` from 30 days to 1825 days (the CHECK
  is added `NOT VALID`); migration 1015 validates the CHECK in its own
  transaction. Both are `Online`. The rerun's reservation window
  (`RerunEnqueuePolicy`) keeps its 30-day bound.

- **Core: migration locking.** Each migration declares how it locks the
  tables that a live worker uses: `Online` (catalog changes, new functions
  and tables) or `Exclusive` (a table rewrite, or a full read of an existing
  table under ACCESS EXCLUSIVE, such as a CHECK validated in the same
  transaction; migrations 1001-1006 and 1012). The transaction of each
  migration sets `lock_timeout` before its text. `lock_timeout` bounds each
  lock wait of the transaction, so one run can wait up to the number of lock
  waits in the migration times the wait, and up to 5 runs. `Online`: the smallest
  outage tolerance of the live workers (liveness rows whose advisory lock is
  held; a row with a free lock does not count) and the installer's
  `pool_timeout_seconds`. `Exclusive`: the installer's `pool_timeout_seconds`.
  The wait is at least 1 ms (PostgreSQL reads 0 as no limit): a live worker
  with `OutageTolerance.none()`, or with no recorded tolerance, gives 1 ms. A
  migration that meets its wait (SQLSTATE 55P03) rolls back and the install
  runs again, as after a deadlock, at most 5 runs; then the install fails with
  the retryable statement error of the last run, whose statement name is the
  migration's script name (it carries the version); the version and the wait
  are logged.
  Each migration also declares its contract change: `Compatible`, or
  `NeedsAdvance` (a build of the older line cannot run beside it). A
  migration that is `Exclusive` or `NeedsAdvance` runs only in an advance:
  pending on a database settled at the build's own release line, it stops
  the install with a panic that names it (a release defect). The contract
  snapshot lists each such migration (`migration <version> ADVANCE`).

- **Core: the worker claims nothing while its liveness lock is not held.**
  The claim loop claims nothing, and starts no row held for its queue cap,
  while the liveness lock is lost or taken again with no confirmation yet.
  The first confirmation after the loss opens the claim gate again and wakes
  the claim loop. Before, an idle worker past its regain bound could claim
  when the database came back, before it took its lock again; its liveness
  watchdog then failed closed (exit 79) and killed the new tasks.

- **Core, Python and Rust: the installation id (migration 1013).** Migration
  1013 adds the table `horsies_installation` (one row) with an installation id
  from `gen_random_uuid()`; no later migration changes it. A handle reads the
  id once and keeps it. `check --live` prints the line `installation id:
  <id>` (or `not recorded`, or `none` for a database with no installation
  table) after the crash rules; Python prints it before the tracing line.
  Breaking (Rust): `Horsies::check_live` and `blocking().check_live()` return
  `LiveCheckPassed` (`check()` gives the `CheckPassed`, `installation()` the
  `RecordedInstallation`). Python: `Horsies.check_live()` returns
  `LiveCheckPassed` or the `ValidationReport`; `check(live=True)` is
  unchanged. The new command `installation reset --current <id>` (Python
  `horsies installation reset <module> --current <id>`, Rust `<binary>
  installation reset --current <id>`) gives the database a new id when it
  stores `<id>` (`horsies_reset_installation`); a database that stores another
  id is not changed, so a repeat changes nothing. Run it on a database restored
  from a dump of another horsies database, before any process of the copy
  starts: the two databases share the id until one is reset. A running process
  keeps the id it read until it restarts. The first start of this build applies
  the migration; it adds one table and one function and changes no table.
  A failed read of the installation id in the live check has its own error
  code, `CHECK_INSTALLATION_READ_FAILED` (HRS-232). A reset whose statement was
  sent and whose answer is lost or unreadable is reported as outcome unknown:
  the new id may have been committed, and the text says to run `check --live`
  (an id other than the one named means the reset happened). A reset that
  fails before the statement runs, or that the server refuses, reports that
  nothing was changed.

- **A run whose claim is lost is stopped (breaking).** When the runner beat
  of a held run does not land, and after the cancel listener lost notices,
  the worker reads the claim state of each run (`horsies_run_claim_states`)
  in place of the operator cancels only. A run whose claim is lost
  (recovery put the row back, another claim took it, it is in history with
  another end, or no row exists) gets a stop with the cancel cause
  `CLAIM_LOST`: Python `CancelCause.CLAIM_LOST`, Rust
  `CancelCause::ClaimLost`, TypeScript `"CLAIM_LOST"` (the `cause` of the
  reason of `runtime.signal` and of `runtime.cancelState()`). A held run is
  never stopped, whether it is not started, running or finalizing, and
  neither is a run whose own end is in history. An `ISOLATED` run is killed `cancel_grace_ms` after the stop when
  the task declares a grace, else at once; its effects that no fencing token
  guards can go on next to the new attempt for up to that grace. A
  `SHARED_ASYNC` run gets the cancel at its next `await` and the cancel rounds
  after its grace. A `SHARED_THREAD` run reads the cause; a thread cannot be
  stopped, so its child takes no new task from the stop on, and is killed when
  no task in it has time left (at the latest at the `timeout_ms` of the tasks
  it holds). The worker writes nothing for a stopped run
  (`AttemptRecorded` with `NotHeld`). The event value `AttemptEnd` gains
  `ClaimLost { end: LostClaimEnd }` (event contract version 10); the
  parent-child protocol is version 5 (`cancel_run` carries its `cause`). The
  runner beat statement also answers, on the beat connection, for each held
  run that gets no beat (CLAIMED, or RUNNING with the finalizing marker, at
  this worker and claim generation). A beat pass counts as covered for the
  fail-closed watchdog when each run it sent got its beat or was answered as
  held; a run with neither answer is a miss, and the pass counts only once
  the claim state of each miss was read. The SQL function
  `horsies_cancelled_runs` stays for a worker of an earlier build.

- **Core: held ends count for liveness and gate the claims.** The worker
  keeps a registry of the attempt ends whose writes wait, bounded by its seat
  count and by its resolved `held_results_budget` (bytes). The liveness
  watchdog counts a held end as a held task, so a worker that holds only ends
  fails closed (exit 79) past its regain bound, as it does for a running task.
  The runner heartbeats, the cancel routing and the fail-closed kill read
  only the dispatches that children run. The claim loop claims nothing while
  the held ends are at the seat count or the free part of the budget is below
  one seat's share. New gauge `horsies.finalize.held_bytes` (Prometheus
  `horsies_finalize_held_bytes`). A Prometheus name whose metric name ends
  with its unit no longer repeats the unit.

- **A finished task's end survives a database outage up to the declared
  tolerance (breaking).** The outcome writer reads each end once, builds its
  stored envelope once, and holds the end in the held ends with the byte
  length of its stored payload. A held end is sent again for its end-write
  span, `min(regain bound, finalizing_stale_threshold_ms)` from the read, in
  place of three retries (about 3.5 s). Each send has the end-write deadline
  `min(runner_heartbeat_interval_ms, time left in the span)`; the wait between
  sends starts at 0.5 s, doubles up to 5 s, and ends early when the liveness
  lock is confirmed again after a loss. An end that is not held
  (`OutageTolerance.none()`, the held ends at the seat count, or a result
  larger than the free part of `held_results_budget`) gets one send at once,
  whose deadline is `min(runner_heartbeat_interval_ms,
  finalizing_stale_threshold_ms)`; it is never dropped before that send. In
  the finalize batcher, a plain success whose span ended while it waited for
  its batch is not sent, and a row with less than
  `runner_heartbeat_interval_ms` of its span left is written alone, so no
  row cuts the deadline of another row. A `TASK_TIMEOUT` write hands over to
  its crash-recovery form after four failed sends, within the same span; the
  crash-recovery form sends nothing when the span ended first. An attempt
  counts as held for the liveness watchdog from the moment its child takes
  the run to the end of its write, with no gap, also when its end is not
  held and gets its one send. The hold of an end is given back when phase 1
  of its write ends, before phase 2 of a workflow task and before the claim
  loop is woken. The claim gate counts an end on its way from its slot to
  its writer as a held end. The event value `AttemptRecord.RetriesExhausted`
  is renamed `AttemptRecord.EndWriteSpanEnded` with the field `last_send`
  (`ROW_UNCHANGED`, or `COMMIT_UNKNOWN` once any send of the end may have
  committed; the new closed type `SpanEndState`) (event contract version 11;
  Python `AttemptRecordEndWriteSpanEnded`, Rust
  `AttemptRecord::EndWriteSpanEnded { last_send }`; TypeScript
  `AttemptRecordEndWriteSpanEnded`, `SpanEndState`). The release of a claim
  that no child took keeps its three sends; when they fail it records
  `AttemptRecord.LeftToRecovery` in place of `RetriesExhausted`, and the
  claim lease returns the row. New gauge `horsies.finalize.held_ends` and
  counters `horsies.finalize.unheld_ends` and `horsies.finalize.span_ended`
  (Prometheus `horsies_finalize_held_ends`,
  `horsies_finalize_unheld_ends_total`, `horsies_finalize_span_ended_total`).
  While the claim gate of the held ends is closed, the worker also starts
  none of the rows that wait for their queue cap. Breaking (Rust):
  `FinishWorkflowSuccess.result_json` and `PlainSuccess.result_json` are
  `Arc<str>`: a send again shares the text.

- **Core: the release line (migration 1012). Breaking: a cluster runs one
  release line.** The release line is the number of the cluster contract
  (`core/contract/release_line`, now 2). Migration 1012 adds the table
  `horsies_release_line` (one row) and a write fence. The migration writes no
  row: the install writes the first row, settled at the line of the installing
  build, in the transaction of the last migration it applies
  (`horsies_settle_first_line`); until then the fence admits no line. The
  producer functions `horsies_enqueue_task`, `horsies_fire_schedule`,
  `horsies_workflow_start`, `horsies_cancel_task`, `horsies_workflow_pause`,
  `horsies_workflow_resume` and `horsies_workflow_cancel` take the writer's
  line as their last argument and refuse a line that the database does not
  admit, with SQLSTATE `HR001` (the writer's line is older; not retryable) or
  `55H02` (it is newer, or an advance migrates; retryable). Nothing of a
  refused write commits. The functions of the advance are added
  (`horsies_request_line_advance`, `horsies_begin_line_migration`,
  `horsies_settle_line_advance`, `horsies_withdraw_line_advance`,
  `horsies_release_line_state`, `horsies_live_workers_below_line`,
  `horsies_end_worker_liveness`); no command calls them yet.
  `horsies_begin_line_migration` answers `WORKERS_LIVE` and changes nothing
  while a worker of a line below the target holds its liveness lock, and it
  refuses a transaction that is not `READ COMMITTED`; it and
  `horsies_settle_line_advance` refuse `lock_timeout = 0` (SQLSTATE `25000`).
  Each worker records its release line, regain bound, outage tolerance and
  lock release bound in its liveness row (`horsies_take_worker_liveness`
  takes them and answers `TAKEN`, `HELD_ELSEWHERE`, `LINE_SUPERSEDED` or
  `LINE_NOT_YET_ADVANCED`); a worker whose line is not the settled line does
  not start. The reaper's owner read (`horsies_unheld_worker_owners`) also
  returns each owner's recorded regain bound. A send, workflow start, cancel,
  workflow pause, resume or cancel that meets a function that an advance
  dropped (SQLSTATE `42883` or `42P01`) is the error
  `BrokerError::ReleaseLineNewer` when the stored line moved past the
  build's line (`RerunError::ReleaseLineNewer` for a rerun in the handle's
  own transaction). The earlier signatures are dropped: stop every worker,
  scheduler and producer of an earlier build before the first start of this
  build.

- **Rust: `CallerTransaction` has a second required method, `sql_state`
  (breaking for a user-written adapter).** `fn sql_state(error: &Self::Error)
  -> SqlStateOf` classifies a driver error by SQLSTATE: `Database(SqlStateCode)`,
  `DatabaseCodeAbsent`, `DatabaseCodeMalformed` or `NotADatabaseError`.
  `SqlStateCode` is a validated five-character code with `as_str()` and `class()`. `SqlxCaller` and
  `TokioPostgresCaller` implement it. An adapter of your own must add the
  method; there is no default.

- **Python, Rust and TypeScript: `check` prints the crash rule of each task.** After the
  declared error codes, the success text has the section `after a worker crash
  (WORKER_CRASHED):` with one line per task in name order: `ends FAILED on a crash; a crash is
  never retried` (no retry policy, or `WORKER_CRASHED` not in `retry_for`) or
  `retried after a crash, at most N attempts` (`WORKER_CRASHED` in `retry_for`,
  N is `max_retries + 1`). The lines say nothing about the retries of other
  codes. The core reads the rule from the stored task options as the worker
  does. The check
  adds no refusal and no warning. Rust: `CheckPassed::crash_rules()`, the types
  `CrashRule` and `AttemptCount`. Python: `Horsies.crash_rules()`, which
  returns `EndsFailed` or `RetriedUpTo` of `horsies._core`. TypeScript: the
  check text of the `horsies` CLI.

- **Core: migration 1011 adds `horsies_run_claim_states`.** For each run that
  a worker holds (task id and claim generation), the function returns one
  claim state: held (not started, running or finalizing), ended by the claim
  itself (a history row that only the claim writes, at the same worker and
  claim generation), cancelled by an operator, or lost, with the evidence of
  the loss (the live row is at another claim, the task is in history with
  another end, or no row exists). It reads only. The first start of this
  build applies the migration; it adds one function and changes no table.

- **The end of a stale attempt after a later attempt ended is a lost claim
  (migration 1010).** A terminal write fenced on the worker and the claim
  generation (the end of an attempt, the recovery of a run whose owner is
  gone, the owned cancel and abandon of a workflow node) that found in
  history an end of its own class from another claim (another claim
  generation or another worker) answered `ALREADY_APPLIED`, and the worker
  reported its end as written. It now answers `LOST_CLAIM`: the worker
  reports the end as refused, and a stale workflow success owes no phase 2.
  A repeated send of the attempt's own committed end still answers
  `ALREADY_APPLIED`, and so does a repeated stop of a task that ended as
  requeued `PENDING`, whose history row holds no claim. The first start of
  this build applies migration 1010: it replaces
  `horsies_terminalization_miss` in place and writes no row.

- **Python: `rerun_task_in` and `rerun_task_in_async` refuse a connection that
  cannot carry the rerun.** A connection with no open transaction, a connection
  in `AUTOCOMMIT` mode, and a connection whose driver connection reports no
  autocommit flag, or no driver connection, now return `TransactionNotUsable` (with `reason`,
  `subject` and `cause`) before any statement runs. Before, the rerun ran on
  such a connection and, in `AUTOCOMMIT` mode, committed at once. `RerunOutcome`
  has one more variant: a `match` that ends in `assert_never` needs the new
  case.

### Database outage tolerance (Python, Rust, TypeScript)

- **`database_outage_tolerance` is required in `AppConfig`.** It is
  `OutageTolerance.none()` (the worker holds no result through an outage) or
  `OutageTolerance.tolerate(duration=..., held_results_budget=...)` (Rust:
  `OutageTolerance::tolerate(duration, held_results_budget)?`). The duration is
  1 ms to 3,600,000 ms; the budget is a `ByteSize` from 1 byte to 16 GiB. A
  value outside its bound is refused with `OUTAGE_TOLERANCE_INVALID`
  (`HRS-230`). `AppConfig::from_database_url` takes the tolerance as its second
  argument. A JSON or TOML config needs the key `database_outage_tolerance`.
- **TypeScript: `databaseOutageTolerance` is required in `AppConfigInput`.** It
  is `OutageTolerance.none()` or
  `OutageTolerance.tolerate({ durationMs, heldResultsBudget })`, with
  `heldResultsBudget` a `ByteSize` (`ByteSize.mebibytes(256)`), and
  `WorkerProfileInput.heldResultsBudget` replaces the budget of one profile.
  `Horsies.create` refuses a value outside its bound with `HRS-230` and the
  path of the field.
- **A worker profile may replace the budget.** `WorkerProfile.held_results_budget`
  (`Option<ByteSize>` in Rust). With `OutageTolerance.none()` the override is
  refused with `HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE` (`HRS-231`).
- **The liveness regain bound follows the declared duration.** A worker fails
  closed after `T + O` without a confirmed hold of its liveness lock: `T` is
  the declared duration and `O` the regain overhead (5 s + 2 x the connect
  bound of the session URL + 5 s + 5 s). It was 60 s for every worker. With
  `fail_stale_running` on, a worker refuses to start when `T + O` would exceed
  the fail-closed window: half of `running_stale_threshold_ms` below `O`
  (`WINDOW_BELOW_REGAIN_FLOOR`, `HRS-229`, with the smallest value), or a
  duration above its maximum (`OUTAGE_TOLERANCE_ABOVE_MAXIMUM`, `HRS-228`, with
  the maximum). A config with `running_stale_threshold_ms` below 70 s (one
  host, defaults) is now refused at the start of the worker.
- **The reaper judges each worker by the regain bound that the worker
  recorded.** A reaper judges a worker gone when two of its passes find the
  worker's liveness lock free at one generation, the later pass at least the
  worker's owner-gone span after the earlier one. The span is the regain
  bound that the worker recorded in its liveness row at its last acquisition
  of the lock, plus 15 s. With one host and the default thresholds it is
  110 s for a 60 s duration, 75 s for a 25 s duration and 50 s for
  `OutageTolerance.none()`. In 0.8.x every worker had a regain bound of 60 s
  and the span was 75 s for every worker. A liveness row of a 0.8.x worker records no bound;
  such a worker is judged after 75 s, because those builds fail closed at
  60 s.

## 0.8.2 — 2026-11-30

0.8.2 adds the TypeScript client, the npm package `horsies` for Node 26
and Bun 1.4, and the npm package `@horsies/eslint-plugin`. The wheel, the four
crates and every npm package carry one version. The release also renames many
names of the Python, Rust and CLI surfaces to full words and closes more types
into unions, so most of these changes are breaking. The signed renames of the three clients are complete, and the docs have migration pages for 0.8.2 (Python and Rust).

### TypeScript client (npm package `horsies`)

- **A third client: the npm package `horsies`, for Node 26 and Bun 1.4.**
  It runs on the same core as the Python client and the Rust client, and
  loads the core as a prebuilt native addon. A database belongs to one
  client: the core refuses a database that another client installed.
- **Tasks and workflows.** `defineTask` and `defineWorkflow` declare the
  argument and result types with the `h.*` wire types or with zod schemas
  (`horsies/zod`); the signature is the stored form. `app.send` sends a
  task, `app.start` starts a workflow, and each handle reads its outcome.
  Every fallible call returns a `Result` with a closed union of named
  errors.
- **Workers, schedules and operations.** A worker runs tasks in the three
  execution modes, with worker profiles. The package also has schedules,
  cancellation, rerun (`horsies/rerun/pg`, `horsies/rerun/postgres`), the
  health reads, the monitoring queries, a mountable web UI handler,
  OpenTelemetry tracing and the `horsies` CLI.
- **Platform packages.** The native addon of each platform is in its own
  package: `@horsies/native-linux-x64-gnu` (glibc 2.17 or later),
  `@horsies/native-linux-arm64-gnu` (glibc 2.28 or later) and
  `@horsies/native-darwin-arm64`. Each is an optional dependency of
  `horsies`; an install runs no install script.
- **Lint rule.** The package `@horsies/eslint-plugin` has the rule
  `horsies/no-dropped-result`: an expression statement that drops a horsies
  `Result` is an error.
- **Release workflow.** `release.yml` builds, packs and checks the npm
  packages through `typescript-packages.yml`, and publishes them with the
  new input `publish_npm`. The wheel, the four crates and every npm package
  carry one version.
- **Rename: the read-error kind `storedResultUnreadable` is
  `resultDeserializationError`.** The kind still has the code
  `RESULT_DESERIALIZATION_ERROR`. A `switch` over the read errors names the
  new kind.
- **Rename: `TASK_LIST_ROW_BOUND` is `TASK_LIST_BOUND`.** The constant is
  exported from `horsies` with the value 10,000, the name that the
  core uses.
- **Rename: the parameter of `AttemptNumber.parse` is `number`.** The call
  is the same; the name shows in the signature.

### Added

- **Rust: `TestRun` installs the facts of a run for a unit test.**
  `TestRun::new(task_id, attempt, max_retries)` (optionally
  `.with_cancel_state(TestRunCancel::Requested { cause })`) with
  `run(future).await` for an async body and `run_blocking(|| ...)` for a
  blocking body. While the future or the closure runs, `task_id()`,
  `attempt()`, `max_retries()`, `retries_left()`, `fencing_token()`,
  `cancel_state()`, `is_cancelled()` and `cancelled()` of `TaskRuntime` give
  the installed facts, as in a worker child; they are gone when it ends.
  Core: `with_test_run_scope`, `with_test_blocking_run_scope`,
  `TestRunFacts` and `TestRunCancel`. This is the Rust form of Python's
  `TaskRuntime.for_test`.
- **`check` bounds the builds of the sub-workflow nesting walk.** The walk of
  one root workflow builds at most `MAX_CHECK_SUBWORKFLOW_BUILDS` (320,000, `MAX_WORKFLOW_NODES` times `MAX_SUBWORKFLOW_DEPTH`)
  child workflows; the builds grow as the children per build to the power of
  the depth (32), so the walk had no bound. At the bound the walk stops and
  `check` reports the new code `HRS-039` (`WORKFLOW_CHECK_BUILD_LIMIT`,
  Rust `WorkflowCheckBuildLimit`) once for that root. The core defines the
  bound; Python reads it from the generated `_catalog.workflow_bounds`.
  The sub-workflow depth limit `MAX_SUBWORKFLOW_DEPTH` (32) is now one core
  constant too: the Rust client reads it from `horsies_core`, and Python from
  the same generated module.
- **A shared thread child ends itself above its memory limit: exit code 81.**
  `ChildExitCode::MemoryLimit` (81, `MEMORY_LIMIT_EXIT_CODE`) is the code of a
  shared thread child whose resident memory went above `recycle_above` while
  it ran; `ChildHostExit::MemoryLimit` exits with it. The worker reads the end
  as a memory recycle (`ReplaceReason::MemoryLimit`), not as a crash of the
  child. A run that the child held is lost with it and follows the retry
  policy of its task.
- **Core child host: more start facts of a shared thread child, and the run
  in `BodySpans::close` (Rust core types).**
  `ChildStartFacts::SharedThread` holds `task_send_pool` (the connections that
  the task sends of the child share) and `recycle_above` (`MemoryLimit`:
  `AtMb(limit)` or `Off` for no limit) beside `seats`. The init frame of a
  shared thread child carries the limit in the new field `recycle_above`
  (`{"kind":"off"}` or `{"kind":"at_mb","mb":N}`, `N` from 1); the decoder
  refuses a shared thread init frame without it (`MissingField`).
  `BodySpans::close` takes the run that it closes as its first argument
  (`BodyRunKey { task_id, attempt }`, new). A client whose `open` returns
  `tracing::Span::none()` can name the run that ended.
- **`StoredTime` stores a time of day in Python's text (Rust).**
  `horsies::StoredTime` wraps a chrono `NaiveTime`. It writes `09:10:12` for a
  whole second, `09:10:12.500000` for a fraction (6 digits) and 9 digits for a
  part below the microsecond. chrono's own serde form writes a whole
  millisecond with 3 digits (`09:10:12.500`). The read takes any count of
  fraction digits. A plain `NaiveTime` keeps chrono's text.
- **`TaskRuntime` gives the attempt facts of the run.** `task_id` is the
  same on every attempt of a task. `attempt` is the attempt number: 1 is the
  first run, 2 the first retry. `max_retries` is the retry budget of the task
  (0 to 20). `retries_left` is `max_retries - (attempt - 1)`, and 0 past the
  budget; a non-retryable error code or `good_until` can end the retries
  before it reaches 0. They add no database round trip: the parent sends
  `max_retries` in the run frame, beside the attempt that it already sent
  (`max_retries` is a new field of the `run` and `shared_run` frames).
  - Python: `runtime.task_id` (`uuid.UUID`), `runtime.attempt`
    (`AttemptNumber`), `runtime.max_retries` (`MaxRetries`),
    `runtime.retries_left` (`RetriesLeft`). `MaxRetries.parse(number)` gives
    `Ok(MaxRetries)` for 0 to 20 or `Err(MaxRetriesRefused)`.
    `TaskRuntime.for_test(task_id=..., attempt=..., max_retries=...)` takes
    the facts (default 1 and 0). `run_task_runtime` takes the task id, the
    attempt number and the retry budget in place of a `FencingToken`;
    `runtime.fencing_token` is built from the task id and the attempt number.
  - Rust: `TaskRuntime::task_id()`, `attempt()` (`AttemptNumber`),
    `max_retries()` (`MaxRetries`) and `retries_left()` (`RetriesLeft`), each
    `Result<_, TaskAttemptRefused>`; outside a run they give
    `TaskAttemptRefused::NotInARun`. `horsies_core::run_task_attempt()` gives
    the `TaskAttempt` of a run. `RunFrame` and `SharedRunFrame` carry
    `max_retries`.
  - There is no global `current_attempt()`: the injected runtime is the only
    way to read the facts.
- **A named code for a node that is not in the workflow context.** The new
  `ContractCode` member `NODE_NOT_IN_CONTEXT` (Rust `NodeNotInContext`)
  means: the node has an id, but the context holds no entry for it (it is not
  in `workflow_context_from`, or its dependency did not finish). Python
  `WorkflowContext.result_for` and `summary_for` raise `NodeNotInContext`
  (a `RuntimeError` with `code`) in place of a bare `KeyError`.
  `WORKFLOW_CONTEXT_MISSING_ID` now means only "the node has no `node_id`";
  Python `WorkflowContextMissingId` carries that `code`. The core's
  `WorkflowContext::result_for`, `summary_for` and `output_for` give
  `NODE_NOT_IN_CONTEXT` for an id that is not in the context.
- **Child host: the stop of a host core ends the child.** `ChildApp` has
  the new field `host_core: HostCoreWatch`: `NoHostCore` (a Rust binary), or
  `Host` with a read that gives `HostCoreState::Running` or
  `Stopped(HostCoreStop { subject, cause })`. A task child reads it before
  each start write and before each finalizing marker. A stopped host core
  refuses the start (`OWNERSHIP_UNCONFIRMED`, no attempt charged), or keeps
  the result of the body and writes no marker; the frame says
  `child: ends_itself`, and the child exits with the new
  `ChildHostExit::CoreStopped` (code 80). A shared child ends after the first
  such frame. A TypeScript task child gives the state of its bridge core: a
  panic in a core background task of the child stops its core and no longer
  aborts the child, which ends with code 80 at the next start, after a body
  that returned, or at a core call that the stopped core refuses during a
  body.
- **Core: one builder of the producer manifest and one reservation window constant.**
  `horsies_core::manifest` gives `producer_manifest(&PostgresConfig, SchemaMode)`,
  `send_manifest`, `session_database_manifest`, `core_database_url`,
  `core_scheme_url` and `ReservationWindowMicros::DEFAULT` (24 hours, the window
  of the broker). The builder gives every refusal in field order as a
  `BrokerSettingRefused` with its catalog code: `HRS-213` for `pool_size` and
  `max_overflow`, `HRS-215` for a TCP keepalive or user timeout value. The Rust
  client calls the builder; its own copies are removed.
- **Worker snapshot: the claimed limit of the profile, not the seat count.**
  A worker whose profile sets no `claimed_per_worker` limit writes
  `max_claim_per_worker = 0` to its snapshot (it wrote the seat count).
  `WorkerStateSnapshot.claim_limits.claimed_per_worker` reads as
  `NoTaskLimit` for that worker and as `TaskLimit(tasks)` for a set limit, so
  "no limit, N seats" and "a limit of N" read apart. The effective limit with
  no limit is the seat count: the sum of the `capacity` values in
  `execution_class_budgets`. No schema change. Snapshots that a worker of an
  earlier build wrote keep the seat count and read as a limit.
- **A node result read tells no workflow, no node and no result apart.**
  The core's `PostgresBroker::workflow_node_result_read` gives `NodeResultRead`:
  `WorkflowAbsent`, `NodeAbsent`, `NotStored` or `Stored`. The new retrieval
  code `NODE_NOT_FOUND` (`RetrievalCode::NodeNotFound`) names a workflow that
  has no node of the id. Python has `ReadNodeNotFound`; Rust has
  `WorkflowReadError::NodeNotFound { workflow_id, node_id }`. The bridge
  classes of Python are `NodeAbsent` (new) and `WorkflowAbsent` (an id that no
  workflow has); `NodeResultNotStored` now means a node that exists and stores
  no result yet.
- **`NoWorkflowOutput`, the value of a sub-workflow node whose child has no
  output node (Python, Rust).** The core stores `Ok(null)` for that node. The
  read gives the one named value `NoWorkflowOutput`, as in TypeScript. In
  Rust, `NoWorkflowOutput` is a unit type: a definition with no output node
  declares `type Output = NoWorkflowOutput` for its sub-workflow node, and a
  handle typed `NoWorkflowOutput` reads such a workflow as
  `Succeeded(NoWorkflowOutput)` or its stored error. A stored value other than
  `null` does not read as `NoWorkflowOutput`.
- **Cancel: the unknown outcome has its own error.** `TaskActionError` has the
  new variant `OutcomeUnknown` (code `OUTCOME_UNKNOWN`; Python class
  `TaskActionOutcomeUnknown`, member `TaskActionErrorCode.OUTCOME_UNKNOWN`),
  with `message`, `retryable`, `task_id` and `cause`. The cancel statement
  was sent and its reply was lost: the cancel may have committed. A cancel
  again tells which: a committed cancel answers `TASK_NOT_CANCELLABLE` with
  `CANCELLED`. `DATABASE_OPERATION_FAILED` now means that nothing changed:
  the statement was not sent, the server refused it, or the connect failed.
  The web route answers both with 503 when the cause may clear, else 500. In
  the core, `CancelTaskError::OutcomeUnknown(StatementFailure)` is the new
  variant, and `TaskActionError::cancel_outcome_unknown` builds the error.
- **Monitoring reads and waits have bounds, in the core.** A call past a
  bound is refused with `INVALID_INPUT` (`DatabaseInvalidInput` in Python,
  `DatabaseOperationError::InvalidInput` in Rust), and nothing runs:
  - `WORKER_PING_WAIT_BOUND` (60 s): `ping_workers` with a longer wait. The
    upper bound of Python's `wait_ms` was `2**64 - 1`; it is 60,000.
  - `WORKER_HISTORY_ROW_BOUND` (10,000): `get_worker_state_history` with a
    `WorkerHistoryLimitNewest` / `WorkerHistoryLimit::Newest` count above the
    bound. `WorkerHistoryLimitAllRetained` / `WorkerHistoryLimit::AllRetained`
    reads at most the bound and is refused for a worker that holds more
    retained snapshots: no snapshots are returned in part.
  - `MAX_OPEN_EVENT_STREAMS` (256): `MonitoringHandler::subscribe_events`
    keeps at most this many event streams open. A stream requested past the
    bound is the degraded frame and the end, with a warning in the log; the
    core's `try_subscribe_events` returns `EventStreamsRefused { open, bound }`.
    Python's `subscribe_events_async` answers `EventStreamRefused`. A stream
    that ends frees its place.
- **Core: public constants for the client checks.**
  `horsies_core` exports the idempotency key bound
  (`IDEMPOTENCY_KEY_MAX_BYTES`, 255 UTF-8 bytes), the route of
  `QueueMode::Default` (`DEFAULT_QUEUE_NAME`, `"default"`, and
  `DEFAULT_QUEUE_PRIORITY`, 100), the defaults of a task schedule
  (`DEFAULT_SCHEDULE_ENABLED`, `DEFAULT_SCHEDULE_TIMEZONE`,
  `DEFAULT_MAX_CATCH_UP_RUNS`) and the bounds of `timeout_ms`
  (`MIN_TASK_TIMEOUT_MS`, `MAX_TASK_TIMEOUT_MS`). The Python package reads them
  from the generated `_catalog` modules `task_bounds`, `queue_defaults` and
  `schedule_defaults`; the Rust client reads the queue route from the core.
  No value changes.
- **Codegen model: the schema of the schedule pattern.**
  `horsies_core::manifest_schema::SCHEDULE_PATTERN` lists the types of the
  `pattern_json` text of the scheduler manifest, in render order: `Weekday`,
  `Month`, the five pattern records, `CronNumericTerm`,
  `CronEnumTerm<Weekday>`, `CronEnumTerm<Month>`, `DaySelector`,
  `CronSchedule` and `SchedulePattern`. `pattern_json` stays text, so the
  scheduler manifest does not change. The Python package keeps its own
  pattern models; the Python renderer does not render this module.
- The bounds of the pattern fields are public constants of
  `horsies_core::core::config::schedule` (`INTERVAL_EVERY_SECONDS`,
  `HOURLY_MINUTE`, `HOURLY_SECOND`, `MONTHLY_DAY`,
  `CRON_MINUTE`, `CRON_HOUR`, `CRON_DAY_OF_MONTH`, `CRON_NUMERIC_VALUE`,
  `CRON_NUMERIC_STEP`, `CRON_ENUM_STEP`, `CRON_MONTH_SPAN`,
  `CRON_WEEKDAY_SPAN`). The pattern rules read them; their messages do not
  change.
- **Child host: the run handle and host-held work.**
  `horsies_core::current_run()` gives the `RunHandle` of the current async
  run, or `RunHandleRefused::NotInAnAsyncRun` outside an async body and on
  the thread of a blocking body. `RunHandle` is `Clone + Send + Sync`.
  `RunHandle::register_host_work(name)` registers a piece of work that a
  host program runs outside the Rust runtime; it counts toward
  `MAX_RUN_WORK` and is refused with `HostWorkRefused::RunEnded` or
  `TooMuchWork { bound }`. A cancel round asks a `HostWork` to stop
  (`HostWork::stop_requested`, `HostWork::stop_state`) with a
  `WorkStopCause`, `RunCancelled { cause }` or `LeftWork`, and does not
  remove it. The piece leaves the run at `HostWork::end` or at a drop. A
  piece alive after the rounds is named in `left_work_stuck`,
  `leftover_stuck` or `run_stuck`, and the run keeps its seat until the
  piece ends. Work of `spawn_in_run` and the Rust client do not change.
- **Worker manifest: one builder of the config sections.**
  `horsies_core::worker_manifest::config_sections(&AppConfig)` builds the
  sections of a worker manifest that the app config gives: every profile,
  the queue and claim settings, and the recovery, retention, resilience and
  payload sections (`ConfigSections`). A value outside the bound of its
  manifest field is refused with `ManifestBoundRefused { field, min, max }`.
  `field` is a `ConfigField`; `ConfigField::segments` gives its path in the
  core's config text as `FieldSegment` values (`Member`, `Position`, `Key`),
  and each client renders the path in its own form. The Rust client builds
  its sections with it; its refusal texts and paths do not change.

### Changed

- **Breaking: renamed items of the Rust client and the core.**
  - Rust `WorkflowContextError::NotInContext` is `NodeNotInContext`. The code
    `NODE_NOT_IN_CONTEXT` is unchanged.
  - The variants of `AppConfigError` are `InvalidQueueMode`,
    `InvalidClusterCap`, `InvalidPrefetch`, `InvalidKeepalive`,
    `InvalidRecovery`, `InvalidRetention`, `InvalidResilience`,
    `InvalidSchedule`, `InvalidPayload` and `InvalidWorkerProfile`. They were
    `QueueMode`, `ClusterCap`, `Prefetch`, `Keepalive`, `Recovery`,
    `Retention`, `Resilience`, `Schedule`, `Payload` and `WorkerProfile`. The
    codes of the variants are unchanged.
  - The field `queue_name` is `queue` on the core records `TaskSendPayload`,
    `HistoryTaskDetail`, `ExpiredTaskRow`, `PendingTasks`, `HeldTasks` and
    `StreamOldest`. The database columns keep `queue_name`.
  - The workflow start code `BROKER_NOT_CONFIGURED` is
    `DATABASE_NOT_CONFIGURED` (core `WorkflowStartErrorCode::DatabaseNotConfigured`,
    Python `WorkflowStartErrorCode.DATABASE_NOT_CONFIGURED`). Only the Python
    client produces this code. The Python class
    `WorkflowStartBrokerNotConfigured` is `WorkflowStartDatabaseNotConfigured`.
  - Python: the field `queue_name` is `queue` on `ExpiredTaskRow` and
    `TaskSendPayload`, and on the core record `ExpiredTaskRecord`.
  - `BoundedWait` is no longer public in `horsies_core` and in the Rust
    client. `WaitLimit::as_read_limit` is new: it gives the limit that a core
    read takes (`None` for no limit), or `WaitLimitRefused` for a `Within`
    limit above `MAX_WAIT_LIMIT_MS`. `WaitLimitRefused` stays public as the
    `cause` of `ReadError::InvalidInput` and `WorkflowReadError::InvalidInput`.
  - `WaitLimitRefused` is a struct with two fields: `requested` (the limit
    that was asked for) and `limit` (the longest limit a wait accepts), both
    `std::time::Duration`. It was a unit struct. Its text is unchanged. The
    constructor `WaitLimitRefused::above_the_bound(requested)` builds one.
  - The core enum `BrokerSettingRefused` is `DatabaseSettingRefused`
    (`horsies_core::manifest`).
  - TypeScript: the field `queueName` is `queue` on `TaskSendPayload` and
    `ExpiredTaskRow`.

- **The child program of a host child is named `host`, not `rust`.** In the
  worker manifest, `child_launch.program` has the kind `HOST` (was `RUST`),
  and the child init frame has the program kind `host` (was `rust`). The
  Python bridge reports a host program as `'HOST'`. The generated Python type
  is `ChildProgramHost` (was `ChildProgramRust`). A parent and its children
  must come from one build, as before; the protocol version does not change.
  Core: `ChildProgram::Rust` is `ChildProgram::Host`. The core texts of the
  fork refusal, the `spawn_in_run` and `run_cancel_signal` refusals and the
  result-wait refusal of a task body name no client API or language.
- **The codegen model of the core has neutral names.** Core data that the
  code generators read names no Python type and no Python base class. No
  user-facing API changes and the generated Python files are unchanged.
  `python_module` is `module`; `python_class` is `type_name` (also
  `ErrorEnum::type_name`); `python_name` is `type_name` (manifest types) and
  `alias_name` (code unions of events); `python_base` and `PythonEnumBase`
  (`StrEnum`, `PlainEnum`) are `values` and `EnumValues` (`EqualText`,
  `Opaque`); `python_type` is `slot_type`, `cause_type` and `field_type`;
  `PythonValue` and `PythonItem` are `ValueType` and `ItemType`;
  `ManifestValue::PYTHON` is `ManifestValue::VALUE_TYPE`. Derive keys:
  `#[error_slot(python = "...")]` is `#[error_slot(slot_type = "...")]`,
  `#[error_class(exception = "BaseException" | "BaseException | NoCause")]`
  is `#[error_class(cause = "required" | "optional")]`, and
  `#[code_catalog(base = "str_enum" | "enum")]` is
  `#[code_catalog(values = "equal_text" | "opaque")]`. The doc comments of
  these types state facts in neutral terms.
- **Breaking (Rust): `TaskSendError` holds a typed exception cause.**
  `TaskSendError::ValidationFailed.cause` is a `BrokerRefusalCause` (it was a
  `FailureCause`): `Check` is Python's `NoCause()`, `ValueRule(text)` is the
  `ValueError` of a rule, `JsonUnreadable(text)` is the `SerializationError` of
  a text that does not read as JSON. `TaskSendError::EnqueueFailed.cause` is an
  `EnqueueFailureCause` (new): `Error { text, retryable, failure }` is the
  core's class of the failed enqueue, `Check` is a conflict whose row was gone
  before the compare (Python's `NoCause()`). Both types are exported from
  `horsies_core` and `horsies`. `TaskSendError::failure_cause()` still gives a
  `FailureCause`. The slot values of every `TaskSendError` class come from
  `#[derive(ErrorClassValues)]`; `send_failure_exception` and
  `SendFailureException` are removed. A caller that built a send error with a
  `FailureCause` passes the matching cause type; a caller that read `cause`
  matches on it.
- **Breaking (Rust core): the field of the send-time refusal
  `DeclaredOptionRefusal::RetryCodeNotDeclared` is `retry_code`.** It was
  `code`. The rerun refusal `RerunError::RetryCodeNotDeclared` already names
  the same concept `retry_code`. The message of the refusal does not change.
- **The error catalog states the retry rule of each class in its text, and
  `TaskSendAsyncContext` has `retryable`.** `retryable` means that the same
  call, repeated with no other change, can succeed. `WorkflowHandleNotFound` and
  `TaskActionNotFound` (a row that does not exist),
  `WorkflowHandleStoredDataInvalid`, `TaskActionStoredDataInvalid` and
  `MonitoringQueryHistoryContractViolation` (stored data that an operator must
  repair) and `WorkflowHandleResumeRecoveryFailed` (a repeated `resume`
  returns `Ok(False)`) need a change outside the call, so they stay
  `retryable = False`: no flag value of these six classes changes, and the
  text of each now says "Not retryable" and names the change. The generated
  Python class `TaskSendAsyncContext` has `retryable: ClassVar[bool] = False`,
  as `WorkflowHandleAsyncContext`, `WorkflowStartAsyncContext` and
  `DatabaseAsyncContext` have; `TaskSendError::retryable()` already gave
  `false` for it.
- **Breaking (Python, Rust): a workflow with no output node declares
  `NoWorkflowOutput`, and `get()` of its handle gives `NoWorkflowOutput`.**
  Python declares `WorkflowDefinition[NoWorkflowOutput]` and Rust declares
  `type Output = NoWorkflowOutput`; the sub-workflow node of the definition
  reads the same value. `get()` gives `Succeeded(NoWorkflowOutput)` or the
  stored error. The terminal-node map is removed: Rust `OutputlessResults` and
  Python `WorkflowTerminalResults`. The value of each node comes from
  `results()`, `nodes()` and `result_for()`; a SKIPPED node has no stored
  result, so `results()` leaves it out and `nodes()` shows its status.
  `app.workflow(..., output=None)` returns `WorkflowSpec[NoWorkflowOutput]`.
  Python refuses `WorkflowDefinition[Any]` and a subclass with no generic
  parameter when the definition has no `config.output` (HRS-025); Rust
  refuses any `Output` other than `NoWorkflowOutput` for a definition with
  no output node (HRS-025). The core stores the same result as before.
- **A send refuses a `timeout_ms` that no worker accepts.** A present
  `timeout_ms` that is not an int, is below 1000 ms or is above 4294967295 ms
  is refused at the send with `VALIDATION_FAILED` before any statement, and
  nothing is written. The text is the text of the worker's dispatch read:
  `task_options refused for <task>: stored timeout_ms is a str, not an int`,
  `... is below 1000 ms`, or `... is above the limit of 4294967295 ms (about
  49.7 days)`. A run no longer fails with `WORKER_SERIALIZATION_ERROR` for
  such a value. `null` and an absent `timeout_ms` are not refused here. A
  schedule keeps its outcome.
- **A workflow start refuses a shared-class task node with no `timeout_ms`.**
  A `SHARED_ASYNC` or `SHARED_THREAD` task node whose merged task options have
  no `timeout_ms` (absent or `null`) is refused at the start with the start's
  validation error, which names the node (`workflow node <index> (<task>)
  refused: task_options refused: timeout_ms is absent for execution
  <class>; a shared class requires timeout_ms`). Nothing is written. An
  `ISOLATED` node needs no timeout. The Python task decorator and the Rust
  task macro refuse the same declaration at registration.
- **Breaking: the task record has one `result` field with three states.**
  `TaskInfo.result` is a `ResultSlot` in Python and Rust. Python
  `TaskInfo.raw_result`, `TaskInfo.decoded_result` and
  `TaskInfo.result_decoded` are `TaskInfo.result`: `ResultSlotNotRequested()`
  (the read did not pass `include_result=True`), `ResultSlotNotStored()` (it
  did, and the task stored no result; a live task has none) and
  `ResultSlotStored(value)`. `TaskInfo` is generic in the stored value: the
  stored envelope (`dict[str, Json]`) for a broker read, a `TaskOutcome` for
  an app read (`handle.info`, `Horsies.get_task_info`). An app read of an ok
  value of a task that is not registered in the process gives the plain JSON
  value (it left the field empty). `TaskInfo` is a frozen dataclass and
  `result` has no default. Rust `TaskInfo::result` is
  `ResultSlot<R>` with `NotRequested`, `NotStored` and `Stored(R)` (it was
  `Option<R>`); `TaskInfo::try_map_result` keeps the other two states.
  `ResultSlot` is exported from `horsies_core` and `horsies`. Python
  `StoredResult.raw_result` is `StoredResult.envelope`. A live task read with
  the result flag gives `NotStored`.
- **Breaking (Python): an outputless child workflow reads as `NoWorkflowOutput`,
  not `Succeeded(None)`.** A `WorkflowDefinition` with no `config.output`
  declares `WorkflowDefinition[NoWorkflowOutput]`; `WorkflowDefinition[None]`
  without `config.output` raises HRS-025 (`WORKFLOW_OUTPUT_TYPE_MISMATCH`).
  The `SubWorkflowNode` of it is a `SubWorkflowNode[NoWorkflowOutput]`, and a
  task parameter that receives its outcome is
  `TaskOutcome[NoWorkflowOutput, TaskError]`. A child whose output node
  returns `None` still gives `Succeeded(None)`.
- **A node result read of an id that no workflow has is `WORKFLOW_NOT_FOUND`;
  a node id that the workflow does not have is `NODE_NOT_FOUND`.** Both were
  `RESULT_NOT_READY`, which now means a node that exists and stores no result
  yet (Python `result_for`, Rust `result_for`).
- The Rust sub-workflow node read of a child with no output node no longer
  fails with `ResultDeserializationError` when the node is typed
  `NoWorkflowOutput`.
- **Python: the built-in code enums print their code text.** The generated
  code enums (`OperationalCode`, `ContractCode`, `RetrievalCode`,
  `OutcomeCode`, `HorsiesErrorCode`, `DatabaseErrorCode`,
  `TaskSendErrorCode`, `SeatRelayCode`, `WorkflowStartErrorCode`,
  `WorkflowHandleErrorCode`, `MonitoringQueryErrorCode`,
  `TaskActionErrorCode`, `MonitoringQueryRefusalCode`, `RerunErrorCode`) and
  the generated text enums `TaskAbsenceReason`, `TaskAttemptOutcome`,
  `WorkflowStatus` and `WorkflowNodeStatus` are `StrEnum` in place of
  `(str, Enum)`. `str(code)` and `f"{code}"` give the code text
  (`DATABASE_ERROR`); on Python 3.13 they gave `OperationalCode.DATABASE_ERROR`.
  Matching, comparison, hashing and the stored text do not change.
  `TaskStatus` stays a plain `Enum`. Enums that user code declares are not
  affected.
- **An upstream error with a code that the upstream task does not declare
  refuses the input of the downstream task (Python and Rust).** A node input
  that is an upstream outcome (`TaskOutcome` in Python, `TaskOutcome<S, E>` in
  Rust) fails the run with `WORKER_SERIALIZATION_ERROR` when the stored error
  of a task node holds a custom code that the upstream task does not declare
  (`error_codes=` in Python, the declared codes of the code type in Rust). The
  body does not run. An upstream task that declares no code reads any code, and
  a sub-workflow node is not checked. The workflow context read and the result
  read already refuse the same case.
- **Rust: `check --live` connects with an observe-only handle.**
  `Horsies::check_live` builds a handle of its own with
  `SchemaMode::ObserveOnly`, as the Python and TypeScript checks do, runs the
  connectivity check and the worker connection check on it, and closes it. The
  app's handle does not connect and its schema mode does not apply. The result
  of the check does not change.

- **The Rust client's `sqlx` feature needs sqlx 0.9, and the minimum Rust
  is 1.95.** The `sqlx` feature of `horsies` builds against sqlx 0.9 (it was
  0.8). `rust-version` of `horsies` is `1.95` (it was `1.91`), and the
  repository pins Rust 1.95.0 in `rust-toolchain.toml`.
- **Breaking: the connection section of the app config is `database`.**
  `AppConfig.broker` is `AppConfig.database` in Python and Rust. Rust
  `AppConfig::for_database_url` and `PostgresConfig::from_url` are
  `from_database_url`. A Rust TOML or JSON config with a `[broker]` table
  fails at parse with an unknown field error that names `broker`; this
  includes the file of `horsies web CONFIG`. Pydantic refuses the old
  keyword. The worker banner and `AppConfig.log_config` name the section
  `database`.
- **Breaking: `PostgresConfig` settings are closed unions and full names.**
  - `session_database` replaces `session_database_url`:
    `SessionDatabaseSameAsDatabaseUrl()` (the default) or
    `SessionDatabaseSeparate(url)`; Rust `SessionDatabase::SameAsDatabaseUrl`
    or `SessionDatabase::Separate { url }`. In TOML:
    `session_database = { kind = "SEPARATE", url = "..." }`.
    `effective_session_database_url` does not change.
  - `tcp_keepalives` is `TcpKeepalivesOn(idle_seconds, interval_seconds,
    probes)` or `TcpKeepalivesOff()`. It replaces the switch and the three
    flat fields `tcp_keepalives_idle`, `tcp_keepalives_interval` and
    `tcp_keepalives_count`.
  - `tcp_user_timeout` is `TcpUserTimeoutAfter(milliseconds)` or
    `TcpUserTimeoutSystemDefault()`. It replaces `tcp_user_timeout_ms`, whose
    `0` meant the system default.
  - Python `pool_recycle` is `PoolRecycleAfterSeconds(seconds)` or
    `PoolRecycleNever()`, as in Rust. It replaces the `-1` value.
  - `pool_timeout` is `pool_timeout_seconds`.
  - Rust: the keepalive and user timeout values are plain `u32` numbers.
    `Horsies::new` refuses a value outside its bound with
    `CONFIG_INVALID_KEEPALIVE`. The client no longer exports
    `KeepaliveSeconds`, `KeepaliveProbes` and `TcpUserTimeoutMs`.
    `PostgresConfigError::MissingSessionDatabaseUrl` is
    `MissingSessionDatabase`.
- **Breaking: `AppConfig.cluster_wide_cap` is a closed union.** Python
  `ClusterCap(tasks)` or `NoClusterCap()` (the default); Rust
  `ClusterCapSetting::ClusterCap { tasks }` or `ClusterCapSetting::NoClusterCap`.
  `WorkerStateSnapshot.cluster_wide_cap` has the same type. The stored column
  `cluster_wide_cap` keeps its integer form; NULL reads as `NoClusterCap`.
- **Breaking: config names take full words.**
  - `resend_on_transient_err` is `resend_on_transient_error` (the config
    field, the `start_workflow` keyword and `WorkflowSpec`).
  - `RecoveryConfig`: `auto_requeue_stale_claimed`,
    `auto_terminate_orphaned_workflow_tasks` and `auto_fail_stale_running`
    are `requeue_stale_claimed`, `terminate_orphaned_workflow_tasks` and
    `fail_stale_running`. `phase2_quarantine_after_attempts` is
    `finalization_quarantine_after_attempts`.
  - `RetentionConfig`: `paused_workflow_auto_cancel_after` is
    `paused_workflow_cancel_after`; `partition_maintenance_interval_s` and
    `retention_sweep_interval_s` are `partition_maintenance_interval_seconds`
    and `retention_sweep_interval_seconds`. `queue_class(queue_name)` (Rust
    `resolve_queue_class`) is `resolve_queue_retention_class(queue)`. Python
    `registrable_classes()` is `registrable_periods()`.
  - `WorkerResilienceConfig`: `db_retry_initial_ms`, `db_retry_max_ms` and
    `db_retry_max_attempts` are `database_retry_initial_ms`,
    `database_retry_max_ms` and `database_retry_max_attempts`.
  - An old key fails at parse, and the error names the key. New rows of
    `horsies_worker_states.recovery_config` hold the new key names. An older
    row keeps its keys; the readers pass that map through. The paused
    workflow expiry error names `paused_workflow_cancel_after`.
- **Breaking: the error code `BROKER_INVALID_URL` (`HRS-203`) is
  `DATABASE_INVALID_URL`.** Python `ErrorCode.DATABASE_INVALID_URL`; Rust
  `ErrorCode::DatabaseInvalidUrl`. The variant `AppConfigError::Broker` of
  the core is `AppConfigError::DatabaseInvalidUrl`. The code number does not
  change. There is no alias for the old name.
- **Breaking: one container for the startup refusals.** `ValidationReport`
  holds the refusals of one phase: `refusals` (Python attribute, Rust
  `refusals()`) and `phase_name`. Python `check()` returns a
  `ValidationReport`; an empty report is a pass. `MultipleValidationErrors`
  stays the exception that carries a report. Rust `CheckReport` is removed:
  `check()`, `check_live()`, `blocking().check_live()` and the
  `CheckRefused` run ends carry a `ValidationReport`. Rust `Horsies::new`,
  `Horsies::with_schema_mode` and `Horsies::with_core_connection` return
  `Result<Horsies, ValidationReport>`; `ValidationReport` converts into
  `HorsiesError`, so `?` works in a function that returns `HorsiesError` or
  `Box<dyn Error>`.
- **Breaking (Python): app names.**
  - `Horsies(config, schema_mode=SchemaMode.MIGRATE_AND_VALIDATE)` and
    `PostgresBroker(config, schema_mode=...)` replace the flags
    `run_schema_migrations` and `assume_initialized`. `SchemaMode` has
    `MIGRATE_AND_VALIDATE`, `OBSERVE_ONLY` and `ASSUME_INITIALIZED`.
  - `set_role` takes an `AppRole` (`PRODUCER`, `WORKER`, `SCHEDULER`).
  - `on_child_process_start` is `on_child_start`; `ChildProcessStartHook` is
    `ChildStartHook`; `get_child_process_start_hooks` is
    `get_child_start_hooks`. The parameter of `on_child_start`,
    `on_shared_async_child_start` and `on_handler_child_start` is `hook`.
  - `list_tasks()` is `registered_task_names()`;
    `validate_queue_name(queue_name)` is `validate_queue(queue)`.
  - `CoreStartFailed` is `RuntimeStartFailed`.
  - `LogFormat` names the log format union.
  - `PostgresBroker.get_raw_result_record(timeout_ms)` takes `wait_ms`;
    `PostgresBroker.enqueue(enqueue_delay_seconds)` takes `delay_seconds`.
- **Breaking: the child pool setting `check` is `pre_ping`, and the preload
  text `none` is `no_preload`.** Python `IsolatedPool`, `SharedPool` and
  `ResolvedPool` take `pre_ping`; `ChildPreload.NONE` is
  `ChildPreload.NO_PRELOAD`. Rust TOML with `pool.check` or
  `preload = "none"` fails at parse.
- **Breaking (Rust): app and worker names.** `WorkerStart` is
  `WorkerRunOptions`; `with_metrics_endpoint` is `with_metrics_listen`.
  `CoreHandle` is `CoreConnection`, `Horsies::with_handle` is
  `with_core_connection`, and its `profile` is `pool_profile`.
  `ChildHostExit::code` is `exit_code`. `HANDLER_STATS_INTERVAL` is
  `HANDLER_STATISTICS_INTERVAL`. `cli::LogFormat::Text` and `Json` are
  `TextLogs` and `JsonLogs`. The run ends `WorkerRunError::RuntimeUnavailable`
  and `SchedulerRunError::RuntimeUnavailable` are `RuntimeStartFailed`. The
  parameter of `HorsiesError::with_help` is `help_text`.
- **Breaking (CLI): flag names.** `--loglevel` is `--log-level` on every
  command. `horsies metrics --listen` is `--metrics-listen`, as on
  `horsies worker`. The positional app locator is shown as `module` on every
  Python command, `web` included. An old flag exits 2.
- **Breaking: health read arguments are closed unions.**
  - Python `ping_workers` and `ping_workers_async` take `target`
    (`PingTargetEveryWorker()` or `PingTargetWorker(worker_id)`), `wait_ms`
    (an `int`, default 2,000) and `min_responses` (`MinResponsesFullWindow()`
    or `MinResponsesAtLeast(count)`). These replace `target_worker_id`,
    `timeout_seconds` and `min_responses=None`. A `wait_ms` that is not a
    positive `int` gets `INVALID_INPUT`.
  - Rust `ping_workers` takes `wait: Duration` and `min_responses:
    MinResponses` (`FullWindow`, `AtLeast(NonZeroUsize)`).
  - Python `get_worker_state_history` takes
    `limit=WorkerHistoryLimitAllRetained()` or
    `WorkerHistoryLimitNewest(count)`.
  - The Python app has `get_stale_tasks(threshold_minutes)` and
    `get_expired_tasks()`, blocking and with `_async`. They return a
    `BoundedTaskList` (`BoundedTaskListComplete` or
    `BoundedTaskListTruncated`) of `StaleTaskRow` or `ExpiredTaskRow`. The
    `PostgresBroker` reads return the same types and take
    `threshold_minutes`.
  - `StaleTaskRow` and `ExpiredTaskRow` name the task `task_id`. The stale
    row has `last_heartbeat_at`. The expired row has `expired_for` as a
    `Duration` (Python `timedelta`).
- **Breaking: one type per health record, and the execution class names.**
  - The monitoring copies `WorkerPingInfo`, `DownSlotInfo`,
    `SnapshotProfileInfo`, `ProfileNamedInfo`, `ProfileNotRecordedInfo`,
    `BudgetLoadInfo`, `WorkerClassLoadInfo`, `StreamServedInfo`,
    `StreamNoCapacityInfo`, `StreamUnservedInfo`, `StreamWaitingInfo`,
    `StreamNoneDueInfo`, `PendingStreamInfo` and `ClassReportInfo` are
    removed. `horsies.monitoring` and `horsies::monitoring` export the health
    types.
  - `get_class_coverage` and `get_class_report` are
    `get_execution_class_coverage` and `get_execution_class_report`.
    `ClassCoverage`, `ClassReport`, `ClassBudget`, `ClassBudgets` and
    `WorkerClassLoad` are `ExecutionClassCoverage`, `ExecutionClassReport`,
    `ExecutionClassBudget`, `ExecutionClassBudgets` and
    `WorkerExecutionClassLoad`. The Python alias `ClassCapacity` is removed.
  - `WorkerStateSnapshot`: `processes` is `child_count`; `max_claim_batch`
    and `max_claim_per_worker` are `claim_limits: ClaimLimits`;
    `class_capacity` is `execution_class_budgets`. `WorkerStateInfo` has
    `child_count`. The stored columns keep their names.
  - `PendingStream` and `StreamCoverage` hold `queue` and `coverage`. The
    wait of a stream with a due row holds `oldest_due_at` (it was
    `enqueued_at`); the Rust variant is `StreamWait::Due` (it was
    `OldestWaiting`). `ExecutionClassReport` has `live_window`.
  - `LivenessReport.database` is `DatabasePing` or `DatabaseUnreachable`
    (Rust `DatabaseLiveness`). It replaces `db_latency_ms` and
    `db_reachable`.
  - `WORKER_STATE_LIVE_WINDOW_S` is `WORKER_STATE_LIVE_WINDOW_SECONDS`.
  - Web JSON of the worker and class routes: `slot_health` is
    `{kind, slots}` and `down_slots` is removed; `processes` is
    `child_count`; `queue_name` is `queue`; the wait kind `waiting` is `due`
    with `wait_seconds`; `live_window_s` is `live_window_seconds`; a budget
    has no `free` (the page computes it); the liveness report has
    `database`. The web UI in the same build reads the new form.
- **Breaking: an idempotency key conflict is not retryable, and `resend`
  refuses it.** A repeat of the same send does not complete it. While the owner
  task is live, the repeat meets the same conflict. After the reservation ends,
  the repeat starts a second task under the key, with the other command. To
  complete the send, send the same command as the owner task, or use another
  key.
  - Core: `TaskSendError::retryable()` returns `false` for
    `IdempotencyKeyConflict`, and `resend_target()` returns `None` for it.
    `BrokerError::is_retryable()` was already `false`.
  - Python: `TaskSendIdempotencyKeyConflict.retryable` is `False`. The alias
    `TaskSendRetryable` is `TaskSendEnqueueFailed | TaskSendAsyncContext`:
    `retry_send`, `retry_send_async`, `retry_schedule` and
    `retry_schedule_async` take no `TaskSendIdempotencyKeyConflict`. A caller
    without a type checker gets an `AssertionError` that names the variant.
  - Rust: `retry_send` returns `Err(TaskSendError::ValidationFailed)` for
    the error; nothing is written.
  - The error class texts in the core catalog state the rule: not retryable
    means that a repeat of the same call does not complete it; retryable means
    that the same call, unchanged, can succeed later.
  - The resend loop of the clients resends only `ENQUEUE_FAILED` with
    `retryable` true, so it does not change.

- **Breaking: `allow_failed_deps` is `allow_failed_dependencies`, and
  `workflow_ctx_from` is `workflow_context_from`.** Each concept has one name
  in every client. The old names have no alias.
  - Python: the `TaskNode` and `SubWorkflowNode` fields and the keyword
    arguments of `task.node(...)`.
  - Rust: `TaskNode::allow_failed_dependencies`,
    `TaskNode::workflow_context_from` and
    `SubWorkflowNode::allow_failed_dependencies`.
  - `horsies-core`: the fields of `AnyNode`, `WorkflowTaskRow` and the
    workflow spec data `SpecNode`, and
    `WorkflowNodeInfo::allow_failed_dependencies`.
  - Monitoring: `WorkflowNodeInfo.allow_failed_dependencies` (Python) and the
    key `allow_failed_dependencies` of each node of
    `GET /api/workflows/{workflow_id}`.
  - The workflow spec data that a client sends to the core: the node members
    `allow_failed_dependencies` and `workflow_context_from`. The core refuses
    a node with the old member names (an unknown field).
  - The validation messages name `workflow_context_from`.
  - The database does not change: the columns `allow_failed_deps` and
    `workflow_ctx_from` of `horsies_workflow_tasks` and the SQL function
    parameters keep their names. There is no migration.
- **Breaking: one name per concept for the errors and their codes.** The old
  names, code texts and field names have no alias.
  - The database error family says "database" in Python and Rust:
    `BrokerOperationError` is `DatabaseOperationError`, `BrokerErrorCode` is
    `DatabaseErrorCode`, `BrokerOperationFailedCode` is
    `DatabaseOperationFailedCode`, `BrokerResult` is `DatabaseResult`, and
    each `Broker*` class is `Database*` (`DatabaseOperationFailed`,
    `DatabaseEnqueueFailed`, `DatabasePayloadMismatch`,
    `DatabaseIdempotencyKeyConflict`, `DatabaseInvalidJsonPayload`,
    `DatabaseInvalidTaskOptions`, `DatabaseInvalidInput`,
    `DatabaseAsyncContext`, `DatabaseListenerDisabled`,
    `DatabaseWaitInsideTask`, `DatabaseNotAttached`,
    `DatabaseNoTypeAvailable`; the unions `DatabaseCoreError`,
    `DatabaseCoreEnqueueError`, `DatabaseEnqueueError` and
    `DatabaseSyncCallError`). The `retryable` of each class does not change.
  - Python: the read failure `BrokerError` is `ReadDatabaseError`.
  - The errors of a workflow handle say "workflow handle":
    `HandleOperationError` is `WorkflowHandleError` and `HandleErrorCode` is
    `WorkflowHandleErrorCode`. The Python classes are
    `WorkflowHandleNotFound`, `WorkflowHandleAsyncContext`,
    `WorkflowHandleDatabaseOperationFailed`,
    `WorkflowHandleResumeRecoveryFailed`, `WorkflowHandleStoredDataInvalid`
    and `WorkflowHandleInvalidWorkflowId`. Rust:
    `WorkflowHandleError::WorkflowNotFound` is `NotFound`.
  - Python: `WorkflowHandleInvalidWorkflowId` has the code
    `INVALID_WORKFLOW_ID`, a new member of `WorkflowHandleErrorCode`. No
    handle operation gives it, and `WorkflowHandleError` does not hold it.
  - `ErrorCode` (the `HRS-nnn` codes) is `HorsiesErrorCode`. Rust: the
    family of an `HRS-nnn` error, `ErrorCategory`, is
    `HorsiesErrorCategory`; the monitoring `ErrorCategory` keeps its name.
    The `HRS-nnn` numbers do not change.
  - `OperationalErrorCode` is `OperationalCode`.
  - Python: `SubWorkflowError` is `SubWorkflowFailure`,
    `FlattenedException` is `ExceptionRecord`,
    `WorkflowContextMissingIdError` is `WorkflowContextMissingId`, and
    `format_rust_style()` of `HorsiesError`, `ValidationReport` and
    `MultipleValidationErrors` is `format_diagnostic()`.
  - Python: the cause field of a catalog error class is `cause` (it was
    `exception`): on the classes of `DatabaseOperationError`,
    `TaskSendError`, `WorkflowStartError`, `WorkflowHandleError`,
    `MonitoringQueryError` and `TaskActionError`, on `ReadDatabaseError` and
    on `WorkflowHandleInvalidWorkflowId`. `TaskError.exception` keeps its
    name. Rust: the field `source` of
    `MonitoringQueryError::DatabaseOperationFailed` and
    `MonitoringQueryError::HistoryContractViolation` is `cause`.
  - Python: `broker_error_cause(error)` is removed. Each class of
    `DatabaseOperationError`, `TaskSendError`, `WorkflowStartError`,
    `WorkflowHandleError`, `MonitoringQueryError` and `TaskActionError`, and
    `WorkflowHandleInvalidWorkflowId`, has the method `failure_cause()`: the
    exception of the cause, or `NoCause()`.
  - Rust: `TaskSendError::SendSuppressed` is `Suppressed`. The code
    `SEND_SUPPRESSED` does not change.
  - Code texts: `DB_OPERATION_FAILED` is `DATABASE_OPERATION_FAILED`,
    `DB_PING_FAILED` is `DATABASE_PING_FAILED`, `MODULE_EXEC_ERROR` is
    `MODULE_IMPORT_ERROR`, `WORKFLOW_INVALID_CTX_FROM` is
    `WORKFLOW_INVALID_CONTEXT_FROM`, `WORKFLOW_CTX_PARAM_MISSING` is
    `WORKFLOW_CONTEXT_PARAMETER_MISSING`, `WORKFLOW_CTX_MISSING_ID` is
    `WORKFLOW_CONTEXT_MISSING_ID`, `SUBWORKFLOW_FAILED` is
    `SUB_WORKFLOW_FAILED`, `BROKER_ERROR` is `DATABASE_ERROR`,
    `BROKER_INVALID_URL` is `DATABASE_INVALID_URL`, `BROKER_INIT_FAILED` is
    `DATABASE_INIT_FAILED`, `CONFIG_INVALID_BROKER_POOL` is
    `CONFIG_INVALID_DATABASE_POOL`, and `NO_BROKER` is `NO_DATABASE`. The
    variants and the classes of these codes follow (for example Rust
    `DatabasePingFailed`, `ModuleImportError`, `SubWorkflowFailed` and
    `OperationalCode::DatabaseError`, Python
    `TaskActionDatabaseOperationFailed` and
    `MonitoringQueryDatabaseOperationFailed`). The web JSON of a failed
    monitoring read or action gives the new code texts.
  - The code `QUERY_REFUSED` of `MonitoringQueryRefusalCode` is
    `INVALID_INPUT`, the text that the database, the broker and the workflow
    handle give for a refused value. Rust: the variant `QueryRefused` is
    `InvalidInput`. The text is not stored.
  - Python `UnknownCustomCode` and Rust `ReadError::UnknownUserCode` and
    `WorkflowReadError::UnknownUserCode` have the code
    `UNKNOWN_CUSTOM_CODE`, a new member of `RetrievalCode`. Before, they
    gave `RESULT_DESERIALIZATION_ERROR`.
  - Stored text: three stored task codes change (`DATABASE_ERROR`,
    `WORKFLOW_CONTEXT_MISSING_ID` and `SUB_WORKFLOW_FAILED`). Migration 1007
    writes `SUB_WORKFLOW_FAILED` in `horsies_task_error_envelope` and
    `horsies_workflow_child_node_result`, and writes no row. A row that was
    stored before the upgrade keeps the old text and fails closed: a read of
    its stored result, node result or workflow error gives
    `RESULT_DESERIALIZATION_ERROR`, and the monitoring node detail gives
    `HISTORY_CONTRACT_VIOLATION`. Lists, counts and facets show the old text
    as a `DOMAIN` code. A stored `auto_retry_for` text with an old code
    matches no code. Drain the tasks and the workflows before the upgrade.
    The values of the metric label `error_code` change.
- **Breaking: the names of a workflow node say "node".** A node can be a
  sub-workflow node, so the names do not say "task". The old names have no
  alias.
  - Python: `app.workflow(name=..., nodes=[...])` and `WorkflowSpec.nodes`
    (were `tasks`); `WorkflowHandle.nodes()` and `nodes_async()` (were
    `tasks()` and `tasks_async()`); `WorkflowNodeInfo` (was
    `WorkflowTaskInfo`); `WorkflowNodeStatus` and
    `WORKFLOW_NODE_TERMINAL_STATES` (were `WorkflowTaskStatus` and
    `WORKFLOW_TASK_TERMINAL_STATES`); `node_index` on `WorkflowContext` and
    `WorkflowMetadata` (was `task_index`); the parameters `node_index`,
    `results_by_node_id` and `summaries_by_node_id` of
    `WorkflowContext.from_serialized`.
  - Rust: `WorkflowHandle::nodes` and `blocking::WorkflowHandleView::nodes`
    (were `tasks`); `WorkflowNodeStatus`; `WorkflowContext::node_index()` and
    `WorkflowMetadata.node_index` (were `task_index`).
  - `horsies-core`: `WorkflowNodeStatus` and `WORKFLOW_NODE_TERMINAL_STATES`.
  - The counts of `SubWorkflowSummary` are `total_nodes`, `completed_nodes`,
    `failed_nodes` and `skipped_nodes` (were `*_tasks`), in Python, in Rust
    and in the stored summary text. A stored summary with the old keys does
    not read: the core refuses it with `SummaryRefused::BadCount` that names
    `total_nodes`, and Python raises `ValueError` that names the key. Drain
    the workflows that have sub-workflow nodes before the upgrade.
  - The table `horsies_workflow_tasks`, its columns, and the private keys of
    the workflow context in a task input (`task_index`, `results_by_id`,
    `summaries_by_id`) keep their names. There is no migration for them.
- **Breaking (Python): `Horsies.workflow_handle(workflow_id)` replaces
  `WorkflowHandle.for_id(text, broker)`.** It returns
  `Result[WorkflowHandle[Any], HandleInvalidWorkflowId]` and builds the handle
  on the broker of the app (`get_broker()`). Text that is not a UUID is
  `Err(HandleInvalidWorkflowId)`, and no broker is built.
- **Breaking (Python): `pause_workflow()` and `resume_workflow()` block.**
  The async forms are `pause_workflow_async()` and `resume_workflow_async()`.
  `pause_workflow_sync()` and `resume_workflow_sync()` are removed. Pyright
  reports each old `await pause_workflow(...)`: the value is not awaitable.
- **Breaking: `resend_start` replaces `retry_start`.** "Retry" names only a
  new attempt of a task. Python: `WorkflowSpec.resend_start(error)` and
  `resend_start_async(error)`. Rust: `WorkflowFunction::resend_start` and its
  blocking view.
- **Breaking: full words in the workflow names.** The old names have no
  alias.
  - Python: `WorkflowMetadata` (was `WorkflowMeta`);
    `SubWorkflowNode.workflow_definition`, `WorkflowSpec.workflow_definition`
    and `app.workflow(workflow_definition=...)` (were `workflow_def` and
    `workflow_def_cls`); `WorkflowHandle.output_type` (was `out_type`);
    `node_id_from_text` (was `slugify`); `build_with(app, **parameters)`;
    `@app.check_workflow_builder(cases=...)` and
    `app.get_check_workflow_builders()` (were `workflow_builder` and
    `get_workflow_builders`); `TaskNode.task_name` and
    `SubWorkflowNode.workflow_name` (were `name`).
  - Rust: `WorkflowMetadata`; `RegisteredTask::Async.metadata` and
    `RegisteredTask::Blocking.metadata` of type `TaskMetadata` (were `meta`
    and `TaskMeta`); `WorkflowDefinitionConfig` (was `WorkflowDefConfig`);
    `Horsies::register_workflow_definition_with` (was `workflow_template`);
    `SubWorkflowParameters` (was `SubWorkflowParams`);
    `WorkflowDefinition::Parameters` (was `Params`);
    `SubWorkflowNode::set_parameters` (was `set_params`).
    `app.workflow_builder(name)` keeps its name.
  - `horsies-core`: `WorkflowMetadata`, `TaskMetadata`,
    `SubWorkflowParameters`.
- **Breaking: the monitoring reads take the app, and each row field has one
  name per concept.** The old names have no alias.
  - Python: each `horsies.monitoring` function takes `app: Horsies` first
    (was `broker: PostgresBroker`). `list_tasks(sort_field=...,
    sort_direction=SortDirection.ASCENDING | SortDirection.DESCENDING)`
    (were `sort_by` and `sort_dir: 'asc' | 'desc'`).
    `list_workflow_runs(workflow_name=...)` (was `name`).
    `get_workflow_node(app, workflow_id, node_index)` (was `task_index`).
    `task_status_counts()` (was `task_stats()`). `elapsed_seconds()`,
    `duration_seconds()` and `none_if_blank()` (were `elapsed_s()`, `span_s()`
    and `nz()`). The alias `TaskDetailRead = TaskDetail | TaskDetailNotFound`
    names the answer of `get_task_detail`.
  - Types in both clients: `TaskAttemptDetail` (was the monitoring
    `TaskAttemptInfo`); `TaskRowInfo` and its field `task_row` (were
    `LeafTaskInfo` and `leaf`); `WorkflowNodeSummary` (was the monitoring
    `WorkflowNodeInfo`); `WorkflowNodeDetail` (was `WorkflowTaskDetail`);
    `TaskActionIsWorkflowTask` and `TaskActionError::IsWorkflowTask` (were
    `TaskActionWorkflowTask` and `TaskActionError::WorkflowTask`; the code
    `TASK_IS_WORKFLOW_TASK` does not change).
  - Rust: `monitoring::task_status_counts` and `TaskStatusCountsQuery` (were
    `task_stats` and `TaskStatsQuery`); `PageRefused` (was
    `PaginationRefused`); `MonitoringWindow` (was `HistoryWindow`);
    `WorkflowRunsQuery::with_workflow_name` (was `with_name`);
    `TaskSortField::Queue` (was `QueueName`); `monitoring::duration` (was
    `span`).
  - Fields and JSON keys of the web routes: `task_id` and `workflow_id` (were
    `id`), `workflow_name` (was `name`), `queue` (was `queue_name`),
    `workflow_node_index` (was `workflow_task_index`), `node_index` (was
    `task_index`), `is_sub_workflow` (was `is_subworkflow`), `task_row` (was
    `leaf`), `execution_seconds`, `queue_seconds`, `wall_seconds`,
    `snapshot_age_seconds` and `uptime_seconds` (were `exec_s`, `queue_s`,
    `wall_s`, `snapshot_age_s` and `uptime_s`). The web UI of the same build
    reads the new keys. A reader outside the build does not find the old
    keys.
  - The sort values of `GET /api/tasks` are `queue`, `queue_seconds` and
    `execution_seconds` (were `queue_name`, `queue_s` and `exec_s`). An old
    value gets 400.
  - Query parameters of the web routes: `sort_field` (was `sort_by`),
    `sort_direction` (was `sort_dir`) with the values `ASCENDING` and
    `DESCENDING` (were `asc` and `desc`), and `workflow_name` (was `name`) on
    `GET /api/workflows`. Another `sort_direction` value gets 422.
  - Path segment `{node_index}` (was `{task_index}`) of
    `GET /api/workflows/{workflow_id}/tasks/{node_index}`. The route
    `GET /api/tasks/status-counts` replaces `GET /api/tasks/stats`.
  - Python: the module `horsies.web.authorization` replaces
    `horsies.web.auth`. The members `is_sub_workflow` of the stored node
    records replace `is_subworkflow`.
  - The SQL functions and their output columns keep their names. There is no
    migration.
- **Breaking: the operator cancel takes a `CancelPolicy`.** The old
  `include_running: bool` has no alias.
  - Python: `cancel_task(app, task_id, policy=CancelPolicy.INCLUDE_RUNNING)`.
    The default is `CancelPolicy.PENDING_OR_CLAIMED_ONLY`.
  - Rust: `monitoring::cancel_task(&app, task_id, policy)` and
    `cancel_task_action(&app, task_id, policy)` with
    `CancelPolicy::PendingOrClaimedOnly` or `CancelPolicy::IncludeRunning`.
  - Web API: the body of `POST /api/tasks/{id}/cancel` is
    `{"policy": "PENDING_OR_CLAIMED_ONLY" | "INCLUDE_RUNNING"}`. No body, and
    a body with no `policy` key, cancel with `PENDING_OR_CLAIMED_ONLY`. The
    old key `include_running` is an unknown key: 422 `extra_forbidden`. The
    web UI of the same build sends `policy`.
- **Breaking (Python): each variant class of the monitoring and health unions
  is named `<Union><Variant>`.** The old names have no alias.
  - Attempt timing: `AttemptClaimsCountedInfo`, `AttemptClaimsNotCountedInfo`,
    `AttemptPlacementPlacedInfo`, `AttemptPlacementNotObservedInfo`,
    `AttemptFinalizingMarkedInfo`, `AttemptFinalizingNotMarkedInfo`,
    `AttemptRecordedByWorkerInfo`, `AttemptRecordedByRecoveryInfo`,
    `AttemptRecordedByCancelInfo`, `AttemptPhasesCapturedInfo`,
    `AttemptPhasesNotCapturedInfo` (were `ClaimsCountedInfo`, ...,
    `PhasesNotCapturedInfo`).
  - Segment timing: `SegmentClaimEarlierInfo`, `SegmentClaimRecordedInfo`,
    `SegmentClaimNotRecordedInfo`, `SegmentPhasePendingInfo` to
    `SegmentPhaseUnknownInfo` (9 classes), `SegmentEndClosedInfo`,
    `SegmentEndOpenInfo`, `SegmentSourceNodeInfo`, `SegmentSourceTaskInfo`,
    `SegmentSourceAttemptInfo`.
  - Node and run timing: `NodeEndpointTerminalInfo`,
    `NodeEndpointNotTerminalInfo`, `TimingConflictClockOrderInfo`,
    `TimingConflictMissingRecordInfo`, `TimingConflictUnexpectedEventInfo`,
    `PauseEndResumedInfo`, `PauseEndRunEndedInfo`, `PauseEndOpenInfo`.
  - Breakdown: `BreakdownGroupValue`, `BreakdownGroupUnclaimed`.
  - Health: `SnapshotProfileNamed`, `SnapshotProfileNotRecorded`,
    `SlotHealthAllServing`, `SlotHealthSlotsDown`,
    `StreamCoverageStateServed`, `StreamCoverageStateNoCapacity`,
    `StreamCoverageStateUnserved`, `StreamWaitDue`, `StreamWaitNoneDue` (were
    `ProfileNamed`, `ProfileNotRecorded`, `AllSlotsServing`, `SlotsDown`,
    `StreamServed`, `StreamWithoutCapacity`, `StreamUnserved`,
    `OldestWaiting`, `NoneDue`).
  - The monitoring model contract (`core/src/monitoring/model_contract.json`)
    names the new classes.
- **Breaking: a timing segment that has an end is `closed`.** Rust
  `SegmentEndInfo::Ended` is `SegmentEndInfo::Closed`, and its JSON tag in
  `GET /api/workflows/{workflow_id}` is `"closed"` in place of `"ended"`.
  Python reads it as `SegmentEndClosedInfo`. The web UI of the same build
  reads the new tag. A reader outside the build that matches `"ended"` stops
  matching.
- **Breaking: the monitoring mount names its policy "authorization", and the
  actions switch is a closed type.** The old names have no alias.
  - Python: `create_monitoring_app(app, *, authorization_policy, ui=None,
    actions=Actions.ENABLED)` (were `auth_policy`, `config`,
    `actions_enabled: bool`). `MonitoringAuthorizationPolicy` (was
    `MonitoringAuthPolicy`). `TrustedHeader(header_name, *, actions)` takes
    `Actions.ENABLED` or `Actions.DISABLED` (was `allow_actions: bool`).
    `horsies.web` exports `Actions` and the union alias `TraceLink =
    TraceLinkTemplate | TraceLinkText`; `TraceLinkText` (tag
    `trace_link_text`) was `NoTraceLink`.
  - Rust: `web::MonitoringAuthorizationPolicy` (was `MonitoringAuthPolicy`).
    `TrustedHeader::new(header_name, actions: Actions)` and
    `TrustedHeader::actions()` (were `allow_actions: bool` and
    `allows_actions()`). `TraceLink::Text` (was `TraceLink::NoTraceLink`).
    `web::Actions` is `horsies_core::web::Actions`.
  - `horsies-core`: `web::Actions`; `MonitoringHandlerConfig.actions` and
    `route_access(actions, ...)` take it (were `actions_enabled: bool`).
  - `horsies web` in both clients: the flag `--authorization none |
    trusted-header` (was `--auth`). An old `--auth` is an argument error.
  - Web API: `GET /api/meta` sends `"actions": "ENABLED" | "DISABLED"` in
    place of `"actions_enabled": true | false`. `ENABLED` means that the
    mount enables the actions and the schema is compatible. The web UI of the
    same build reads the new field.
- **Breaking (Python): typed custom error codes.** `TaskError[C]` is generic
  in the type of its custom code, with the default `str`; `TaskError` with
  no argument keeps its meaning. `error_code` is `C | BuiltInTaskCode`.
  - A task that declares `error_codes=E` (an `Enum` class) and returns
    `Result[T, TaskError[E]]` passes members of `E` in its body
    (`TaskError(error_code=E.MEMBER)`, no `.value`). A `str` code in such a
    task is `RETURN_TYPE_MISMATCH`. The stored text is the value of the
    member, as before.
  - `TaskHandle.get` / `get_async` give members of `E` back, and so do an
    `args_from` parameter annotated `TaskOutcome[T, TaskError[E]]`,
    `WorkflowHandle.result_for(node)` and `WorkflowContext.result_for(node)`
    for a `TaskNode[T, E]`, and the entries of `results()`, `tasks()` and
    an outputless `get()` map. `Horsies.get_result` gives members of the
    `Enum` of the registered task (typed `TaskError[Any]`). `TaskNode`,
    `NodeKey` and `NodeFactory` take the code type as a second type
    argument (default `str`); `task.node()(...)` gives a `TaskNode[T, E]`,
    and a node of any code type is `TaskNode[Any, Any]`. The
    handle type carries the code type: `TaskHandle[T, C]`, from the return
    annotation of the body.
  - A stored custom code that `E` does not name (a row of another version
    of the task) is the new read failure `UnknownCustomCode`, with the code
    `UNKNOWN_CUSTOM_CODE` and the stored text in `custom_code`;
    for an `args_from` input it is `WORKER_SERIALIZATION_ERROR`.
  - `TaskError` now accepts a custom `Enum` member whose value is a code
    text; it refused one before.
  - A mapped exception of a task with `TaskError[E]` gives the member of
    `E`. A mapper code or a default code that `E` does not name is
    `HRS-209` when the task is defined. `TaskError[E]` without
    `error_codes=E` is `HRS-105`. An `args_from` target with
    `TaskError[E]` whose source task does not return `TaskError[E]` is
    `WORKFLOW_ARGS_FROM_TYPE_MISMATCH`.
  - The error of a workflow that `WorkflowHandle.get` gives, and the outcome
    of a `SubWorkflowNode`, keep custom codes as text: the error of a failed
    workflow is the error of its failed node, which can be any task.
- **Breaking (all clients): a rerun checks the stored retry list of its
  source.** Before the write, the rerun checks the `auto_retry_for` codes of
  the stored options against the declared custom codes of the calling app's
  tasks. A built-in code passes for every task. A custom code passes when
  the app registers the task and the task declares the code. Otherwise the
  rerun is refused and writes nothing; neither refusal is retryable:
  - `RerunErrorCode::RetryCodeNotDeclared` (`RETRY_CODE_NOT_DECLARED`): the
    stored list names a custom code that the task does not declare, so the
    new task would not retry on it.
  - `RerunErrorCode::TaskNotRegistered` (`TASK_NOT_REGISTERED`): the stored
    list names a custom code, and the app does not register the task, so the
    code cannot be checked.
  - A stored list of built-in codes only, or no retry policy, needs no
    registered task. A stored policy that does not fit its rule is not
    checked here: the worker refuses it when it runs the task.
  - Core: the input is `RegisteredTaskCodes` (each registered task by name,
    with its `DeclaredErrorCodes`; `RegisteredTaskCodes::NONE` for an app
    with no task); `RegisteredTaskCodes::of` gives `DeclaredCodes::Registered
    { custom }` or `DeclaredCodes::TaskNotRegistered`. `prepare_rerun_write`
    takes `codes` after `policy`, and `PostgresBroker::rerun_task` takes
    `codes` last. `RerunPreparation` and `RerunError` have the variants
    `RetryCodeNotDeclared { task_name, retry_code }` and
    `TaskNotRegistered { task_name }`. `RetryRule::auto_retry_for` gives the
    stored codes.
  - Python: `rerun_task` takes the keyword `registered_task_codes`
    (`Mapping[str, tuple[str, ...]]`), and `Horsies.registered_task_codes()`
    gives it: every registered task with its `task_error_codes`.
    `app.rerun_task_async` and `app.rerun_task` pass the app's codes. A
    refusal raises `CorePreconditionFailed` (subject `rerun_task`); a code
    set that is not a declared code set raises `ValueError`. The bridge
    records are `RerunRetryCodeNotDeclared` and `RerunTaskNotRegistered`.
  - Rust: `rerun::rerun_task_in(transaction, &command, &policy, &codes,
    sent_at)` takes `&app.registered_task_codes()`; `Horsies::rerun_task`
    passes the app's codes. `CallerRerunError` has the variants
    `RetryCodeNotDeclared { task_name, retry_code }` and
    `TaskNotRegistered { task_name }`. `horsies::rerun` exports
    `RegisteredTaskCodes`.
- **Breaking (Python): `auto_retry_for` takes code members.** An entry of
  `RetryPolicy.auto_retry_for` is a member of a built-in code enum
  (`OperationalCode`, `ContractCode`, `RetrievalCode`, `OutcomeCode`)
  or a member of the `Enum` class that the task declares with
  `error_codes=`. The type is `list[BuiltInTaskCode | Enum]` in the field,
  `RetryPolicy.fixed` and `RetryPolicy.exponential`, so pyright refuses a
  plain `str`.
  - `@app.task` refuses a plain `str` (also a misspelled code such as
    `"BROKR_ERROR"`), a member of another `Enum` class, and a custom member
    of a task that declares a tuple or no `error_codes`, with
    `TaskDefinitionError` `TASK_INVALID_OPTIONS` (`HRS-102`). The notes name
    the task and the entry, and the task is not registered. One error per
    refused entry; several come in one `MultipleValidationErrors`.
  - A task that retries on a code of its own declares the code in an `Enum`
    class, as a Rust task declares it in its code type. Its body can return
    the member or its text.
  - The `RetryPolicy` constructor no longer checks the entries; `@app.task`
    checks them against the codes of the task.
  - The stored retry policy holds the text of each code, as before.
  - New in `horsies.core.declared_error_codes` (not exported by
    `horsies`): `check_retry_codes`, `RetryEntryNotAMember`,
    `RetryMemberNotDeclared`, `RetryEntryRefusal` and
    `RetryEntriesRefused`.
- **Breaking (Python): `Result` for task bodies, `ReadResult` for reads,
  `TaskOutcome` for node inputs.** `TaskResult` is removed, with no alias.
  - A task body returns `Result[T, TaskError]`: `Ok(value)` or
    `Err(TaskError(...))`. The decorator reads `T` from the `Ok` member and
    refuses any other return annotation (`HRS-101`, `HRS-105`). A direct
    call returns the same `Result`.
  - `TaskHandle.get`, `WorkflowHandle.get`, `WorkflowHandle.result_for`,
    `Horsies.get_result` and their `*_async` forms return
    `ReadResult[T, TaskError]` =
    `Ok[Succeeded[T]] | Ok[Failed[TaskError]] | Err[ReadError]`. The
    outcome says how the task ended; `Err` says that the read gave no
    outcome. Match all three in one `match`.
  - A read failure is a `ReadError`, apart from the task error: a closed
    union of one frozen class per code (`WaitTimeout`, `TaskNotFound`,
    `WorkflowNotFound`, `ResultNotAvailable`, `ResultNotReady`,
    `WaitInsideTask`, `AsyncContext`, `InvalidInput`,
    `ResultDeserializationError`, `UnknownCustomCode`, `ReadDatabaseError`,
    `NoTypeAvailable`, `WorkflowCtxMissingId`). Each class has `code` and
    `message`; `ReadDatabaseError` also has `retryable` and `cause`.
    `RetrievalCode`
    values no longer arrive inside a `TaskError` from a read.
    `Horsies.get_result` gives these classes in place of the
    `DatabaseOperationError` variants.
  - An `args_from` parameter is annotated `TaskOutcome[T, TaskError]` (or
    `| None`) and gets `Succeeded(value)` or `Failed(task_error)`.
    `WorkflowContext.result_for` returns a `TaskOutcome`.
    `WorkflowHandle.results()`, `WorkflowTaskInfo.result`,
    `WorkflowTerminalResults` and `TaskInfo.decoded_result` hold
    `TaskOutcome` values.
  - Every read checks the wait limit first: a `timeout_ms` that is not
    `None` or an int from 0 to 4,294,967,295 gives `InvalidInput`
    (`DatabaseInvalidInput` for `get_raw_result` and
    `PostgresBroker.get_raw_result_record`) before `WaitInsideTask` and
    `AsyncContext`, as in the Rust and TypeScript clients.
  - The stored result envelope and the stored codes do not change.
- **Codegen model: the call forms that give a code.**
  `horsies_core::catalog::CatalogMember` has a new field
  `forms: CallForms`, `AnyForm` or `BlockingFormOnly`. The `CodeCatalog`
  derive sets `BlockingFormOnly` for a variant with
  `#[code_catalog(blocking_form_only)]`, and refuses the key on the enum.
  The `ASYNC_CONTEXT` members of `DatabaseErrorCode`, `TaskSendErrorCode`,
  `WorkflowStartErrorCode`, `WorkflowHandleErrorCode` and `RetrievalCode`
  have it: only a blocking call form (a Python sync call, a Rust blocking
  call) gives these codes. An error class reads the mark through the member of
  its `code` slot; `CodeCatalog::member_named` finds that member. Code that
  builds a `CatalogMember` value sets the new field. The generated Python
  package does not change.
- **Codegen model: the forms of the pattern types.** `PythonValue` has
  `Optional(PythonItem)` and `TimeOfDay`, and `PythonItem` has `TimeOfDay`.
  `ManifestField` has a new field `default: MemberDefault` (`NoDefault` or
  `Int(value)`, the reader's value for a missing member).
  `TaggedVariant::fields` is a `VariantFields`: `Own(fields)`, or
  `OfRecord(name)` for a newtype variant that holds the fields of a record
  type. `ManifestValue` is implemented for `Option<T>` and `NaiveTime`. The
  `ManifestSchema` derive reads `rename_all = "snake_case"`, a newtype
  variant under a tag, a generic type recorded once per use
  (`#[manifest_schema(uses(...))]`), an integer field that names its bound
  (`#[manifest_schema(int_bound = ...)]`), and the field serde keys
  `skip_serializing_if = "Option::is_none"` and `default = "<const fn>"`.
  Code that builds these model values or matches on these enums sets the
  new field and takes the new variants. `HourlySchedule.second` reads its
  default from `default_hourly_second` (0), as before. The generated Python
  package does not change.
- **Child host: the host loop watch.** `ChildApp` has a new field
  `event_loop: EventLoopWatch`, `RuntimeOnly` or `Host(Arc<HostLoop>)`. A
  host program that runs task code on an event loop of its own gives the
  child a `HostLoop`: its timer calls `HostLoop::turned` every
  `HOST_LOOP_TURN_TICK` (100 ms), and it marks the run whose code the loop
  runs with `HostLoop::hold(task_id)` and `HostLoop::release`. The watch
  thread of a shared async child, and of a shared thread child for its
  main thread, sends one `loop_blocked` frame when the loop has not turned
  for `LOOP_BLOCK_LIMIT` (5 s). The culprit is the held run when every
  sample of the block saw it (a sample counts after 200 ms with no turn);
  else no run is named. An isolated child watches no host loop. Code that
  builds a `ChildApp` sets the new field; the Rust client sets
  `RuntimeOnly`, and its poll watch does not change.
- **Child host: start facts for start hooks.** `NamedChildStartHook::start`
  takes a `ChildStartFacts`: `Isolated`, `SharedAsync { seats }`,
  `SharedThread { seats }` or `Handler`, read from the init frame before
  the first hook. A host that starts its own seats in a start hook reads
  the seat count there. Code that builds a `NamedChildStartHook` takes the
  argument. The Rust client's `on_child_start` and
  `on_handler_child_start` do not change: their hooks take no argument.
- **Exits from core threads: `ProcessExit`.** `horsies_core::ProcessExit`
  names how the core ends the process from its own threads: the control
  and writer threads of a child (exit codes 71 and 72) and the fail-closed
  liveness and runner heartbeat watches of a worker (79 and 77).
  `Standard` is `std::process::exit`, as before. `Immediate(ExitDrain)`
  runs the drain (with `ExitDrain::WithHost` the host's own drain, then a
  flush of Rust's standard output and standard error) for at most
  `EXIT_DRAIN_BOUND` (2 s), then ends the process with `libc::_exit`, so
  no exit handler of the host runtime runs. `ChildApp` has a new field
  `exit`, and `Worker::from_plan` takes the exit as its fourth argument.
  The Rust client and the Python bridge pass `Standard`; their exits do
  not change.
- **Rust: each send, each workflow builder and each workflow start names
  its app; the delay is a send option.** The module that `#[horsies::task]` and
  `#[horsies::blocking_task]` generate holds no state. It kept the typed
  function of the first `register` in the process, so in a process with
  two apps every generated send and node used the first app.
  - `task_name::send(&app, ...)` and
    `task_name::with_options(options).send(&app, ...)` take the app that
    they send through. `SendOptions::send` takes the options by value, so
    its future borrows only the app; `SendOptions` is `Clone` for one more
    send. A send through an app that does not register the
    task returns `TaskSendError::ValidationFailed` with the cause
    `PreconditionFailed`, and writes nothing. The TypeScript client gives
    the same code for a contract that the app does not list.
  - The delay is the send option `TaskSendOptions::delay(WholeSeconds)`.
    A send with it stores the row that the removed `schedule` stored.
    `retry_send` takes the error of a send with a delay and sends the
    payload again with its delay. Removed: the generated
    `task_name::schedule` and `SendOptions::schedule`;
    `TaskFunction::schedule`, `schedule_with_options` and
    `retry_schedule`; `TaskFunctionSendOptions::schedule`; and the same
    methods of the blocking views `TaskFunctionView` and
    `TaskFunctionSendOptionsView`. The word "schedule" names the recurring
    schedules only.
  - `task_name::node()` returns `TaskNode<T, I>` and reads no
    registration. A workflow builder comes from an app:
    `Horsies::workflow_builder(name)`, or `TaskRuntime::workflow_builder(name)`
    in a task body. `WorkflowSpecBuilder::new` is no longer public.
    `builder.task(node)` returns `Result<TypedNodeRef<T>, HorsiesError>`.
    It gives the node the queue (unless the node names one), the options
    and the workflow context flag of the task's registration on the
    builder's app. It refuses with `HRS-302`
    (`WORKFLOW_UNREGISTERED_TASK`) a task that the app does not register
    with the node's input and output types, and does not add the node.
  - `WorkflowDefinition::build(builder)` and
    `WorkflowDefinition::build_with(builder, params)` take a builder of the
    app, named after the definition. The app gives it at the registration,
    at each build of a template and at each build of a child.
    `define(builder)` does not change. A definition without params builds
    when it registers, so its tasks register first.
  - `Horsies::check_workflow_builder(name, builder)`: `builder` gets a new
    workflow builder of the app named `name`, then the case.
  - A start of a definition by its type is a method of the app:
    `app.start_workflow::<D>()` and `app.start_workflow_with::<D>(params)`,
    and on the blocking view `app.blocking().start_workflow::<D>()` and
    `app.blocking().start_workflow_with::<D>(params)`. The app finds `D` in
    its own registry, in the form of its registration
    (`register_workflow_definition` or `workflow_template`). A start on an
    app that does not register `D` in that form returns
    `WorkflowStartError::ValidationFailed` with the cause
    `PreconditionFailed`, with the id of the start; nothing is written and
    the build does not run. Removed: the free functions
    `horsies::start_workflow` and `horsies::start_workflow_with`, and
    `horsies::blocking::start_workflow` and
    `horsies::blocking::start_workflow_with`, which started through the
    first registration in the process.
- **Rust client: worker profile counts are plain numbers.** Each count,
  size and task limit of a worker profile is a `u32`, and `drain_timeout`
  is a `Duration`: `IsolatedChildren::new(2)`,
  `SharedAsyncChildren::new(4, 25)`, `SharedThreadChildren::new(1, 4)`,
  `TaskLimitSetting::TaskLimit { tasks: 500 }`. `From` builds each setting
  from its children, so a profile reads
  `WorkerProfile { isolated: IsolatedChildren::new(2).into(), ..WorkerProfile::default() }`.
  `Horsies::new` checks each value against its bounds and refuses the
  config with every refusal in one error, `HRS-218`. Each refusal names the
  field path and the bounds, for example
  `worker_profiles['default'].isolated.count: 0 is outside the bounds 1 to 1024`.
  The crate does not export the bounded count types (`IsolatedChildCount`,
  `SharedAsyncChildCount`, `SharedAsyncSeats`, `SharedThreadChildCount`,
  `SharedThreadSeats`, `TaskCount`, `MemoryMb`, `PoolConnectionCount`,
  `PoolMinSize`, `ExecutorThreadCount`), `DrainTimeout`,
  `DrainTimeoutRefused`, `BoundedU32` and `OutOfBounds` now. It exports
  `ProfileValueRefused`. The JSON form of a profile and the worker manifest
  do not change.
- **Core: the config form of a worker profile.**
  `horsies_core::core::config::worker_profile::input` holds the profile
  types of `AppConfig.worker_profiles`: plain numbers, with the JSON form of
  the checked types. `input::WorkerProfile::checked(name)` gives the
  checked profile, or one `ProfileValueRefused` (`OutOfBounds` or
  `DrainTimeout`, each with the field path) for each value outside its
  bounds. `worker_profiles_shape_errors` and `worker_profiles_claim_errors`
  take the config form. A value outside its bounds is a refusal of
  `AppConfig::validate` with its path, not a parse error, so the TypeScript
  client gets it together with every other refusal of the config.
  `checked_worker_profiles` checks a profile set of the config.
  `config_sections` checks the profiles into the checked form; it panics on
  a value outside its bounds, because `AppConfig::validate` refuses that
  config first. `check_worker_connections` returns the bound refusals and
  reads nothing. `WorkerManifest::config_profiles` gives the profiles of a
  manifest in the config form. The checked types, `parse_worker_profiles`
  and `select_worker_profile` do not change.

- **Rust client: a wait limit is built directly, and a limit above the
  bound is the read error `InvalidInput`.** `WaitLimit::Within` holds a
  `Duration`: a read writes
  `handle.get(WaitLimit::Within(Duration::from_secs(30)))`.
  `WaitLimit::NoLimit` waits until the task ends, as before. A `Within`
  limit above `MAX_WAIT_LIMIT_MS` (4,294,967,295 ms, about 49.7 days) is
  `ReadError::InvalidInput { task_id, cause }` or
  `WorkflowReadError::InvalidInput { workflow_id, cause }`, with the code
  `INVALID_INPUT`, as in the Python client. It is the first check of
  `TaskHandle::get`, `Horsies::get_result`, `Horsies::get_raw_result`,
  `WorkflowHandle::get` and their blocking views: it comes before a kept
  read, `WaitInsideTask` and `AsyncContext`. No statement runs, and the
  handle keeps nothing. `cause` is `WaitLimitRefused`, with the text
  `the wait limit is above 4294967295 ms (about 49.7 days)`. Before,
  `WaitLimit::parse(Some(duration))` refused a long limit with
  `WaitLimitRefused`, before the call. `WaitLimit::parse` and the client
  export `BoundedWait` are removed. Code that called
  `WaitLimit::parse(Some(duration))?` writes `WaitLimit::Within(duration)`.
  A `match` on every variant of `ReadError` or `WorkflowReadError` takes
  the new variant. In `horsies_core`, `BoundedWait::try_from(duration)`
  builds a `BoundedWait`, and `WaitLimit::parse` and
  `WaitLimit::deadline_from` are no longer public. The `INVALID_INPUT`
  message of the core result wait has the new text.
- **Lifecycle events: contract version 8; the code that a task chose is
  `Custom`.** `AttemptErrorCode::User` is `AttemptErrorCode::Custom`, and
  `AttemptErrorCode::UserOverBound` is `AttemptErrorCode::CustomOverBound`
  (Rust `horsies::events::AttemptErrorCode`). Python:
  `horsies.telemetry.AttemptErrorCodeCustom` and
  `AttemptErrorCodeCustomOverBound` replace `AttemptErrorCodeUser` and
  `AttemptErrorCodeUserOverBound`. The wire tags of the two variants are
  `Custom` and `CustomOverBound`, and the snapshot is
  `core/tests/fixtures/event_contract/v8.txt`. An event goes from a worker
  to its handler child of the same build and is not stored, so no stored
  value changes; the stored error code of a task (`{"user": ...}`) does
  not change. A Rust or Python `match` on these variants takes the new
  names.
- **Breaking: the web API refuses an unknown key in an action body.**
  `POST /api/tasks/{id}/cancel` takes the key `policy` (no body, or a JSON
  object), and `POST /api/workflows/{id}/pause`, `/resume` and
  `/cancel` take no key (no body, or `{}`). A key that the route does not
  know is refused with 422 before any statement of the action. The response
  has one issue, for the first unknown key in body order: `type`
  `extra_forbidden`, `loc` `["body", key]`, `input` the value of the key,
  and `ctx.known_keys` the keys that the route knows (`[]` for a workflow
  action); `msg` names the key and the known keys. Before, the task cancel
  dropped an unknown key (a misspelled `include_running` read as `false`),
  and a workflow action did not read its body. A workflow action now reads
  its body as the task cancel does: a body whose content type is not
  `application/json`, and JSON that is not an object, are refused with 422
  `value_error`. The task cancel also refuses JSON that is not an object;
  before, it took an array of the field values (`[true]`). Each action route
  reads its body before its path id. The 413 of a body over 1 MiB comes
  before every check of the body, as before. `CancelTaskBody` refuses an
  unknown key for any serde reader (`#[serde(deny_unknown_fields)]`). The web
  UI sends known keys only.
- **Breaking: the web API refuses an unknown query parameter.** A route that
  reads query parameters refuses a parameter that it does not know with 422,
  before it reads any parameter: `GET /api/tasks`, `/api/tasks/status-counts`,
  `/api/tasks/facets`, `/api/tasks/breakdown`, `/api/workflows`,
  `/api/workers/ping` and `/api/workers/{worker_id}/history`. The response has
  one issue, for the first unknown parameter in query order: `type`
  `extra_forbidden`, `loc` `["query", name]`, `input` the value of its first
  occurrence, and `ctx.known_keys` the parameters that the route knows, in
  declaration order; `msg` names the parameter and the known parameters.
  Before, a misspelled filter or paging parameter read as not given, and the
  route answered with unfiltered or default data. A route that reads no query
  parameter (for example `GET /api/workers`) ignores a parameter, as before.
  The web UI sends known parameters only.

- **Breaking: one name per concept for tasks, sends, reads, schedules,
  reruns and events (Python, Rust, core).** The entries below list each
  rename. No old name stays as an alias. Before the upgrade, drain the
  tasks and the workflows: stored text with an old key does not read (each
  entry names the effect). Tasks and workflows must be drained before the
  upgrade because the stored context key changed (`workflow_ctx` is
  `workflow_context`); a task row that holds the old key fails closed.
- **Breaking (Python): `TaskError.error_code` is `TaskError.code`.** The
  attribute and the constructor keyword change: `TaskError(code=...,
  message=..., data=...)`, also on `SubWorkflowError`.
  `TaskError(error_code=...)` is refused. `model_dump()` and
  `model_validate()` use the key `code`. The stored form does not change:
  a stored task error holds the code under the key `error_code`;
  `encode_task_error` and `decode_task_error` map it, and a stored object
  with the key `code` is refused. Records and events keep `error_code`
  (`TaskInfo.error_code`, `TaskAttemptInfo.error_code`, event fields, the
  `error_code` columns and metric label).
- **Breaking (Rust): a task error code is "custom" or "built-in".**
  `TaskErrorCode::User` / `Library` are `TaskErrorCode::Custom` /
  `BuiltIn`. `TaskError::user` / `library` are `TaskError::custom` /
  `built_in`. The trait and derive `UserErrorCode` are `CustomErrorCode`;
  its method `code()` is `as_str()`. `TaskErrorCode::text()` (a `String`)
  is `as_str()` (a `&str`); `BuiltInTaskCode::value()` (a `String`) is
  `as_str()` (a `&'static str`). `UserCode` is `CustomCode`,
  `UserCodeRefused` is `CustomCodeRefused`, `events::UserCodeText` is
  `events::CustomCodeText`. In `horsies_core`: `TaskErrorCode::User(UserCode)`
  -> `TaskErrorCode::Custom(CustomCode)`, `TaskError::builtin` / `new` ->
  `TaskError::built_in` / `custom`, `RetryCodeScope::AnyUserCode` ->
  `AnyCustomCode`, `DeclaredOptionRefusal::RetryCodeNotUserCode` ->
  `RetryCodeNotCustomCode`, `DeclaredSource::UserErrorCodes` ->
  `CustomErrorCodes`, `MAX_EVENT_USER_CODE_CHARS` ->
  `MAX_EVENT_CUSTOM_CODE_CHARS`. No stored text changes. The metric catalog
  text of the `error_code` label says "declared custom error codes".
- **Read errors: one name per state.** The Python read error classes take
  the prefix `Read`: `ReadWaitTimeout`, `ReadTaskNotFound`,
  `ReadWorkflowNotFound`, `ReadResultNotAvailable`, `ReadResultNotReady`,
  `ReadWaitInsideTask`, `ReadAsyncContext`, `ReadInvalidInput`,
  `ReadResultDeserializationError`, `ReadUnknownCustomCode`,
  `ReadNoTypeAvailable`, `ReadWorkflowContextMissingId`, and `BrokerError` ->
  `ReadDatabaseError`. In Rust, `ReadError` and `WorkflowReadError` rename
  `WaitTimedOut` -> `WaitTimeout`, `StoredResultUnreadable` ->
  `ResultDeserializationError`, `UnknownUserCode` -> `UnknownCustomCode` and
  `Database` -> `DatabaseError`; `WorkflowContextError` renames `Unreadable`
  -> `ResultDeserializationError` and `UnknownUserCode` ->
  `UnknownCustomCode`; the struct `UnknownUserCode` is `UnknownCustomCode`.
  The field `code` of `UnknownCustomCode` (struct and variant) is
  `stored_code`, and the field `code` of `DatabaseError` is `database_code`.
- **New built-in code `UNKNOWN_CUSTOM_CODE` (`RetrievalCode`).** A read of a
  stored error whose custom code the declared code type does not name
  reports it in place of `RESULT_DESERIALIZATION_ERROR`: Python
  `ReadUnknownCustomCode`, Rust `ReadError::UnknownCustomCode` and
  `WorkflowReadError::UnknownCustomCode`. The text is reserved: a task
  cannot declare it as its own code, and a stored row with that plain
  custom code text no longer reads (`RESULT_DESERIALIZATION_ERROR`). The
  `error_code` metric label values include it.
- **Read wait: one name.** Python `timeout_ms` -> `wait_ms` on
  `TaskHandle.get` / `get_async`, `Horsies.get_result` / `get_result_async`
  / `get_raw_result` / `get_raw_result_async` and `WorkflowHandle.get` /
  `get_async`; the refusal texts name `wait_ms`. `Horsies.task(timeout_ms=...)`
  (the run time limit) keeps its name. Rust: the parameter `limit` -> `wait`
  on the same reads and their blocking views, and `Horsies::task_handle_of`
  -> `Horsies::task_handle`.
- **Task record: `queue` and `due_at`.** `TaskInfo.queue_name` -> `queue`
  and `TaskInfo.enqueued_at` -> `due_at` (the time the task became due), in
  Python, Rust and `horsies_core`. The database columns keep their names.
  Python `RawResultRecord` (the record of
  `PostgresBroker.get_raw_result_record`) is `StoredResult`.
- **A delayed send is a send option in Python.** Use
  `task.with_options(delay_seconds=N).send(...)` or `.send_async(...)`.
  `delay_seconds` is a whole number of seconds, 0 or more; `None`, the
  default, sends now. A bool, a value that is not an int, or a negative value
  returns `TaskSendValidationFailed` before any write. The stored payload
  key `enqueue_delay_seconds` does not change.
- **`resend` sends a failed send again.** Python `TaskFunction.retry_send`
  -> `resend`, `retry_send_async` -> `resend_async`; Rust
  `TaskFunction::retry_send` -> `resend`,
  `blocking::TaskFunctionView::retry_send` -> `resend`. A resend sends the
  stored payload: the same task id, input, `sent_at` and delay. The refusal
  text for an error of another task is "cross-task resend".
- **One name for the sender that `with_options()` returns.** Python
  `TaskSendOptions` -> `TaskFunctionWithOptions`. Rust
  `TaskFunctionSendOptions` -> `TaskFunctionWithOptions`,
  `blocking::TaskFunctionSendOptionsView` ->
  `blocking::TaskFunctionWithOptionsView`, the generated `<task>::SendOptions`
  -> `<task>::WithOptions`. The Rust options value `TaskSendOptions` keeps
  its name.
- **Python send type names.** `TaskSendRetryable` -> `TaskSendResendable`,
  `WorkflowStartRetryable` -> `WorkflowStartResendable`, `RetentionChoice`
  -> `SendRetention`, `TaskSendSubject.queue_name` -> `TaskSendSubject.queue`.
- **Tasks: the queue of a task is `queue`.** Python
  `Horsies.task(queue_name=...)` -> `queue=`, `TaskOptions.queue_name` ->
  `queue`, `TaskFunction.task_queue_name` -> `queue`. Rust
  `TaskFunction::queue_name()` -> `queue()`. `horsies_core`
  `TaskOptions.queue_name` -> `queue`, `RegisteredTask::queue_name()` /
  `set_queue_name()` -> `queue()` / `set_queue()`, `TaskMeta.queue_name` ->
  `queue`, `DeclaredTaskOptions.queue_name` -> `queue`. The column
  `horsies_tasks.queue_name` keeps its name.
- **Python tasks: full words in the task definition.**
  `Horsies.task(task_name, func)` -> `Horsies.task(name, function)`.
  `TaskNode.fn` -> `TaskNode.function` (`TaskNode(function=...)`),
  `NodeFactory(fn)` -> `NodeFactory(function)`,
  `SourceLocation.from_function(fn)` -> `from_function(function)`,
  `TaskFunction.task_error_codes` -> `error_codes`.
- **Rust tasks: the generated module and the workflow context.**
  `#[task(workflow_ctx)]` -> `#[task(workflow_context)]`; the task parameter
  is `workflow_context`, and so is the key of the context in the stored
  task input (Python parameter, Rust field and core input field). The core
  does not read the old key. `TaskFunction::accepts_workflow_ctx` /
  `RegisteredTask::accepts_workflow_ctx` -> `accepts_workflow_context`,
  `RegisteredTask::with_workflow_ctx` -> `with_workflow_context`. The
  generated `<task>::handle` -> `<task>::function`, `<task>::params::<name>()`
  -> `<task>::fields::<name>()`. `TaskRuntime::task_handle` ->
  `TaskRuntime::task_function`.
- **Retry policy: `intervals_seconds` and `retry_for`.**
  `RetryPolicy.intervals` -> `intervals_seconds`, `RetryPolicy.fixed(intervals)`
  -> `fixed(intervals_seconds)` (Python and Rust). `auto_retry_for` ->
  `retry_for`: Python `RetryPolicy`, Rust `#[task(retry_for = [...])]`,
  `horsies_core` `TaskOptions.retry_for`. The stored task options and the
  workflow node options write `intervals_seconds` and `retry_for`. A row
  stored before the upgrade with `intervals` or `auto_retry_for` does not
  read: the worker refuses the task before its body runs
  (`WORKER_SERIALIZATION_ERROR`, "stored retry_policy does not validate:
  retry_for: Field required ..."), and a workflow node with such options
  fails at promotion. Schema migration 1008 gives the SQL validation of a
  node's retry policy the new keys.
- **Rust: the cancel grace is a plain number.** `TaskOptions.cancel_grace_ms`
  is `Option<u32>`. `Horsies::register` refuses a grace outside 100 to
  10,000 ms (`HRS-111`). `DEFAULT_CANCEL_GRACE_MS` and `check_cancel_grace_ms`
  are new.
- **Schedules: one name per field.** `TaskSchedule.queue_name` is `queue` in
  Python and Rust; the Rust method `TaskSchedule::queue(queue)` keeps its
  name. The pattern tag `type` is `kind`. `WeeklySchedule.days` is
  `weekdays`. `MonthlySchedule.day` is `day_of_month`. The scheduler manifest
  send key `queue_name` is `queue`. A Rust config file with `type`,
  `queue_name`, `days` or `day` does not load: the config refuses an unknown
  key.
- **Schedules: the length of an interval is one value.**
  `IntervalSchedule.every` is a `timedelta` in Python and a
  `std::time::Duration` in Rust: whole seconds, 1 second to 365 days. It
  replaces `seconds`, `minutes`, `hours` and `days`.
  `IntervalSchedule.total_seconds()` (Python, Rust) and
  `IntervalSchedule::default()` (Rust) are removed. `INTERVAL_EVERY_SECONDS`
  replaces `INTERVAL_SECONDS`, `INTERVAL_MINUTES`, `INTERVAL_HOURS` and
  `INTERVAL_DAYS`. A length with a fraction of a second, a length of zero or
  less, and a length above 365 days are refused. The text of `every` (Rust
  config files, the scheduler manifest) is ISO 8601 duration text with days,
  hours, minutes and seconds only: `PT30S`, `PT1M30S`, `P1DT2H`, `P365D`.
  The writer puts the largest unit first and writes no zero part; the read
  refuses years, months, weeks, a fraction, a sign and a text without a
  part, and the refusal names `every` and the text.
- **Schedules: upgrade effect.** The stored schedule hash keeps its form, so
  the renames keep each stored hash. An interval that the earlier build held
  in another split of its length gets a new hash, for example `seconds=90`
  (now `PT1M30S`) or `seconds=60` (now `PT1M`). At the first start,
  `next_run_at` of that schedule resets one time to the next slot after the
  database time. `run_count`, `last_run_at` and `last_task_id` stay. The
  slots between the old `next_run_at` and the start do not fire, also with
  `catch_up_missed`.
- **Codegen model: a length of time.** `horsies_core::manifest_schema` has
  `PythonValue::Duration(IntBound)` and `PythonItem::Duration(IntBound)`: a
  length in whole seconds inside the bound, as ISO 8601 text.
  `IntFieldForm::WholeSeconds` and `IntField for std::time::Duration` give it
  to a field that names its bound with `int_bound`.
- **Rerun: one name per concept.** Python: `Horsies.rerun_task` ->
  `Horsies.rerun_task_in`, `Horsies.rerun_task_async` ->
  `Horsies.rerun_task_in_async`, the free `rerun_task` ->
  `rerun_task_in_async`, `RerunTask` -> `RerunCommand`, `RerunTask.deadline`
  -> `RerunCommand.good_until`, `RerunTask.caller_key` ->
  `RerunCommand.idempotency_key`, `RerunKeyConflict.reserved_by_task_id` ->
  `owner_task_id`, and `RerunSourceCorrupt.exception` (a
  `HistoryContractError`) -> `RerunSourceCorrupt.detail` (its text). The
  `subject` of the `CorePreconditionFailed` and `CoreContractViolation` of a
  refused rerun is `rerun_task_in`. Rust and `horsies_core`: `RerunTask` ->
  `RerunCommand` (`new(source_task_id, good_until, idempotency_key)`,
  `good_until()`, `idempotency_key()`), `RerunOutcome::KeyConflict.reserved_by_task_id`
  -> `owner_task_id`, `RerunPreparation::CallerKeyRefused` ->
  `IdempotencyKeyRefused`, `CallerRerunError::Driver` -> `DriverFailed`,
  `CallerRerunError::CallerKeyRefused` -> `IdempotencyKeyRefused`,
  `AppRerunError::Connect` -> `ConnectFailed`, and the rerun code
  `CALLER_KEY_REFUSED` -> `IDEMPOTENCY_KEY_REFUSED`.
  `RerunEnqueuePolicy::new` takes `retention: EnqueueRetention` (`Default`,
  `Forever`, `Period(RetentionDays)`), not a class key text; the policy
  derives the class key, and `horsies::rerun` exports `EnqueueRetention`. No
  stored text changes: a keyed rerun of a key reserved before the upgrade
  replays as before.
- **Lifecycle events: `child_kind` is `child_execution`; event contract
  version 9.** The field that holds the execution class of the child is
  `child_execution` in `AttemptPlaced`, `ChildStarted`, `ChildReplaced`,
  `SlotDown` and `SlotRecovered` (Python and Rust), and in the internal
  field of `AttemptEnd::DecidedByWorker` (Python `AttemptEndDecidedByWorker`).
  `AttemptPlaced.execution` stays the class of the task.
  `EVENT_CONTRACT_VERSION` is 9; version 9 also adds the built-in code
  `UNKNOWN_CUSTOM_CODE`.
- **Metrics and spans: the label `kind` is `execution`.** The label of the
  child metrics `horsies.worker.children.started`,
  `horsies.worker.children.replaced`, `horsies.worker.child.boot.duration`
  and `horsies.worker.slots.down` is `execution` (was `kind`); the span and
  metric attribute `horsies.child.kind` is `horsies.child.execution`. The
  values do not change. The Grafana dashboard uses the new label; a query
  or an alert rule of your own that groups by `kind` must change.
- **Rust: the union of the events is `horsies::events::AnyEvent`.** The core
  union `horsies_core::events::Event` is `AnyEvent`, and the Rust client
  exports it, with the name of the Python `AnyEvent`.
- **Python: `EventHandler.kind` is `EventHandler.handler_kind`** (type
  `HandlerKind`), and **`ResourceShortage.errno_name` is
  `ResourceShortage.errno`**, the name of the Rust field and of the event
  `SlotDownCauseResourceShortage.errno`.
- **Monitoring: the code category `DOMAIN` is `CUSTOM`.** Python
  `ErrorCategory.DOMAIN` -> `ErrorCategory.CUSTOM`; Rust
  `ErrorCategory::Domain` -> `ErrorCategory::Custom`. The web JSON
  (`error_category`, `error_codes[].category`, the keys of
  `error_category_totals`) and the `error_category` query value use
  `CUSTOM`. A request with `error_category=DOMAIN` gets 400. The web UI
  shows the category as "Custom". Schema migration 1008 gives the
  monitoring SQL functions the new text.
- **Schema migration 1008: the retry policy keys and the code category
  `CUSTOM`.** The first start of this build applies migration 1008
  (`core/migrations/1008_retry_policy_keys_and_custom_category.sql`). It
  replaces nine functions in place and writes no row: the four validation
  functions of the retry policy of a workflow node read `intervals_seconds`
  and `retry_for`, and the five monitoring functions that hold the code
  category take `CUSTOM` (a `DOMAIN` argument gets `22023`). Stop every
  process of an earlier build before the first start, and upgrade every
  process together. A process of an earlier build that starts after it is
  refused, and a database at 1008 does not go back to an earlier build.
- **A workflow with no output node stores the plain envelope: schema
  migration 1009.** The result of a `COMPLETED` workflow with no output node
  is `{"__h_task_result__":true,"ok":null,"err":null}`, the form of the
  sub-workflow node of such a child. It was an envelope with the key
  `__h_outputless_terminals__` and a map of the terminal nodes in `ok`. The
  first start of this build applies migration 1009
  (`core/migrations/1009_outputless_plain_result.sql`). It replaces four
  functions in place, drops `horsies_workflow_outputless_result` and writes no
  row. `get()` of such a workflow reads `NoWorkflowOutput` in every client, as
  before; the values of the nodes are read with `results()`, `nodes()` and
  `result_for()`. A SKIPPED terminal node of such a workflow no longer
  produces `WORKFLOW_OUTPUT_SKIPPED`: the code names a SKIPPED output node
  only. Drain the workflows with no output node before the upgrade. A
  `COMPLETED` workflow of the old form is not an envelope of the strict form:
  every client reads it as a `RESULT_DESERIALIZATION_ERROR` (Python
  `ReadResultDeserializationError`, Rust `ResultDeserializationError`), and a
  parent node that takes it as the result of a child fails with
  `RESULT_DESERIALIZATION_ERROR`. Stop every process of an earlier build
  before the first start, and upgrade every process together. A process of an
  earlier build that starts after it is refused, and a database at 1009 does
  not go back to an earlier build.

### Removed

- **Python `schedule` sends.** `TaskFunction.schedule`, `schedule_async`,
  `retry_schedule` and `retry_schedule_async` are removed, with the
  `schedule` and `schedule_async` methods of the `with_options()` object.
  Use `with_options(delay_seconds=...)` and `resend`.
- **Rust `CancelGraceMs`.** Use a plain `u32` and `DEFAULT_CANCEL_GRACE_MS`.

### Fixed

- **The process listener confirms a subscription after the LISTEN of its
  channel.** A subscription that registered while a turn of the listener ran
  was confirmed at the end of that turn, before the next turn ran its LISTEN.
  A NOTIFY that committed in that gap was lost: `ping_workers` could return
  fewer pongs than live workers, and the first NOTIFY of a result wait, a
  workflow wait or the worker boot session check could be missed. The
  listener now confirms only the subscribers whose channel the connection has
  LISTENed. The other subscribers stay waiting, and the next turn LISTENs
  their channels and then confirms them.
- **`WorkflowHandle.result_for`, `results` and `tasks` (Python) read the
  stored error of a node whose source is not registered in the reading
  process.** An err-only envelope needs no ok type: `decode_task_error` reads
  it, and the outcome is `Failed` with the stored code and message. Only an
  envelope with an ok slot needs the registered type, so it stays
  `RESULT_DESERIALIZATION_ERROR`. The read gave
  `RESULT_DESERIALIZATION_ERROR` for both before.
- **Python: the signature check refuses a tuple with an unpacked item.**
  A parameter or return annotation such as `tuple[int, *tuple[bool, ...]]`
  is refused at registration with `SignatureValidationError`. The error names
  the task, the position and the supported forms. pydantic stores the unpacked
  item as a nested array (`[1, [true, false]]`). It has no flat form for it.
  The TypeScript client stores a tuple with a rest item as one flat array.
  Use `tuple[T, ...]`, `tuple[T1, T2]`, or a dataclass or `BaseModel` with a
  `tuple[T, ...]` field.

- **A schema install of the `TYPESCRIPT` client family into an empty
  database records its family row.** The install writes the family row in
  the transaction of the first migration whose `CHECK`
  `horsies_client_family_family_known` admits the value: migration 1000 for
  `PYTHON` and `RUST`, as before, and migration 1006 for `TYPESCRIPT`.
  Before, every install wrote the row in the transaction of migration 1000,
  whose `CHECK` admits only `PYTHON` and `RUST`: an install with
  `ClientFamily::TypeScript` into an empty database failed with SQLSTATE
  23514 and wrote nothing. A Python or a Rust install does not change. A
  `TYPESCRIPT` install into an empty database that stops before migration
  1006 commits leaves no family row. No handle writes into a database with
  no family row, and the next install, of any client family, applies the
  rest of the chain and records its own family.
- **A send refuses a shared task with no `timeout_ms`.** A send of a
  `SHARED_ASYNC` or `SHARED_THREAD` task whose task options have no
  `timeout_ms` (absent or `null`) is refused before any statement, and
  nothing is written: the send gives `VALIDATION_FAILED`, and a broker
  enqueue gives `INVALID_TASK_OPTIONS`. Before, the send wrote the task, and
  each worker failed its run with `WORKER_SERIALIZATION_ERROR`. A schedule
  and a rerun do not change: they write the task, and the worker refuses
  its run as before. The Rust task macro and the Python task decorator
  refuse such a task at registration, so the tasks that they register do not
  change.
- **A run whose stored options the worker cannot use stores the error
  `data` that Python writes.** A child of the Rust client fails such a run
  with `WORKER_SERIALIZATION_ERROR` and the reason as the message, as
  before, and now writes `data`: `task_name` and `field` (`task_options`,
  `timeout_ms` or `cancel_grace_ms`), then `min_ms` and `max_ms` for
  `timeout_ms` (1000 and 4294967295) and for `cancel_grace_ms` (100 and
  10000). Before, its stored error had no `data`. A reader that reads
  `data.field` now reads it for the rows of each client. The Python child
  writes the same `data` as before.
- **The Rust scheduler run ends at a stop request during its connect.**
  `PreparedScheduler::run` waited for the connect and the schema install
  before it read the stop request, so `SIGTERM` during them ended the run
  only after the connect, the start and its first state write. A stop
  request before or during them now returns `Ok(SchedulerStopped)`, drops
  the connect and writes no schedule state, as the TypeScript and Python
  schedulers do. A stop request after the connect is unchanged.
- **The Rust client leaves the status of a successful attempt span unset.**
  The span of a task attempt that returned a value had the status OK. It
  now has no status, as the Python and TypeScript clients write it and as
  the OpenTelemetry specification asks of instrumentation libraries. The
  status ERROR with `error.type` for a failure is unchanged.
- **The Python and Rust web handlers refuse a trusted identity header with a
  blank comma-separated member.** A request with two copies of the header,
  one blank, reaches the handler as `alice, `. `TrustedHeader` now refuses
  it for reads and for actions, as the TypeScript client does. Every value
  of a repeated header is checked. A value with all members present, such as
  `alice, bob`, is still allowed.
- **The monitoring page escapes the custom stylesheet URL and the mount path.**
  `custom_css_url` and the mount path are written into the `<link href>` and
  `<base href>` attributes of the page with `&`, `"`, `'`, `<` and `>` escaped.
  A value with a quote no longer ends the attribute.
- **A refused caller gets the access refusal before any database state.** The
  monitoring handler answers a request that the access policy refuses with 403
  `Not authorized.` before it connects its broker. Before, with the database
  down, the Python mount and the Rust mount answered 503 or 500 with the
  connect error text to a caller that the policy refuses. The core exports
  `horsies_core::web::refusal_by_policy(need, grant)` for a host that builds
  the handler on demand: it gives the 403 for a refused request and `None` for
  any other. A refused act on `/api/meta` is not a refusal; the route reports it.

## 0.8.1 — 2026-11-25

0.8.1 needs a stop-all upgrade: stop every worker, scheduler and producer,
then upgrade them all together. The first start of 0.8.1 moves the schema
from the 0.8.0 baseline (1000) through migrations 1001 to 1006. A process of
an earlier build that starts after the migrations is refused, and one that
runs on fails (for example a workflow start: SQLSTATE 42883). The database
does not go back to an earlier build. Migration 1005 refuses an existing
`CLAIMED` or `RUNNING` task row with no `claimed_at`: it stops with
SQLSTATE 23514 and a message that names the table, the CHECK, the row count
and the query that finds the rows, and the database stays at 1004. No
horsies writer makes such a row. The release adds the cancel of a running
task and a fencing token for task code in both clients, the phase timing of
each attempt and of each workflow run in the monitoring API and the web UI,
and the worker profile name in each worker snapshot. Breaking: a workflow
start with a known `workflow_id` and another start command is refused
(`WORKFLOW_COMMAND_CONFLICT`), and each monitoring duration is exact
seconds as a float. Prebuilt wheels are for Linux x86_64 and aarch64
(`manylinux_2_28`) and macOS arm64; on other platforms, pip and uv build
horsies from the source distribution.

### Added

- **The cancel of a RUNNING task reaches its code, in both clients.**
  `cancel_task` with `include_running` (and `POST /api/tasks/{id}/cancel`
  with `{"include_running": true}`) keeps its signature, its answers and
  its errors. The statement that moves the task to history as `CANCELLED`
  now also writes the attempt row of the run and sends a notice on the
  channel `horsies_task_cancel`. The worker that holds the run sends the
  cancel to the child, and the child gives it to the task code:
  - An async body (Python `async def`, isolated or shared async) gets
    `asyncio.CancelledError` at its next `await`. A Rust async body sees
    `TaskRuntime::cancelled()` complete.
  - A sync body (Python `def`, Rust `#[blocking_task]`; isolated or shared
    thread) reads the cancel state of its `TaskRuntime`.
  - A cancel that comes after the start of the run and before the body
    starts: the body does not run.
  - What the body returns after the cancel is dropped; the task stays
    `CANCELLED`. Side effects made before the code stopped stay.
  - Code that does not stop: an isolated body runs until it returns or until
    its `timeout_ms` kill, unless the task sets `cancel_grace_ms`; a shared
    async body gets the second cancel and the cancel rounds after
    `cancel_grace_ms`, as at the deadline, and a run that still does not stop
    keeps its seat until no task in its child has time left; a shared thread
    body runs until it returns.
  - A lost notice (a listener reconnect, a full notice queue) is found by
    one read of the cancels of the runs that the worker holds, after the
    reconnect and when a runner heartbeat of a held run does not land: at
    most one `runner_heartbeat_interval_ms` (default 30 s) later while the
    heartbeat connection works.
  - Workflow cancel and workflow pause do not change: the task of a node
    that started runs on.
- **The cancel state of a run, in both clients.**
  - Python: `TaskRuntime.cancel_state()` returns `CancelNotRequested()` or
    `CancelRequested(cause)`, with `CancelCause.OPERATOR` (an operator
    cancel) or `CancelCause.DEADLINE` (the deadline of a `SHARED_ASYNC` or a
    `SHARED_THREAD` run). The first cause stays. `TaskRuntime.for_test`
    takes `cancel_state` (default `CancelNotRequested()`). `horsies` exports
    `CancelCause`, `CancelNotRequested`, `CancelRequested` and
    `RunCancelState`.
  - Rust: `TaskRuntime::cancel_state()` returns `RunCancelState`:
    `NotRequested`, `Requested { cause: CancelCause }` (`Operator`,
    `Deadline`) or `NotInARun`. `TaskRuntime::cancelled()` and
    `is_cancelled()` also fire at an operator cancel, in every execution
    class, and at the deadline of a `shared_thread` run; `is_cancelled()`
    and `cancel_state()` work in a blocking body. `horsies` and
    `horsies::task` re-export `RunCancelState` and `CancelCause`;
    `horsies-core` exports them with `run_cancel_state`.
- **`cancel_grace_ms` on `ISOLATED` tasks: the kill after a cancel.** An
  `ISOLATED` task can set `cancel_grace_ms` (100 to 10,000 ms). The worker
  then kills the child, with the subprocesses in its session,
  `cancel_grace_ms` after it sent an operator cancel, when the run has not
  ended. With no value there is no such kill, and the stored options hold
  no value. The deadline of an `ISOLATED` task still kills its child with no
  grace. A `SHARED_ASYNC` row that runs in an isolated child uses its own
  grace for the same kill. `SHARED_THREAD` keeps the refusal `HRS-110`; the
  Python overloads and the Rust attribute accept `cancel_grace_ms` with
  `ISOLATED`.
- **A fencing token for task code, in both clients.** A task reads the
  fencing token of its run: the task id and a value. Two reads in one
  attempt give the same token. An attempt that runs after another attempt
  of the same task gives a strictly greater value. The value depends on no
  clock. Today the value is the attempt number, from 1; code compares the
  values of one task id and does not depend on the number. No schema
  change and no change of the child protocol. Task code writes the token
  with each write to another system, and the system refuses a write whose
  token is lower than the token that it holds for the task id. The page
  [Fencing Token](https://suleymanozkeskin.github.io/horsies/concepts/fencing-token/)
  gives the pattern and the limits: a rerun, and a workflow node that a
  resume starts again, get a new task id, and their value starts again
  at 1; a stale attempt with no later attempt (the task failed, was
  cancelled or expired) is not refused.
  - Python: a task whose first parameter is `runtime: TaskRuntime` gets
    the `TaskRuntime` of each run from the worker, and reads
    `runtime.fencing_token`, a frozen `FencingToken` (`task_id`, `value`).
    The parameter comes before the `*`, is annotated exactly `TaskRuntime`
    and has no default. It is not part of the wire contract: a send, a
    schedule and a workflow node do not supply it, and a kwarg with its
    name is refused. `TaskRuntime` in any other place of a task signature
    raises `HRS-105`. The decorator gives a `RuntimeTaskFunction` or an
    `AsyncRuntimeTaskFunction`, whose sends do not take the runtime. A test
    that calls the task directly passes `TaskRuntime.for_test(task_id=...,
    attempt=...)`. Its `attempt` is an `AttemptNumber` (default the first
    attempt): `AttemptNumber.parse` returns `Err(AttemptNumberRefused)` for
    a number outside 1 to 2^31, so `for_test` cannot fail. `horsies`
    exports `TaskRuntime`, `FencingToken`, `AttemptNumber` and
    `AttemptNumberRefused`.
  - Rust: `TaskRuntime::fencing_token()` returns `Result<FencingToken,
    FencingTokenRefused>`. `FencingToken::task_id()` gives the task id and
    `FencingToken::value()` an `AttemptNumber`. The async body, work that
    it starts with `TaskRuntime::spawn`, and the thread of a blocking body
    read the token of the run; a direct call in a test, plain
    `tokio::spawn` and a thread that the body starts get
    `FencingTokenRefused::NotInARun`. `horsies-core` exports
    `run_fencing_token`, `FencingToken` and `FencingTokenRefused`.
- **Each attempt row keeps the phase times of its attempt.** Schema
  migration 1001 adds a phase record to `horsies_task_attempts`: the due
  time (`enqueued_at`), the claim that ran the attempt (`claimed_at`), the
  claim count and the first claim of the attempt (`attempt_claims`,
  `first_claimed_at`), the time a child of the worker took the task
  (`placed_at`, the claim time plus the slot wait that the worker
  measured), the finalizing marker (`finalizing_at`), the writer
  (`recorded_by`: `WORKER` or `RECOVERY`) and, for a stale recovery, the
  last time the attempt was known alive (`last_seen_at`). `horsies_tasks`
  counts the claims of the current attempt (`attempt_claims`,
  `first_claimed_at`). The statements that already write these rows write
  the new values: no statement is added per task. A row written before the
  migration keeps NULL in each new column. The Python worker records no
  placement (`placed_at` NULL).
- **Each workflow run keeps a record of its node and pause events.**
  Migration 1001 adds the table `horsies_workflow_events`. The statement
  that changes the state writes the event: `NODE_READY` (a node goes back
  to `READY` with no work), `NODE_ENQUEUED` (a sub-workflow node waits for
  its child start), `TASK_MOVED` (a task of a node moves to history; the
  event holds the locator of the history row: retention class, terminal
  time and task id), `WORKFLOW_PAUSED` and `WORKFLOW_RESUMED` (one for
  each workflow of the tree that the pause or the resume moves). No
  statement is added: a plain task writes no event, and a workflow task
  writes its event in the statement of its move. The events go with their
  workflow: the workflow retention deletes them, and the foreign keys
  delete them with a deleted node or workflow. The migration writes no
  event for a run that began before it.
- **The monitoring API shows the phase timing of a workflow run and the
  phase record of each attempt.** Each `TaskAttemptInfo` (task detail, node
  detail, `GET /api/tasks/{id}`, `GET /api/workflows/{id}/tasks/{index}`)
  has `phases`: the phase record of its attempt row, or `not_captured` for a
  row written before migration 1001. The run read (`get_workflow_run`,
  `GET /api/workflows/{id}`) has `timing` on the run and on each node. The
  core composes the timing of each node from the attempt rows and the run
  events: segments in order (`pending`, `ready`, `enqueued`, `retry_wait`,
  `claimed`, `running`, `finalizing`, `advancing`, `unknown`), each with its
  start, its end or `open`, and its node, task or attempt; a coverage label
  (`exact`, `partial` with the reasons of its `unknown` segments,
  `unavailable`, or `inconsistent` with the conflict that it names); and an
  endpoint marker. The run timing holds the read time, the capture start,
  the range of the run, its pauses and its coverage. A run that began before
  migration 1001, or that has more than 100,000 events, is `unavailable`.
  Times that the record holds in the wrong order make the node
  `inconsistent`; the core does not reorder or guess them. One statement
  reads the run, the events and the task rows (live, or in history at the
  locator of each `TASK_MOVED` event); no statement runs per node or per
  task. The Python models and the Rust types are in `horsies.monitoring`
  and `horsies::monitoring`.
- **The web UI draws the phase timing of a workflow run and of each
  attempt.** The node time is the time of a node without its dependency
  wait. The longest chain is the chain of nodes whose ends decided the end
  of the run. Each mark has a tooltip, and each key entry highlights the
  marks of its phase.
  - Run summary, over the graph and the timeline: the status of the run, its
    start and end, and the status counts, which filter the nodes; then the
    duration of the run, the time of each phase on the longest chain (for a
    run with no pause, these times add up to the duration) and the pause
    time.
  - Timeline: a first row for the run, with the phases along its longest
    chain, then one row per node. A row has a linear cell on the time axis
    of the run (the dependency wait as a thin line, the phase segments in
    time order, and a diamond in the color of the terminal status at the
    end of the node), a log cell with one bar for the total of each phase,
    and the node time. A segment narrower than one pixel is not drawn; its
    time is in the log cell. A pause is a band over every row. The arrow
    keys move between rows and through the segments of a row. A node with
    `unavailable` or `inconsistent` timing shows a hatched row with its
    label and reason. An open segment grows on a local one-second clock with
    no request per second. The timeline renders only the rows in view and 8
    rows above and below them, whatever the node count.
  - Graph: each card shows the node time, and states in words what a node
    that ran once does not have: more than one attempt or task, and timing
    that is partial, unavailable or inconsistent. The edges of the longest
    chain are bold.
  - Node detail: the node time, the end of the node, the parts of its time
    (dependency wait, task or child run, its own engine steps) and the
    dependency whose end ended the dependency wait.
  - Attempt panel, in the task detail and in the node detail: the task name,
    status and error code; the queue, the priority and `attempt n of m`; the
    errors, with one message for each range of attempts with the same error;
    a strip on a linear axis with the attempts and the retry waits in time
    order and a key with the total of each phase; one bar for each phase of
    each attempt on a log duration axis, grouped by phase or by attempt (the
    browser keeps the choice); and closed details with the exact times, the
    worker hosts, the task id and the trace link. An attempt that recovery
    or a cancel wrote says so.
  - The run detail polls in fallback mode also while a segment or a pause is
    open.
- **Each worker snapshot records the name of its worker profile.** Schema
  migration 1004 adds `profile_name` to `horsies_worker_states`. The worker
  writes the name of the profile that it runs (the `--profile` value of
  `horsies worker`, the profile of `WorkerStart` in the Rust client) with
  each snapshot, and the worker state reads return it:
  - Python: `WorkerStateSnapshot.profile` is `ProfileNamed(name)` or
    `ProfileNotRecorded()` (`SnapshotProfile`); `horsies` exports the three
    names.
  - Rust: `WorkerStateSnapshot::profile` is `SnapshotProfile::Named { name }`
    or `SnapshotProfile::NotRecorded`; `horsies` and `horsies-core` export
    `SnapshotProfile`.
  - Web: each entry of `GET /api/workers` has `profile`, `{"kind": "named",
    "name": ...}` or `{"kind": "not_recorded"}`: Python `ProfileNamedInfo`
    and `ProfileNotRecordedInfo` (`SnapshotProfileInfo`) in
    `horsies.monitoring`, Rust `horsies::monitoring::SnapshotProfileInfo`.
    The web UI type `WorkerState` has `profile`.

  A snapshot written before the migration holds no name: its profile is not
  recorded. The worker history (`GET /api/workers/{id}/history`) does not
  change.
- **The Workers page of the web UI groups the live workers by worker
  profile.** The page has one panel for each profile name of
  `GET /api/workers`, in name order; the live workers whose snapshot holds no
  profile name are one last panel. A panel shows the number of workers, the
  seats in service and the down slots, the number of children per worker
  and the budget classes of the profile, and for each budget a meter with
  the rows in flight and the free capacity, summed over the workers of the
  profile. It lists each shape when the workers of one profile do not have
  the same number of children and the same budget classes. The focused
  worker and the card of a stale worker name the profile. On the same page:
  - Each column header of the schedule table sorts the table, on a click
    and on Enter or Space with the keyboard focus. The header shows the
    sorted column and its direction (`aria-sort`). A schedule that has not
    run shows `never` and is last in a sort by last run.
  - Each legend item of the two history charts is a button. A click draws
    that series alone, and a click on a series that is alone draws the two
    series again. The value axis fits the series that are drawn: the
    percent axis of the second chart is no longer fixed at 0 to 100.
  - The load chart draws `running` and `claimed` in the colors of the task
    statuses. The second chart has the title "Worker process" and states
    that the task children of the worker are not in its numbers.

### Changed

- **The monitoring API sends exact durations.** Each duration of the
  monitoring reads and of the web API is a JSON number of seconds, exact to
  the microsecond (`"exec_s": 2.310417`). It was a whole number of seconds.
  The field names stay; the type changes from integer to float:
  - `queue_s` and `exec_s` of a task list row (`GET /api/tasks`) and of a
    task leaf (`GET /api/tasks/{id}`, `GET /api/workflows/{id}/tasks/{index}`);
  - `wall_s` of a workflow run (`GET /api/workflows`,
    `GET /api/workflows/{id}`) and `exec_s` of a workflow node
    (`GET /api/workflows/{id}`);
  - `snapshot_age_s` and `uptime_s` of a worker state (`GET /api/workers`);
  - `wait_s` of a waiting stream of the class report
    (`GET /api/workers/classes`).

  The core computes each value from the stored times, with no rounding. A
  negative value keeps its sign. `live_window_s` stays a whole number of
  seconds. `stale` of a worker state compares the exact snapshot age with
  the live window of 120 s, the rule by which the fleet check counts a live
  worker: a snapshot 120.5 s old is stale (it was stale from 121 s).
  - Python: these fields of the `horsies.monitoring` models are
    `float | None`, and `StreamWaitingInfo.wait_s` is `float`. The helpers
    `elapsed_s` and `span_s` of `horsies.monitoring` return exact seconds as
    `float | None`; they returned whole seconds as `int | None`.
  - Rust: in `horsies-core` and `horsies::monitoring`, these fields are
    `Option<chrono::TimeDelta>`, and `wait_s` of `StreamWaitInfo::Waiting`
    is `TimeDelta`; each serializes as seconds. `monitoring::elapsed_s` and
    `monitoring::span_s` are renamed `monitoring::elapsed` and
    `monitoring::span`, and return `Option<TimeDelta>`. The old names are
    removed.
  - Web UI: each duration shows 3 significant digits below one minute
    (`0.821ms`, `7.05ms`, `4.82s`), then minutes and seconds to 0.1 s
    (`2m 3.9s`, `1h 2m 3.4s`). Relative times (`5m ago`) do not change.
- **A cancel of a RUNNING task records its attempt.** The new attempt
  outcome `CANCELLED` (`TaskAttemptOutcome.CANCELLED`,
  `TaskAttemptOutcome::Cancelled`) has `will_retry` false, error code
  `TASK_CANCELLED`, the start of the run, and `finished_at` at the time of
  the cancel: from then on no write of the run lands. Its phase record has
  the writer `CANCEL` (`recorded_by`), with no placement and no
  `last_seen_at`; the monitoring models add `RecordedByCancelInfo()`
  (Python) and `AttemptRecordedByInfo::Cancel` (Rust), and the web UI names
  the cancel as the writer. A cancel of a `PENDING` or `CLAIMED` task writes
  no attempt, as before. A Rust `match` on `TaskAttemptOutcome` needs the
  new arm.
- **Metrics and alerts: the outcome `CANCELLED`.** `horsies.task.attempts`
  and `horsies.task.run.duration` take the `outcome` value `CANCELLED`
  (`error_code` `TASK_CANCELLED`) when the worker sees the end of a
  cancelled run; the run duration ends when the task code stopped. The
  alert `HorsiesTaskFailureRatioHigh` and the dashboard panels of attempts
  that did not complete count `FAILED` and `WORKER_FAILURE` only
  (`outcome=~"FAILED|WORKER_FAILURE"`), so a cancel is not a failure.
- **Lifecycle events: contract version 7.** `ChildResult::Cancelled { end }`
  (Python `ChildResultCancelled`) with `end` `RETURNED_AFTER_SIGNAL`,
  `DROPPED_AFTER_GRACE` or `BEFORE_BODY`; `WorkerDecision` gains
  `KILLED_AFTER_CANCEL` and `LOST_AFTER_CANCEL` (error code
  `TASK_CANCELLED`); `AttemptRecord::RecordedByCancel` (Python
  `AttemptRecordRecordedByCancel`): the cancel statement wrote the attempt,
  and the worker wrote nothing. A result that reached the worker before its
  child got the cancel keeps `Completed` or `Failed` with the record
  `NotHeld`. The snapshot is `core/tests/fixtures/event_contract/v7.txt`. A
  Rust `match` on these enums needs the new arms.
- **Schema migration 1003 and child protocol 4: stop every process and
  upgrade together.** The first start of this build applies migration 1003
  (`core/migrations/1003_attempt_cancelled.sql`) after migration 1002. It
  replaces the CHECKs `horsies_task_attempts_outcome_known` and
  `horsies_task_attempts_phase_record_shape`, replaces
  `horsies_cancel_task` (same arguments and columns), and adds
  `horsies_cancelled_runs`. Each CHECK reads `horsies_task_attempts`, which
  holds the attempts of live tasks only, under `ACCESS EXCLUSIVE` until the
  migration commits; no table is rewritten and no old row changes. A
  process of an earlier build that starts after it is refused, because the
  database holds a newer version; one that runs on fails when it reads a
  `CANCELLED` attempt, and its workers do not get the cancel of a running
  task. A database at 1003 does not go back to an earlier build. The child
  protocol goes from version 3 to 4 (`cancel_run`, `cancel_fired`,
  `run_cancelled`, the seat end `cancelled`); a parent and a child of one
  build always match, and a mismatch is refused at the child start. The web
  monitoring schema check expects version 1003.
- **Schema migration 1004: stop every process and upgrade together.** The
  first start of this build applies migration 1004
  (`core/migrations/1004_worker_profile_name.sql`) after migration 1003. It
  adds the nullable column `profile_name` (`varchar(64)`) and the CHECK
  `horsies_worker_states_profile_name_shape` to `horsies_worker_states`,
  under `ACCESS EXCLUSIVE` until it commits; no table is rewritten and no
  old row changes. A process of an earlier build that starts after it is
  refused, because the database holds a newer version; a worker of an
  earlier build that runs on writes its snapshots with no profile name. A
  database at 1004 does not go back to an earlier build. The web monitoring
  schema check expects version 1004.
- **Schema migration 1005: a CLAIMED or RUNNING task row holds its claim
  generation. Stop every process and upgrade together.** The first start of
  this build applies migration 1005
  (`core/migrations/1005_claim_generation_by_status.sql`) after migration
  1004. It adds the CHECK `horsies_tasks_claim_generation_by_status` to
  `horsies_tasks`: a row with the status `CLAIMED` or `RUNNING` has
  `claimed_at`. No horsies writer makes a row that breaks the rule. A
  statement written by hand (for example a test seed) that inserts such a
  row, or that clears `claimed_at` of such a row, now fails at once with
  SQLSTATE 23514 and the name of the CHECK. Before, the row was accepted,
  and the attempt writer that copies `claimed_at` refused it later. The
  CHECK reads the table once, under `ACCESS EXCLUSIVE` until the migration
  commits; no table is rewritten and no row changes. A database that holds
  such a row stops the migration with SQLSTATE 23514: the message names the
  table, the CHECK, the row count and the query that finds the rows, the
  database stays at 1004, and the process does not start. Correct or delete
  each row, then start again. A process of an earlier build that starts
  after the migration is refused, because the database holds a newer
  version. A database at 1005 does not go back to an earlier build. The web
  monitoring schema check expects version 1005.
- **Schema migration 1006: the client family `TYPESCRIPT` is reserved.**
  The first start of this build applies migration 1006
  (`core/migrations/1006_typescript_client_family.sql`) after migration
  1005. It replaces the CHECK `horsies_client_family_family_known`: the
  family row can hold `TYPESCRIPT` in addition to `PYTHON` and `RUST`. No
  TypeScript client is released yet. The Python and Rust clients never write
  `TYPESCRIPT`, and the migration does not change the family row. The
  migration holds `ACCESS EXCLUSIVE` on `horsies_client_family` (one row)
  until it commits; no table is rewritten. A process of an earlier build
  that starts after it is refused, because the database holds a newer
  version; one that runs on keeps writing. A database at 1006 does not go
  back to an earlier build. The web monitoring schema check expects version
  1006.
  - A Python or a Rust client refuses a database whose family row holds
    `TYPESCRIPT` as it refuses a database of the other client: the install,
    each write and a rerun fail with the same errors and write nothing. The
    message names the `TYPESCRIPT` client.
  - Rust: `ClientFamily` of `horsies-core` gains `TypeScript` (stored as
    `TYPESCRIPT`). `horsies::rerun::RecordedFamily::Recorded` can carry it
    in `CallerRerunError::ClientFamilyMismatch`. A `match` on
    `ClientFamily` needs the new arm.
  - The message of `UnknownStoredFamily` (a family row that holds no client
    family) names `PYTHON`, `RUST` and `TYPESCRIPT`.
- **`WorkerStateSnapshot` has the field `profile`.** Code that builds a
  Python `WorkerStateSnapshot` passes `profile`; a Rust struct literal of
  `WorkerStateSnapshot` sets `profile`.
- **A worker refuses a profile name that breaks the name rule.** In
  `horsies-core`, `Worker::from_plan` refuses a `WorkerPlan` whose profile
  name is not 1 to 64 characters of letters, digits, `_`, `.` and `-` (the
  first not `.` or `-`), with a config error, before any work. The profile
  selection of both clients never gives such a name.
- **A workflow start with a known `workflow_id` must carry the same start
  command.** When the id exists, the start compares its start command with
  the stored one, in the same statement:
  - same workflow name, same start command: the existing handle, as before;
    nothing is written;
  - same workflow name, another start command: the new error
    `WorkflowStartCommandConflict` (Python) or
    `WorkflowStartError::CommandConflict` (Rust), code
    `WORKFLOW_COMMAND_CONFLICT`; nothing is written;
  - the id holds a sub-workflow: `WORKFLOW_COMMAND_CONFLICT`;
  - another workflow name: `WORKFLOW_ID_CONFLICT`, as before.

  The new error has `message`, `workflow_name` and `workflow_id`. It is
  never retryable, and `retry_start` / `retry_start_async` refuse it. The
  start command is the workflow name, definition key, `on_error`, output
  node, success policy, and each node of the top-level workflow: index,
  node id, task name, input (as the client encoded it), queue, priority,
  dependencies, `args_from`, `workflow_ctx_from`, `allow_failed_deps`, join
  rule, `min_success`, task options (with `good_until`), retention class
  and the sub-workflow facts. The workflow id, the call time, the trace and
  the pre-built child workflows are not in it. The core computes the
  SHA-256 of the start command (version 1); no client computes it. This is
  a breaking change for a repeat start with other inputs: it returned the
  first workflow and dropped the new inputs; now it is refused. Runs
  started before this release have no stored start command and are not
  checked: a start with their id and their name returns their handle, and
  the core logs one warning. In `horsies-core`, `ClientStartOutcome` is
  `Started | Exists(ExistingRun) | IdHeld(IdHolder)`, with
  `ExistingRun::{SameCommand, FingerprintNotStored}` and
  `IdHolder::{OtherWorkflowName { existing_name }, OtherCommand,
  SubWorkflow}`; `WorkflowStartError::id_held(workflow_name, workflow_id,
  holder)` builds the error of a held id. `WorkflowStartErrorCode` gains
  `WorkflowCommandConflict` after `WorkflowIdConflict`; the crate `horsies`
  re-exports both enums with the new members.
- **Schema migration 1001: stop every 0.8.0 process before the upgrade.**
  The first start of this build applies migration 1001
  (`core/migrations/1001_lifecycle_record.sql`) after migration 1000. A
  0.8.0 process that runs on after it calls functions whose argument list
  changed (SQLSTATE 42883); a 0.8.0 process that starts after it is
  refused, because the database holds a newer version. A database at 1001
  does not go back to 0.8.0. The migration rewrites no table; it holds
  `ACCESS EXCLUSIVE` on `horsies_tasks` and `horsies_task_attempts`, and
  `SHARE ROW EXCLUSIVE` on `horsies_workflows` and `horsies_workflow_tasks`
  (the foreign keys of the new event table), until it commits.
- **Schema migration 1002: stop every process before the upgrade.** The
  first start of this build applies migration 1002
  (`core/migrations/1002_workflow_start_command_fingerprint.sql`) after
  migration 1001. It adds `command_fingerprint_version` and
  `command_fingerprint` to `horsies_workflows`, with the CHECK
  `horsies_workflows_command_fingerprint_by_origin`, and replaces
  `horsies_workflow_start` (40 arguments), `horsies_workflow_start_top_row`,
  `horsies_workflow_start_child_row` and `horsies_workflow_child_start`. Upgrade every process together. A
  process of an earlier build that runs on after the migration fails every
  workflow start (SQLSTATE 42883); one that starts after it is refused,
  because the database holds a newer version. A database at 1002 does not
  go back to an earlier build. The migration rewrites no table and writes
  no value into old rows; the new CHECK reads `horsies_workflows` once. The
  web monitoring schema check expects version 1002.
- **Task history: attempt archive version 2.** Each move to history from
  migration 1001 stores the attempts of the task with their phase records,
  and the open attempt of a task that ended with no attempt row (a cancel,
  an expiry or a pause abandon): its claim count, its first claim and its
  finalizing marker. The live branch of the monitoring task detail reads
  the same form. History rows of version 1 stay as they are; the core reads
  both versions.
- **Workflow retention: a batch counts the event rows.** A batch of the
  workflow retention counts the node rows and the event rows of its
  workflows against `retention_delete_batch_size` (it counted the node rows
  only), and deletes the events with their workflows.
- **Rust crates: the attempt writes carry the placement of the attempt.**
  In `horsies-core`, `PlainSuccess`, `FinishFailedAttempt`,
  `FinishWorkflowSuccess` and `core::lifecycle::TerminalizationCommand::CompleteTaskFused`
  gain the field `placement: core::lifecycle::AttemptPlacement`
  (`Placed { slot_wait }` or `NotObserved`). Code that builds one of these
  values sets it; a caller with no placement passes
  `AttemptPlacement::NotObserved`. `migration_sql_file_texts()` lists every
  SQL file of the migration chain, in run order.
- **Rust crates: a large payload of an error or read type is boxed.** The
  field or variant holds the value in a `Box`, so the types that hold it
  are small. `Display`, `Debug`, the serde form, the error codes and the
  messages do not change. Code that builds or destructures one of these
  values changes. In `horsies-core`:
  - `db::ConnectFailure::ServerRefused(Box<DbError>)`
  - `db::CheckoutFailure::ConnectFailed { cause: Box<ConnectError>, .. }`
  - `db::RefusalCause::Server(Box<DbError>)` and
    `db::RefusalCause::CancelledAfterBound { error: Box<DbError>, .. }`
  - `db::UnknownOutcomeCause::SessionTerminated(Box<DbError>)`
  - `db::ConnectPlanError::Tls(Box<TlsLoadError>)`
  - `TaskError::exception: Option<Box<ExceptionRecord>>` and
    `TaskErrorKind::SubWorkflow(Box<SubWorkflowFailure>)`
  - `BrokerOperationError::OperationFailed { cause: Box<BrokerOperationSource> }`,
    and `EnqueueFailed` and `InvalidJsonPayload` with
    `cause: Box<BrokerCheckCause>`
  - `WorkflowStartError::EnqueueFailed { cause: Box<WorkflowError> }` and
    `StartRefusalCause::Error(Box<WorkflowError>)`
  - `monitoring::TaskActionError::DbOperationFailed { cause: Box<BrokerError> }`
  - `monitoring::TaskDetailRead::Found(Box<TaskDetail>)`
  - `SchedulerStartError::CommandRefused { cause: Box<BrokerError>, .. }`

  The crate `horsies` re-exports `BrokerOperationError`,
  `WorkflowStartError`, `StartRefusalCause`, `TaskActionError` and
  `TaskDetailRead` with the same change. In `horsies-core`,
  `core::lifecycle::outcomes::decode_raw` and
  `HandleOperationError::connect_failed` take their first argument by
  reference.
- **Web API: a database failure that stays answers 500.** A monitoring read
  or action whose database operation failed answered 503 for every cause.
  It now answers by the core's classification of the cause, the
  classification that sets `retryable` on the error types of both clients:
  - 503 when the cause may clear: a connect that the network refused or
    that did not answer, a connection that closed, a pool checkout that
    timed out, a statement whose reply was lost, and SQLSTATE classes 08,
    40, 53, 55 and 57 (for example 40001, 55P03 and 57014).
  - 500 when it stays: every other SQLSTATE class, also a class that the
    core does not name (for example 23514 a CHECK constraint, 42P01 an
    undefined table, XX000), a connection setting that the core refuses,
    and a broker with no listener for `GET /api/workers/ping`.

  The body stays `{"detail": ...}` with the same text. The rule applies to
  the actions `POST /api/tasks/{id}/cancel` and
  `POST /api/workflows/{id}/pause`, `/resume` and `/cancel` (also to the
  status read after a workflow pause or cancel); to the reads
  `GET /api/tasks`, `/api/tasks/{id}`, `/api/tasks/stats`,
  `/api/tasks/facets`, `/api/tasks/breakdown`, `/api/workflows`,
  `/api/workflows/names`, `/api/workflows/{id}`,
  `/api/workflows/{id}/tasks/{index}` and `/api/workers/schedules`; to the
  worker reads `GET /api/workers`, `/api/workers/{id}/history`,
  `/api/workers/classes` and `/api/workers/ping`; and to the mount of each
  client when its broker cannot be built (Python `create_monitoring_app`,
  Rust `horsies::web::router`) and the workflow actions of
  `horsies::monitoring` when the connect fails. In `horsies-core`,
  `monitoring::connect_failed_action(subject, &error)` takes the subject
  and the `BrokerError` in place of the cause text;
  `monitoring::database_failure_status` and `db::Transience::of_retryable`
  are new. The web UI shows a 500 answer to an action as a failure that a
  retry does not fix ("A retry gives the same result."), with no Retry
  action, and reads the task or workflow again; a 503 answer keeps the
  Retry action.
- **The web UI is restyled.** Each page is one window over a backdrop. The
  top bar, the toolbars and the graph controls are capsules. In the light
  theme, muted text has a contrast of at least 6.1:1. Without
  `backdrop-filter`, or with `prefers-reduced-transparency: reduce`, each
  surface is opaque. On the Tasks page, a facet button names its field
  (`Worker: host-a`). No route, data flow or API call changes.

- **Rust client: the general broker pool default is `pool_size` 5 and
  `max_overflow` 10, the same as the Python client.** It was 30 and 30.
  `AppConfig::for_database_url`, `PostgresConfig::from_url` and a config
  text that does not name the two fields give the new values. Since 0.8.0
  both clients do their database I/O in the same core, so the two clients
  have one default: the core holds it (`BROKER_POOL_SIZE_DEFAULT` and
  `BROKER_MAX_OVERFLOW_DEFAULT` in `horsies_core::core::config::broker`),
  and the Python `PostgresConfig` takes it from the generated module
  `horsies._catalog.broker_pool_defaults`. The two values size only the
  general broker: producers, web processes, schedulers and app-level APIs.
  They do not size the pools of a worker (`WorkerProfile.pool`,
  `task_send_pool`). A Rust app that relied on 30 and 30 sets
  `pool_size: 30` and `max_overflow: 30` in its `PostgresConfig` to keep
  them. The defaults of the Python client do not change.

### Documentation

- **New page: Deployment Topology** (`operations/deployment-topology`). It
  recommends a dedicated PostgreSQL instance for horsies and gives the
  reasons: connections, writes and vacuum, commit durability, access. It
  states the transaction boundary between the application write and the
  send, and the connections of each URL with the pooler mode that each
  URL accepts. It states what a failover under asynchronous replication
  can lose and what follows for each loss: a send with its key
  reservation, a workflow start, a claim or an attempt start, the end of a
  task, the workflow progress of a finished task, and the worker liveness
  lock. It names the settings that lose no commit
  (`synchronous_standby_names`, `synchronous_commit`) and the design for
  asynchronous replication.
- **Retention Config: the guarantees that end with retention.** A table
  gives each guarantee that reads a record, and when the record ends: the
  key reservation (the reservation window after the end of the task, 24
  hours by default, at most 30 days), the workflow row of a start with the
  same workflow id (`terminal_record_retention_hours`, 720 hours by
  default), the task history record with its attempts (the period of its
  retention class), and the heartbeat partitions
  (`heartbeat_leaf_horizon_hours`).
- **Retention Config and Database Schema: `heartbeat_leaf_horizon_hours`
  is also the heartbeat window.** A heartbeat partition is dropped
  `heartbeat_leaf_horizon_hours` after its hour ends. The pages said that
  the setting controls only the partitions kept ahead.
### Fixed

- **A repeat workflow start no longer returns a handle to a deleted
  workflow.** A start whose id existed inserted with `ON CONFLICT DO
  NOTHING` and then read the stored name in a second statement. When
  retention deleted the row between the two statements, the start returned
  a handle to a workflow that no longer existed. The conflict now locks the
  existing row (`ON CONFLICT (id) DO UPDATE ... WHERE false`), so the read
  finds it. After retention deleted and committed the row, a start with the
  same id starts a new workflow.
- **Rust client: a shared child no longer exits when the worker uses a seat
  at once after the end of its run.** A `shared_async` or `shared_thread`
  seat sent the end of its run and only then freed the seat. When the
  worker read that end and at once sent a new run to the seat, or a stop to
  the child, before the seat was free, the child refused the frame and
  exited with code 72, and the runs on its other seats ended with it. The
  seat is now free before the end of its run goes out. The Python shared
  child freed the seat first already.
- **Linux: the waker pipe of the child spawner is close-on-exec from its
  creation.** The worker created the pipe with `pipe` and then set
  `FD_CLOEXEC` on each end. A process that another thread of the worker
  process started between these calls kept both ends of the pipe. On Linux,
  one `pipe2` call now sets both flags. Other platforms keep the two calls.

## 0.8.0 — 2026-11-21

0.8.0 runs the Python client and the Rust client on one core, written in
Rust. Observability is opt-in: metrics, traces, logs, events, a Grafana
dashboard and Prometheus alert rules. The `HRS-nnn` error codes of both
clients come from one list in the core. 0.8.0 starts on a new database with
a new baseline schema: the core does not upgrade a 0.7 database. The
release is breaking: read the
[migration guide to 0.8.0](https://suleymanozkeskin.github.io/horsies/migrations/migration-to-0-8-0/)
before you upgrade a 0.7 deployment. For a `horsies-rust` 0.1.0-alpha app,
read
[Switching to 0.8.0](https://suleymanozkeskin.github.io/horsies/rust/migrations/switching-to-0-8-0/).

### Added

- **`SendKind` and the core error classes are exported from `horsies`.**
  `SendKind` is the type of the required `send_kind` of
  `PostgresBroker.enqueue` and `enqueue_async`: `SendKind.FIRST` for the
  first send of a task id, `SendKind.REPEAT` for a resend. The core error
  classes are `CoreServerError`, `CoreConnectionError`,
  `CoreContractViolation` and `CorePreconditionFailed` (the `exception` of
  a failed core call), `TooManyPendingCalls`, `CoreCallTimedOut` and
  `CoreStartFailed` (the `exception` when the core cannot run a call), and
  `ForkedAfterCoreStart` and `CoreStopped` (raised). Import them from
  `horsies`. They are defined in `horsies.core.brokers.enqueue_task` and in
  the extension `horsies._core`.
- **`@app.task(..., error_codes=...)` declares a task's own error codes.**
  It takes an `Enum` class (its member values) or a tuple of strings; the
  default is `()`. The declared codes are the values of the task's
  `error_code` metric label besides the built-in codes and `undeclared`;
  another user code still works everywhere and counts as `undeclared` in
  that label only. The task function keeps them in `task_error_codes`,
  `Horsies.declared_error_codes()` returns them by task name, and the
  success text of `horsies check` lists them under `declared error codes:`.
  The decorator refuses a value that is neither an `Enum` class nor a tuple
  (`HRS-102`), a code that is empty, not `UPPER_SNAKE_CASE` or an exception
  class name (`HRS-112`, new `TASK_INVALID_ERROR_CODE`), a built-in code or
  `WORKFLOW_STOPPED` (`HRS-212`), and a code given twice (`HRS-113`, new
  `TASK_DUPLICATE_ERROR_CODE`). The codes of the task's `exception_mapper`
  and of `AppConfig.exception_mapper` are added to `task_error_codes` with
  no second declaration; a code that the body returns directly needs
  `error_codes=`.
- **`AppConfig.tracing` and the extra `horsies[otel]`.** `tracing` takes
  `OtelTracing()` or `NoTracing()` (the default). `OtelTracing()` needs the
  OpenTelemetry API, which `pip install 'horsies[otel]'` installs
  (`opentelemetry-api` 1.30 or later); without it the config is refused
  with `HRS-220` (new `CONFIG_OTEL_API_MISSING`), which names the extra.
  With `NoTracing()` horsies does not import `opentelemetry`. The success
  text of `horsies check` ends with `tracing: OpenTelemetry` or
  `tracing: off`.
- **Spans of the sends and workflow starts, and the producer metrics.**
  With `AppConfig(tracing=OtelTracing())`, each `send`, `send_async`,
  `schedule`, `schedule_async` and retry is one span of kind PRODUCER,
  `send <task_name>`, a child of the caller's current span, around every
  broker call of the send. Each workflow start is one span
  `start <workflow_name>`. The carrier that the configured propagator
  injects goes to the core with the trace id of the span, and the task row
  (or every row of the workflow tree) stores it. A send that returns an
  error sets the status ERROR and `error.type` to its code. Each send
  records `horsies.task.sent` (task, queue, result) and
  `horsies.task.send.duration` (queue) with the user's meter. A failure of
  the user's OpenTelemetry SDK never changes the outcome of a send.
  `PostgresBroker.enqueue` and `enqueue_async` take `trace=`
  (`TraceCarrier` or the default `NO_TRACE_CARRIER`).
- **`app.rerun_task` and `app.rerun_task_async`: a rerun with the trace of
  the caller.** `app.rerun_task_async(connection, command, policy)` runs
  `rerun_task` on the caller's `AsyncConnection` with the tracing setting
  of the app; `app.rerun_task` takes a blocking SQLAlchemy `Connection`.
  Both return a `RerunOutcome` and raise as `rerun_task`. With
  `OtelTracing()`, the new task stores the carrier that the configured
  propagator injects for the caller's current context, with its trace id,
  so the attempt spans of the new task are children of the caller's span.
  The rerun opens no span and records no metric. Outside a valid span, or
  with `NoTracing()`, the new task stores no carrier; `NoTracing()` imports
  no `opentelemetry` module. The free `rerun_task` stores no carrier.
  `horsies._core.RerunCommandRecord` takes a required `trace=`
  (`NoTraceCarrier` or `TraceCarrier`).
- **The span and the log context of each attempt.** With `OtelTracing()`,
  a worker child runs the steps of each attempt after its RUNNING update
  inside one span of kind CONSUMER, `run <task_name>`. The span is the
  current context of the body in an isolated child, on a seat of a shared
  async child and on a seat of a shared thread child, so a span that the
  body starts is its child. The configured propagator extracts the carrier
  that the send stored. `OtelTracing(parentage=ChildOfSend())` (the default)
  makes the attempt span a child of the send span; `LinkedToSend()` starts a
  trace with a link to it. Attributes: `messaging.system`,
  `messaging.operation.type`, `messaging.operation.name`,
  `messaging.message.id`, `messaging.destination.name` (the queue),
  `horsies.task.id`, `horsies.task.name`, `horsies.task.attempt` (from 1),
  `horsies.task.execution`, `horsies.queue`, `horsies.worker.id`, and, for
  a task that a workflow node links, `horsies.workflow.id`,
  `horsies.workflow.node` (the index of the node) and
  `horsies.workflow.root_id` (the top-level workflow of its tree). A task
  error sets the status ERROR and `error.type` to its code, and the live
  exception that it keeps is recorded on the span. Set the SDK of a child in
  `on_child_process_start`. At its stop a child flushes the tracer provider
  for at most 1 s. The span holds what the body returned, but when the
  deadline of a shared run fired in its child before the steps of the body
  returned: then it has the end that the child reports, status ERROR and
  `error.type` = `TASK_TIMEOUT`, and what the body returned is not on it. A
  shared thread run fixes that order when its steps return, so its span
  and its end agree. The end that the worker decides for an isolated
  timeout, a kill or a lost child is not on the span of the child.
- **`AppConfig.log_format` and `TaskContextFilter`.** `log_format` takes
  `TextLogs()` (the default) or `JsonLogs()`: one JSON object per line with
  the keys `ts`, `level`, `logger`, `message`, `process`, `task_id`,
  `task_name`, `attempt`, `trace_id`, `span_id` and `exc`. `horsies worker`,
  `horsies scheduler`, `horsies check` and each worker child write in it
  once they have loaded the app. `TaskContextFilter` puts `task_id`,
  `task_name`, `attempt`, `trace_id` and `span_id` of the running task on
  each record (`None` outside a task body); the horsies handler has it, and
  a handler of your own takes it, with `JsonLogsFormatter` for the JSON
  lines.

- **Event handlers: `@app.on_event(EventType)`.** It registers a `def` or an
  `async def` function for one event type of the new module
  `horsies.telemetry` (`TaskClaimed`, `ClaimReleased`, `AttemptPlaced`,
  `AttemptNotStarted`, `AttemptEnded`, `AttemptRecorded`, `TaskRecovered`,
  `ChildStarted`, `ChildReplaced`, `SlotDown`, `SlotRecovered`). A worker
  runs the handlers in its handler child, a process apart from the task
  children: one thread and one queue of 10,000 events per handler, an
  `async def` handler on the event loop of its thread. A full queue drops
  the event for that handler only; a handler that raises is logged with its
  name and counted, and gets the next event. The worker counts
  `horsies.telemetry.handler.errors{handler}` and
  `horsies.telemetry.handler.dropped{handler}`; the handler name is
  `module.qualname` of the function. The decorator refuses a value that is
  not an event type (`HRS-222`, new `EVENT_HANDLER_UNKNOWN_EVENT_TYPE`), a
  handler that cannot take one event (`HRS-223`, new
  `EVENT_HANDLER_INVALID_SIGNATURE`), a name that an earlier handler has
  (`HRS-224`, new `EVENT_HANDLER_DUPLICATE_NAME`), a function with no module
  name or a name over 255 characters (`HRS-225`, new
  `EVENT_HANDLER_INVALID_NAME`), and a 33rd handler (`HRS-226`, new
  `EVENT_HANDLER_LIMIT`). `@app.on_handler_child_start` registers a sync
  hook that runs once at the boot of the handler child, for at most 10 s; a
  hook that raises or runs longer leaves the handler child down, and the
  worker runs its tasks on (`HRS-214` for an async hook).

- **Spans of the attempts that the worker ended.** With `OtelTracing()`,
  the handler child of a worker makes the span of each attempt that the
  worker ended itself: an isolated task killed at its timeout
  (`TASK_TIMEOUT`), a shared async child killed for a blocked loop
  (`TASK_BLOCKED_LOOP`, `NEIGHBOUR_BLOCKED_LOOP`), and a child lost with its
  exit seen (`WORKER_CRASHED`). The child of such an attempt is gone, so its
  own span never ends. A shared run that its child ended at its deadline
  is an end that the child reported (`AttemptEndReportedByChild` with the
  new `ChildResultTimedOut`): the span of the child is the span of the
  attempt, with the timeout, and the handler child makes none, so one
  attempt has one span. `AttemptEndDecidedByWorker` is only an end with no
  result frame of the child. The span is `run <task_name>` of kind CONSUMER under
  the span that sent the task, from the time the task reached its child to
  the time the end reached the worker, with status ERROR, `error.type` = the
  code, the attributes of the span of a child and
  `horsies.span.source = "worker"`. For a workflow task the handler child
  reads the node by the task id, with one read of the core bounded at 1 s
  for a connection and 1 s for the statement, only for such an attempt, and
  the span gets `horsies.workflow.id`, `horsies.workflow.node` and
  `horsies.workflow.root_id`. The read runs on one reader thread with a
  queue of at most 1,000 spans, so it never holds an event. A read that
  fails, a full queue, and a span still queued at the stop leave the
  workflow attributes out; the new worker metric
  `horsies.spans.worker_ended.read_failures{reason="read_failed"|"not_read"}`
  counts them, and the handler child logs them.
  `OtelTracing(worker_ended_spans=...)` takes the new `WorkerEndedSpans`:
  `MAKE_SPANS` (the default), with which the worker starts its handler child
  also when the app has no handler, or `NO_SPANS`. Set the tracer provider
  in `@app.on_handler_child_start`.

- **The trace id on the monitoring reads.** `LeafTaskInfo.trace_id` (the
  task detail and the workflow node detail) is the trace id of the span that
  sent the task, live and in history, and `WorkflowRunDetail.trace_id` the
  trace id of the span that started the run: 32 lowercase hex digits, or
  `None` for a send or start with no trace. Code that builds one of these
  models, for example a test fake, must pass the field.
- **The trace link of the web UI.** The task detail shows the trace id of
  the task: as a link when the page has a template, else as text.
  `MonitoringUIConfig(trace_link=TraceLinkTemplate(template=...))`,
  `horsies web --trace-link TEMPLATE` (both clients) and the Rust
  `MonitoringUiConfig.trace_link` set the template: an `http` or `https`
  URL with one `{trace_id}`, at most 2,048 bytes of printable ASCII with no
  space. The core checks it; a refused template is `HRS-221` (new
  `CONFIG_INVALID_TRACE_LINK`) in Python and an argument error of
  `horsies web`. `/api/meta` reports it as `trace_link_template`.
- **`horsies worker <app> --profile <name> --metrics-listen HOST:PORT`.**
  The worker serves its metrics at `GET /metrics` (Prometheus text format)
  and its health probes at `GET /livez` and `GET /readyz` on `HOST:PORT`
  or `[IPV6]:PORT`. There is no default address and no config field:
  without the flag the worker serves no endpoint. The host is required and
  the port is 1 to 65535; a value that does not parse is a usage error
  (exit 2) before the worker starts. `/livez` answers 503 when the claim
  loop of the worker is past the deadline of its next turn, and 200 during
  the start and the stop. `/readyz` answers 200 when the pools of the
  worker have no failure, a child serves, and its liveness lock is held,
  and 503 during the start and the stop. A port in use does not stop the
  worker: it starts and claims, the endpoint binds again with a backoff of
  1 s to 60 s, and the probes answer once it binds. The endpoint serves at
  most 16 connections at once, closes a connection whose request head is
  not read within 5 s, and answers 431 for a head over 8 KiB. The worker
  snapshot (`horsies_worker_states.telemetry`) shows the endpoint `off`,
  `binding`, `serving`, or `down` with its address and cause.
- **The worker's log records of an attempt carry `attempt` and
  `trace_id`.** Each log record of the worker that names a claimed task
  has the field `attempt` (the retry count of the row plus 1) and, when
  the send stored a trace id, `trace_id` (32 lowercase hex digits). This
  covers the claim, the placement, the run in a slot, the outcome write,
  the retry wake and the workflow step after a task outcome. The records
  of that workflow step name a retry of its write `phase2_retry` (bound
  `phase2_retries`), and a retry of the advance of a parent workflow
  `advance_retry` (bound `advance_retries`). In Python each field is an
  attribute of the `LogRecord`, so `JsonLogs` writes `attempt` and
  `trace_id` for them.
- **`horsies metrics` serves the fleet metrics of a database.**
  `horsies metrics <app> --listen HOST:PORT` serves `GET /metrics` in the
  Prometheus text format 0.0.4 (no OpenMetrics): the live tasks by queue,
  execution class and status, the age of the oldest due `PENDING` task,
  the live workers, their seats and seats in use, the classes that no live
  worker serves, the workers whose metrics endpoint or handler child is
  down, the workflows that are not terminal, the time since the last run
  of each schedule, and the schema version. `--listen` is required and has
  no default. The command reads the database at start, then at most once
  per 15 seconds, one statement at a time, each within 2 seconds; a scrape
  never starts a read. The `PENDING` count of a queue and class stops at
  1,000: past it, `horsies_queue_pending_more_than` holds the lower bound.
  A query that fails leaves its gauges with no series and sets
  `horsies_exporter_collect_failed{query}` to 1; it never ends the
  command. The `queue` and `schedule` label values are the names of the
  app config, and every other name is `(unknown)`; a config name that
  cannot be a label value of its own counts in `(unknown)` too, with one
  WARNING line. Exit codes: 2 for an address that does not parse, 0 at
  `SIGTERM` or `SIGINT`, 1 when the app does not load, the broker does not
  build, or the address does not bind.
- **`GET /metrics` of the web UI.** `horsies web` and
  `create_monitoring_app` serve the same fleet metrics at `GET /metrics`,
  behind `can_view` of the access policy. A request reads the database
  when no read has run or the last read started 15 seconds or more before
  it; any other request answers the last read. Another method answers 405.
- **A Grafana dashboard, Prometheus alert rules and an OpenTelemetry
  Collector config in `deploy/`.** `deploy/grafana/horsies-dashboard.json`
  (uid `horsies-overview`, Grafana 12.2 or later),
  `deploy/prometheus/horsies-alerts.yaml` with its `promtool` tests
  (`HorsiesOldestPendingTaskTooOld`, `HorsiesTaskFailureRatioHigh`,
  `HorsiesNoLiveWorker`, `HorsiesUnservedClass`, `HorsiesEventsDropped`,
  `HorsiesTelemetryDown`, `HorsiesFleetQueryFailed`), and
  `deploy/otel-collector/collector.yaml`, which scrapes the metrics
  endpoints and exports OTLP. A test checks each metric, label and label
  value that they name against the metric catalog of the core.
- **`horsies_worker_states.telemetry`.** Each worker snapshot records the
  state of the metrics endpoint (`off`, `binding`, `serving`, `down`) and
  of the handler child (`off`, `starting`, `up`, `down`) of the worker.
  The fleet metric `horsies.fleet.workers.telemetry_down{part}` counts the
  live workers whose latest snapshot has a part `down`.
- **The memory of the task children in each worker snapshot.** The worker
  keeps the last RSS reading of each task child: its ready frame, then each
  result frame. Each snapshot writes their sum to `children_memory_mb`
  (MiB, two decimals) and sets
  `horsies.worker.memory.rss{process="children"}` to the same sum in bytes.
  A child whose last reading is unreadable is not in the sum: the
  `children_rss` member of `telemetry` names it
  (`{"unreadable": [{"slot", "kind", "pid"}]}`). With no readable reading
  the column is `NULL` and the gauge keeps its last value. A replaced
  child's reading leaves the sum with it.

### Changed

- **0.8.0 starts on a new database.** The core installs a new baseline
  schema (migration 1000). It refuses a database of horsies 0.x with the
  cause and changes nothing in it: a Python 0.x schema
  (`horsies_schema_version` with no `horsies_migrations`) is `ZeroXPython`,
  and a `horsies-rust` 0.1.0-alpha database (migrations up to 65) is
  `ForeignMigrations`. Drain the 0.7 fleet, then start 0.8.0 on a new
  database. Key reservations, schedule state, task history and tasks in
  flight do not move. A 0.7 process that connects to a 0.8.0 database stops
  with "database schema is newer than this build supports". The web schema
  gate names a 0.x database with the new state `SchemaState.ZERO_X`;
  `SchemaState.CUTOVER_REQUIRED` is removed.

- **Sends and the broker reads run on the core of the process.** The task
  sends, `PostgresBroker.enqueue` and `enqueue_async`, `get_task_info`,
  `get_raw_result_record` (and `TaskHandle.get()`), `ping_database_async`,
  `ping_workers_async` and `ensure_schema_initialized` use one set of core
  pools per broker, for every thread and event loop. When the core cannot
  run a call, the call
  returns its failure code with the core error as `exception`:
  `TooManyPendingCalls` (65,536 calls in flight on one event loop) and
  `CoreCallTimedOut` (a sync call over 30 minutes) are retryable;
  `CoreStartFailed` is not. `CoreStopped` and `ForkedAfterCoreStart` are
  raised instead (see below). The sync send pool is gone.

- **Every sync call runs on the calling thread.** The sync methods of
  `Horsies` (`get_result`, `get_task_info`, `ping_database`,
  `ping_workers`, `list_worker_states`, `get_worker_state`,
  `get_worker_state_history`, `get_class_coverage`, `get_class_report`) and
  of `WorkflowHandle` (`status`, `get`, `result_for`, `results`, `tasks`,
  `cancel`, `pause`, `resume`), `start_workflow`, `WorkflowSpec.start`,
  `pause_workflow_sync`, `resume_workflow_sync` and `PostgresBroker.close`
  call the core's blocking form on the calling thread, with the GIL
  released and signals checked every 100 ms: Ctrl+C ends a blocking wait,
  `WorkflowHandle.get()` with no limit included. Their outcomes are those of
  the async forms. No sync call starts a `horsies-loop` thread.
  A sync call that does not end within 30 minutes returns its failure code
  with `CoreCallTimedOut`; a wait (`get()`, `get_result()`, `ping_workers()`)
  is bounded by its limit plus 30 minutes, and a wait with no limit is not
  bounded.

- **The `exception` of a database failure is the core's class of the
  cause.** Where a call ran on the core and failed, the `exception` field of
  its error (for example `BrokerOperationFailed.exception`,
  `TaskActionDbOperationFailed.exception`,
  `HandleDbOperationFailed.exception`) holds one class of the core,
  exported from `horsies`:
  `CoreServerError` (the server answered with an error: `sqlstate` and the
  server's primary `message`), `CoreConnectionError` (no answer from the
  server), `CoreContractViolation` (a row or a stored value broke the
  core's read contract) or `CorePreconditionFailed` (a precondition of the
  call does not hold, for example a database of the other client family).
  Each has `subject`, the core operation, and `message`; all but
  `CoreContractViolation` have `retryable`. The declared types do not
  change. `rerun_task` raises `CorePreconditionFailed` for a database of the
  other client family. A family row that holds neither `PYTHON` nor `RUST`
  is corrupt stored data: the install, each write and `rerun_task` fail with
  `CoreContractViolation`, whose message names the stored value, and write
  nothing. A refused orphan cursor is `CoreServerError` with `sqlstate`
  `'55P03'`.

- **`PostgresBroker.mark_stale_tasks_as_failed` reads at most 1,000 stale
  tasks per call.** It runs the core's stale RUNNING pass, the pass that the
  reaper runs when `RecoveryConfig.auto_fail_stale_running` is on. When a
  call reads 1,000 tasks, it logs a warning, and the next call or the next
  reaper pass recovers the rest; 0.7 recovered every stale task in one call.
  A threshold outside 0 to 2,147,483,647 ms is `CLEANUP_FAILED`, not
  retryable.

- **A process forked without exec after the core started cannot call
  horsies.** Its next core call raises `ForkedAfterCoreStart`. Start child
  processes that call horsies with the `spawn` or `forkserver` start method.

- **The core's error classes are generated from the core.** The classes
  of the broker, workflow handle, monitoring query and task action catalogs
  that the core produces (for example `BrokerOperationFailed`,
  `HandleDbOperationFailed`, `MonitoringQueryDbOperationFailed`,
  `TaskActionNotFound`) and `NoCause` are rendered into `horsies._catalog`
  from the core's records. Their names, fields, defaults and docs do not
  change, and the old import paths re-export them. `BrokerOperationError`,
  `BrokerEnqueueError`, `HandleOperationError`, `MonitoringQueryError` and
  `TaskActionError` are the generated union of the catalog plus the classes
  that only the Python client produces.

- **The send error classes and the send payload are generated from the
  core.** The seven classes of the core's send catalog
  (`TaskSendSuppressed`, `TaskSendAsyncContext`,
  `TaskSendValidationFailed`, `TaskSendEnqueueFailed`,
  `TaskSendPayloadMismatch`, `TaskSendPayloadTooLarge`,
  `TaskSendIdempotencyKeyConflict`), `TaskSendPayload`, `RetentionClassKey`
  and `DEFAULT_RETENTION_CLASS_KEY` are rendered into `horsies._catalog`
  from the core's records. Their names, fields, defaults and docs do not
  change, and the old import paths re-export them. `TaskSendError` is the
  generated union `TaskSendCoreError`.

- **`OutcomeDecodeError` is generated from the core, and the core builds
  the error classes of `cancel_task`.** `OutcomeDecodeError` is rendered
  into `horsies._catalog.lifecycle_errors`, and
  `horsies.core.lifecycle.outcomes` re-exports it; its name, base, doc and
  text do not change. A refused or failed `cancel_task` returns the
  `TaskActionError` class that the core builds, with the same messages.
  `TaskActionDbOperationFailed.exception` keeps the text of its cause, and
  `TaskActionStoredDataInvalid.exception` is an `OutcomeDecodeError`.

- **The core builds the error classes of the workflow handle.** A failed
  pause, cancel, resume or handle read returns the
  `HandleDbOperationFailed`, `HandleStoredDataInvalid` or
  `HandleResumeRecoveryFailed` class that the core builds, with Python's
  message: the operation's label, the workflow id and the cause's text
  (`Status failed for workflow <id>: <cause>`). The records `HandleFailed`
  and `WorkflowResumeRecoveryFailed` of `horsies._core` are removed.
  `workflow_id` and the id in the message are the canonical text of the
  UUID.
  `HandleResumeRecoveryFailed.exception` holds the failure of the work
  after the commit alone, as in 0.7, and its `retryable` is the rule of that
  failure. A failed `result_for` read keeps the `BROKER_ERROR` message of
  0.7, which names the node: `DB query failed for result_for node
  <node_id> in workflow <id>: <cause>`.
- **`HistoryContractError` is generated from the core, and the core builds
  the error classes of the monitoring reads.** `HistoryContractError` is
  rendered into `horsies._catalog.history_errors`, and
  `horsies.core.history.errors` re-exports it; its name, base, doc and its
  subclasses do not change. A failed monitoring read returns the
  `MonitoringQueryError` class that the core builds, with the same
  messages. The `exception` of `MonitoringQueryDbOperationFailed` is the
  core's class of the cause with the cause's own text (the read is its
  subject); the `exception` of `MonitoringQueryHistoryContractViolation` is
  a `HistoryContractError` with the cause's own text, as in 0.7.

- **`WorkflowHandle.workflow_id` is a `uuid.UUID`, and
  `WorkflowHandle.for_id(text, broker)` parses a workflow id text.**
  `for_id` returns `Ok(handle)` for every spelling that `uuid.UUID` accepts
  (upper case, braces, `urn:uuid:`, no hyphens), or
  `Err(HandleInvalidWorkflowId)` (new, exported from `horsies`: `message`,
  `workflow_id_text`, `exception`) for text that is not a UUID; it reads
  nothing. pyright refuses a `str` id in `WorkflowHandle(...)`, and
  `pause_workflow`, `resume_workflow`, `pause_workflow_sync` and
  `resume_workflow_sync` take a `uuid.UUID`. A handle that a start returns
  holds the UUID that the start sent. The handle methods no longer parse the
  id at each call: in 0.7 a handle made from text that is not a UUID
  returned `DB_OPERATION_FAILED` from each call. The `workflow_id` of the
  handle error classes stays a `str`, the canonical text of the UUID.

- **The workflow start classes are generated from the core, and the core
  builds the error classes of a start.** The four classes of the core's
  start catalog (`WorkflowStartValidationFailed`, `WorkflowStartIdConflict`,
  `WorkflowStartEnqueueFailed`, `WorkflowStartAsyncContext`) are rendered
  into `horsies._catalog.workflow_start_errors` from the core's records.
  Their names, fields and docs do not change, and
  `horsies.core.workflows.start_types` re-exports them.
  `WorkflowStartError` is the generated union `WorkflowStartCoreError` plus
  `WorkflowStartBrokerNotConfigured`, which only the Python client
  produces. A start whose id belongs to another workflow name, and a start
  that failed, return the `WorkflowStartIdConflict` or
  `WorkflowStartEnqueueFailed` that the core builds, with the same
  messages. The records `WorkflowIdTaken` and `WorkflowStartFailed` of
  `horsies._core` are removed. The `workflow_id` of these two classes and
  the id in the conflict message are the canonical text of the UUID. The
  `exception` of a failed schema install is the core's class of the cause
  with the cause's own text; the message keeps `Schema initialization
  failed: <cause>`.

- **The core builds the error classes of the broker.** A failed ping,
  task info read, result read, worker state read, class read, task list
  or schema install returns the `BrokerOperationFailed`,
  `BrokerInvalidInput`, `BrokerInvalidJsonPayload` or
  `BrokerListenerDisabled` class that the core builds, with the message of
  0.7: `ping_database failed: <cause>`, `ping_workers failed: <cause>`,
  `get_task_info failed for <task_id>: <cause>`, `Broker error while
  retrieving task <task_id>: <cause>`, `<read> failed: <cause>`. The
  record `BrokerFailure` of `horsies._core` is removed. `exception` is the
  core's class of the cause with its own text, or `NoCause()` for a check
  of the core; a refused class read and a worker snapshot that does not
  read give `CoreContractViolation` (0.7: `ValueError`).

- **The core builds the error classes of an enqueue.** `PostgresBroker.enqueue`
  and `enqueue_async` return the `BrokerInvalidInput`,
  `BrokerInvalidTaskOptions`, `BrokerEnqueueFailed`, `BrokerPayloadMismatch`
  or `BrokerIdempotencyKeyConflict` class that the core builds, and the task
  sends map it to their `TaskSend*` class with the payload of the send, as
  in 0.7 (`input_json` is `None` for a send with no keyword arguments). The
  `exception` of a refusal is the one of 0.7: the `ValueError` of a rule of
  the version-1 command or of the idempotency key, with the rule as its
  text; a `SerializationError` with the reader's error for a JSON text that
  does not read; `NoCause()` for another rule. `ENQUEUE_FAILED` has the
  message of 0.7, `Failed to enqueue task <name>: <cause>`, and the core's
  class of the cause with its own text (0.7: the driver's exception); a
  retention class key that no class derives gives `CorePreconditionFailed`,
  not retryable (0.7: the check violation of the insert). A conflicting row
  that was gone before the compare keeps the message of 0.7 and `NoCause()`,
  not retryable. `PAYLOAD_MISMATCH` has the core's message, `payload
  mismatch for task_id <task_id>: the existing task has a different command
  or idempotency key` (0.7 named the task and the part that differs). The
  records `SendValidationFailed`, `SendRefusalUnreadableJson`,
  `SendRefusalByRule`, `SendRefusalByValueRule`, `SendEnqueueFailed`,
  `SendPayloadMismatch`, `SendKeyConflict`, `SendPayloadTooLarge`,
  `SendSuppressed` and `SendAsyncContext` of `horsies._core` are removed.

- **Every core call raises `ForkedAfterCoreStart` and `CoreStopped`.**
  Both are states of the process: the core refuses every later call in it.
  Every call that runs on the core raises them, in its sync and async
  forms: the sends and their retry methods, `PostgresBroker.enqueue`, the
  task, result and health reads, the broker's task lists and recovery
  passes, `ensure_schema_initialized`, `close`, `check(live=True)`, the
  workflow start, `WorkflowHandle`, `pause_workflow` and `resume_workflow`,
  the reads and `cancel_task` of `horsies.monitoring`, and the schema probe
  of `horsies web`. No call returns them as a result: they are no longer
  the `exception` of `ENQUEUE_FAILED`, `TASK_INFO_QUERY_FAILED`,
  `MONITORING_QUERY_FAILED`, `DB_OPERATION_FAILED` or another failure
  code. The result types do not change. For a fork, use the `spawn` or
  `forkserver` start method, or fork before the parent's first call that
  runs on the core. `CoreStopped` means that a background task of the core
  panicked, a defect in horsies: restart the process.

- **A worker child whose core stopped ends itself.** It never serves on
  with a stopped core (`CoreStopped`) or as a fork of a child
  (`ForkedAfterCoreStart`). The child exits with code 80, and the worker
  starts a new child; the frame that the child sends last says that it
  ends itself, so the worker sends it no other task. At the start of a
  task, before task code ran, the
  worker releases the claim with no attempt charged, and the new child runs
  the task. After a body that finished, the child reports the result and
  the worker writes it as for any task: the task keeps its result, with no
  second run. A body that the refusal ended (a core call of the body raised
  it) has no result: the child reports nothing, and the task takes the
  crashed-child path (`WORKER_CRASHED`) and its retry policy, as does every
  other run of a shared child whose body still runs at the exit. A fork
  exits at once and writes nothing to the worker. The last log line of the
  child names the cause; the worker logs the replacement of a child that
  held no task at error level.

- **Every task id of the public API is a `uuid.UUID`.** This covers
  `TaskHandle.task_id`; the task ids of the send errors and of
  `BrokerIdempotencyKeyConflict`; the `task_id` of `Horsies.get_result`,
  `get_raw_result`, `get_task_info` and of the broker reads;
  `PostgresBroker.enqueue` (its `task_id` and its result);
  `RawResultRecord`, `TaskInfo` and `TaskAttemptInfo`; the `id` of each row
  of `get_stale_tasks` and `get_expired_tasks`; `RerunTask.source_task_id`
  and the rerun outcomes; `mint_task_id()`; and in `horsies.monitoring`,
  `get_task_detail`, `cancel_task` and the task ids of their models. Text
  becomes a task id only at the web API path. Workflow ids keep their text
  type, except `WorkflowHandle.workflow_id`.

- **One `input_json` holds the task input.** `TaskSendPayload.input_json`
  (the keyword arguments as one JSON object, or `None` for none) replaces
  `args_json`, `kwargs_json` and `enqueue_sha`. `PostgresBroker.enqueue` and
  `enqueue_async` take `input_json` in their place and require `sent_at` and
  `send_kind`. The row stores the text as sent, `{}` for none; an input that
  is not a JSON object or null is `INVALID_INPUT`.
  `horsies.core.utils.fingerprint.enqueue_fingerprint` is removed.

- **A database URL takes the scheme `postgresql://` or `postgres://`.**
  `postgresql+psycopg://`, the one scheme 0.7 accepted, and every other
  scheme that names a driver are refused with `HRS-203` and a help text that
  names the fix; so are other schemes and a URL without a scheme.

- **The core reads only the connection settings that it supports.** These
  are the URL and its supported query parameters (`host`, `port`, `user`,
  `password`, `dbname`, `application_name`, `options`, `connect_timeout`,
  `sslmode`, `sslrootcert`, `sslcert`, `sslkey`, `sslnegotiation`,
  `channel_binding`, `target_session_attrs`, `load_balance_hosts`), the TLS
  files that the URL names, `PGPASSWORD` and `~/.pgpass`. Another libpq
  parameter, an unknown parameter, a parameter given twice, and a libpq
  environment variable that libpq would apply are refused by name. The
  keepalive parameters and `tcp_user_timeout` are refused in the URL: set
  them in `PostgresConfig`. A pool behind PgBouncer statement pooling is
  refused at its first checkout, not retryable.

- **A `PostgresConfig` pool or TCP value outside its range is refused.**
  `pool_size` is 1 to 10,000, `max_overflow` 0 to 10,000, `pool_timeout` 0
  to 4,294,967,295 s, `pool_recycle` -1 or 0 to 4,294,967,295 s, else
  `HRS-213`; `pool_size=0` and `max_overflow=-1` (no limit in SQLAlchemy)
  are refused with a help text. While `tcp_keepalives` is on,
  `tcp_keepalives_idle` and `tcp_keepalives_interval` are 1 to 32,767 s and
  `tcp_keepalives_count` 1 to 127; `tcp_user_timeout_ms` is 0 or 1 to
  2,147,483,647 ms; else `HRS-215`.

- **A queue name is at most 52 bytes of UTF-8 text.** `CustomQueueConfig`
  refuses a longer name, and a name with no UTF-8 text, with `HRS-200`. 0.7
  allowed 100 characters, and every send to a queue with a name of 53 to 100
  bytes failed: the channel `task_queue_<name>` passed PostgreSQL's 63-byte
  limit.

- **A schedule time of day has no time zone and no microseconds.**
  `DailySchedule`, `WeeklySchedule` and `MonthlySchedule` refuse a `time`
  with `tzinfo` or with microseconds with `HRS-205`. The zone of a schedule
  comes only from its `timezone` field.

- **`get_stale_tasks` and `get_expired_tasks` return at most 10,000 rows.**
  When more rows match, the read returns the first 10,000 and logs a
  warning; rows with equal sort keys are ordered by id. A
  `stale_threshold_minutes` that is not an `int` from 0 to 525,600 is
  `INVALID_INPUT` before any statement; 0.7 ran the read with any value.

- **A JSON object that repeats a key is refused.** `loads_json` refuses
  it at any depth; at enqueue it is `INVALID_INPUT` and nothing is written.
  0.7 kept the last value.

- **Breaking: `loads_json` refuses an empty text and takes no `None`.** An
  empty text is not JSON: `loads_json('')` is `Err(EmptyJsonTextError)`, a
  `SerializationError` with the text
  `JSON parse failed: the text is empty`. 0.7 read `''` and `None` as the
  JSON value `null`. A caller with a nullable value checks `None` before the
  call. A send whose kwargs text or task options text is empty gets
  `VALIDATION_FAILED` (`INVALID_INPUT` and `INVALID_TASK_OPTIONS` from
  `PostgresBroker.enqueue`). The handle reads of an empty stored result,
  error or summary keep their outcome, and the message now holds the text
  of `EmptyJsonTextError`.

- **A send refuses task options that hold an integer outside
  -9223372036854775808 to 18446744073709551615.** The send returns
  `VALIDATION_FAILED` (`PostgresBroker.enqueue` returns
  `INVALID_TASK_OPTIONS`) with the text `task_options JSON holds an integer
  outside -9223372036854775808 to 18446744073709551615`, and nothing is
  written. `RetryPolicy` still takes a `max_delay_seconds` of any size, so a
  task whose policy has `max_delay_seconds` of `2**64` or more is refused at
  each send; 0.7 sent it. A stored policy with such a cap still reads.

- **The web task routes answer a task id that is not a UUID with 400
  `INVALID_INPUT`.** `GET /api/tasks/{task_id}` and `POST
  /api/tasks/{task_id}/cancel` answer `{"code": "INVALID_INPUT", "detail":
  "Path parameter task_id: ..."}` before any read; 0.7 answered 404.

- **The queue of each web event stream holds at most 256 items.** On
  overflow the stream drops its queued events and sends one refresh event
  per topic (`tasks`, `workflows`, `workers`). A client that keeps up sees
  no change.

- **The monitoring web app runs in the core.** `create_monitoring_app`
  keeps its signature and mounts the core's monitoring handler: the routes,
  the guards, the read caches, the schema gate, the event stream and the page
  run in `horsies._core`. The app calls the auth policy as 0.7 did: no call
  for the page and its assets, `can_view` for a read and the event stream,
  `can_view` then `can_act` for `/api/meta` and each action.
  `monitoring_app.state.events.close()` ends the open event streams.

- **The web UI is compiled into `horsies._core`.** The core embeds the
  committed build of `webui/` (`core/webui-dist`); the wheel
  no longer carries `horsies/web/static/`, and a build from a clone serves
  the page with no frontend step. `bun run build` in `webui/` writes the
  committed build.

- **The web event stream uses the process listener of the broker.** It
  opens no connection of its own. After the listener reconnects, each stream
  gets one event with no ids per topic; 0.7 went on with a silent gap. A
  broker built with `assume_initialized=True` has no listener, so its event
  stream sends the `degraded` event and closes.

- **The worker list measures ages to the database clock.** `snapshot_age_s`,
  `stale` and `uptime_s` of `GET /api/workers` are measured to the time of
  the database read; 0.7 measured them to the clock of the web host.

- **A task breakdown keeps the unclaimed tasks apart from a worker named
  `unknown`.** Each `GroupRow.group` of `horsies.monitoring.task_breakdown`
  is `BreakdownValueGroup(value=...)` (a worker id, a task name or a queue
  name) or, for `group_by='worker'` only, `BreakdownUnclaimedGroup()` (the
  tasks that no worker claimed); it was a `str`. `GroupRow` derives from the
  new `BreakdownCounts`, and `Breakdown.total` is a `BreakdownCounts` with no
  `group`; it was a `GroupRow` with the group `'TOTAL'`.
  `GET /api/tasks/breakdown` writes a group as
  `{"kind": "value", "value": ...}` or `{"kind": "unclaimed"}`, and `total`
  with no `group` key. 0.7 labelled the unclaimed tasks and a worker with
  the id `unknown` both `'unknown'` and kept one row of the two, so the
  groups summed to less than the total. Match `row.group` on the two
  classes.

- **The maps of a worker snapshot are a `dict`, never `None`.**
  `WorkerStateSnapshot.queue_priorities`, `queue_max_concurrency` and
  `recovery_config`, and `horsies.monitoring.WorkerStateInfo.queue_max_concurrency`
  (`GET /api/workers`), are `{}` when the worker had none set; 0.7 gave
  `None` (`null` on the web). The baseline columns are NOT NULL. Test for
  `{}` where the code tested `None`.

- **Monitoring and web times are in UTC.** The times of the
  `horsies.monitoring` reads and of the web API answers are UTC (`Z` in
  JSON), whatever the `TimeZone` of the database server or role is. 0.7
  wrote them in the zone of the database session, so their offset followed
  that setting; the instants are the same.

- **A web request body over 1 MiB is refused with 413.** The task cancel
  route, the one route that reads a body, takes `{"include_running": bool}`.

- **The pool of the worker process can be as small as 3 connections.**
  `ParentPool(max_size=PoolSize(connections=N))` accepts N of 3 and 4
  (`PARENT_POOL_MIN_CONNECTIONS` is 3, was 5): the flushers of the batched
  success write take connections of the core pool. No valid config becomes
  invalid.

- **Soft-cap mode admits a row of a capped queue only while a child of its
  route is free.** An admitted row goes to a child at once, so the window in
  which another worker does not count it is one start. Uncapped queues and
  hard-cap mode are unchanged.

- **A claim whose start is not confirmed is released at once.** When a child
  ends with `OWNERSHIP_UNCONFIRMED`, the worker releases the claim with a
  fenced release; 0.7 waited for the claim lease.

- **Schedule slot task ids have the UUIDv7 layout.** The id of a slot
  carries the slot time in its first 48 bits and a hash of the schedule name
  and the slot instant; 0.7 used a UUIDv5. The history duplicate guard
  probes only the history leaves after the slot time.

- **The scheduler takes its time from the database clock.** The due read,
  the start and the heal of the schedule state compute with the database
  time, not the clock of the scheduler host.

- **The monitoring window counts elapsed time.** `resolve_monitoring_window`
  and every read that takes `since` and `until` convert each bound to a UTC
  instant first, so the 24-hour default and the 30-day maximum are
  durations. Before, two bounds with one `ZoneInfo` tzinfo were subtracted
  as wall-clock times: across a daylight saving change, a lone
  `until = 2026-11-01 12:00 America/New_York` gave a window of 25 hours,
  and `since = 2026-10-10 12:00`, `until = 2026-11-09 11:30` in that zone
  passed the 30-day check with 30 days and 30 minutes of history. That pair
  is now refused. Bounds with a fixed offset, and every web request, give
  the same windows as before.

- **A workflow node index that the node index column cannot hold names no
  node.** `horsies.monitoring.get_workflow_node` answers `Ok(None)` for an
  index outside the 32-bit range, with no read; it answered
  `MonitoringQueryDbOperationFailed`. The web route
  `GET /api/workflows/{workflow_id}/tasks/{task_index}` answers 404 for such
  an index; it answered 503.

- **The web workflow actions refuse a workflow id that is not a UUID with
  400 `INVALID_INPUT`.** `POST /api/workflows/{workflow_id}/pause`,
  `/resume` and `/cancel` answer `{"code": "INVALID_INPUT", "detail":
  "Path parameter workflow_id: ..."}` before any statement, as the task
  cancel route does; they answered 503 with the driver's text. A
  `urn:uuid:` or braced id is read as its UUID.

- **A workflow id text of a read names the run that `uuid.UUID(text)`
  reads.** `horsies.monitoring.get_workflow_run` and `get_workflow_node`,
  and the web routes `GET /api/workflows/{workflow_id}` and
  `GET /api/workflows/{workflow_id}/tasks/{task_index}`, read the id text
  as Python's `uuid.UUID` does. A text that it refuses names no run: `None`,
  or 404 on the web. 0.7 passed the text to PostgreSQL, which refuses some
  forms that `uuid.UUID` reads (for example `uuid:<id>`, or a `-` that does
  not follow a group of four digits). Such a read failed with
  `DB_OPERATION_FAILED`, or 503 on the web.

- **`ping_workers` refuses a `timeout_seconds` of NaN.** It answers
  `INVALID_INPUT` (`timeout_seconds must be positive, got nan`) before any
  I/O; it sent the ping and returned at once with no reply. An infinite
  `timeout_seconds` still waits with no deadline.

- **The `TASK_TIMEOUT` error of a `SHARED_ASYNC` task tells how the task
  ended.** When the task ran on a shared async child, its `data` gets the
  key `cancel_end`: `RETURNED_AFTER_SIGNAL` when the task and its work
  ended within `cancel_grace_ms` after the cancel at the deadline,
  `DROPPED_AFTER_GRACE` when the child sent the second cancel, and
  `KILLED_WITH_CHILD` when the task ended at a kill of its child by the
  worker, before the child reported its end. The Python worker and the
  core worker write the same key. An isolated or `SHARED_THREAD` timeout
  has no `cancel_end`. The `data` keeps `task_id` and `timeout_ms`.

- **A workflow whose start did not finish fails with
  `WORKFLOW_START_INCOMPLETE`.** `OperationalErrorCode` has the new member
  `WORKFLOW_START_INCOMPLETE`. When recovery finds a RUNNING workflow with
  no node rows, it fails the workflow and stores a `TaskError` with this
  code, the message `Orphaned workflow '<name>': no workflow_tasks found.
  Workflow task insertion did not complete.` and the `data` keys
  `workflow_id` and `recovery` (`case_4`). `WorkflowHandle.get()` returns
  this error. 0.7 stored an error object with the code `E400` that is not a
  `TaskError`, and `WorkflowHandle.get()` returned
  `RESULT_DESERIALIZATION_ERROR`. `TaskError` refuses the text
  `'WORKFLOW_START_INCOMPLETE'` as a user code; 0.7 accepted it. Add the
  member to an exhaustive `match` on `OperationalErrorCode`, and rename a
  user code with this name.

- **`paused_workflow_auto_cancel_after` is at most 365,000 days.** A
  longer age is refused when the config is built: Python raises
  `ConfigurationError` with `CONFIG_INVALID_RETENTION` (HRS-216), and the
  Rust config reader refuses it with `PausedAgeRefused::TooLong`. The
  expiry selects the workflows whose last update is before `now()` minus
  the age. A longer age can put that instant before PostgreSQL's lowest
  timestamp (4714-11-24 BC). 0.7.0 accepted any positive `timedelta`, and
  such an age failed every sweep with `timestamp out of range`.

- **The claim values and the payload thresholds are within the bounds of
  the worker.** `prefetch_buffer`, `cluster_wide_cap` and a custom queue's
  `max_concurrency` are at most 2,147,483,647; `claim_lease_ms` and
  `max_claim_renew_age_ms` at most 4,294,967,295; `PayloadPolicy.warn_bytes`
  and `reject_bytes` at most 2^64 - 1. A larger value is refused when the
  config is built: `AppConfig` raises `ConfigurationError` with the code of
  the field (`CONFIG_INVALID_PREFETCH` HRS-202, `CONFIG_INVALID_CLUSTER_CAP`
  HRS-201, `CONFIG_INVALID_QUEUE_MODE` HRS-200), and `PayloadPolicy` raises
  `ValidationError`. The bounds are those of the worker manifest of the
  core. 0.7.0 accepted these values.

- **`check(live=True)` runs the core's connectivity check.** The check
  builds a core handle of its own (observe-only, producer pools) and calls
  `CoreHandle.check_connectivity`, the rule of the Python and Rust clients:
  `SELECT 1` on `database_url`, then on `session_database_url` when it
  differs from `database_url`, then, with `pgbouncer_transaction_mode`, a
  LISTEN on the session URL that must receive a NOTIFY (sent through
  `database_url`) within 2 s. It opens no SQLAlchemy engine and no psycopg
  connection of its own. The first checkout of each URL runs the core's
  statement-pooling check, so a statement-pooled URL is refused here too
  (before: only at worker start). The refusals keep their codes and texts
  (`HRS-203`, "broker connectivity check failed" with the cause, "broker
  listener capability check failed"); the listener refusal adds the core's
  cause as a second note.
- **`check(live=True)` compares the worker profiles through the core.**
  The worker connection phase runs the core's check
  (`CoreHandle.check_worker_connections`, the rule of the Python and Rust
  clients) on the handle of the connectivity phase; the live check opens no
  SQLAlchemy engine. The count is that of the core's worker: its listener
  opens one connection (before: 2), its liveness lock one more, and a
  `session_database_url` that differs from `database_url` adds a session pool
  of the parent pool's size.
  The errors keep `CHECK_WORKER_CONNECTIONS` (`HRS-219`) and their texts; a
  limit that is not read, or a core that cannot run the call, is one error
  with the cause as its note, as before.

- **The workflow spec data is written by `dumps_json`.** The text that a
  workflow start and a sub-workflow child build send the core (the
  generated `dump_workflow_spec_data`, which now returns `SerdeResult[str]`)
  writes a character outside ASCII as the character, not as a `\u` escape,
  as every other stored form does. A spec whose text holds a lone surrogate
  is refused before the core call: the start returns
  `WorkflowStartValidationFailed`, and a child build fails its node with
  `WORKFLOW_ENQUEUE_FAILED`.

- **A log record of the core holds its fields as attributes.** The core
  logs to the `horsies.*` loggers through Python `logging`. The message of
  such a record is the text of the event alone, and each other field of the
  event is an attribute of the `LogRecord`, as `extra` sets it: a bool, an
  integer or a float as a Python `bool`, `int` or `float`, any other value
  as its text. For example, the warning of a monitoring list cut at its
  bound has `read` and `bound`. A field whose name `LogRecord` already uses
  (`name`, `created`, `asctime`, ...) is set as `field_<name>`. The horsies
  log format writes the message only; a handler with its own formatter can
  read the attributes.

- **`echo=True` logs the statements of the core on `horsies.sql`.** Each
  statement that the core runs is one INFO record on the logger
  `horsies.sql`: the SQL text is the message, the statement name is the
  attribute `statement`, and bound values are not shown. A broker built with
  `echo=True` sets `horsies.sql` to INFO and, when that logger has no
  handler, adds one stdout handler per process, as SQLAlchemy's `echo` does
  for `sqlalchemy.engine.Engine`. The Rust client logs the same events on the
  `tracing` target `horsies.sql`.

- **A worker holds a liveness lock; the tasks of an ended worker are
  recovered in about 1.5 to 2 minutes.** Each worker process holds a session
  advisory lock (key `hashtextextended('horsies-worker-liveness:' ||
  worker_id, 0)`) on one connection of its own to the session URL, from
  before its first claim to the end of its stop. Each acquisition of the
  lock writes a new generation for the worker id in the same transaction,
  and the worker counts the lock as held again only after that transaction
  committed. When two reaper passes find the lock of a worker free at least
  75 seconds apart at one generation, with no pass between them that finds
  it held or at another generation, and a read after the second pass still
  finds that generation, the reaper recovers that worker's RUNNING tasks
  (`WORKER_CRASHED`, with a retry when the retry policy allows it) and
  returns its CLAIMED tasks to PENDING, whatever their heartbeats; before,
  they waited for `running_stale_threshold_ms` (default 300 s) and
  `claimed_stale_threshold_ms`. A worker that takes its lock again between
  two passes writes a new generation, so two losses of its lock never count
  as one loss. Only rows that the worker claimed before the first of the two
  passes are recovered this way, and each statement checks under the row
  lock that the row is still that worker's claim. A worker that holds a task
  and whose lock is not held for 60 seconds kills every child that holds a
  task and exits with the new code 79 (with `auto_fail_stale_running=True`).
  The lock adds one connection per worker: `check(live=True)`, `HRS-219` and
  the boot log count it as `liveness lock 1`. The baseline functions
  `horsies_stale_running_scan`, `horsies_finish_stale_attempt` and
  `horsies_requeue_stale_claims` take an evidence argument (`BEAT_AGE` or
  `OWNER_GONE`). New in the baseline: the table `horsies_worker_liveness`
  (one generation per worker id), the sequence
  `horsies_worker_liveness_generation`, and the functions
  `horsies_worker_liveness_key`, `horsies_take_worker_liveness`,
  `horsies_unheld_worker_owners`, `horsies_worker_liveness_generations` and
  `horsies_forget_ended_worker_liveness` (the reaper deletes the generation
  rows of ended workers at each retention sweep).

- **The start of a task writes no runner heartbeat.** The RUNNING update of
  a child (`horsies_start_attempt`, now with 6 arguments: the beat sender is
  gone) no longer inserts a runner heartbeat; the worker process writes
  every runner heartbeat. The stale RUNNING rule (the reaper and
  `mark_stale_tasks_as_failed`) reads only the runner heartbeats sent at or
  after the task's `started_at`, and judges a task with no such heartbeat
  from `started_at`. So its verdicts do not change, and a heartbeat of an
  earlier attempt of a retried task never counts for the new attempt. The
  start runs one INSERT fewer, and it no longer fails when the heartbeat
  leaf of the current hour is missing. `get_stale_tasks` returns
  `last_heartbeat` as `None` for a task with no runner heartbeat since its
  start (0.7 returned the time of the start), and the `STALENESS` evidence
  of a refused stale recovery has a null `last_heartbeat_at` until the first
  runner heartbeat of the attempt.

- **A reaper step that keeps failing writes fewer log lines.** A step that
  fails still runs again later, and its health in the worker snapshot does
  not change. Its log is now:
  - the first failure: one line with the cause;
  - then one line per 10 failures in a row, with the count and the last
    cause;
  - the first run without a failure after failures: one INFO line with the
    count.

  Each line has the field `step`: `owner_gone`, `stale_claimed_requeue`,
  `orphan_task_audit`, `stale_running_recovery`, `pending_expiry`,
  `workflow_recovery`, `phase2_recovery`, `retention_cleanup`,
  `ended_worker_rows`, `paused_workflow_expiry`, `partition_coverage`,
  `key_reservation_cleanup`, `partition_pruning`. The failure lines are
  ERROR, and WARNING for `pending_expiry`, as before. A busy orphan audit
  lock is not a failure; it keeps its WARNING line. A coverage pass that
  stops (its health state `failed`) now counts as a failure of
  `partition_coverage` and logs by the same rule; before, it wrote no line.

- **`ErrorCode` is generated from the core.** The core `ErrorCode` is the
  one list of the `HRS-nnn` codes: each code with its member name and its
  short text, the member docstring. `horsies-codegen` renders it as
  `horsies._catalog.error_codes.ErrorCode`, which `horsies.ErrorCode` and
  `horsies.core.errors.ErrorCode` re-export. Every code keeps its number
  and its member name; the members are in code order. New member:
  `WORKFLOW_UNREGISTERED_TASK` (`HRS-302`), which the core had and Python
  did not. Only the Rust client raises it.

### Fixed

- **The schema install creates the history leaves of the current day, so a
  terminal write works before any worker starts.** The install
  (`PostgresBroker.ensure_schema_initialized`, and the first send or read of
  a client) ends with the startup coverage pass that the worker start runs:
  the leaves of the current UTC day and of the lookahead
  (`history_leaf_horizon_days`) for the forever class, the 30-day default
  class and every period of the app's `AppConfig.retention`, and the
  heartbeat leaves. `Horsies.get_broker()` passes the app's retention; a
  `PostgresBroker` built directly takes it as `retention=` (none covers the
  default classes). A cancel, a pending expiry or a workflow cancel of a
  producer with no worker then moves its tasks to history. 0.7 had the same
  gap: its install created no leaf; only the worker start and the reaper
  did.

- **A terminal write that finds no history leaf fails with SQLSTATE
  `55H01`.** The message names the class and the missing UTC day as a range
  (`no task-history leaf of class standard_30d covers
  [2026-11-18T00:00:00Z, 2026-11-19T00:00:00Z)`), the detail names the
  missing relation, and the error is retryable: the next coverage pass
  creates the leaf. It was `23514` (`no partition of relation
  "horsies_task_history" found for row`), not retryable.

- **A first worker start on a new database next to a producer no longer
  fails.** When another process holds the partition coverage gate and no
  heartbeat leaf covers the present instant, the start logs one info line
  and tries again with the resilience backoff. A gate that is still held
  after `db_retry_max_attempts` fails the start with `DATABASE_UNAVAILABLE`.
  0.7 refused the start at once.

- **A stored retry policy that does not validate fails the task at claim.**
  The task fails with `WORKER_SERIALIZATION_ERROR`, its body does not run,
  and it does not retry. 0.7 ran the task and retried it with default
  intervals.

- **A stored success policy that does not parse fails the completion step.**
  The step rolls back, and the workflow recovery limit fails the workflow
  with `WORKFLOW_RECOVERY_LIMIT_REACHED`. 0.7 read some such values as no
  policy.

- **A workflow dependency with no stored result gives
  `RESULT_DESERIALIZATION_ERROR`.** A COMPLETED or FAILED dependency whose
  stored result is empty gives the dependent's `args_from` and
  `workflow_ctx_from` an error result that names the node. 0.7 gave no
  entry, and the task failed on a missing field.

- **`WORKFLOW_STOPPED` is a reserved code.** `TaskError` refuses it, and a
  stored error with it fails the task with `WORKER_SERIALIZATION_ERROR`. In
  0.7 a task that returned it stayed RUNNING.

- **`payload.warn_bytes` and `payload.reject_bytes` count bytes of the UTF-8
  text.** 0.7 counted characters, so a payload of multi-byte characters
  passed a limit that its stored text exceeded.

- **`TaskInfo.attempts` is newest first also for a task read from history.**
  0.7 listed the attempts of a finished task oldest first.

### Removed

- **The not-recorded worker snapshot states.** `SlotHealthNotRecorded`,
  `ClassCapacityNotRecorded`, `ClassesNotRecorded`,
  `horsies.monitoring.ClassesNotRecordedInfo`, the `not_recorded` fields of
  `ClassCoverage`, `ClassReport` and `ClassReportInfo`, the `not_recorded`
  key of `GET /api/workers/classes`, and the `not_recorded` value of
  `slot_health` (`GET /api/workers`). On the baseline schema every snapshot
  records these facts.

- **`RerunInputUnavailable.reference_locator`.** `RerunInputUnavailable`
  keeps `task_id` and `disposition`. The baseline history row stores no
  input reference: a row without a stored input holds only its disposition
  (`DECLINED_BY_POLICY`, `OVER_BOUND` or `NEVER_ELIGIBLE`). In 0.7 no
  writer stored a reference, so the field was always `None`. Remove the
  read.

- **The Python route modules of the web app.** `horsies.web.routes`,
  `horsies.web.events`, `horsies.web.read_cache`,
  `horsies.web.auth.view_guard`, `horsies.web.auth.act_guard` and
  `horsies.web.schema.schema_guard` are removed: the core's handler serves
  every route. The exports of `horsies.web` are unchanged.

- **Syce, the terminal monitoring tool, is removed; the web UI is the
  monitoring tool.**

- **The Python implementation of the core is removed.** The internal
  modules that the core replaced had no caller and are deleted: the worker
  parent (`horsies.core.worker.worker`, `slots`, `dispatch`, `claiming`,
  `finalize`, `reaper` and the modules they used), the state and calculator
  of the scheduler, the workflow engine (`horsies.core.workflows.functions`,
  `node_finish`, `phase2_recovery`, `recovery`, `recovery_limit`, `steps`,
  `stored_success_policy`), the history maintenance
  (`horsies.core.history.commands`, `outcomes`, `heartbeats`, `phase2`,
  `identity.uuid7`, `identity.reservations`, `maintenance.coverage`,
  `maintenance.pruning`, `partitions.catalog`, `health`, `locks`,
  `manager`, `retirement`), the stored result decoder
  (`horsies.core.history.archive.results`), the terminal writes
  (`horsies.core.lifecycle.classify`, `commands`, `fences`, `persistence`,
  `horsies.core.history.terminalization`, `horsies.core.brokers.stale_running`,
  `horsies.core.utils.retry`), `horsies.monitoring.execution_classes`, the
  ORM models (`horsies.core.models.task_pg` with `Base`, `TaskModel`,
  `TaskAttemptModel`, `TaskHeartbeatModel`, `WorkerStateModel`,
  `ScheduleStateModel`; `horsies.core.models.workflow_pg` with
  `WorkflowModel`, `WorkflowTaskModel`), the schema install
  (`horsies.core.baseline`, `baseline.install`, `baseline.migration`), the
  history reads (`horsies.core.history.reads.detail`, `reads.result`,
  `reads.publisher`, `horsies.core.history.names`,
  `horsies.core.history.partitions`), the attempt snapshot decoder
  (`horsies.core.history.archive`, `archive.attempts`, `archive.versions`),
  `horsies.core.utils.time` and the statement helpers of
  `horsies.core.utils.db`. The re-exports `recover_stuck_workflow_tree` and
  `recover_stuck_workflows_global` of `horsies.core.workflows` go with
  them. Removed methods: `PostgresListener.listen_payload`,
  `unsubscribe_payload`, `listen_many`, `unlisten` and `unsubscribe`;
  `PostgresBroker.validate_worker_database_paths` and `send_route`;
  `PartitionMaintenanceDatabase.coverage_gate_enabled`.

- **`PostgresBroker.create_single_connection_engine` and
  `BrokerResources.session_async_engine` are removed.**

- **The Python listener, the per-loop resource sets, the sync runner and
  the event loop limit are removed.** Every call of the broker runs on the
  core: one pool for every thread and event loop of the process, and one
  listener per process. A sync call runs on the calling thread, so no
  `horsies-loop` thread starts, and a web process builds no SQLAlchemy
  engine. Removed: `PostgresBroker.select_resources`, `run_sync` and
  `discard_inherited_resources`; `SyncSendRoute`;
  `horsies.core.brokers.resources` (`BrokerResources`, `EventLoopLimit`),
  `horsies.core.brokers.listener` (`PostgresListener`),
  `horsies.core.brokers.session_capability`,
  `horsies.core.history.maintenance` (`PartitionMaintenanceDatabase`),
  `horsies.core.utils.db`, and `LoopRunner` and `LoopRunnerError` of
  `horsies.core.utils.loop_runner`. The member `EVENT_LOOP_LIMIT` of
  `BrokerErrorCode`, `TaskSendErrorCode`, `WorkflowStartErrorCode`,
  `HandleErrorCode`, `MonitoringQueryErrorCode`, `TaskActionErrorCode` and
  `RetrievalCode`, and `LOOP_RUNNER_FAILED` of `BrokerErrorCode`,
  `TaskSendErrorCode`, `WorkflowStartErrorCode` and `HandleErrorCode`, are
  removed with their classes: `BrokerEventLoopLimit`,
  `BrokerLoopRunnerFailed`, `TaskSendEventLoopLimit`,
  `TaskSendLoopRunnerFailed`, `WorkflowStartEventLoopLimit`,
  `WorkflowStartLoopRunnerFailed`, `HandleEventLoopLimit`,
  `HandleLoopRunnerFailed`, `MonitoringQueryEventLoopLimit` and
  `TaskActionEventLoopLimit`. `TaskSendRetryable` and
  `WorkflowStartRetryable` no longer hold a `LOOP_RUNNER_FAILED` class;
  `BrokerSyncCallError` is `BrokerAsyncContext`, and
  `ensure_schema_initialized` returns `Result[None, BrokerOperationFailed]`.
  `TaskError` accepts `'EVENT_LOOP_LIMIT'` as a user code.

- **Client helpers with no caller in the library.** From
  `horsies.core.types.result`: `do`, `do_async`, `as_result`,
  `as_async_result` and `OkErr`. From `horsies.core.errors`:
  `workflow_validation_error` and `task_definition_error` (construct
  `WorkflowValidationError` or `TaskDefinitionError`). From
  `horsies.core.utils.imports`: `unload_file_path` and
  `compute_package_path_from_fs`. From `horsies.core.workflows.registry`:
  `get_task_node`, `get_subworkflow_node`, `get_node`,
  `is_workflow_registered`, `register_workflow_spec`,
  `unregister_workflow_spec` and `clear_workflow_registry`: a `WorkflowSpec`
  is no longer registered by its name, and the child build of a sub-workflow
  node loads its definition by `definition_key`. Also
  `TaskRegistry.unregister` (use `del app.tasks[name]`, which raises
  `NotRegistered` for a name that is not
  registered), `WF_TASK_TERMINAL_VALUES` of `horsies.core.models.workflow`
  (use `WORKFLOW_TASK_TERMINAL_STATES`), and `BANNER` and `format_banner`
  of `horsies.core.banner`. From `horsies.core.codec.json_io`:
  `loads_json_bytes` and `dumps_canonical_json`. The enqueue statement
  helpers of `horsies.core.brokers.enqueue_task` (everything but
  `SendKind`), the command fingerprint module
  `horsies.core.history.identity.fingerprint` and `ScopedIdempotencyKey` of
  `horsies.core.history.identity.keys`: the core runs the send. From
  `horsies.core.codec.task_options`: `stored_retry_policy`,
  `stored_max_retries`, `InvalidRetryPolicy` and `NoRetryPolicy` (the core
  reads the stored retry policy). From `horsies.web.schema`:
  `classify_without_migrations` and `classify_stored_version` (the core
  classifies the schema). The package `horsies` exports none of them.

### Rust client (crate `horsies`)

The crate `horsies` is rebuilt on `horsies-core`, the engine that the
Python client runs on. Each entry is a breaking change of the crate's API,
unless it starts with "Added".

- **Added: `<binary> worker --metrics-listen HOST:PORT` and
  `WorkerStart::with_metrics_endpoint(ListenAddress)`.** The worker metrics
  endpoint of the Python flag above, with the same rules. The `cli` feature
  turns on the server (`horsies-core/metrics-endpoint`); a core without it
  ends a start that asks for an endpoint with `BootFailed`. `ListenAddress`
  and `ListenAddressRefused` are exported from `horsies`.

- **The client runs on `horsies-core`.** The crate has no engine of its
  own: no sqlx broker, no worker, no workflow engine, no monitoring queries
  and no migrations. A database that `0.1.0-alpha` installed (migrations 1
  to 65) is refused with `SchemaRefusal::ForeignMigrations`, and nothing in
  it is changed. Drain it, then start 0.8.0 on a new database.
- **The engine types are no longer public.** `PostgresBroker`, `Broker`,
  `pub mod core`, `compute_enqueue_sha`, `run_horsies_migrations`,
  `MIGRATIONS_TABLE`, `SchemaInitializationMode`, `expected_schema_version`,
  `resolve_node_task_options`, the row types (`ClaimedTaskRow`,
  `HeartbeatRow`, `TaskAttemptRow`, `TaskInfoRow`, `TaskResultRow`,
  `TaskRunningContextRow`, `WorkerStateRow`, `WorkflowRow`,
  `WorkflowTaskRow`, `RawResultRecord`) and the listener types
  (`NotifyListener`, `SharedNotifyListener`) are removed.
- **The workflow engine functions are removed.** `on_workflow_task_complete`,
  `on_subworkflow_complete`, `recover_stuck_workflows`, `WorkflowError`, and
  `cancel_workflow`, `pause_workflow`, `resume_workflow` and
  `get_workflow_result`, which took a `PgPool`, are removed. The core runs
  them.
- **The `arbitrary-precision` feature is removed.** The core stores the input
  text as the client wrote it, and the command fingerprint hashes that text.
- **Added: the features `cli`, `tokio-postgres` and `sqlx`.** `cli` is on by
  default: it builds the CLI runner and the `horsies` binary. clap,
  tracing-subscriber, toml, owo-colors and tempfile are built only with
  `cli`. sqlx is built only with `sqlx`.
- **The crate declares `rust-version = "1.91"`.**
- **`Horsies::new` does no I/O, and the app owns no broker.** The app
  builds the core's producer manifest from `AppConfig` and a core handle
  (`CoreHandle`, client family `RUST`) that connects at the first
  operation. `with_broker`, `bind_broker`, `broker_if_initialized`,
  `get_broker`, `from_core`, `into_core` and `into_parts` are removed.
  Added: `Horsies::with_handle(config, Arc<CoreHandle>)` shares one handle
  between apps.
- **`new_observe_only` is replaced by a schema mode.**
  `Horsies::with_schema_mode(config, SchemaMode::ObserveOnly)` never runs
  schema DDL; `SchemaMode::AssumeInitialized` also uses no listener.
  `Horsies::new` is `SchemaMode::MigrateAndValidate`.
- **A pool size outside the core's bounds is refused.** `Horsies::new`
  refuses `broker.pool_size` outside 1 to 10,000 and `broker.max_overflow`
  above 10,000, with the field name.
- **The core reads only the connection settings that it supports.** These
  are the URL and its supported query parameters (`host`, `port`, `user`,
  `password`, `dbname`, `application_name`, `options`, `connect_timeout`,
  `sslmode`, `sslrootcert`, `sslcert`, `sslkey`, `sslnegotiation`,
  `channel_binding`, `target_session_attrs`, `load_balance_hosts`), the TLS
  files that the URL names, `PGPASSWORD` and `~/.pgpass`, as in the Python
  client. Another libpq parameter (for example `hostaddr`), a parameter of
  sqlx (`ssl-mode`, `ssl-root-cert`, `ssl-ca`, `ssl-cert`, `ssl-key`,
  `statement-cache-capacity`), an unknown parameter, a parameter given
  twice, a URL with no host, and a libpq environment variable that libpq
  would apply are refused by name when the first pool opens; `check_live`
  reports the refusal. The keepalive parameters and `tcp_user_timeout` are
  refused in the URL: set them in `PostgresConfig`. The alpha opened its
  connections with sqlx 0.8: it applied `PGHOST`, `PGHOSTADDR`, `PGPORT`,
  `PGUSER`, `PGDATABASE`, `PGSSLMODE`, `PGSSLROOTCERT`, `PGSSLCERT`,
  `PGSSLKEY`, `PGAPPNAME`, `PGOPTIONS` and `PGPASSFILE` when the URL did
  not set the parameter, read the sqlx parameters, and ignored every other
  parameter with a warning, `connect_timeout`, `target_session_attrs`,
  `channel_binding`, `sslnegotiation` and `load_balance_hosts` included.
  Those five now apply.
- **A worker profile with a preload is refused, and no preload is the
  default.** A Rust worker starts each child with `exec` of its own binary,
  so `Horsies::new` refuses a profile whose `preload` is `Library` or `App`,
  with the path `worker_profiles.<name>.preload`. `ChildPreload::default()`
  is `NoPreload`, so a profile that does not set `preload` starts: one built
  with `..WorkerProfile::default()`, or one read from a config text without
  the key. The Python client keeps its own default, `ChildPreload.LIBRARY`.
- **`role` and `set_role` use `AppRole`** (`Producer`, `Worker`,
  `Scheduler`) in place of a string.
- **Added: send suppression on the app.** `suppress_sends(bool)` and
  `are_sends_suppressed()`; `HORSIES_SUPPRESS_SENDS=1` in the environment
  suppresses the sends of the process, as in Python.
- **The queue rules of a task registration are Python's.** In `Default`
  queue mode a task that names a queue is refused, `default` included
  (`HRS-200`). In `Custom` mode a task that names no queue is refused
  (`HRS-200`), and an unknown queue is refused with `HRS-103`.
  `validate_queue` refuses with `HRS-103` and the valid names.
- **`registry()`, `workflow_registry()`, `resolve_enqueue` and
  `ResolvedEnqueue` are no longer public.**
- **`AppError` and `AppResult` are removed.** No function returns them.
  `HorsiesError` stays the refusal of the config, of a registration and of
  `provide`; every other fallible function returns its own closed error
  type. Code that matched on `AppError` matches on the error type of the
  call.
- **`TaskError` becomes `TaskError<E>`.** Its code is
  `TaskErrorCode<E>`: `Library(BuiltInTaskCode)` for a code of the
  library's catalog, `User(E)` for a code of the task's own enum `E`. A body
  builds one with `TaskError::user(code, message)`, or with
  `TaskError::library(code, message)` for a library code. The fields are
  private: read them with `code()`, `message()`, `data()`, `exception()` and
  `sub_workflow()`. `TaskError::new`, `TaskError::builtin`, `From<&str>`,
  `From<String>` and `cause` are removed. A read of a stored error whose
  user code `E` does not name answers `UnknownUserCode`.
- **`TaskError::with_data(value)` never fails.** A value that cannot be
  stored (a non-finite float, a map key that is not a string, a key that
  only the engine writes, data deeper than the error bound) is replaced with
  `{"data_refused": "<cause>"}`, the cause that Python stores, and the code
  and the message are kept. The replacement is logged at ERROR with the
  code. Before, a non-finite float became `null` with no notice. `data()`
  returns `Option<&JsonText>`, the data as its stored text (`get`,
  `decode::<T>`): an integer outside the `i64` and `u64` range is stored
  with every digit and reads as `u128` or `i128`, as in Python.
- **Added: `#[derive(horsies::UserErrorCode)]`.** On an enum of unit
  variants, each variant's code is its name in UPPER_SNAKE_CASE
  (`RateLimited` is `RATE_LIMITED`). A code with the name of a built-in code
  or of a reserved code (`WORKFLOW_STOPPED`), a variant with fields, and two
  variants with one code are compile errors. `std::convert::Infallible` is
  the code type of a task with no codes of its own.
- **The built-in codes have Python's names and members.**
  `UNHANDLED_ERROR` is `UNHANDLED_EXCEPTION`; `TASK_ERROR` is
  `TASK_EXCEPTION`. `ARGUMENT_TYPE_MISMATCH`, `WORKFLOW_STOPPED` and
  `SEND_SUPPRESSED` are no longer task codes. Added:
  `WORKFLOW_RECOVERY_LIMIT_REACHED`, `SUBWORKFLOW_DEPTH_LIMIT_REACHED`,
  `TASK_BLOCKED_LOOP`, `NEIGHBOUR_BLOCKED_LOOP`,
  `WORKFLOW_START_INCOMPLETE`, `NO_TYPE_AVAILABLE`, `ASYNC_CONTEXT`,
  `INVALID_INPUT`, `WAIT_INSIDE_TASK` and
  `WORKFLOW_OUTPUT_SKIPPED`. `ExceptionRecord` and `SubWorkflowFailure`
  (the failed child workflow as top-level fields) replace
  `SubWorkflowError`.
- **An input that does not decode, and a returned value that does not
  read back, are `WORKER_SERIALIZATION_ERROR`.** The worker child decodes
  the input with the task's input type. It encodes the returned value,
  decodes the text with the task's output type, encodes that value again,
  and stores the result only when the two texts are equal. The stored error
  names the type, the field path and the kind of the failure; a part of the
  message that comes from the input is written as `<input>`. Before, these
  were `ARGUMENT_TYPE_MISMATCH` and `RETURN_TYPE_MISMATCH`, with the value
  in `data.actual_value`.
- **`async_task_fn!` and `blocking_task_fn!` take a function that returns
  `Result<T, TaskError<E>>`**, and an input type that is `Serialize` and
  `DeserializeOwned`: the check reads a schedule's input back with it. `async_task_fn_kwargs!` and
  `blocking_task_fn_kwargs!` are removed: an object input is one input
  value, so `async_task_fn!` covers it. The registered task records the
  module of the call site, the `module` of the exception record of a panic.
- **`TaskRuntime::state::<T>()` returns `Result<Arc<T>, StateNotProvided>`**
  in place of a `TaskError` with the free code `STATE_NOT_PROVIDED`.
- **Added: `TaskRuntime::cancelled()`, `TaskRuntime::is_cancelled()` and
  `TaskRuntime::spawn(name, future)`.** The cancel signal fires when a
  `SHARED_ASYNC` run reaches its `timeout_ms`; the body and its work then
  have `cancel_grace_ms` to end. Work started with `spawn` belongs to the
  run: the child waits for it when the body returns, cancels it after the
  grace, and reports work that does not stop. `spawn` returns
  `RunSpawnRefused` outside the async body of a run.
- **A task declares its execution class.** `#[horsies::task]` and
  `#[horsies::blocking_task]` take `execution = isolated | shared_async |
  shared_thread`; the default is `isolated`. An `async fn` runs `isolated`
  or `shared_async`, a `fn` runs `isolated` or `shared_thread`; another
  class is a compile error. A shared class without `timeout_ms` is a
  compile error. The class is stored with the task's options of every send.
- **Added: `cancel_grace_ms` on a `shared_async` task**, from 100 to 10,000
  ms, default 1,000: the time from the cancel signal at the deadline to the
  drop of the body. On another class it is a compile error.
- **`auto_retry_for` is checked at compile time.** A built-in name
  (`TASK_TIMEOUT`, `WORKER_CRASHED`, ...) is stored as the built-in code;
  any other entry must be a code of the task's code type `E`, else the
  task does not compile. Before, every entry was stored as a user code, so
  a built-in name never matched. `retry_policy` and `auto_retry_for` go
  together, with at least one code, as in Python: one without the other is
  a compile error (before, codes without a policy were dropped).
- **A task function returns `Result<T, TaskError<E>>`.** `TaskError`
  without its code type is a compile error; a task with no codes of its own
  uses `TaskError<std::convert::Infallible>`. `register` refuses a code
  type whose `CODES` holds a built-in or reserved name (`HRS-212`), which
  only a hand-written `UserErrorCode` impl can have.
- **The module that `#[horsies::task]` generates changes.** `register`
  returns `TaskFunction<A, T, E>`; `send`, `schedule` and `with_options`
  return `Result<TaskHandle<T, E>, TaskSendError>`; `schedule` takes
  `WholeSeconds`; `handle(&runtime)` returns
  `Result<TaskFunction<A, T, E>, TaskFunctionNotFound>`. The generated
  `Input` struct derives serde through `horsies`, so it needs no `serde`
  name in the user's crate.
- **Field tokens use the key that serde reads.** In `params::<name>()` and
  `#[derive(WorkflowInput)]` a raw identifier `r#type` is the key `type`
  (before: `r#type`). `#[derive(WorkflowInput)]` makes no token for a
  `#[serde(skip)]` or `#[serde(skip_deserializing)]` field, and refuses a
  `#[serde(flatten)]` field at compile time.
- **`TaskFunction<A, T, E>` sends with Python's rules.** `send`,
  `schedule`, `send_with_options`, `schedule_with_options` and
  `with_options` return `Result<TaskHandle<T, E>, TaskSendError>`. A send
  encodes its input, decodes the text with `A`, encodes it again and
  refuses the send with `VALIDATION_FAILED` when the two texts differ,
  before any statement. An input over `payload.reject_bytes` is
  `PAYLOAD_TOO_LARGE`. In a worker child a send goes through the child's
  own producer pool.
- **`TaskSendError` is the closed catalog of Python's send codes:**
  `SendSuppressed`, `AsyncContext { task_id, payload }` (a blocking send on
  a thread that runs a tokio runtime; nothing was written),
  `ValidationFailed { cause }`, `EnqueueFailed { retryable, cause }` (the
  row may or may not exist), `PayloadMismatch`, `IdempotencyKeyConflict {
  owner_task_id }` and `PayloadTooLarge { size_bytes, limit_bytes }`, each
  with only the facts of its state. `cause` is what the send met
  (`failure_cause()`, Python's `exception`). `retry_send` and `retry_schedule` accept only `AsyncContext`,
  `EnqueueFailed` and `IdempotencyKeyConflict`, send the same task id and
  payload, and refuse the error of another task or of the other method.
- **A resend is a repeat.** With `resend_on_transient_err`, a retryable
  `ENQUEUE_FAILED` is sent again up to 3 times after 200, 400 and 800 ms,
  as `SendKind::Repeat`: a send whose commit reply was lost answers with
  its task id, and a task that already finished does not run again.
- **`TaskSendPayload` holds one `input_json`.** `args_json`, `kwargs_json`
  and `enqueue_sha` are removed; a `null` input stays `null`. The payload
  holds the retention of the send.
- **Send retention is a period, `Forever`, or the queue's.**
  `TaskSendOptions::retention` takes `SendRetention::FromQueueOrDefault`,
  `Forever` or `Period(RetentionDays)`; a period that this deployment does
  not register is refused with the allowed periods. `retention_class` is
  removed.
- **`schedule` takes `WholeSeconds`** in place of a `Duration`, whose
  sub-second part was dropped.
- **`TaskHandle::get` takes a `WaitLimit` and returns
  `Result<TaskOutcome<T, E>, ReadError>`.** `TaskResult<T>` is removed. The
  outer error is the read failing: `WaitTimedOut`, `TaskNotFound { reason }`
  (`TaskAbsenceReason`: `PredatesRetainedHistory` for a task that retention
  can have removed, `WithinRetainedHistory` for an id that no retained
  history held, `NotClassified` for an id that is not a UUIDv7),
  `ResultNotAvailable`, `StoredResultUnreadable`, `UnknownUserCode` (a
  stored user code that `E` does not name), `WaitInsideTask` and
  `Database`, each with Python's code from `ReadError::code`. The inner
  value is `Succeeded(T)` or `Failed(TaskError<E>)`; a cancelled task is
  `Failed` with `TASK_CANCELLED`. `WaitLimit::parse` refuses a limit above
  about 49.7 days before any read. The handle keeps an outcome and the
  failures of the stored data, as Python; a timeout, an absent task and a
  database failure are read again. The value decodes from its stored text,
  here and in `WorkflowHandle::get` and `result_for`, so an integer outside
  the `i64` and `u64` range reads as `u128` or `i128`, as in Python. A
  dependency result (a `TaskOutcome<S, E>` input field) and
  `WorkflowContext::result_for` decode the value from its stored text too.
  The reads with no type keep the value as its stored text, `JsonText`: the
  `result` of `TaskInfo` is `TaskResult<JsonText>`, `NodeResult::Outcome`
  and each entry of `OutputlessResults` are `TaskOutcome<JsonText,
  UserCode>`.
  The worker's child and the sub-workflow child build pass each input member
  and each dependency result to the task or the builder as stored.
- **A result wait in a worker child is refused** with `WaitInsideTask` and
  sends no statement, as in Python.
- **Reads by task id are on the app:** `get_result::<T, E>`,
  `get_raw_result` (the stored envelope as JSON text with the status),
  `get_task_info` with `TaskInfoParts`, and `task_handle_of` for a handle of
  a task sent elsewhere. Task info lists attempts newest first.
- **The health reads are on the app**, as in Python: `ping_database`,
  `ping_workers` (with `PingTarget`), `list_worker_states`,
  `get_worker_state`, `get_worker_state_history` (with
  `WorkerHistoryLimit`), `get_stale_tasks`, `get_expired_tasks`, and,
  added, `get_class_coverage` and `get_class_report`. A failure is
  `BrokerOperationError` with Python's broker code.
- **The stale and expired task lists are bounded.** Each returns
  `BoundedTaskList::Complete(rows)`, or `Truncated` at 10,000 rows. The
  stale threshold is `StaleMinutes`, whole minutes from 0 to 525,600.
- **`TaskRuntime::task_handle` returns `TaskFunctionNotFound`**
  (`NotRegistered`, `OtherTypes`) in place of a `TaskError`.
- **The CLI types and `fetch_docs` are no longer public.** `Cli`, `Command`,
  `LogLevel`, `execute_web`, `WebArgs`, `WebAuthMode`,
  `WebCliError`, `execute_cutover`, `CutoverArgs`, `CutoverCliError`,
  `CutoverCommand`, `execute_transcode`, `TranscodeArgs`,
  `TranscodeCliError` and `TranscodeCommand` are removed from the library.
- **The shipped `horsies` binary has `web`, `get-docs` and `skills
  install`.** `cutover` and `transcode` are removed. `worker`, `scheduler`
  and `check` are refused by name with exit code 2: they run from the
  app's own binary through `horsies::cli::run(app)`, and `horsies --help`
  says so. `web` serves one database, from a TOML file of `AppConfig` (a
  key that no section has is refused by name) or from `--database-url`,
  and never installs or migrates a schema; it takes Python's flags and
  `--custom-css-url`, and refuses a blank `--trusted-header` as Python
  does. `get-docs` fetches the docs of the tag `v<crate version>` (a
  pre-release version needs `--ref main`) and keeps only the Rust pages
  and the shared pages, with the Rust `llms.txt`.
- **Added: `horsies skills install --target <dir> [--force]`.** It writes
  the skill files that the binary carries to `<dir>/horsies/`, as Python's
  command does, and replaces a copy that differs only with `--force`. The
  skill files of the crate are in `.agents/skills/horsies/`.
- **Added: `monitoring.md` in the skill folder of the crate.** The skill
  files describe the crate on the core, with the file set of the Python
  skill folder: `SKILL.md`, `tasks.md`, `workflows.md`, `configs.md` and
  `monitoring.md`. `practical-summary.md` is removed. Only `SKILL.md` has
  frontmatter (`name: horsies`).
- **Task bodies run in child processes of the worker.** The worker starts
  the user's binary again in child mode (`--horsies-child <fd> <pid>`) for
  every execution class, as the Python worker starts Python children.
  `main` builds the app and calls `horsies::cli::run(app)`, or, in a binary
  that owns its `main`, calls `horsies::child_mode()` first and
  `app.serve_child(args)` in a child. Every line of `main` before the
  hand-over runs in each child too.
- **Added: `horsies::cli::run(app)`.** It serves child mode first, then
  `worker --profile <name> [--loglevel LEVEL]`, `scheduler [--loglevel
  LEVEL]` and `check [--live] [--loglevel LEVEL]`, with Python's exit
  codes: 0 on an operator stop and on a passing check, 1 on any other end,
  2 for an argument error. The old flags `-q/--queues`,
  `-c/--concurrency`, `--max-claim-batch`, `--max-claim-per-worker`,
  `--coalesce-notifies`, and the scheduler's `--check-interval` and
  `--dry-run`, are refused by name with what replaces each. Inside a tokio
  runtime `run` refuses to start, because it blocks its thread.
- **Added: `Horsies::on_child_start(hook)`.** An async hook that each worker
  child runs once on its runtime, after its pool connected and before its
  first task; the hooks of a child run in registration order, each for at
  most 10 s, as each Python hook. A hook that fails, panics or runs longer
  ends the child with exit code 173 and stops the worker with
  `CHILD_HOOK_FAILED`; the logged cause names the hook.
- **`WorkerConfig`, `run_worker_with`, `Worker` and `WorkerError` are
  removed.** `Horsies::run_worker(WorkerStart::profile(name))` runs a named
  profile of `AppConfig.worker_profiles` until `SIGTERM` or `SIGINT`, and
  returns `WorkerStopped` or a closed `WorkerRunError`: `CheckRefused`,
  `ManifestBound`, `ChildCommandRefused`, `ProfileRefused`,
  `ConnectionSettingsRefused`, `RuntimeUnavailable`, `BootFailed { cause }`
  and `Failed { cause }`, with Python's causes (`SCHEMA_REFUSED`,
  `CHILD_HOOK_FAILED`, `POOL_FAILED`, ...).
- **`spawn_scheduler` is removed; `run_scheduler` refuses schedule input
  that does not read back.** `Horsies::scheduler()` checks each enabled
  schedule (its task, its queue, its input decoded and read back with the
  task's input type, a member that the type does not read at any depth,
  the input size) before any connection, and returns a `PreparedScheduler` with `run()` and
  `stop_handle()`. `run_scheduler()` runs it until `SIGTERM` or `SIGINT`.
  Both return `SchedulerStopped` or a closed `SchedulerRunError`. A schedule
  section that is missing or switched off is refused.
- **`TaskSchedule.input` is the input's JSON text, and `.input` returns a
  `Result`.** The field is `Option<JsonText>` in place of a
  `serde_json::Value`. `.input(&value)` takes the task's input value (the
  `Input` of a `#[task]`), writes it with the strict writer of every stored
  form, and returns `Result<TaskSchedule, JsonTextRefused>`
  (`horsies::JsonTextRefused`). An integer outside the `i64` and `u64` range
  keeps every digit: a schedule input of `u128::MAX` is stored as written
  and its task reads `u128::MAX`. A config text of any serde format (TOML,
  JSON) gives the `input` member as its value, written by the same writer;
  there an integer must fit `i64` or `u64`.
- **Added: the blocking API, `horsies::blocking`.** `TaskFunction::blocking()`,
  `TaskHandle::blocking()`, `Horsies::blocking()`,
  `WorkflowFunction::blocking()`, `WorkflowTemplate::blocking()` and
  `WorkflowHandle::blocking()` give views whose methods have the names,
  arguments and result types of the async methods: the sends, the
  schedules and their retries, `get` and `info`, the app's reads by task
  id, the health reads that Python's app offers in sync form,
  `check_live`, the workflow starts and `retry_start`, and the methods of
  the workflow handle. `blocking::start_workflow` and
  `blocking::start_workflow_with` are the process-wide starts. Each call
  runs on the core's process runtime and blocks its thread. On a thread
  that runs a tokio runtime it runs nothing and answers `ASYNC_CONTEXT`:
  `TaskSendError::AsyncContext` with the prepared task id and payload (an
  async retry sends them), `ReadError::AsyncContext` (added; not kept by
  the handle), `BrokerOperationError::AsyncContext`, `HRS-217` in the check
  report, `WorkflowStartError::AsyncContext` with the workflow id of
  the start, `HandleOperationError::AsyncContext`, or
  `WorkflowReadError::AsyncContext` (added). The body of a `fn` task in a
  worker child may call them.
- **Every call that runs on the core panics in a fork.** In a process that
  was forked without `exec` after the core's process runtime started in its
  parent, every public call that runs on the core panics with the call,
  both process ids and the fix, async and blocking forms alike: the sends
  and retries, the reads, the health reads, `check_live`, the workflow
  starts, the methods of `WorkflowHandle`, `horsies::monitoring`,
  `rerun_task`, `run_worker`, `run_scheduler` and the monitoring mount. No
  call returns the fork as an error value; Python raises
  `ForkedAfterCoreStart` in the same state. A runtime whose threads the
  operating system refused to start is still the retryable database failure
  of the call. `WorkerRunError::RuntimeUnavailable` and
  `SchedulerRunError::RuntimeUnavailable` hold `RuntimeStartFailed` (new)
  in place of `ProcessRuntimeRefusal`, which had the fork case too.
- **`BrokerOperationError` is an enum with one variant per state.** The
  variants are Python's classes that the core produces: `OperationFailed`
  (with a `BrokerOperationFailedCode`, the nine operation codes),
  `EnqueueFailed`, `PayloadMismatch`, `IdempotencyKeyConflict` (with
  `owner_task_id`), `InvalidJsonPayload`, `InvalidTaskOptions`,
  `InvalidInput`, `AsyncContext`, `ListenerDisabled` and `WaitInsideTask`.
  Each has only the facts of its state; `retryable` is a field of
  `OperationFailed` and `EnqueueFailed` only. The fields `code`, `message`,
  `retryable` and `cause` become the methods `code()`, `message()`,
  `retryable()` and `failure_cause()`.
- **`WorkflowStartError` is an enum with one variant per state.**
  `ValidationFailed` (with `workflow_id` and `cause`), `IdConflict` (with
  `workflow_id` and `existing_workflow_name`, the name that holds the id),
  `EnqueueFailed` (with `workflow_id`, `retryable` and `cause`) and
  `AsyncContext` (with `workflow_id`); each has `message` and
  `workflow_name`. The fields become the methods `code()`, `message()`,
  `retryable()`, `workflow_name()`, `workflow_id()` and `failure_cause()`.
  Every variant has the id of its start, as in Python: a start mints its id
  before its checks, so `start_workflow::<D>()` before the registration of
  `D` names the id it minted.
- **`HandleOperationError` is an enum with one variant per state.**
  `WorkflowNotFound`, `DbOperationFailed` (with `retryable` and `cause`),
  `StoredDataInvalid` and `ResumeRecoveryFailed` (with `cause`), and
  `AsyncContext`; each has `message` and `workflow_id`. The fields become
  the methods `code()`, `message()`, `retryable()`, `workflow_id()` and
  `failure_cause()`.
- **The `cause` of `HandleOperationError` is the `WorkflowError`.**
  `DbOperationFailed`, `StoredDataInvalid` and `ResumeRecoveryFailed` carry
  the `WorkflowError` that failed the operation (a failed connect is
  `WorkflowError::Broker`), and `HandleOperationError` is no longer
  `Clone`. The message of a failure starts with the operation's label, as
  Python's: `Status failed for workflow <id>: <cause>`, and `Workflow <id>
  not found` for `WorkflowNotFound`. The `WorkflowReadError::Database`
  message of a failed `result_for` names the node: `DB query failed for
  result_for node <node_id> in workflow <id>: <cause>`; the
  `HandleOperation::ResultFor` variant holds the `node_id`. A blocking form
  whose process runtime did not start has the cause
  `BrokerError::ProcessRuntime` (new).
- **`WorkflowStartError` carries typed causes.** `ValidationFailed` has
  `cause: StartRefusalCause` (new: `Error(WorkflowError)` for a refusal of
  the engine, `Check` for a refusal that a check found), and
  `EnqueueFailed` has `cause: WorkflowError` (a failed connect or schema
  install is `WorkflowError::Broker`). `WorkflowStartError` is no longer
  `Clone`. A blocking start whose process runtime did not start has the
  cause `BrokerError::ProcessRuntime`.
- **`BrokerOperationError` carries typed causes.** `OperationFailed` has
  `cause: BrokerOperationSource` (new: `Broker(BrokerError)`,
  `ClassRead(ClassReadRefused)`, `Snapshot(WorkerStateUnreadable)`,
  `Listen(ListenError)`, `TaskInfoMoved { task_id, passes }`,
  `ArgumentUnreadable`); `EnqueueFailed` and `InvalidJsonPayload` have
  `cause: BrokerCheckCause` (new: `Error(BrokerError)` or `Check`);
  `InvalidTaskOptions` and `InvalidInput` have `cause: BrokerRefusalCause`
  (new: `Check`, `JsonUnreadable(String)` or `ValueRule(String)`).
  `BrokerOperationError` is no longer `Clone`, and its `Error::source` is
  the cause. Constructors per operation code build Python's message:
  `schema_init_failed`, `task_info_query_failed`, `task_info_invalid_json`,
  `raw_result_query_failed`, `monitoring_query_failed`,
  `monitoring_query_refused`, `db_ping_failed`, `worker_ping_failed`
  (with `WorkerPingStep`, new), `invalid_input`, `operation_failed`,
  `enqueue_error` (the code of a failed enqueue), `enqueue_refused`,
  `enqueue_failed`. The messages of the health reads, `get_task_info` and
  the result reads gain the operation's prefix, as Python's.
  `BrokerError::RetentionClassKey` (new) is a retention class key that no
  class derives, which a client that takes the key as text refuses before
  any statement.
- **`MonitoringQueryError` and `TaskActionError` are enums with one
  variant per state.** `MonitoringQueryError` (`horsies::monitoring`):
  `DbOperationFailed` (with `retryable`) and `HistoryContractViolation`,
  each with `message` and `source`; the fields become the methods
  `code()`, `message()`, `retryable()`, `error_source()` and
  `failure_cause()`. `TaskActionError`: `NotFound`, `NotCancellable` and
  `WorkflowTask` (each with `current_status`, a `TaskStatus`, not an
  `Option`), `DbOperationFailed` (with `retryable` and `cause`) and
  `StoredDataInvalid`; each has `message` and `task_id`. The fields become
  the methods `code()`, `message()`, `retryable()`, `task_id()` and
  `failure_cause()`.
- **`check` and `check_live` return `Result<CheckPassed, CheckReport>`.**
  The report holds the refusals of the first phase that refused: the task
  options of a task registered by hand, then the schedules (not for a
  worker). `check_live` adds the core's connectivity check, the rule of
  both clients (`SELECT 1` on `database_url`, then on
  `session_database_url` when it differs, then, in PgBouncer transaction
  mode, a LISTEN probe on the session URL that must receive a NOTIFY within
  2 s), and the connection fit of each worker profile. A refused step is
  Python's `HRS-203`: "broker connectivity check failed", or "broker
  listener capability check failed" for the probe. `validate_schedules` and
  `validate_task_runtime_policies` are part of `check`.
- **The workflow DSL is the client's, and it builds a spec as data.**
  `WorkflowSpecBuilder`, `WorkflowSpec`, `TaskNode`, `SubWorkflowNode`,
  `NodeKey`, `NodeRef`, `TypedNodeRef`, `InputField`, `JoinType`,
  `SuccessPolicy`, `SuccessCase`, `WorkflowDefinition`, `WorkflowDefConfig`
  and `WorkflowContext` are types of the crate, not of the core. A reference
  names a node of the builder that returned it: `TypedNodeRef::new` is not
  public, `NodeRef::index` is a method, and `build` refuses a reference of
  another builder (`HRS-006`, `HRS-011`, `HRS-012`). `SuccessPolicy` and
  `SuccessCase` take node references in place of indexes.
- **A dependency's result is received as `TaskOutcome<S, E>`.** `arg_from`
  takes a field of type `TaskOutcome<S, E>` and a `TypedNodeRef<S>`; `E`
  reads the dependency's user codes, and `UserCode` reads any.
  `TaskResult<T>` is removed. A node binds the receiving parameter by its
  name (`task_name::params::<name>()`).
- **Every task parameter is stored under its name.** The task attribute
  wraps the parameters in the generated `Input` struct, one field per
  parameter, as Python stores keyword arguments, a single parameter of any
  type included: `fn double(x: i64)` stores the input `{"x": 2}` (before:
  `2`), and `fn validate_order(order: Order)` stores `{"order": {...}}`
  (before: the fields of `Order`), for a plain send and as a workflow node.
  `register` returns `TaskFunction<validate_order::Input, T, E>`, and
  `validate_order::params::order()` is the field token of a node. A task
  with no parameters, or with one parameter written `()`, has the input
  `()`: a send and a node store `{}`. A parameter whose value is
  stored needs a name: `_` is a compile error for it.
  `#[derive(WorkflowInput)]` gives the field tokens of a sub-workflow's
  params type.
- **A node's input is one JSON object.** `TaskNode::args_json` and
  `kwargs_json` are replaced by `input_json(text)`, which returns a
  `Result`; `set_input` of a value that does not encode as an object is
  refused (`HRS-026`). `TaskFunction::node()` gives a node with the task's
  queue and options and the input `{}`; `TaskNode::raw` and
  `TaskNode::task_options` are no longer public. A task with no parameters
  reads the input `{}` as well as `null`.
- **`set` and `set_input` encode a value and read it back, as a send
  does.** A value that does not encode or read back, a non-finite float
  included, is refused with `HRS-031`; before, `set` stored NaN as `null`.
- **`WorkflowSpecBuilder::build` decodes each node's input with the input
  type of its task or child workflow**, with each `args_from` member as a
  result and the workflow context when the task takes it: a top-level
  member that binds to no field is `HRS-019`, a top-level missing field
  `HRS-020`, a value of another type `HRS-031`, and a key that binds to no
  field or a missing field inside a member's value `HRS-031`, as in Python.
  A member of the node's own input binds to no
  field when the decoded value does not write it back, at any depth, so
  an input type without `deny_unknown_fields` refuses it too; the error
  names its key path (`options.retries`, `parcels[0].weight`). A member
  whose value is `null` is not compared. It also refuses an `any` or quorum join with an
  `args_from` member whose field has no default (`HRS-013`), a priority
  outside 1 to 100 (`HRS-034`), and `workflow_ctx_from` on a task without
  `workflow_ctx` (`HRS-010`).
- **`JoinType::Quorum` holds `min_success`;** `join_quorum` takes a `u32`.
- **The output type of a workflow is checked.** `WorkflowDefinition::build`
  refuses a definition whose `Output` is not its output node's type
  (`HRS-025`). A workflow with no output node has `Output =
  OutputlessResults`, the outcome of each node by node id.
- **`SubWorkflowNode` gives params with `SubWorkflowParams::{NotGiven,
  Given(P)}`.** Make one with `SubWorkflowNode::of::<D>(params)` or
  `D::node(params)`; `set` and `arg_from` give params too. A node that gives
  none stores the input `{}`, as Python. `SubWorkflowNode::new`, `typed`,
  `from_definition`, `input_json`, `good_until` and `workflow_ctx_from` are
  removed. `WorkflowDefinition::Params` is `Serialize + DeserializeOwned`.
- **`WorkflowContext::result_for::<T, E>` returns `Result<TaskOutcome<T,
  E>, WorkflowContextError>`** (`NotInContext`, `Unreadable`,
  `UnknownUserCode`); `summary_for` returns `&SubWorkflowSummary`, and
  `output_for` the child's output read as `T`. `SubWorkflowSummary.output`
  is `Option<JsonText>`, the child's output as its stored text (`get`,
  `decode::<T>`); `output_for` and the summary of `WorkflowHandle::tasks`
  read it from that text, so an integer outside the `i64` and `u64` range
  reads as `u128` or `i128`, as in Python.
- **`UserErrorCode::code` returns `&str`.** Added: `UserCode` implements
  `UserErrorCode`, with every user code as checked text. `UserCode` and
  `UserCodeRefused` are exported at the crate root, so the outcome type of
  `WorkflowHandle::get` can be named without a `horsies-core` dependency.
- **A workflow start converts the spec to the core's spec data and runs
  on the core.** `register_workflow_definition::<D>()` (a definition without
  params) returns `WorkflowFunction<T>`; `workflow_template::<D>()` (a
  definition with params) returns `Result<WorkflowTemplate<P, T>,
  HorsiesError>`; `Horsies::start::<T>(&spec)` and `start_with_id` take
  `&self` and need no registration of the spec; `TaskRuntime::start::<T>`
  and `start_with_id` take `&WorkflowSpec`. A start refuses with
  `VALIDATION_FAILED`, before any I/O, a spec without a definition key, an
  output type that is not the handle's (`HRS-025`), a sub-workflow node of a
  definition that is not registered (`HRS-020`), and params given to a
  definition without params (`HRS-022`). `register_workflow`,
  `register_workflow_spec`, `register_parameterized_workflow`,
  `register_parameterized_workflow_with_children`, the `workflow::<T>(name)`
  builder, `WorkflowRegistrationBuilder` and `check_workflow_builder0` are
  removed; `check_workflow_builder` takes `&self`. `INTERNAL_FAILED` is no
  longer a start code.
- **A recursive workflow definition is valid.** Registration refuses no
  cycle; `check()` reports a nesting that reaches the depth limit 32 for
  certain (`HRS-036`) or repeats a definition with the same params at once
  (`HRS-037`), as Python's check, and the core fails a node whose child
  would be deeper than the limit.
- **`WorkflowHandle<T>::get` takes a `WaitLimit` and returns
  `Result<TaskOutcome<T, UserCode>, WorkflowReadError>`.** The outer error is
  the read failing (`WaitTimedOut`, `WorkflowNotFound`,
  `StoredResultUnreadable`, `UnknownUserCode`, `WaitInsideTask`, `Database`);
  the inner value is the workflow's outcome, with its user codes as checked
  text; a PAUSED workflow is `Failed` with `WORKFLOW_PAUSED`. A workflow with
  no output node is read as `OutputlessResults`. `result_for::<V, E>(&key)`
  reads one node with its types and returns `ResultNotReady` while the node
  stores no result; `result_for_key` is removed. `results()` returns the
  stored result of each node as `NodeResult`, `tasks()` returns
  `WorkflowNodeInfo`, `cancel()` returns `HandleResult<()>`.
  `WorkflowFunction::handle` and `Horsies::workflow_handle` return the
  handle with no I/O.
- **The monitoring functions take the app.** `horsies::monitoring::{
  task_stats, task_facets, task_breakdown, list_tasks, get_task_detail,
  list_workflow_names, list_workflow_runs, get_workflow_run,
  get_workflow_node, list_schedules, cancel_task, cancel_task_action,
  pause_workflow_action, resume_workflow_action, cancel_workflow_action}`
  take `&Horsies` in place of a `PostgresBroker`, connect the app's handle,
  and run the core's queries; none installs the schema. A failed connect is
  `DB_OPERATION_FAILED` (503 for an action). `get_task_detail` returns
  `TaskDetailRead`: `Found`, or `NotFound` with its `TaskAbsenceReason`.
  `resume_workflow_action` builds the children that a resume owes from the
  workflow definitions registered on the app. The query types take a
  `HistoryWindow` from `resolve_monitoring_window`; the error catalogs are
  Python's (`HISTORY_CONTRACT_VIOLATION`, `STORED_DATA_INVALID`).
- **The times of the monitoring models serialize in pydantic's JSON
  form.** A time with a microsecond other than 0 has 6 fraction digits
  (`2026-11-17T13:59:14.500000Z`), and one with 0 has none; chrono's form
  wrote `.500Z` for a whole millisecond. The web answers of the Python and
  Rust apps carry this text. The read accepts any count of fraction digits.
- **`web::create_monitoring_router` becomes `web::router(&app,
  MonitoringConfig, policy)`** (feature `web`), an axum mount of the core's
  monitoring handler: the core serves every route, the event frames and
  the embedded UI, so the Python and Rust apps answer alike. The router
  asks the policy only the verdicts that the route needs. `MonitoringConfig`
  holds the UI settings and `Actions::{Enabled, Disabled}` (default
  enabled). The handler is built at the first request; a broker that
  cannot be built answers 503. `MonitoringAuthPolicy` is a trait of the
  crate whose methods return `impl Future<Output = bool> + Send` (write them
  as `async fn`); `MonitoringRequest`, `AllowAll`, `ViewOnly`,
  `TrustedHeader`, `INTENT_HEADER` and `INTENT_VALUE` stay. The event,
  schema and SPA types (`EventBroadcaster`, `EventCoalescer`, `TopicEvent`,
  `SchemaProbe`, `SchemaState`, `MetaResponse`, ...) are no longer public.
  The crate no longer embeds a UI build of its own (`webui-dist/`), and the
  frozen UI source `rust/webui/` is removed.
- **`rerun_task(broker, ...)` becomes `app.rerun_task(command, policy)`**,
  which runs in a transaction of the app's handle and returns
  `Result<RerunOutcome, AppRerunError>` (`Connect`, `Rerun(RerunError)`).
  `RerunOutcome` is Python's catalog: `Enqueued`, `SourceLive`,
  `SourceAbsent { reason }` (a `TaskAbsenceReason` in place of
  `predates_retained_floor: Option<bool>`), `SourceCorrupt`, `NotEligible`,
  `InputUnavailable`, `InputCorrupt`, `KeyConflict`, `KeyReplay`.
  `InputUnavailable` has `task_id` and `disposition`: its field
  `reference_locator`, which was always `None`, is removed.
- **Added: `rerun::rerun_task_in(&mut transaction, &command, &policy,
  sent_at)`**, the rerun in a transaction that the caller owns (Python
  `rerun_task(connection, ...)`): the core builds each statement and
  decides the outcome, the caller's driver runs the statements, and the
  rerun commits or rolls back with the caller's own writes. Nothing commits
  inside. `transaction` is any `CallerTransaction`; the adapters are
  `rerun::TokioPostgresCaller` (feature `tokio-postgres`) and
  `rerun::SqlxCaller` (feature `sqlx`). Errors are `CallerRerunError<E>`:
  `Driver(E)`, `ClassNotRegistered { key }`, `ClientFamilyMismatch
  { stored }`, `UnknownStoredFamily` (a family row that holds no client
  family), `CallerKeyRefused`, `IdMintRefused`, `Row`.
- **The client writes each stored form as Python writes it**, as the shared
  vectors of `core/tests/fixtures/stored_forms/` pin it:
  - Task input: a send of a task with no parameters, and a schedule
    without input, store `{}` (no keyword arguments), not `null`.
  - Task options of a workflow node: the deadline `good_until` is written
    as Python's `isoformat()`, with 6 fraction digits when the microsecond
    is not 0 (`…12.500000+00:00`, not `…12.500+00:00`).
  - Task options of a send with a deadline (`TaskSendOptions::good_until`):
    the options text holds the deadline in `good_until`, in Python's
    `isoformat()`; before, `null`. A task with no options and a send with a
    deadline stores the options of an `ISOLATED` task with the deadline. The
    command fingerprint of a send hashes this text, as Python's does.
    `TaskOptions::stored_send_options_text` (added) writes it.
  - Workflow spec data, the text that a workflow start sends the core:
    `queue_classes` lists the task queues in the order of the nodes that
    first name them, as a Python dict does; before, sorted by name.
  - Task input and result: a date-time of type `StoredDateTime` (below) is
    written with Python's fraction (`…12.500000Z`). A plain chrono
    `DateTime` or `NaiveDateTime` keeps chrono's serde form (`…12.500Z`);
    both clients read either text to the same value.
- **Added: `StoredDateTime<T>`**, a chrono date-time
  (`DateTime<Tz>` or `NaiveDateTime`) that a task input or result stores in
  Python's text: no fraction for a whole second, 6 digits for a whole
  microsecond, 9 digits below the microsecond; the offset `Z` when it is 0.
  It reads any RFC 3339 fraction.
- **Added: each task declares the error codes of its code type.** The task
  macros (`#[task]`, `#[blocking_task]`, `async_task_fn!`,
  `blocking_task_fn!`) fill the declared codes from `UserErrorCode::CODES`;
  `RegisteredTask::error_codes()` returns them.
  `Horsies::register` checks them for every task: a built-in or reserved
  name is `HRS-212`, an empty code, a code that is not `UPPER_SNAKE_CASE` or
  an exception class name is `HRS-112`, a code given twice is `HRS-113`.
  Before, only the `#[task]` attribute checked a built-in or reserved name.
  `CheckPassed::declared_error_codes()` returns them by task name, and the
  success text of `check` lists them. `CheckPassed` is no longer `Copy`.
- **Added: the feature `otel`** (`horsies::otel`), with the global
  providers and the global propagator of `opentelemetry` 0.33. A task send
  is one span of kind PRODUCER, `send <task_name>`, around every database
  call of the send, and a workflow start is one span
  `start <workflow_name>`; the send hands the core the carrier that the
  propagator injects for that span, with its trace id. A rerun
  (`Horsies::rerun_task`, `rerun::rerun_task_in`) opens no span and hands
  the core the carrier of the caller's current context, so the attempt
  spans of the new task are children of the caller's span. A send records
  `horsies.task.sent` (task, queue, result `ok` or the send error code)
  and `horsies.task.send.duration` (queue). In a worker child each task
  body runs inside a `tracing` span `run <task_name>` of kind CONSUMER
  (target `horsies::attempt`), whose OpenTelemetry parent is the context
  extracted from the stored carrier, through `tracing-opentelemetry` 0.34;
  a span that the body opens is its child. It has the attributes of the
  Python attempt span: the task id and name, `horsies.task.attempt`, the
  execution class, `horsies.queue` and `messaging.destination.name`, the
  worker id, and, for a task that a workflow node links,
  `horsies.workflow.id`, `horsies.workflow.node` and
  `horsies.workflow.root_id`. The task id, the task name and the attempt
  are fields of the span, so each log record of the body carries them. Its
  status is OK for a returned value, and ERROR with `error.type` for an
  error, a panic or a run past its deadline. `horsies::otel::layer()` is
  the `tracing-opentelemetry` layer on the global tracer provider;
  `horsies::cli::run` adds it to its subscriber, and a binary that installs
  its own subscriber adds it there. Without the feature no OpenTelemetry
  crate is compiled, and each task body still runs inside the same
  `tracing` span `run` (target `horsies::attempt`,
  `horsies::ATTEMPT_SPAN_TARGET`) with `horsies.task.id`,
  `horsies.task.name` and `horsies.task.attempt`, so the log records of the
  body carry them; `horsies::cli::run` keeps that span at every
  `--loglevel` in both builds.
- **Added: `cli::run_with_log_format(app, LogFormat::Json)`**: the runner
  and each worker child write one JSON object per log record, with the
  event's fields at the top level and the record's spans with their
  fields. `cli::run(app)` keeps the text format.
- **`ErrorCode` holds every `HRS-nnn` code of both clients.** New
  variants, with the numbers that the Python client already used:
  `WorkflowArgsFromTypeMismatch` (`HRS-024`), `WorkflowInvalidId`
  (`HRS-032`), `WorkflowInvalidDefinitionConfig` (`HRS-033`),
  `WorkflowNaiveGoodUntil` (`HRS-035`), `TaskPredecoratedNotSupported`
  (`HRS-104`), `TaskStrictSignatureViolation` (`HRS-105`),
  `TaskSharedAsyncRequiresAsyncDef` (`HRS-107`),
  `TaskSharedThreadRequiresDef` (`HRS-108`),
  `TaskSharedExecutionRequiresTimeout` (`HRS-109`),
  `TaskCancelGraceRequiresSharedAsync` (`HRS-110`),
  `TaskCancelGraceOutOfRange` (`HRS-111`), `ConfigInvalidExceptionMapper`
  (`HRS-209`), `ModuleExecError` (`HRS-210`), `ConfigInvalidChildHook`
  (`HRS-214`), `ConfigInvalidKeepalive` (`HRS-215`), `ConfigOtelApiMissing`
  (`HRS-220`), `ConfigInvalidTraceLink` (`HRS-221`),
  `EventHandlerUnknownEventType` (`HRS-222`) and
  `EventHandlerInvalidSignature` (`HRS-223`). The Rust client raises none
  of them. An exhaustive `match` on `ErrorCode` needs the new
  arms. `is_workflow_error`, `is_task_error`, `is_config_error` and
  `is_registry_error` follow `category()`: `is_registry_error()` of
  `WorkflowUnregisteredTask` (`HRS-302`) is now `true`.
- **`task_name::node()` before `task_name::register` refuses with
  `HRS-302`** (`ErrorCode::WorkflowUnregisteredTask`). Before, its
  `HorsiesError` had no code.
- **Added: `<binary> metrics --listen HOST:PORT`** in `horsies::cli::run`:
  the fleet metrics of the app's database at `GET /metrics`, as Python
  `horsies metrics` serves them. The connection runs no schema step. Exit
  codes: 2 for an address that does not parse, 0 at `SIGTERM` or `SIGINT`,
  1 when the config does not build a handle or the address does not bind.
  `horsies::web::router` serves `GET /metrics` too, behind the view
  verdict.
- **Added: event handlers, `horsies::events`.** The module re-exports the
  core's event types (`TaskClaimed`, `ClaimReleased`, `AttemptPlaced`,
  `AttemptNotStarted`, `AttemptEnded`, `AttemptRecorded`, `TaskRecovered`,
  `ChildStarted`, `ChildReplaced`, `SlotDown`, `SlotRecovered`) and their
  value types. `Horsies::on_event::<E>(name, handler)` registers an async
  handler of the events of type `E` (`AsyncFn(E) -> Result<(),
  HandlerError>`), `on_event_blocking::<E>(name, handler)` a blocking one
  (`Fn(E) -> Result<(), HandlerError>`). The worker manifest names each
  handler and its type, so a worker of an app with a handler starts its
  handler child: the binary in child mode, which runs each handler on a
  thread of its own (an async handler on a current-thread runtime of that
  thread) with a queue of `HANDLER_QUEUE_EVENTS` (10,000) events. A full
  queue drops the event for that handler and counts it; a returned
  `HandlerError` or a panic is counted and logged with the handler's name
  (the first, then one line per `HANDLER_ERROR_LOG_EVERY`, 1,000), and the
  handler takes its next event. The child reports the counts every
  `HANDLER_STATS_INTERVAL` (5 s) in `horsies.telemetry.handler.errors` and
  `horsies.telemetry.handler.dropped`, and at the stop gives the handlers
  `HANDLER_DRAIN` (2 s) for their queues. A name is 1 to 255 characters,
  not `(unknown)` and once per app; an app takes at most 32 handlers; a
  refusal is a `HorsiesError` with the code of the same refusal of the
  Python registration: `HRS-225` (`ErrorCode::EventHandlerInvalidName`)
  for a name, `HRS-224` (`EventHandlerDuplicateName`) for a repeated name,
  `HRS-226` (`EventHandlerLimit`) for a 33rd handler.
  `Horsies::on_handler_child_start(hook)`
  runs a hook once in each handler child before its handlers start, 10 s
  per hook; a failure ends the handler child with exit code 173, and the
  worker keeps it down and runs on. The hooks of `on_child_start` run in
  task children only.
- **Added: the span of an attempt that the worker ended** (feature
  `otel`). The handler child of a worker makes the span of each attempt
  that the worker ended itself: an isolated task killed at its timeout
  (`TASK_TIMEOUT`), a shared async child killed for a blocked runtime
  (`TASK_BLOCKED_LOOP`, `NEIGHBOUR_BLOCKED_LOOP`), and a child lost with its
  exit seen (`WORKER_CRASHED`). The task child of such an attempt is gone,
  so its own span never ends. A shared run that its child ended at its
  deadline is `AttemptEnd::ReportedByChild` with the new
  `ChildResult::TimedOut`: the span of the child is the span of the
  attempt, with `TASK_TIMEOUT`, and the handler child makes none.
  `AttemptEnd::DecidedByWorker` is only an end with no result frame of the
  child. The span is `run <task_name>` of kind
  CONSUMER under the span that sent the task, with the global tracer
  provider and propagator of the handler child, from the time the task
  reached its child to the time the end reached the worker, with status ERROR, `error.type` = the code, the attributes of the span of a child and
  `horsies.span.source = "worker"`. For a workflow task the handler child
  reads the node by the task id through its producer pool, with one read of
  the core bounded at 1 s for a connection and 1 s for the statement, only
  for such an attempt, and the span gets the `horsies.workflow.*`
  attributes. The read runs on one reader task with a queue of at most
  1,000 spans (`NODE_READ_QUEUE_SPANS`), so it never holds an event. A
  read that fails, a full queue, and a span still queued at the stop leave
  the workflow attributes out; the new worker metric
  `horsies.spans.worker_ended.read_failures{reason="read_failed"|"not_read"}`
  counts them, and the handler child logs them. It is the default with
  the feature: the worker then starts its handler child also when the app
  has no handler.
  `Horsies::set_worker_ended_spans(horsies::otel::WorkerEndedSpans::NoSpans)`
  turns it off.

## 0.7.0 — 2026-11-15

0.7.0 runs a task in one of three execution modes: in an isolated child,
in a shared async child, or in a shared thread child. A task names its
mode, and a worker profile sets the children of each kind; a worker starts
with `--profile`, which replaces the execution flags. A task takes fewer
round trips, and plain successes are written in batches. The schema moves
from v52 to v61, and the first 0.7.0 process that connects upgrades it.
The release is breaking: read the migration guide to 0.7.0 before you
upgrade.

### Added

- **`WorkerProfile.parent_cpu` gives the worker process a core of its own.**
  `ParentCpu.OWN_CORE` (Linux) puts every thread of the worker process on
  one physical core of the CPUs that the worker may use, both SMT threads,
  and every child, recycled children too, on the other CPUs. The worker
  sets the CPUs of each child before the child's first frame. The worker
  start fails on another platform or with fewer than 2 physical cores.
  `ParentCpu.SHARED` (the default) changes nothing. The children lose the
  CPUs of that core: on 8 CPUs (4 physical cores with 2 SMT threads each),
  8 isolated children that ran pure-Python work went from 52 to 39 tasks/s,
  and one shared thread child with 8 seats that ran C work that releases
  the GIL went from 71 to 56. Use it when the worker process is the limit.

- **A task can be an `async def` function.** `@app.task()` registers it and
  returns an `AsyncTaskFunction`. A worker child runs it as it runs a `def`
  task: one task at a time, with the same RUNNING update, heartbeats,
  `timeout_ms` kill, recovery and retry policy. Each child keeps one event
  loop until the child stops, and an async task runs on that loop, so an
  async client that a module keeps stays open across the tasks of one
  child. The loop runs only while an async task runs. A `def` task still
  runs with no running event loop and can call `asyncio.run()`. In an async
  task, send with `send_async()`: the sync `send()` returns
  `Err(TaskSendAsyncContext)` there.
  - A direct call of an async task returns a coroutine of the `TaskResult`.
    The return check and the exception mappers are the same as for a `def`
    task. In a worker, a `CancelledError` of a body that cancelled its own
    task, and a `GeneratorExit` that the body raises, go through the
    exception mappers too; the direct call lets them pass.
  - `TaskNode.fn`, `.node()` and the task registry take both kinds.
  - An `async def` function that uses `yield` is refused with `HRS-101`, as
    a generator function is.
  - A child whose app has an `async def` task creates its event loop at
    boot, before it reports ready. A child whose app has none creates no
    loop. When the loop cannot be created, the child fails its boot, and no
    task reaches it. An `OSError` with `EMFILE`, `ENFILE`, `ENOMEM` or
    `EAGAIN` can clear, so only that slot is down (see the change to child
    start failures below). The log names the slot and the cause, for example
    `Slot 1 is down: the OS ran short of a resource (EMFILE): OSError:
    [Errno 24] Too many open files`. Any other failure, such as an event loop
    policy that raises, repeats (`TaskLoopCreateFailed`) and counts one of
    three attempts.
  - The task loop of a worker child does not count against the broker's
    limit of 5 open caller loops (`EVENT_LOOP_LIMIT`), as the broker's sync
    runner loop does not. An async task that calls the broker gives the task
    loop a resource set, which it keeps until the child stops.
  - A task must await the work that it starts. When the body of an async
    task returns (a value, or an exception that its exception mapper turns
    into a result) and asyncio tasks that it started are still on the loop,
    the child waits up to 1 second for them (`ISOLATED_LEFTOVER_GRACE_S`;
    an isolated task has no grace option), then cancels the work that is
    alive in three rounds 0.1 s apart. The worker writes what the task
    returned only after that work ended, and only then the retry and the
    next workflow step, so they never run next to that work. The worker
    then replaces the child: cancelled code can leave broken state in it.
    The return ends the deadline: `timeout_ms` bounds the body, and the
    outcome is never `TASK_TIMEOUT` in this wait. Work still alive 0.3 s
    after the first cancel is stuck: the worker kills the child and writes
    what the task returned after it saw the exit. A child that reports
    neither the end of that work nor that it is stuck within 26.3 s of the
    return, and a child that ends in the wait, also end with what the task
    returned once the exit was seen; no exit seen within 30 s of a kill
    follows the rule of a timeout kill. The child writes the finalizing
    marker of the row only after that work ended, and not at all for work
    that did not stop, so the worker beats the row while the work runs and
    the reaper does not fail it, also with small stale thresholds. A client
    that keeps its own background tasks on the loop delays the outcome of
    each async task by
    about 1 second and causes a child replacement after it. The worker logs
    one line for each task that left work: the coroutine of each task left,
    up to 10, and how that work ended. A task that cancels a helper task in
    `finally` must also await it. The check sees asyncio tasks only: a
    callback that `loop.call_soon()` or `loop.call_later()` scheduled, and
    `loop.run_in_executor()` work that the task did not await, are not
    waited for, cause no replacement, and can still run during a later task
    of the same child.
  - When the worker stops a child, the child cancels what is left on its
    loop and closes the loop, in at most 7 seconds. A thread of
    `asyncio.to_thread()` that still runs after that time does not hold the
    child: the child exits without waiting for it, and its `atexit` handlers
    do not run. The close of the async generators and the shutdown of the
    default executor each get at least 1 second, also when the cancel of
    left tasks used the first 5 seconds. So the `finally` of an open async
    generator runs, and an idle executor does not count as a running
    thread.
- **The worker state names the slots that are down.**
  `WorkerStateSnapshot.slot_health` is `AllSlotsServing()`,
  `SlotsDown(slots)`, or `SlotHealthNotRecorded()` for a snapshot that a
  worker without this field wrote. Each `DownSlot` holds the slot index, the
  cause (`ResourceShortage(errno_name)` or `ThreadStartRefused()`), the
  error text of the last failed start (at most 2400 characters),
  `down_since`, and `failed_boots`.
  `list_worker_states()`, `get_worker_state()` and
  `get_worker_state_history()` return it. A stored value of another shape
  fails the read with `MONITORING_QUERY_FAILED`. Schema v53 adds the column
  `horsies_worker_states.slots_down` (`jsonb`, nullable, no backfill).
- **The worker state reads the claim budgets, and a fleet check finds the
  pending classes that no live worker can run.** No schema change.
  - `WorkerStateSnapshot.class_capacity` is `ClassBudgets(budgets)`, with one
    `ClassBudget(budget, capacity, serves)` per budget in `Execution` order,
    or `ClassCapacityNotRecorded()` for a snapshot without the column value.
    A stored value of another shape (an unknown class name, a capacity that
    is not a whole number of 0 or more, a `serves` list without its own class,
    or a class in two budgets) fails the read with `MONITORING_QUERY_FAILED`,
    and the message names the worker.
  - `get_class_coverage()` gives each (queue, class) with `PENDING` rows one
    state: `StreamServed(workers, capacity)`, `StreamWithoutCapacity(workers)`
    (every child or seat of the serving budgets is down) or `StreamUnserved()`.
    A worker is live while its latest snapshot is at most 120 seconds old
    (`WORKER_STATE_LIVE_WINDOW_S`, the threshold at which the web UI already
    marked a worker stale). A live snapshot without `class_capacity`, from a
    worker version that does not record its budgets, leaves that worker out:
    it serves no stream, is not in `live_workers`, and `not_recorded` names
    it (`ClassesNotRecorded(worker_id, snapshot_at)`, by worker id). A live
    snapshot whose value is unreadable fails the read and names the worker.
  - Each reaper pass runs the check, one check interval after the worker
    starts. An unserved (queue, class) logs an error, one without capacity a
    warning; each worker logs one (queue, class) at most once per 5 minutes.
    The workers left out log one warning per 5 minutes that names up to 10 of
    them.
    This covers a shared task that went back to the queue as `ISOLATED` while
    no live worker has isolated children.
  - `get_class_report()` adds the wait of each stream's oldest due row
    (`OldestWaiting` or `NoneDue`) and, per live worker, each budget's
    capacity, rows in flight and free capacity (`BudgetLoad`). It names the
    workers left out in `not_recorded` too; `GET /api/workers/classes`
    returns them in `not_recorded`.
  - Both reads probe `idx_horsies_tasks_claim_pending_class`: the check once
    per pending (queue, class), the report once per (queue, class, priority).
    Each read has a bound and fails closed at it.
  - The web UI shows the pending rows per execution class with fleet
    warnings, each live worker's budgets with free capacity, and each
    worker's down slots (`GET /api/workers/classes`; `WorkerStateInfo` gains
    `slot_health` and `down_slots`).
- **`horsies check --live` compares every worker profile with the server
  connection limit.** One worker opens the pool of the worker process (the
  resolved `WorkerProfile.pool`), 2 listener connections, 1
  runner heartbeat connection and the resolved `pool.max_size` of its mode
  for each child. A profile whose worker opens
  more than `max_connections` less `superuser_reserved_connections`
  and `reserved_connections` fails with `HRS-219`
  (`CHECK_WORKER_CONNECTIONS`). Task code that sends opens the app's broker
  in its child, the `task_send_pool` of its child kind for each event loop
  it sends from. The comparison does not count it; the error and the boot
  log state it, with one sending loop per child. With `pgbouncer_transaction_mode=True`
  nothing is compared. At boot, before any child starts, a worker logs the
  same comparison as a warning. It also warns when the per-child memory
  limits of its profile add up to more than the memory that it can use: the
  container (cgroup v2 or v1) memory limit when that is below the host RAM,
  else the host RAM. The cgroup is the one that `/proc/self/cgroup` names,
  and its limit is the smallest on the path from it up to the mount point,
  so a systemd `MemoryMax` and a container seen with `--cgroupns=host`
  count. The warning names the source. It starts in both cases.

- **Each task declares its execution class, and each task row stores it.**
  `@app.task(..., execution=...)` takes an `Execution` member:
  `Execution.ISOLATED` (the default: one task at a time in its own child
  process), `Execution.SHARED_ASYNC` (many `async def` tasks as coroutines in
  one child process) or `Execution.SHARED_THREAD` (many `def` tasks on threads
  in one child process). `Execution` is exported from `horsies`.
  - The decorator checks the rules when the task is defined, one code per
    rule: `SHARED_ASYNC` needs an `async def` function (`HRS-107`),
    `SHARED_THREAD` needs a `def` function (`HRS-108`), both shared classes
    need `timeout_ms` (`HRS-109`), only `SHARED_ASYNC` takes `cancel_grace_ms`
    (`HRS-110`), and `cancel_grace_ms` is from 100 to 10,000 ms (`HRS-111`).
    `horsies check` reports them. With `execution` written as a member, a
    type checker refuses the same declarations. A class known only at run
    time needs `timeout_ms` and takes `cancel_grace_ms`; the decorator checks
    it at run time.
  - `cancel_grace_ms` is the time that a `SHARED_ASYNC` task gets to stop
    after its cancel. A task that sets none gets 1,000 ms. The stored task
    options hold the class (`"execution"`) and the grace in effect at send
    (`"cancel_grace_ms"`, null for the other classes).
  - Schema v54 adds `horsies_tasks.execution` (TEXT, NOT NULL, default
    `'ISOLATED'`, a CHECK on the three values) and builds
    `idx_horsies_tasks_claim_pending_class` on
    `(queue_name, execution, priority, enqueued_at, id)` over PENDING rows,
    concurrently. A send, a delayed send, a workflow node and a rerun write
    the column from the stored task options. Rows written before v54, and
    rows that a process of an earlier version writes, read `ISOLATED`.
  - `TaskInfo.execution` and the monitoring `LeafTaskInfo.execution` give the
    class of a live task. Both are `None` for a task read from history, which
    does not keep the class.
  - The stored task options have two more keys, so the command fingerprint
    and the enqueue digest of a send change. A keyed resend of a request that
    an earlier version sent is a conflict, not a replay.
  - Enqueue refuses, with `INVALID_TASK_OPTIONS`, task options that are not a
    JSON object, and an `execution` or a `cancel_grace_ms` that does not fit
    the rules above.
- **Shared async children run `SHARED_ASYNC` tasks, many at once.**
  `WorkerProfile.shared_async` takes `SharedAsyncChildren(count, seats,
  recycle=SharedRecycle(after_per_seat, above))` or `NoSharedAsyncChildren()`
  (the default). A shared async child is one process that runs up to `seats`
  `SHARED_ASYNC` tasks at once, as coroutines on one event loop, from its
  start to its stop; a free seat takes the next task at once. `count` is 1 to
  1024 and `seats` is 1 to 1000. A profile with only shared async children is
  valid. `SharedAsyncChildren`, `NoSharedAsyncChildren`, `SharedRecycle` and
  `SharedAsyncChildStartHook` are exported from `horsies`.
  - A worker with shared async children claims `SHARED_ASYNC` rows into a
    `SHARED_ASYNC` budget, whose capacity is the seats of its shared children
    in service (a closing child counts only the tasks it still runs), and runs
    each on a seat; its isolated children never run one. A worker with none
    runs `SHARED_ASYNC` rows in isolated children. A new task goes to the
    open shared child with the fewest tasks in flight.
  - An attempt ends when its coroutine has ended and no work that it
    started is alive: the asyncio tasks that it created, itself or through a
    library (found by a task factory and by a scan of the live tasks, so a
    task built with `asyncio.Task(...)` counts too), and its calls in the
    default executor. The child reports the end only then, so a retry never
    runs next to work of the attempt that it replaces. The end checks of
    one loop turn share one scan of the live tasks.
  - A task that returns before its deadline (a value, or an exception that
    its exception mapper turns into a result) while such work is alive
    keeps what it returned: its deadline no longer applies. The child waits
    up to `cancel_grace_ms` for that work. Work still alive then is
    cancelled in the cancel rounds below, and the child closes (the new
    `CloseReason.LEFTOVER_WORK`): it takes no new task and is replaced when
    its tasks end. Work still alive 0.3 s after that cancel is stuck: the
    task keeps its seat, the worker kills the child when every task left in
    it is stuck, and then writes what the task returned, with no
    `TASK_TIMEOUT` and no retry in an isolated child. The report of that
    cancel carries what the task returned, so from then on any kill of the
    child whose exit the worker saw writes what the task returned. Each
    task that opens a client on first use, outside
    `on_shared_async_child_start`, so costs one child restart. The child logs one line for each task that left work:
    the coroutine names of that work, up to 10, and whether it ended within
    the grace, was cancelled, or was stuck.
  - The child holds the deadline of each task. At `timeout_ms` it cancels
    the task; when the attempt has ended, the worker writes `TASK_TIMEOUT`,
    the retry and the workflow step, and the other tasks of the child
    continue. A task that returns a value after its deadline fired still
    fails with `TASK_TIMEOUT`. At `timeout_ms + cancel_grace_ms`, when the
    attempt is alive, the child sends a second cancel to the task and to its
    asyncio tasks, then two more rounds 0.1 s apart, and the child closes: it
    takes no new task and is replaced when its tasks end. An attempt still
    alive 0.3 s after the second cancel is stuck: it keeps its seat, and the
    worker kills the child when every task left in it is stuck. Those tasks
    fail with `TASK_TIMEOUT`, and their retry runs in an isolated child (the
    retry write sets `execution = 'ISOLATED'` on the row).
  - A thread in each shared child watches its event loop. A loop that has
    not turned for 5 s is reported with the task that holds it and the
    source line, and the worker kills the child at once. That task fails
    with the new `TASK_BLOCKED_LOOP` and retries in an isolated child; each
    other task before its deadline fails with the new
    `NEIGHBOUR_BLOCKED_LOOP`, and runs again only when `auto_retry_for`
    names that code; a task past its deadline fails with `TASK_TIMEOUT`.
  - A call in the default executor stays the work of its task when an
    `on_shared_async_child_start` hook set a default executor of its own:
    after the hooks the child wraps that executor, which still runs the
    calls. A default executor that is not a `ThreadPoolExecutor` after the
    hooks (set past `loop.set_default_executor()`) ends the child with the
    exit code of a failed hook. `anyio.to_thread.run_sync()` work is not
    seen as the work of its task.
  - The watching thread names a task only when that task held the loop for
    the whole block: once the loop has not turned for 0.2 s it reads the
    task that runs every 0.1 s, and at the report, and names it only when
    every reading saw the same task. Many short steps of several tasks in
    one turn name no task: each task before its deadline then takes the
    crash path, as for code of no task.
  - The worker kills a child that has reported neither the second cancel
    nor the end of a task `timeout_ms + cancel_grace_ms + 10 s` after its
    placement: C code holds the GIL in it. A child that reported that cancel,
    or the cancel of the work that a task left after its return, and then
    reports neither the task stuck nor its end by `timeout_ms +
    cancel_grace_ms + 20.3 s` after its placement (the first check, then
    0.3 s for the cancel rounds and the stuck check, and the same 10 s
    margin) froze after the report, and is killed as well. A child that
    still holds a refusal 145 s after its placement is killed as well: the
    writes of a refusal end within 120 s on a shared async child and 135 s
    on a shared thread child (two attempts of the RUNNING update and the
    finalizing marker, each at most 30 s for a connection, 10 s for its
    statements, and 5 to 10 s for a cancelled statement to end), and the
    block limit with its margin comes after them. At these kills a
    task past its deadline fails with `TASK_TIMEOUT`, and every other task
    takes the crash path. A task that the child reported stuck keeps its
    retry in an isolated child at every kill by the worker whose exit it
    saw: this backstop, the drain deadline of a stop, and a blocked loop of
    another task. No other retry moves to an isolated child.
  - A crash of a shared child that the worker did not cause ends every task
    in it through crash recovery (`WORKER_CRASHED`, or its retry), after the
    worker saw the exit. A task that returned before its deadline, and whose
    left work the child reported in its cancel rounds or stuck, ends with
    what it returned at every end of its child whose exit the worker saw,
    also at an out-of-memory kill or a crash.
  - A task that cancels its own asyncio task and returns before an `await`
    takes the cancel ends as that cancel, through its exception mapper, as
    a cancel that reaches the body at an `await` does. The request is
    cleared, so the seat does not end cancelled, and the child serves on.
  - The child writes the finalizing marker of a task when its attempt ends:
    after its coroutine and the work that it started, and only when the
    task returned before its deadline and that work ended within the grace.
    The child reports the end after the marker, and waits for it at most
    until the deadline of the task. A task that timed out, or whose work
    needed a cancel, gets no marker: the child reports its end at once, and
    the runner heartbeats of the worker cover the row until the worker reads
    that end. So the heartbeats of a row never stop while work of its
    attempt still runs, a marker that waits for a pooled connection never
    turns a returned value into `TASK_TIMEOUT`, and no marker uses the
    cancel grace of a task.
  - A `SHARED_ASYNC` row without a usable stored `timeout_ms` or
    `cancel_grace_ms` fails with `WORKER_SERIALIZATION_ERROR` on every
    worker, after its RUNNING update and before the task resolves; the data
    of the error names the field. It never runs, and it does not return to
    the queue.
  - The RUNNING update with the first runner heartbeat and the finalizing
    marker of a shared task run on an async connection pool that the child
    opens on its loop, sized by `SharedAsyncChildren.pool`. An
    attempt of the RUNNING update that does not end within 40 s (30 s for a
    connection, 10 s for its statements, for example an UPDATE that waits on
    a row lock) ends with `OWNERSHIP_UNCONFIRMED`: the task does not start,
    and its row stays `CLAIMED` until its lease ends. The child writes its
    frames from a thread, so a slow worker never stops the loop. A shared
    child runs only `async def` tasks; a row that reaches one with a `def`
    function fails with `WORKER_RESOLUTION_ERROR`.
  - `@app.on_shared_async_child_start` registers an `async def` hook that
    runs on the loop of each shared async child before its first task, for
    long-lived async clients. Same 10 s bound and fail-closed stop as
    `on_child_process_start`. It also accepts an object whose `__call__` is
    `async def`, a function with an awaitable return annotation, and a
    lambda; it refuses another callable with `HRS-214`.
  - Recycling counts per seat: a shared child closes after
    `after_per_seat.tasks × seats` tasks (default 100 per seat) or when its
    RSS after a task reaches `above`. A closing child takes no new task, its
    tasks finish, then a new child starts.
  - `WorkerProfile.seat_count()` is one per isolated child plus `seats` per
    shared child. The claim limit check (`HRS-218`) compares with it plus
    `prefetch_buffer`; the connection check (`HRS-219`) and the memory
    warning count the shared children; the boot memory guard compares each
    mode's limit with the baseline of a child of that mode. A mode whose
    children were all down at the start is compared when its first child
    becomes ready, and a breach then stops the worker non-zero.

- **Shared thread children run `SHARED_THREAD` tasks, many at once.**
  `WorkerProfile.shared_thread` takes `SharedThreadChildren(count, seats,
  recycle=SharedRecycle(after_per_seat, above))` or `NoSharedThreadChildren()`
  (the default). A shared thread child is one process that runs up to `seats`
  `def` tasks at once, each on a seat thread that the child starts at boot; a
  free seat takes the next task at once. `count` is 1 to 1024 and `seats` is 1
  to 256 (each seat is an OS thread with its own stack). A profile with only
  shared thread children is valid. `SharedThreadChildren` and
  `NoSharedThreadChildren` are exported from `horsies`.
  - A worker with shared thread children claims `SHARED_THREAD` rows into a
    `SHARED_THREAD` budget, whose capacity is the seats of its thread children
    in service (a closing child counts only the tasks it still runs); its other
    children never run one. A worker with none runs `SHARED_THREAD` rows in
    isolated children. A new task goes to the open thread child with the
    fewest tasks in flight.
  - A thread cannot be cancelled. The child holds the deadline of each task:
    at `timeout_ms` it reports the deadline and closes (it takes no new task),
    and the task runs on. When every task still in the child is past its own
    deadline, the worker kills the child with its session; after the exit,
    each of those tasks fails with `TASK_TIMEOUT`, with its retry and its
    workflow step. The task whose deadline closed the child retries in an
    isolated child. A task alone in its child is killed at its deadline; a
    neighbour with time left runs to its end. A task that ends by itself after
    its deadline fails with `TASK_TIMEOUT`. A child that has not reported a
    deadline by `timeout_ms + 10 s` is frozen (C code holds the GIL): the
    worker kills it, each task past its deadline fails with `TASK_TIMEOUT`,
    and every other task of the child takes the crash path. The task whose
    deadline closed the child keeps its retry in an isolated child at every
    kill by the worker whose exit it saw, also at this one and at the drain
    deadline of a stop.
  - A crash or a kill of a thread child ends every task in it, each through
    crash recovery after the worker saw the exit.
  - A `SHARED_THREAD` row without a usable stored `timeout_ms` fails with
    `WORKER_SERIALIZATION_ERROR` on every worker, also on an isolated child,
    after its RUNNING update and before the task resolves.
  - A thread child boots as an isolated child does and opens one sync pool,
    sized by `SharedThreadChildren.pool`; its seat threads share it for
    the RUNNING update and the finalizing marker, and wait up to 30 s for a
    connection. A thread child runs only `def` tasks; a row that reaches one
    with an `async def` function fails with `WORKER_RESOLUTION_ERROR`.
  - The outcome of a thread task is fixed when it returns, and a task that
    returned has no deadline left. The seat then writes the finalizing
    marker, only for a task that returned before its deadline, and waits for
    a pooled connection for it at most until that deadline. A task that
    timed out gets no marker: the child reports its end at once, and the
    runner heartbeats of the worker cover the row until the worker reads
    it. A marker that waits for a connection never turns a returned value
    into `TASK_TIMEOUT`.
  - A seat thread whose task reaches its deadline while the thread waits
    for a pooled connection does not start the task: right before the
    RUNNING update it reads the deadline of the run, and the row stays
    `CLAIMED`. The child reports the deadline, and the worker returns the
    row to the queue with no `TASK_TIMEOUT`.
  - Recycling is per seat, as for shared async children. The claim limit
    check (`HRS-218`), the connection check (`HRS-219`), the memory warning
    and the boot memory guard count the thread children.
  - New docs page "Shared Thread Tasks", with
    when threads help (C code that releases the GIL scales on every build;
    pure-Python code needs a free-threaded build) and the rules for task
    authors.

- **A worker claims per execution class.** A worker has one claim budget
  for each execution class that it runs children for. Its capacity is the
  children (`ISOLATED`) or seats (a shared class) of that class in service.
  The worker builds its claim plan once at start from its profile and logs it:
  - A class with children of its own is claimed into its own budget.
  - A shared class with no children of its own is claimed into the
    `ISOLATED` budget, when the worker runs isolated children. Isolated
    children never take a class that has children of its own.
  - Any other class is not claimed. The worker still starts, and logs one
    line that names those classes.
  - A profile with isolated children only claims every class into the
    `ISOLATED` budget.
  - Priority holds within one class. Each (queue, class) is its own claim
    stream in `(priority, enqueued_at, id)` order, and a budget of several
    classes reads their merge in that order.
  - The use of each budget is counted from the rows: this worker's RUNNING
    and live CLAIMED rows of the classes that the budget claims.
  - `ClaimLimits.per_queue_per_pass`, `ClaimLimits.claimed_per_worker`, the
    queue caps and `cluster_wide_cap` apply to the worker as a whole. In soft
    cap mode each budget, and the worker, may hold `prefetch_buffer` rows
    more than its capacity. A budget whose capacity in service is 0 (every
    child or seat of it is down) gets no prefetch, and neither does a worker
    whose budgets are all at 0: their rows stay for a worker with seats. The
    capacity that `HRS-218` compares with is the sum of the budgets plus
    `prefetch_buffer`.
  - A claimed row of a shared class whose task, as this worker registered it,
    has another class (for example `SHARED_ASYNC` on the row, and the
    function is now `def`) is written `ISOLATED` and returned to `PENDING`,
    fenced to its claim generation, with one warning. A row of a task that
    the worker did not register is dispatched as before.
  - Schema v55 adds `horsies_worker_states.class_capacity` (`jsonb`,
    nullable, no backfill): each budget class with its `capacity` and the
    classes it `serves`.

- **Each child kind has its own connection pool, and a shared async child
  sizes its default executor.** `IsolatedChildren.pool` takes an
  `IsolatedPool(min_size, max_size=PoolSize(connections=N), check)`;
  `SharedAsyncChildren.pool` and `SharedThreadChildren.pool` take a
  `SharedPool(min_size, max_size, check)` whose `max_size` is
  `PoolSize(connections=N)` or `PoolSizeFromSeats()`.
  `SharedAsyncChildren.executor` takes `ExecutorThreads(threads=N)` or
  `ExecutorThreadsFromSeats()`, and sizes the default executor of the event
  loop of each shared async child (`asyncio.to_thread`,
  `loop.run_in_executor(None, ...)`). An `on_shared_async_child_start` hook
  that sets its own default executor still replaces it.
  - Defaults: an isolated child opens a pool of 0 to 1 connections, with
    no checkout check: its two writes run one after the other. A shared child
    derives its pool `max_size`, and a shared async child its executor
    threads, from its seats:
    `min(cap, max(floor, ceil(seats / seats_per_unit)))`, with constants of
    each kind in `horsies.core.models.child_sizing`: one connection per 10
    seats, from 2 to 40 for a shared async child and from 2 to 26 for a
    shared thread child; one executor thread per seat, from 2 to 32.
  - The pool sizes are the measured knees with tasks that sleep 0.1 s,
    3.5 ms from Postgres 17: a shared async child of 100 seats gives 790-810
    tasks/s with 10 connections, as with 20, and 570-590 with 5; a shared
    async child of 1000 seats gives 1,700-1,760 tasks/s with 40 connections,
    1,715-1,720 with 80 and 970 with 10.
  - Bounds: `PoolSize.connections` is 1 to 1000, `min_size` is 0 to 1000,
    and `ExecutorThreads.threads` is 1 to 256. A `min_size` above the
    resolved `max_size` fails `horsies check` with `HRS-218` and names the
    field path, for example `worker_profiles['batch'].shared_async.pool.min_size`.
  - The connection check (`HRS-219`) and the boot warning count each child
    with the resolved `pool.max_size` of its mode, one term per mode:
    `parent pool max_size 5 + listener 2 + runner heartbeat 1 + 4 isolated
    children x isolated.pool max_size 1 + 2 shared async children x
    shared_async.pool max_size 5 = 22`.
  - The start log line of the worker states the resolved pool of each kind
    and the executor threads of the shared async children, with `derived
    from seats` for a derived size.
  - `IsolatedPool`, `SharedPool`, `PoolSize`, `PoolSizeFromSeats`,
    `ExecutorThreads` and `ExecutorThreadsFromSeats` are exported from
    `horsies`.

- **The worker process sizes its own pool in the profile, and task code in a
  child opens a task-send pool of its kind.** `WorkerProfile.pool` takes a
  `ParentPool(max_size)` whose `max_size` is `PoolSize(connections=N)` or
  `PoolSizeFromSeats()`, the default. The worker process claims tasks and
  writes the outcome of each task through this pool. It opens with
  `pool_size = max_size`, `max_overflow = 0` and the pre-ping of
  `worker_pool_pre_ping`, so the connection check counts it exactly.
  - The default derives the size from the seats of the whole profile:
    `min(20, max(5, ceil(seat_count() / 10)))`, with the constants
    `PARENT_POOL_CONNECTIONS_CAP`, `PARENT_POOL_CONNECTIONS_FLOOR` and
    `PARENT_SEATS_PER_POOL_CONNECTION` in
    `horsies.core.models.child_sizing`. 8 isolated children: 5; 64 isolated
    children: 7; one shared async child of 100 seats: 10; of 1000 seats:
    20. `WorkerProfile.resolved_parent_pool()` returns the size.
  - An explicit size has a minimum of 5 (`PARENT_POOL_MIN_CONNECTIONS`):
    while the worker is busy, the claim loop holds 1 connection and the 2
    steady flushers of the batched success write hold 1 each, and 2 stay
    free for the reaper and the writes per task. A smaller
    `PoolSize(connections=N)` fails with HRS-218; a size derived from the
    seats is never below it.
  - Plain successes are written in batches: a worker of 1000 seats kept at
    most 3 to 8 of its 20 connections busy at 970-1,760 tasks/s. A failure is
    written per task: a worker of 1000 seats whose tasks all fail, 3.5 ms
    from Postgres, gives 1,010 tasks/s with 20 connections and 500 with 5.
  - `IsolatedChildren`, `SharedAsyncChildren` and `SharedThreadChildren`
    take `task_send_pool: PoolSize`, default `PoolSize(connections=2)`.
    Task code that sends through the app (`app.get_broker()`) opens the
    app's broker in its child with that many connections and no overflow,
    for each event loop that it sends from. That broker keeps
    `pool_pre_ping`. The child sets it before it
    imports its task modules, so a broker that an import builds opens it
    too. The pool of `PostgresConfig` does not apply in a child. In every
    other process, the worker process included, `app.get_broker()` opens the
    pool of `PostgresConfig`.
  - The connection check (`HRS-219`) and the boot warning count the parent
    pool as `parent pool max_size N`, and state the task-send pool of each
    mode as a ceiling for children whose tasks send:
    `8 isolated children x isolated.task_send_pool 2 = 16 more, 32 in all`.
  - The start log line of the worker states the resolved parent pool, with
    the seats it derives from, and the `task_send_pool` of each kind:
    `pool=20 connections (derived from 1000 seats)`.
  - `ParentPool` is exported from `horsies`.

### Changed

- **The worker process and its children spend less CPU per task.** The
  worker process counts the tasks that each child holds, reads child frames
  from one buffer and writes a small frame in one call, probes its listener
  connection at most once per interval of activity, freezes the objects of
  its start for the garbage collector, and sends a batch of fused
  completions as one JSON parameter. A child keeps the resolved hints and
  signature of each task function and reads parent frames through one
  buffer. One frame parser serves both sides.

- **A sync send of a producer writes its row on the calling thread.**
  `send()` ran its INSERT on the broker's sync runner thread: each send handed
  the work to that thread and waited for it. On a VM, the hand-offs across
  CPUs around the database wait cost CPU: with 5,000 sequential sends to one
  Postgres 18 server, 411-419 sends/s and 1,441-1,479 µs of CPU per send. In
  a process that runs no task bodies, an unkeyed `send()` now prepares the
  row and runs the same INSERT on the calling thread, through a sync pool of
  the broker with the same URL, pool sizes, connect args, session settings
  and idle ping: 637-660 sends/s and 619-672 µs of CPU per send.
  - The first send of a broker (it checks the schema), a send with an
    idempotency key, and a send from task code in a worker child keep the
    sync runner. A task id that is taken is compared on the sync runner, as
    before. The outcomes and errors are those of `enqueue_async`.
  - The sync pool opens on first use and holds up to
    `pool_size + max_overflow` connections, next to the pool of the sync
    runner's set. `close()` closes it.

- **A stopped child ends without the interpreter teardown.** After a stop
  frame, a child that has no executor threads left waits for its non-daemon
  threads, runs its `atexit` handlers and flushes its output, as `sys.exit(0)`
  did, then ends with `os._exit(0)`. The teardown freed every object, which
  wrote to the pages that a forked child shares with the preload parent, so
  each ending child copied them, and the peak memory of the worker rose while
  children were replaced. An object that still exists at the stop no longer
  gets `__del__` in a child; Python does not promise those calls at exit.
  Close or flush files in the task: buffered files that task code left
  open are not flushed at the stop. The child looks up these steps,
  private CPython functions, at the stop; on a Python without them it logs
  the missing name and ends through `sys.exit`.

- **`pool_pre_ping` pings only a connection that waited in the pool for more
  than 1 s.** SQLAlchemy's `pool_pre_ping` pinged at every checkout: one
  round trip more for each send of a producer. The broker now registers its
  own checkout hook (`register_idle_ping`), with SQLAlchemy's ping off: a
  connection checked in within `PRE_PING_AFTER_IDLE_S` (1 s), and a new
  connection, are used with no ping. `worker_pool_pre_ping` has the same
  meaning for the engine of the worker process.
  - A ping that finds a dead connection replaces it and every connection
    checked in before it, and the checkout takes a new one, as before.
  - A connection that dies within 1 s of its check-in fails its next
    statement with a retryable connection error; for a send,
    `TaskSendEnqueueFailed(retryable=True)`. The ping never covered a
    connection that dies after it.

- **The worker keeps one connection for its claim loop and for each steady
  finalize flusher.** Each claim pass and each batched completion took a
  connection from the worker pool and gave it back, so each statement paid
  a checkout, and a ping when `worker_pool_pre_ping` is on. The claim loop
  and the two steady flushers of the finalize batcher now hold one pool
  connection each, in autocommit, and send each statement on its psycopg
  connection. A flusher started for a surge takes a connection per
  statement, as before.
  - A held connection goes back to the pool after 1 s with no statement,
    when it reaches the `pool_recycle` age, and at the worker stop.
  - A connection error on a held connection is a lost outcome
    (`OutcomeUnknown`). The claim loop retries the pass, and finalize
    retries and classifies the replay, as before. SQLAlchemy's disconnect
    handling then replaces every connection of the pool. A cancelled
    statement drops its held connection.
  - A plain success finalize is one round trip, with `worker_pool_pre_ping`
    on or off: the held connection needs no checkout.
  - With 20,000 no-op tasks, 3 runs each: 8 isolated children 1,540-1,674 →
    1,799-1,925 tasks/s, Postgres CPU per task 1.49-1.62 → 1.32-1.42 ms;
    8 shared async children of 100 slots 4,109-4,204 → 4,150-4,288
    tasks/s.

- **A task row is read by its id alone (schema v60).** The start of a task,
  its finalizing marker, and the completion and failure functions
  (`horsies_complete_task_fused`, `horsies_complete_locked_task`,
  `horsies_fail_locked_task`, `horsies_finish_failed_attempt`,
  `horsies_finish_workflow_success`) read the row by id and check the claim
  on the locked row. With the statistics that Postgres takes while every row
  is PENDING, for example after a burst of sends, the planner served the
  earlier statements from the status index or a partial index: 113 index and
  table pages per call for the start, 258 for the marker and 179 for the read
  of the completion, against 27, 10 and 5 with the statistics of a working
  queue. Outcomes and locks are the same, except that a start or a marker
  whose claim changed now locks the row until its transaction ends.

- **A task's start sends no `horsies_task_status` event (schema v59).** The
  status update trigger skips the change to RUNNING. A task's start commit is
  one transaction per task, and its NOTIFY made Postgres commit it one at a
  time with every other notifying commit. The web app sees RUNNING when it
  next re-reads the tasks. A listener of `horsies_task_status` that needs the
  start reads the row.

- **A failed attempt, a timeout and their retry are one read and one
  statement (schema v56).** `horsies_finish_failed_attempt` takes the task
  advisory lock, then the row lock under the claim fence, and writes the
  attempt row with the retry or the terminal failure. The worker reads the
  retry facts of the attempt first, without a lock and fenced on the claim
  generation; the retry policy and its jittered delay are decided in Python,
  as before. Both statements run in autocommit. Counted at the wire with the
  default `worker_pool_pre_ping=False`:
  - a task error, a timeout or a crash, failed or retried: 2 round trips,
    before 7 (BEGIN, the locked read, one or two reads of the retry facts,
    the retry or the attempt row and the move, COMMIT, and the capacity wake
    of a failed plain task);
  - a worker-level failure or a result that does not decode, which are
    never retried: 1 round trip, before 6.
  With the pre-ping on, each is 1 round trip more, before 2 more.
  - The terminal failure of a plain task sends its capacity wake in the same
    statement, so it has no phase 2. A workflow task's failure runs phase 2
    as before, which sends its wake. A scheduled retry still wakes its queue
    when the retry is due.
  - `will_retry` of the attempt row is true only when the same statement
    wrote the retry. A retry whose next attempt would start at or after
    `good_until` is written as the terminal failure; the log names both
    instants. `good_until` is judged against the database clock under the
    row lock.
  - The retry count that the worker read is part of the fence: a write for
    another attempt of the same task writes nothing.
  - A replay of a committed failure (the reply was lost) writes nothing and
    runs the phase 2 of a workflow task again; a plain task gets no second
    wake. A replay of a committed retry writes nothing: the retry ended the
    claim generation, so the replay is a lost claim.
- **Breaking: worker child exit codes 74 to 76.** In 0.6.x, 74 meant only a
  forked child that does not reparent to the worker. In 0.7.0:
  - 74: a child that stopped while threads of the executor of its task loop
    still ran. It leaves without waiting for them. New.
  - 75: a child that failed its boot, after it reported the cause. New.
  - 76: a forked child that does not reparent to the worker. It was 74.
  A worker that cannot write runner heartbeats and has not stopped 120 s
  after it started to stop exits with 77, also new.
- **Breaking: the claim function takes a budget per execution class.**
  `horsies_claim` takes `p_budgets` and `p_routes` in place of `p_processes`.
  It returns a `row_kind` column: one `'CLAIMED'` row per task it took, with
  the row's `execution`, and one `'SHORT'` row when it took fewer rows than
  it chose, with that count in `short_by`. Schema v55 drops the earlier
  signature, so a 0.6.x worker fails every claim pass after a 0.7.0 process
  migrates.
  Stop every 0.6.x worker before the first 0.7.0 worker starts.
  - A claim pass reads the head of each (queue, class) stream without locks:
    its pending rows and its rows with an expired lease, in one order. One
    walk over all heads in rank order (queue priority, priority,
    `enqueued_at`, id) takes a row when its queue, its budget and the pass
    each have room left, so a row that one limit drops takes no room that
    another class could use. The pass then takes the chosen rows from each
    stream with `FOR UPDATE SKIP LOCKED`. It locks only the rows it takes.
    Before, a pass over two queues of equal priority could lock up to its
    batch in each queue and return one batch.
  - A row that another claim holds at the take is skipped, and the stream
    goes on to its next row. When a pass takes fewer rows than it chose,
    because another transaction held or took them, the worker runs the next
    pass at once, as no `NOTIFY` announces the rows that remain. At most 3
    such passes run in a row; after that the worker waits for its next
    wake.
  - v55 builds `idx_horsies_tasks_claim_expired_class` on `(queue_name,
    execution, priority, enqueued_at, id)` over CLAIMED rows concurrently,
    and drops `idx_horsies_tasks_claim_pending` and
    `idx_horsies_tasks_claim_expired_ordered` concurrently after its version
    row commits, so an upgrade that fails leaves the earlier claim function
    the indexes it reads. Each claim stream
    is one range of `idx_horsies_tasks_claim_pending_class` or of the new
    index. With 50,000 expired leases in one queue, the expired stream of a
    class with no rows reads 142 buffers on the new index and 7,848 on the
    unclassed one.
  - The claim functions `horsies_claim`, `horsies_claim_plan` and
    `horsies_claim_candidates` run with `jit = off`. Their generic plan passed
    `jit_above_cost`, so a server with JIT compiled the statement on every
    pass: 26 to 47 ms per pass against 0.7 to 1.8 ms of work, at a 90,000-row
    backlog on PostgreSQL 17.
- **Breaking: the worker and its children send a one-statement write in one
  round trip.** The write runs in autocommit, as its own transaction, with no
  pre-ping, no BEGIN and no COMMIT. A write that needs several statements to
  commit together keeps its transaction.
  - Worker process: the finalize of a plain task that succeeded
    (`horsies_complete_task_fused`: attempt, history row and capacity wake in
    one call) is 1 round trip, before 4 (pre-ping, BEGIN, the call,
    COMMIT). The claim statement, the orphan cancel and the wake of a retry
    that comes due are 1 round trip each, before 4 each.
  - `PostgresConfig.worker_pool_pre_ping` (default `False`) sets the
    pre-ping of the worker process's engine. `pool_pre_ping` (default
    `True`) applies to the other engines only: producers, the web UI, and
    the engine that task code in a child sends with. Set
    `worker_pool_pre_ping=True` to keep the pre-ping of 0.6.x.
  - With the pre-ping off, a pooled connection that died while idle fails
    the first statement. The finalize returns a retryable connection error
    and runs again on a new connection; a statement whose reply was lost is
    classified on that run (`AlreadyApplied`) and is not applied twice. The
    claim loop retries a pass that failed with a connection error.
  - Child pools: every connection is in autocommit. The RUNNING update of a
    plain task, with its first runner heartbeat, and the finalizing marker
    are 1 round trip each, before 4 each with the checkout check (3
    without). The RUNNING update of a workflow task and the start of its
    node run in one transaction: BEGIN, update, node, COMMIT.
  - `IsolatedPool.check` and `SharedPool.check` default to `False` (they
    were `True`). A dead pooled connection then fails the write that takes
    it: the RUNNING update ends as `OWNERSHIP_UNCONFIRMED` and the claim
    lease returns the task; a failed finalizing marker is logged. Set
    `check=True` on the `pool` of a kind to check each checkout.
  - The advisory lock of `horsies_claim` ends with the claim statement. It
    was held until the COMMIT one round trip later.
- **The worker process writes the outcomes of plain tasks that succeeded in
  batches.** Schema v57 adds `horsies_complete_tasks_fused`: one statement
  calls `horsies_complete_task_fused` once per row, in task-id order, so each
  row keeps its claim-generation check, attempt row, history move and capacity
  wake. A batch holds up to 64 rows and is one round trip; a batch of one row
  runs `horsies_complete_task_fused` itself.
  - There is no timer. Two flushers write whenever rows wait, each on a
    connection of the worker pool. A lone row is written at once; the rows
    that come while both flushers write form the next batch.
  - When a full batch of 64 rows waits while both flushers write, one more
    flusher starts, up to the size of the worker pool. It writes full batches
    only.
  - A finalizer ends, and frees its seat, only after the statement of its
    batch returned.
  - A row that the server refuses (for example, no history partition for its
    retention class) refuses the whole statement. The batch is then written
    row by row, once each: the other rows commit, and the refused row takes a
    phase-1 error. A lost reply or a broken connection is a retryable error
    for each row of the batch; the retry finds a committed row already
    applied.
  - At a stop, the batcher closes after the finalizers and writes the queued
    rows, for at most 10 seconds. A row that it does not write stays RUNNING
    and goes to stale RUNNING recovery.
- **The success of a workflow task is one statement (schema v58), and its
  phase 2 is shorter.** `horsies_finish_workflow_success` takes
  the task advisory lock, then the row lock under the claim fence (worker and
  claimed_at), writes the COMPLETED attempt row, and moves the task to the
  history with the phase-2 record of its node, in autocommit. It sends no
  wake: phase 2 sends it after the dependents are enqueued. A refusal writes
  nothing; a replay after a lost reply is already applied, reads the stored
  result and runs phase 2. Counted at the wire with the default
  `worker_pool_pre_ping=False` (one more per phase with it on):
  - phase 1 of a success: 1 round trip, before 5 (BEGIN, the locking read,
    the attempt row, `horsies_complete_locked_task`, COMMIT);
  - phase 2, one transaction under the workflow row lock: a node that
    promotes its dependents 8, before 11; the last node of a workflow 7,
    before 9; a failed node whose dependent is skipped 12, before 13; a
    failed last node 8, before 10. The capacity wake is part of the node
    write, and the insert of each promoted task links its node in the same
    statement. The node write also returns whether a node of the workflow
    waits for the node: a node that no node waits for does not read its
    dependents. The dependencies of a workflow are written once, when it
    starts. One update moves a promoted dependent from PENDING to ENQUEUED,
    where a READY write and an ENQUEUED write did; the committed rows, their
    timestamps and the NOTIFYs are the same.
  - `horsies_lock_running_task` (schema v56) is dropped: its one caller was
    this success.
  - A row that is not a workflow task is refused (SQLSTATE 22023) with no
    write.
- **A schema upgrade keeps each claim and recovery index whose form
  matches.** An index whose catalog form matches its declaration is kept. One
  of another form, or an invalid one, is built concurrently under a temporary
  name; then one transaction renames the old index away and the new one to
  its name, and the old one is dropped concurrently. Running workers keep an
  index of that name throughout. Before, each upgrade dropped the recovery
  indexes and built them again, and the scans that read them ran without
  them meanwhile.
- **Breaking: a slot that cannot start a child for a cause that can clear no
  longer stops the worker.** A child that fails its start now reports the
  cause to the worker before it exits.
  - A cause that is the same on every attempt still counts one of three
    attempts, and the third stops the worker: the app or a task module does
    not import, the child connection pool cannot be set up, the event loop
    for `async def` tasks cannot be created for a cause other than the
    errno values below (for example an event loop policy that raises), the
    OS refuses the spawn with another errno (for example `ENOENT` or
    `EACCES` for the interpreter), a forked child does not reach the worker
    in 5 seconds, the child dies with no report, or it is not ready within
    120 seconds. A failed `on_child_process_start` hook still stops the
    worker at once.
  - A cause that can clear takes only that slot down: `OSError` with
    `EMFILE`, `ENFILE`, `ENOMEM` or `EAGAIN` in a start step of the child or
    of the worker (the socket pair of the child, the spawn, the event loop),
    or a thread that the OS refuses at the start (the control thread, the
    watchdog of a start hook, a thread of the connection pool). Before, each
    of these used an attempt, and the worker stopped after three, also while
    other children served tasks. A spawn refusal stopped the worker at once.
  - A slot that is down takes no task, and the claim passes only the slots
    that are not down as the worker's process count. The worker starts a new
    child for that slot after 1 second, then 2, 4, up to 60 seconds, and
    logs one line per failed attempt with the slot, the cause and the next
    wait. The slot returns to service when a child starts.
  - When every slot is down, a failed start for a cause that can clear
    counts an attempt, so a worker that serves no task stops after three in
    a row. A failed start while another slot is in service starts the count
    again.
    A worker with 1 process has no other slot, so each of its failed starts
    counts.
  - At the first start, the worker starts degraded when at least one child
    is ready and each other slot is down. When no child starts, it exits
    non-zero.
  - The error of a worker that stops names the cause and the error text of
    the last attempt.
- **Breaking: a result wait inside a task is refused at once.** In a worker
  child, `TaskHandle.get()` and `get_async()` on a sent task,
  `app.get_result()` and `get_result_async()`, and `WorkflowHandle.get()` and
  `get_async()` return `RetrievalCode.WAIT_INSIDE_TASK`. The raw result reads
  `app.get_raw_result()`, `broker.get_raw_result_record()` and their `*_async`
  forms return `Err(BrokerWaitInsideTask)`. The refusal is the first check of
  each call, before the `timeout_ms` and `ASYNC_CONTEXT` checks, and nothing
  waits. This covers the threads that a task starts and the
  `on_child_process_start` hooks. Before, such a wait kept its child: when
  enough tasks waited for other tasks, no child was free for those tasks, and
  nothing moved until timeouts ended the waits. `send()`, starting a
  workflow, `TaskHandle.info()` and `workflow_ctx.result_for()` still work.
  Compose the steps as a workflow; the result-handling page lists the forms.
- **An exhaustive `match` on `RetrievalCode` needs a `WAIT_INSIDE_TASK`
  case, and one on `BrokerOperationError` needs a `BrokerWaitInsideTask`
  case.** `BrokerErrorCode` has the new member `WAIT_INSIDE_TASK`. The
  `RetrievalCode` string is reserved: an `exception_mapper` or
  `default_unhandled_error_code` with that value fails `horsies check` with
  `HRS-212`.
- **Breaking: a child workflow has at most depth 32.** A top-level workflow
  has depth 0, and a child workflow has the depth of its parent plus 1. A
  `SubWorkflowNode` whose child would have depth 33 does not start its child:
  the node goes `FAILED` with the new
  `OperationalErrorCode.SUBWORKFLOW_DEPTH_LIMIT_REACHED`, and the `on_error`
  policy of its workflow applies. Before, nesting had no limit at run time,
  and a definition that included itself as a root node nested in one
  transaction until Python's recursion limit.
- **Breaking: a `WorkflowSpec` holds at most 10,000 nodes.** A spec with more
  nodes raises `HRS-038` (`WORKFLOW_TOO_MANY_NODES`) when it is built. In
  `build_with()`, that raise fails the `SubWorkflowNode` with
  `WORKFLOW_ENQUEUE_FAILED`. Split more nodes into `SubWorkflowNode`s: each
  child workflow has its own limit.
- **`horsies check` reports two nesting errors.** `HRS-036`
  (`WORKFLOW_SUBWORKFLOW_DEPTH_LIMIT`): a nesting would start a child deeper
  than 32, and no `SubWorkflowNode` on its path has `waits_for`. `HRS-037`
  (`WORKFLOW_SUBWORKFLOW_SELF_NESTING`): a definition includes itself with the
  same kwargs, and no `SubWorkflowNode` from one level to the next has
  `waits_for`, so the nesting never ends once it starts. Before, the check
  stopped at both with no finding. Through a node with `waits_for`, the results
  of its dependencies decide the depth, so the check does not report the
  nesting, and the engine applies the limit at run time.
- **An exhaustive `match` on `OperationalErrorCode` needs
  `SUBWORKFLOW_DEPTH_LIMIT_REACHED`, `TASK_BLOCKED_LOOP` and
  `NEIGHBOUR_BLOCKED_LOOP` cases.** The code strings are now reserved: an
  `exception_mapper` or `default_unhandled_error_code` with one of these values
  fails `horsies check` with `HRS-212`. A process of an earlier version cannot
  decode an error stored with one of these codes.
- **The worker process writes the runner heartbeats of its RUNNING tasks.**
  One thread of the worker, not on its event loop, writes one statement per
  `runner_heartbeat_interval_ms` for the tasks that its children hold. A row
  gets a beat only while it is `RUNNING`, owned by this worker at the claim
  generation of the dispatch, and without the finalizing mark, and only while
  its child process runs. So the beats of a task end when the worker sends
  its child a kill, when the child exits, when the child marks its result
  finalizing, and when the worker reads the result. The child writes only the
  first beat, in the transaction that sets the row `RUNNING`, and runs no
  heartbeat thread. A child now uses one connection of its pool at a time,
  and the worker process uses one more connection, for the heartbeats. A
  timed-out task's beats end with the kill at its deadline; the child no
  longer stops them one interval after `timeout_ms`.
- **A worker that cannot write runner heartbeats stops, when its reaper
  fails stale RUNNING rows.** With `auto_fail_stale_running=True` (the
  default), when the heartbeat thread dies, or no heartbeat lands for half of
  `running_stale_threshold_ms`, the worker logs the cause at critical level,
  kills every child that holds a task, stops, and exits with code 1. It exits
  with code 77 if it has not stopped 120 s later. A failed write is tried
  again within that half. The half counts from when the last heartbeat
  landed. After a heartbeat whose write took almost the whole half, the
  worker stops 0.5 s before `running_stale_threshold_ms` has passed from the
  start of that write, because the reaper may count from there. Before, the reaper failed such tasks with
  `WORKER_CRASHED` while they still ran, and a retry could run next to them.
  A killed task takes the child crash path, or stale-task recovery when the
  database cannot be reached. With `auto_fail_stale_running=False`, or no
  recovery config, no reaper fails a RUNNING row, so the worker logs failed
  writes, at most once per 60 s, and keeps running.
- **Breaking: worker settings move from `horsies worker` flags into named
  worker profiles.** `AppConfig.worker_profiles` maps a name to a
  `WorkerProfile`, and `horsies worker <app> --profile <name>` is required.
  There is no default profile: a missing or unknown name exits 1 before the
  app check and before any child starts, and the message lists the defined
  names. A profile holds `isolated=IsolatedChildren(count, recycle=
  IsolatedRecycle(after, above))`, `claim=ClaimLimits(per_queue_per_pass,
  claimed_per_worker)`, `drain_timeout` (a `timedelta`) and `preload`
  (`ChildPreload`). A limit is `TaskLimit(tasks=N)` or `NoTaskLimit()`, and
  `MemoryLimit(mb=N)` or `NoMemoryLimit()`, in place of `0` and `None`. The
  number of children is the sum of the per-mode counts. `AppConfig`
  validation checks every profile and names the profile and the field path
  (`HRS-218`, `CONFIG_INVALID_WORKER_PROFILE`): a name that `--profile`
  cannot carry, a profile with no children, and a claim limit above the
  capacity of the worker (children plus `prefetch_buffer`), which before had
  no effect. The bounds of the old flags still apply; new upper bounds are
  1024 children, 2,147,483,647 tasks, 16,777,216 MB and a drain timeout of
  24 hours. Migrating to 0.7.0 has the table from each flag to its field.
- **Breaking: the enqueue fingerprint of a scheduled run covers the task's
  options.** A slot keeps its task id, but its `enqueue_sha` changes for
  every schedule. This includes a task that declares no options, because its
  stored options text is not null. A slot that a scheduler before this
  release enqueued, and did not record because it stopped before it saved the
  schedule state, gets `PAYLOAD_MISMATCH` when this release fires it.
  - A slot whose task id already holds a different command counts as fired.
    The scheduler logs one warning, records the run with that task id, and
    moves to the next slot. In catch-up, the next due slots are enqueued in
    the same tick. Before, the scheduler logged the slot as a permanent
    enqueue failure, did not record a run, and stopped the catch-up of that
    tick at the slot. The same applies when a change to the schedule's kwargs
    or to the task's options meets a slot that is already enqueued.
  - The task of such a slot keeps the row that the earlier scheduler wrote:
    it runs with no timeout, no retries, and as `ISOLATED`. Later slots carry
    the task's options.
- **Breaking: with `auto_fail_stale_running=True`,
  `RecoveryConfig.running_stale_threshold_ms` is at least
  `2 × (runner_heartbeat_interval_ms + 2,000 ms)`.** The worker stops when no
  runner heartbeat lands for half of the threshold. Heartbeats land one
  interval apart, plus the time the next one takes to land, so that half must
  hold one interval plus 2 s. A smaller value raises `ConfigurationError`
  with `HRS-204` (`CONFIG_INVALID_RECOVERY`); the message names both fields
  and the smallest valid value. Before, the bound was
  `2 × runner_heartbeat_interval_ms`. At that bound the half was one interval,
  and the worker stopped and killed its tasks while every heartbeat landed.
  With `auto_fail_stale_running=False`, the bound stays
  `2 × runner_heartbeat_interval_ms`.
- **Breaking: `RecoveryConfig.worker_state_snapshot_interval_ms` is at most
  60,000 ms.** A worker is live while its latest snapshot is at most
  `WORKER_STATE_LIVE_WINDOW_S` (120) seconds old. The cap is half of that
  window, so a running worker stays live when a snapshot write is late by up
  to half the window. A larger value raises `ConfigurationError` with
  `HRS-204` (`CONFIG_INVALID_RECOVERY`); the message names the value, the cap
  and the window. Before, the bound was
  300,000 ms, and a value above it raised a pydantic `ValidationError`. An
  interval above 120,000 ms made a live worker read as not live between its
  snapshots: the fleet check reported its streams as unserved, and the web UI
  marked it stale.
- **horsies requires psycopg 3.3.7 or later.** The floor of `psycopg`, and
  of `psycopg-binary` and `psycopg-c` (the `pg-binary` and `pg-c` extras), is
  3.3.7, up from 3.3.2. When a running query is interrupted by a cancelled
  asyncio task, `KeyboardInterrupt` or `SystemExit`, psycopg 3.3.6 and later
  wait at most 10 s: up to 5 s to send the cancel request and up to 5 s for
  the query to end. Then they close the connection. Before 3.3.6, psycopg
  waited for the query to end with no limit. 3.3.7 also sends the cancel
  request when the cancel connection is not ready at once; 3.3.6 skipped the
  request in that case. The 5 s limit on the cancel request needs
  libpq 17 or later; with an older libpq, psycopg sends the cancel with a
  blocking call that has no limit. `psycopg-binary` bundles its own libpq.

### Removed

- **`ErrorCode.TASK_ASYNC_FUNCTION_NOT_SUPPORTED` (`HRS-106`).** No code
  raises it, because `@app.task()` accepts an `async def` function. The
  number is retired and is not used again. Remove the member from each
  `match` on `ErrorCode`.
- **The `horsies worker` flags `--processes`, `--max-claim-batch`,
  `--max-claim-per-worker`, `--max-tasks-per-child`,
  `--max-memory-per-child-mb`, `--drain-timeout` and `--child-preload`.**
  Each one exits 2 with a message that names the profile field that
  replaces it. `--loglevel` and the app locator stay.
- **`PostgresConfig.worker_child_pool_min_size`, `worker_child_pool_max_size`
  and `worker_child_pool_check`.** The `pool` of each child kind in a worker
  profile replaces them. A config that still sets one fails when it is built
  with `HRS-213` (`CONFIG_INVALID_BROKER_POOL`), and the help names the
  replacement, for example `IsolatedChildren(pool=IsolatedPool(min_size=N))`.
  Every such field is reported at once.
- **`PostgresConfig.worker_pool_size`, `worker_max_overflow` and
  `worker_runtime_config()`.** `WorkerProfile.pool` replaces them for the
  worker process, and the `task_send_pool` of each child kind for task code
  that sends in a child. A config that still sets one, also to `None`,
  fails when it is built with `HRS-213` (`CONFIG_INVALID_BROKER_POOL`), and
  the help names `WorkerProfile(pool=ParentPool(max_size=PoolSize(connections=N)))`.
  These fields and the removed child pool fields are reported at once.

### Fixed

- **A child that starts a task of a paused workflow no longer deadlocks
  with a cancel of that workflow.** At the start, the child ran its expiry
  check and the abandon of the task in one transaction: it held the task's
  advisory lock and row lock while it asked for the workflow row. A cancel
  of the workflow and the expiry of paused workflows lock the workflow row
  first and then the task rows, so Postgres aborted one of the two. The
  expiry check now runs alone, and the abandon locks the workflow row
  before the task locks.

- **The claim's in-flight count marks the dead entries of the status index
  (schema v61).** `horsies_claim` counted the in-flight rows with
  `status = 'RUNNING' OR (status = 'CLAIMED' AND <valid lease>)`, which
  Postgres runs as a bitmap scan. A bitmap scan does not mark dead index
  entries, so each claim read the heap for every task that finished since
  the last vacuum: two dead entries per task. The count now runs in
  `horsies_claim_in_flight`, with one IN list on `status` and bitmap and
  sequential scans off. It is a plain scan of `ix_horsies_tasks_status`,
  which marks the dead entries that it passes. Same rows and counts. With 8
  isolated children and 20,000 no-op tasks: 867-902 pages per count before,
  21 after.

- **A history probe uses the task id index of a new leaf.** The duplicate
  guard of every terminal move (`horsies_task_history_duplicate_staged`) and
  the four history readers kept the plan of each leaf probe. On a new leaf
  that statistics showed as empty, that plan was a sequential scan, kept
  until an ANALYZE of the leaf, so each probe read the whole leaf. The five
  generated functions run with `enable_seqscan = off`; every probe has an
  index.

- **`horsies[pg-binary]` and `horsies[pg-c]` install the C build of the
  installed psycopg version.** The extras asked for `psycopg-binary` or
  `psycopg-c` 3.3.7 or later, with no tie to the version of `psycopg`. A
  resolver could pair psycopg 3.3.8 with psycopg-binary 3.3.9, and psycopg
  then fails at import. The extras ask for `psycopg[binary]` and `psycopg[c]`,
  which pin the C build to the psycopg version.

- **The live web UI sees a task finish (schema v59).** A terminal move
  deletes the live row, so no status change sent `horsies_task_status`, and in
  live mode a finished task stayed RUNNING on screen until another task
  changed. The single move and each batch move send the event with the task
  id, in the transaction that already sends `task_done`.

- **A finalize no longer deadlocks with stale recovery or a cancel of the
  same task.** Every move function takes the task advisory lock before the
  row lock. The locked read of a workflow task's success, the failure paths,
  the reaper's stale recovery and the monitoring cancel took the row lock
  first and called a move function later, so two of them on the same task
  could deadlock (SQLSTATE 40P01), and Postgres aborted one. All of them now
  take the advisory lock first: the success of a workflow task calls
  `horsies_finish_workflow_success`, the failure paths call
  `horsies_finish_failed_attempt`, and stale recovery and the cancel take
  the advisory lock before their locked read.
- **The phase 2 that advances a workflow node deletes the node's outbox
  row.** The terminal move of a workflow task records the progression it
  owes in `horsies_workflow_phase2_pending`. Phase 2 advanced the node and
  left the row, so a later recovery pass consumed it as already applied. The
  statement that writes the node now deletes the row in the same
  transaction; a phase 2 that fails leaves it for the recovery pass.
- **A capacity wake that the server refuses in the phase 2 of a workflow
  task is a phase-2 error.** The wake ran in the transaction of the node
  write, and its error was dropped before the commit. A statement that fails
  on the server aborts the transaction, so the commit rolled the node write
  back without an error, and phase 2 returned as if it had committed. The
  error is now a phase-2 error with the usual retry classification.
- **A timed-out task's row moves only after its child has exited.** At the
  deadline the worker kills the child, waits up to 30 s for its exit, and
  only then writes `TASK_TIMEOUT`, the retry and the attempt row, or requeues
  a task whose code had not started. The workflow step that follows the
  failure runs after that write. Before, the worker wrote the row first and
  killed the child last: a retry was kept apart from the attempt that it
  replaced only by its retry delay of at least 1 s, and an `on_error` or
  `allow_failed_deps` successor could start while the timed-out child still
  ran. If the child does not exit within 30 s, the worker writes nothing and
  logs at critical level, and stale-task recovery takes the task. A timed-out
  task no longer also goes through crash recovery, which replayed its
  workflow step and logged a finalize error. When the `TASK_TIMEOUT` write
  fails after the exit, the worker runs that write again up to 3 times, with
  growing waits; only then does crash recovery write the row, with
  `TASK_TIMEOUT` as the code that the retry policy reads. A result that the
  child sent after the deadline is never written.
- **Crash recovery moves a lost child's row only after it saw the child
  exit.** When the worker kills a child and does not see it exit within
  30 s (the socket to the child was lost, the child sent a bad frame, or the
  slot was cleared at a stop or after a defect), it writes nothing and logs
  the task id and pid at critical level. Stale-task recovery then takes the
  task. With stale RUNNING recovery off (no `RecoveryConfig`, or
  `auto_fail_stale_running=False`), nothing else would move the row, so the
  worker waits for the exit and writes the row once it sees it, for a timed
  out task and for a lost child alike; a stop of the worker ends that wait.
  Before, the worker wrote `WORKER_CRASHED` or scheduled a retry at once, so
  the retry could run next to a child that was still alive.
- **A child that the worker killed takes no next task.** A kill can land
  after the child's result arrived and before the worker read it. The worker
  then gave the next queued task to the dying child, and that task was lost
  and requeued. Now the worker starts a new child for it.
- **The cycle check of a `WorkflowSpec` takes time linear in its nodes and
  dependencies.** It scanned every node for each node that it removed. On an
  Apple M2 with Python 3.13, a spec of 10,000 nodes took about 7.5 s to build,
  and now takes 0.23 s. The findings do not change.
- **A task that holds the GIL is no longer failed as stale while it runs.**
  C code that held the GIL in a child stopped the child's heartbeat thread,
  so after `running_stale_threshold_ms` the reaper failed the task with
  `WORKER_CRASHED`, and a retry could run next to it. CPU-bound tasks need no
  extra margin in the stale thresholds.
- **A scheduled run carries the options of its task.** The scheduler
  enqueued each slot with no task options, so the run had no timeout, no
  retries (`max_retries` 0), and ran as `ISOLATED`, whatever `timeout_ms`,
  `retry_policy`, `execution` and `cancel_grace_ms` the task declared. A
  scheduled run now stores the options text that a plain `.send()` of the
  task stores, and the worker applies these options. The scheduler takes
  that text once at start, so every slot of a schedule sends the same text.

## 0.6.1 — 2026-11-08

0.6.1 identifies a retention class by its period and makes the windowed
monitoring reads take a bounded window type. The schema does not change.

### Changed

- **Breaking: a retention class is identified by its period.** The class
  key is `standard_<days>d`, so a key always means one duration, and two
  processes cannot disagree about it. Queues mapped to one period share one
  class: one parent, one daily partition for each retained day, and their
  indexes, where each mapped queue had its own set. The default class keeps
  its key, `standard_30d`.
  - `queue_retention` keeps `dict[str, timedelta | None]`. A period is whole
    days from 1 to 1825; a fractional day, zero, or more than 1825 days is
    refused at load. Any configured queue name can be mapped: the queue name
    is no longer part of the class key, so the 18-character key limit and
    the identifier rule do not apply to it.
  - `retention_classes` and `RetentionClassConfig` are removed, and a config
    that sets `retention_classes` is refused at load. List the finite
    periods that sends choose explicitly in `RetentionConfig.retention_periods`.
  - `with_options(retention=...)` replaces `with_options(retention_class_key=...)`:
    a whole-day `timedelta` that this process registers, or `None` for
    forever. Any other value, such as a class key string, returns
    `VALIDATION_FAILED` at the send call.
  - `RerunEnqueuePolicy` takes `retention: timedelta | None` in place of
    `retention_class_key`.
  - `PostgresBroker.enqueue` and `enqueue_async` take
    `retention_class_key: RetentionClassKey | None`; a key comes from
    `horsies.core.history.periods.period_class_key`, so a raw string is a
    type error.
- A broker refuses to initialize when the key of one of its periods is
  registered with another duration. Only a class declared by name before
  0.6.1 can hold such a key, for example `standard_14d` declared with 7
  days. The error names the key and both durations, and it is not
  retryable.
- **Breaking: the windowed monitoring reads take a `MonitoringWindow`.**
  `list_tasks`, `task_stats`, `task_facets` and `task_breakdown` take
  `window: MonitoringWindow`, not `HistoryWindow`. Only
  `resolve_monitoring_window(since=..., until=...)` builds one, and it
  returns `MonitoringWindow | WindowRefused`. So a window longer than
  `MONITORING_WINDOW_MAX` (30 days) cannot reach a read, which a directly
  built `HistoryWindow` could. A direct `MonitoringWindow` with other bounds
  raises `AssertionError`.
- `horsies.monitoring` exports `MonitoringWindow`, `WindowRefused`,
  `resolve_monitoring_window`, `MONITORING_WINDOW_DEFAULT` and
  `MONITORING_WINDOW_MAX`.

### Fixed

- The `horsies.monitoring` module docstring example passed `offset=` and
  `limit=` to `list_tasks`, which takes `page: TaskPage`, and imported
  `HistoryWindow` from an internal module. The docs check now type-checks
  the python blocks of module docstrings too.

### Upgrade notes

- Replace `retention_classes=(RetentionClassConfig(key=..., duration=d),)`
  with `retention_periods=(d,)`, and `with_options(retention_class_key='<key>')`
  with `with_options(retention=d)`. `with_options(retention_class_key=None)`
  becomes `with_options(retention=None)`.
- Make each period whole days. Sub-day periods such as
  `timedelta(hours=36)` are refused.
- Classes from earlier versions stay registered: `q_<queue>_<duration>` and
  named declarations. Their rows are deleted on their own durations, and new
  sends never stamp them. Remove nothing from the database. A class that no
  send stamps keeps about (days + 4) empty daily partitions.
- A keyed send whose first attempt ran on 0.6.0, resent after the upgrade on
  a mapped queue or with an explicit 0.6.0 class key, is refused as a
  payload mismatch for the rest of its reservation window: the stamped class
  is part of the stored request fingerprint.
- A rerun can no longer target a class from an earlier version (`q_*` or a
  declared name): `RerunEnqueuePolicy` takes a period.
- The schema does not change.
- Upgrade the workers before the processes that only send. A 0.6.1 send on
  a mapped queue stamps a `standard_<days>d` class, and a 0.6.0 worker does
  not register that class. Until a 0.6.1 worker registers it, such a row
  finds no history partition when the task finishes.

## 0.6.0 — 2026-11-03

0.6.0 moves task execution to child processes that the worker owns, closes the
error types of the public API, and makes the JSON boundary strict. Read the
[0.6.0 migration page](https://suleymanozkeskin.github.io/horsies/migrations/migration-to-0-6-0/)
before you upgrade.

- **Stop rule:** stop every process, upgrade all of them, then start. There is
  no rolling upgrade from 0.5.x to 0.6.0.
- **Schema v52:** one new empty table, `horsies_workflow_recovery_failures`.
- **Worker-owned children:** each slot has one child process and one socket.
  `ProcessPoolExecutor`, `multiprocessing` and pickle are gone from the task
  path, and a timeout or a crash in one child touches no other task.
- **Closed error unions:** `TaskSendError`, `BrokerOperationError`,
  `WorkflowStartError`, `HandleOperationError`, `MonitoringQueryError` and
  `TaskActionError` are unions of frozen variants. Match on the variant.
- **Workflow recovery limit:** a workflow whose recovery raises a persistent
  error in `workflow_recovery_failure_limit` reaper passes fails with
  `WORKFLOW_RECOVERY_LIMIT_REACHED`.
- **Strict type contract:** a wrong value is refused at every boundary, not
  converted. `.send()`, schedules, workflow definitions and task results prove
  that a reader gets a value back before it is stored. `@app.task` refuses each
  shape that cannot cross the wire, and `build_with` follows the same rules. A
  bad `TaskError.data` no longer costs a task its error code.
- **Strict JSON boundary:** every JSON parse goes through `codec/json_io.py`.
  `loads_json` refuses nesting deeper than 300 levels, a number outside the
  finite binary64 range and a lone UTF-16 surrogate.

### Upgrade notes

#### Stop every process before the upgrade

- **Stop every process, upgrade all of them, then start.** There is no rolling
  upgrade from 0.5.x to 0.6.0. Each version stores errors that the other
  cannot decode: a 0.5.5 process gets `Unknown built-in task code` for a
  result that 0.6.0 stores with `WORKFLOW_OUTPUT_SKIPPED` or
  `WORKFLOW_RECOVERY_LIMIT_REACHED`, and 0.6.0 cannot decode an error that a
  0.5.5 process stores without a code. A 0.5.5 broker checks the schema
  version once, at its first use, so a 0.5.5 process that is already running
  does not stop on a v52 database.

#### Strict type contract

- **Values are strict at every boundary.** A conversion is refused: `"7"`,
  `7.0` or `True` for an `int`, `"yes"` for a `bool`, an epoch number or a str
  for a `datetime`, a str for an `Enum`, `UUID` or `Decimal`, a set for a list.
  A stored value is read through its JSON text in strict mode, so a datetime
  still reads from its string. A model with `ConfigDict(strict=True)` now
  round-trips.
- **A value is proved before it is stored.** `.send()`, schedules, workflow
  definitions and task results decode what they encoded. A mutated instance,
  `model_construct` or a dataclass with a wrong field no longer fails in the
  worker with `WORKER_SERIALIZATION_ERROR`: `.send()` returns
  `TaskSendValidationFailed` with nothing stored. A task result gets one more
  decode in the child, in proportion to its size.
- **Data is not lost with no error.** An unknown key is refused at any depth at
  send, and a subclass with fields that the declared type lacks is refused. An
  unknown key on read stays ignored, so old rows stay readable after a model
  change. The Deploying Code Changes page has a recipe for each model change.
- **A workflow start stores what the spec proved.** A list or a dict in a
  `JsonValue` kwarg of a node failed at start with
  `non-JSON-native value: tuple`. A start no longer encodes.
- **A node binds to named, typed parameters.** Each key of `kwargs` and `args_from`
  binds to one named, typed parameter of the target. `*args` and `**params` take
  nothing from a node, in any form: `args_from` into `**params` skipped the wiring
  check, and the child got a value with no declared type. A key that does not bind
  is refused when the spec is built. For an open set of values, declare
  `params: dict[str, JsonValue]`.
- **`.send()` refuses a call that cannot run.** A missing required argument, and
  a task that requires a parameter only a workflow can fill.
- **`@app.task` refuses each shape that cannot cross the wire.**
  `Field(exclude=True)`, `exclude_if`, `extra='allow'`, `PlainValidator`,
  `WrapValidator`, `SkipValidation`, a schema hook, `Json[T]`, `Literal` with a
  plain `Enum`, a key that the read does not accept, a nested `TaskResult`, a
  generator function, and a dataclass with `revalidate_instances`. Each spelling
  gets the same answer. A dataclass field with a leading underscore is checked.
- **Defaults hold their declared type.** A parameter or a field default is checked
  at definition, with no user code. An omitted parameter is validated before the
  task body runs, so the function gets its declared type. A list or a dict default
  is a fresh copy for each run.
- **`Annotated` holds on a return type.** A constraint or a discriminator was
  dropped. A stored value outside a constraint now reads as
  `RESULT_DESERIALIZATION_ERROR`.
- **A receiver of `args_from` gets the type that it declares,** in a worker and
  in `build_with`. A constraint or a validator on the receiver now runs.
- **Workflow wiring.** `Annotated` is ignored at every depth when types are
  compared. `bool` wired to `int` is refused. `WorkflowDefinition[Any]` cannot feed
  `args_from` or be an output.
- **`build_with` follows the task rules** for each `SubWorkflowNode` target, because
  its kwargs cross the wire. Hints that do not resolve are refused and no longer
  fall back to `JsonValue`.
- **A wrong return is `RETURN_TYPE_MISMATCH`.** `return 5` and `return None` no
  longer take the exception path, so `exception_mapper` and
  `default_unhandled_error_code` do not apply. This replaces the earlier meaning of
  `TASK_EXCEPTION` for a returned `None`: that code now means an exception outside
  the task body. A policy with `auto_retry_for=['TASK_EXCEPTION']` no longer retries
  a forgotten `return`.
- **`JsonInput` is what a JSON position accepts.** `JsonValue` stays what a reader
  gets: an exact `list` or `dict`. A `list[str]` fits `JsonInput`, and a tuple does
  not. At run time `JsonInput` is `JsonValue`. `JsonList` and `JsonDict` are the
  protocols behind it. All three are exported from `horsies`.
- **An error keeps its code.** `TaskError.data` takes `JsonInput` and gives
  `JsonValue`. A value that
  cannot cross becomes `{'data_refused': <cause>}`, and a lone surrogate in the text
  is escaped. The code stays, so `auto_retry_for` and routing still match. A
  `SubWorkflowError` keeps its class. A `TaskError` subclass with extra fields comes
  back as a plain `TaskError`.
- **`MAX_TYPED_JSON_DEPTH` is 200,** the deepest value under a declared type.
  `MAX_JSON_DEPTH` stays 300.

#### Worker process model

- **Workers run tasks in children that they own, one process and one socket
  per slot.** `ProcessPoolExecutor`, `multiprocessing`, and pickle are gone
  from the task path. On Linux a preload parent forks each child. Other
  platforms start each child with `exec`:
  - `--child-preload` selects what the preload parent imports: `library` (the
    default), `app`, or `none`. `WorkerConfig.child_preload` is the same
    setting. It takes a `ChildPreload` from `horsies.core.worker.config`.
  - With `app`, the worker refuses to start if the import leaves a Python
    thread or a socket. Off Linux, `app` logs a warning and uses `exec`.
  - A Linux host that cannot run the preload parent logs a warning and uses
    `exec`: a kernel below 5.3, or a blocked `prctl`. A Python build with no
    `os.pidfd_open` keeps preload, because the worker calls the syscall.
  - Horsies' libraries load before your app. A setting that a library reads at
    import, such as `PSYCOPG_IMPL`, must be in the process environment, not in
    a `.env` file that your app loads. A monkeypatch that must run before
    those imports, such as gevent, arrives too late; use
    `--child-preload=none`.
  - A recycled child keeps the library code that the preload parent imported,
    and with `--child-preload=app` it also keeps your app code. New code from
    an in-place upgrade needs a worker restart.
  - `max_tasks_per_child=0` no longer forks from a parent that imported your
    app. Each child imports the app; use `--child-preload=app` to share that
    import.
  - A forked child shows the preload parent's command line in `ps`, so a
    monitor that counts `multiprocessing-fork` processes needs a change.
  - `children_memory_mb` counts shared pages once per child, so it reads above
    real use. Read the container or cgroup total.
  - `multiprocessing.parent_process()` returns `None` in a child, and
    `multiprocessing.current_process().name` is `horsies-child-<slot>`.
  - An app locator of `__main__:app` is refused at worker start. A child does
    not run your script as `__main__`.
  - A child no longer imports `__main__` again as `__mp_main__`.
- **`timeout_ms` starts when a child takes the task.** Before, the clock
  started at dispatch, so time spent waiting for a free child counted. (#412)
- **A row waiting for a child returns to `PENDING` at worker stop.** Before, it
  waited for its claim lease to end.
- **`max_tasks_per_child` accepts `1`.** The floor was 2.
- **`max_memory_per_child_mb` no longer depends on the CPython version.** The
  CPython 3.13 gate is gone with `horsies.core.worker.mem_pool`.
- **`ExecutorRestartFailedError` is renamed `ChildStartFailedError`.** There
  is no alias. `WarmupIncompleteError` and `MemoryRecycleUnsupportedError` are
  removed; the worker no longer raises them.

#### Definitions, config and tooling

- **Each startup error names a fix.** Twenty refusals had no `help_text`, and
  now each has one: an empty `WorkflowSpec`, a blank `node_id`, the four
  `join` and `min_success` refusals, the `WorkflowDefinition` class checks,
  a repeated `definition_key`, a cached spec from `build_with()`, a kwarg that
  does not read back or that loses a field, `node.key()` with no `node_id`, a
  failed broker start, and a refused signature. A test walks the source, so a
  new error site with no `help_text` or no code fails.
- **Three startup errors now have a code.** `node.key()` with no `node_id`
  raises `HRS-003` (`WORKFLOW_INVALID_NODE_ID`). `build_with()` that returns a
  spec it did not build in this call raises `HRS-029`
  (`WORKFLOW_CHECK_BUILDER_EXCEPTION`). Their `code` was `None`.
- **A refused signature reports its parts.** `TaskDefinitionError` for a
  refused `@app.task` signature holds the banned type in `message`, the reason
  in `notes`, and the fix with the docs link in `help_text`. A refused
  `build_with` reports the same parts. `str()` of a
  `SignatureValidationError` does not change, and its new `detail` attribute
  (`SignatureRefusal`) holds the parts. Its constructor now takes a
  `SignatureRefusal`, not a string.
- **Breaking: `CustomQueueConfig` refuses a queue name that is empty, has
  whitespace at the start or the end, or is longer than 100 characters (the
  length of the database `queue_name` column).** The config raises
  `ConfigurationError` (`HRS-200`) when it is built. Only configs that were
  already unusable change: a task could not target such a queue, or the
  database refused the name.
- **Breaking: `@app.task()` refuses an `async def` task function with
  `HRS-106` (`ErrorCode.TASK_ASYNC_FUNCTION_NOT_SUPPORTED`, a new member).**
  Define task functions with `def`. Before, such a task registered and failed
  on every run. Registration refuses an `async def` function, also one that
  yields. The check runs before the return-type checks, so an `async def`
  without a return annotation gets `HRS-106`, not `HRS-100`. `horsies check`
  reports it.
- **Breaking: every config model refuses unknown keys.** `AppConfig`, its
  nested configs, `ScheduleConfig` and the schedule patterns raise
  `ValidationError` with the type `extra_forbidden` for a key that is not a
  field. Before, the key was dropped with no error. Remove or correct the key.
  The models that set `extra='forbid'` are `AppConfig`, `PostgresConfig`,
  `RecoveryConfig`, `PayloadPolicy`, `CustomQueueConfig`,
  `RetentionClassConfig`, `RetentionConfig`, `WorkerResilienceConfig`,
  `ScheduleConfig`, and the schedule pattern models (`IntervalSchedule`,
  `HourlySchedule`, `DailySchedule`, `WeeklySchedule`, `MonthlySchedule`,
  `CronSchedule` and its field and day models). `TaskSchedule` already refused
  unknown keys.
- **Breaking: a `WorkflowDefinition` sets its options with
  `config = WorkflowDefinitionConfig(...)`, not a nested `class Meta`.**
  `WorkflowDefinitionConfig` is a new export, and
  `ErrorCode.WORKFLOW_INVALID_DEFINITION_CONFIG` (`HRS-033`) is a new member.
  A class that defines `Meta`, or sets `config` to a value of another type,
  raises `WorkflowValidationError` with `HRS-033` when the class is created. A
  nested class body cannot name the nodes of the enclosing class, so the
  documented `class Meta: output = save` raised `NameError`, and working code
  set `Meta.output` after the class. Before:

  ```python
  class Pipeline(WorkflowDefinition[SaveResult]):
      name = 'pipeline'
      definition_key = 'myapp.pipeline.v1'
      save = TaskNode(fn=save_result)

      class Meta:
          output = None
          on_error = OnError.FAIL

  Pipeline.Meta.output = Pipeline.save
  ```

  After:

  ```python
  class Pipeline(WorkflowDefinition[SaveResult]):
      name = 'pipeline'
      definition_key = 'myapp.pipeline.v1'
      save = TaskNode(fn=save_result)

      config = WorkflowDefinitionConfig(output=save, on_error=OnError.FAIL)
  ```

  `WorkflowDefinitionConfig(output=None, on_error=OnError.FAIL, success_policy=None)`
  is frozen and generic in the output type. `WorkflowDefinition.config`
  defaults to `WorkflowDefinitionConfig()`; a subclass without its own
  `config` uses the parent's. The check runs for every workflow class when it
  is defined, whether or not `build()` runs, and refuses any attribute named
  `Meta`, also one from a base class. The `HRS-025` messages name
  `config.output`. The run-time `WorkflowMeta` that a task receives as
  `workflow_meta` does not change.
- **Breaking: `@app.task('')` raises `TaskDefinitionError` with
  `TASK_INVALID_OPTIONS` (`HRS-102`).** Before, the task registered: a send
  returned `ENQUEUE_FAILED` with `retryable=False`, and a workflow start
  with the task as a root returned `VALIDATION_FAILED`.
- **Breaking: the environment variable `TASKLIB_SUPPRESS_SENDS` is renamed
  to `HORSIES_SUPPRESS_SENDS`.** The old name has no effect. Set
  `HORSIES_SUPPRESS_SENDS=1` where the old variable was set. Without it,
  a send or schedule is no longer a no-op, and it connects to the broker
  database. The send error messages and the `TaskSendErrorCode`
  documentation use the new name.
- **Breaking: the agent skill files moved into one skill folder.** The
  five files `SKILL.md`, `tasks.md`, `workflows.md`, `configs.md` and
  `monitoring.md` are now in `horsies/.agents/skills/horsies/`, not in
  `horsies/.agents/skills/`. Only `SKILL.md` has frontmatter (`name:
  horsies`); the four reference files have none. Copy or link the new
  folder, and remove the old paths from any agent tool setup.
- **Breaking: `horsies get-docs` downloads the docs of the release tag
  `v{installed version}`, not the `main` branch.** A development version
  (for example `0.5.6.dev0` or `0.5.5+local`) has no tag, and the command
  exits with code 1. Pass `--ref main` to download the `main` branch docs.
- **Breaking: `timeout_ms` has an upper bound.** `TaskOptions.timeout_ms`
  takes 1000 to `MAX_TASK_TIMEOUT_MS` (4,294,967,295 ms, about 49.7 days), the
  limit of the Rust port's `u32` field. `@app.task` refuses a larger value with
  `HRS-102` (`TASK_INVALID_OPTIONS`). Before, no upper bound applied, and above
  about 1.8e308 ms the worker raised `OverflowError` in the parent's wait and
  in the child's heartbeat thread. A queued row whose stored timeout is not an
  int from 1000 to that bound, or whose stored options do not parse, fails with
  `WORKER_SERIALIZATION_ERROR` when a worker claims it. The child sets the row
  `RUNNING` and fails it before it resolves the task, so no user code runs. A
  value outside the bounds retries if `WORKER_SERIALIZATION_ERROR` is in
  `auto_retry_for`, and each retry fails the same way. Options that do not
  parse do not retry, because the retry policy is in them. Before, such a row
  ran with no timeout.

#### Send, enqueue and broker errors

- **Breaking: `TaskSendError` is a union of nine frozen variants, one per
  `TaskSendErrorCode` member.** Code that reads `err.task_id`,
  `err.payload`, `err.retryable` or `err.exception` on a send error must
  match on the variant first; pyright reports each site.
  `TaskSendError(code=..., ...)` in tests becomes a variant constructor.
  `isinstance(err, TaskSendError)` is not valid on a type alias; match on
  the variants.
  - The variants: `TaskSendSuppressed(message)`,
    `TaskSendAsyncContext(task_id, payload, message)`,
    `TaskSendValidationFailed(message, exception)`,
    `TaskSendEnqueueFailed(task_id, payload, message, retryable, exception)`,
    `TaskSendPayloadMismatch(task_id, payload, message)`,
    `TaskSendPayloadTooLarge(message, size_bytes, limit_bytes)`,
    `TaskSendIdempotencyKeyConflict(task_id, payload, message, owner_task_id)`,
    `TaskSendEventLoopLimit(message)` and
    `TaskSendLoopRunnerFailed(task_id, payload, message, exception)`.
    `err.code` is a class variable on each variant and keeps its
    `TaskSendErrorCode` value. Only `TaskSendEnqueueFailed` has `retryable`.
    `VALIDATION_FAILED` and `PAYLOAD_TOO_LARGE` errors carry no task id;
    `PAYLOAD_TOO_LARGE` carries the size and the limit as fields. The repr
    shows the class name and the other fields; `payload`, `message` and
    `exception` are not in it.
  - `exception` is `BaseException | NoCause` on `TaskSendValidationFailed` and
    `TaskSendEnqueueFailed`. `NoCause()` is the value when a check found the
    failure without a Python exception; before, it was `None`. Match on it
    before `raise ... from`, `exc_info=` or an error tracker call.
    `TaskSendLoopRunnerFailed.exception` is `BaseException`: always the
    `LoopRunnerError`.
  - The retry methods take a `TaskSendRetryable`
    (`TaskSendEnqueueFailed | TaskSendAsyncContext | TaskSendIdempotencyKeyConflict | TaskSendLoopRunnerFailed`).
    Another variant is a type error, and at run time it fails an assertion
    that names the variant. Before, the methods returned `VALIDATION_FAILED`
    for another code or for an error without a payload.
- **Breaking: `BrokerOperationError` is a union of frozen variants.** The nine
  operation codes from `SCHEMA_INIT_FAILED` to `LISTENER_SUBSCRIBE_FAILED`
  share `BrokerOperationFailed`, which keeps the code in its `code` field;
  every other code has a variant of its own. `BrokerOperationFailedCode`,
  exported from `horsies`, is the type of that `code` field. Every variant has
  `code`, `message` and `retryable`. Code that reads `err.exception` must
  match on the variant first, or call `broker_error_cause(err)`; pyright
  reports each site. `exception` is `BaseException` on `BrokerOperationFailed`
  and `BrokerLoopRunnerFailed`, and `BaseException | NoCause` on the other
  variants that have it. `BrokerOperationError(code=..., ...)` in tests
  becomes a variant constructor. `isinstance(err, BrokerOperationError)` is
  not valid on a type alias; match on the variants.
- **`PostgresBroker.ensure_schema_initialized()` returns
  `Result[None, BrokerOperationFailed | BrokerEventLoopLimit]`**, its only
  failures. The run-time behavior does not change. In a `match` on its
  error, an arm for another broker variant is dead; remove it. Strict
  pyright reports such an arm (`reportUnnecessaryComparison`) when it
  stands alone or in an OR pattern without parentheses, not inside a
  parenthesized OR pattern.
- **`PostgresBroker.enqueue_async()` returns
  `Result[str, BrokerEnqueueError]`, and `enqueue()` returns
  `Result[str, BrokerEnqueueError | BrokerSyncCallError]`**, their only
  failures. `BrokerEnqueueError` is
  `BrokerEnqueueFailed | BrokerPayloadMismatch | BrokerIdempotencyKeyConflict | BrokerInvalidTaskOptions | BrokerInvalidInput | BrokerEventLoopLimit`.
  `BrokerSyncCallError` is `BrokerAsyncContext | BrokerLoopRunnerFailed`. Both
  are new names, exported from `horsies` and `horsies.core.brokers`. The
  run-time behavior does not change. Code that assigns the result to
  `BrokerResult[str]` still type-checks. In a `match` on the error, an arm for
  `BrokerOperationFailed`, `BrokerNotAttached`, `BrokerNoTypeAvailable`,
  `BrokerInvalidJsonPayload` or `BrokerListenerDisabled` is dead; remove it.
  Strict pyright reports such an arm (`reportUnnecessaryComparison`) when it
  stands alone or in an OR pattern without parentheses, not inside a
  parenthesized OR pattern. A send or schedule whose broker returns one of
  these five variants (only a mock can) fails an assertion that names the
  variant. Before, it returned `ENQUEUE_FAILED`.
- **New broker codes `INVALID_INPUT` and `LISTENER_DISABLED`.** An
  exhaustive `match` on `BrokerErrorCode` needs a case for each. These
  failures move to them:
  - `INVALID_INPUT`: a non-positive `timeout_seconds` or `min_responses` of
    `ping_workers`, or a `target_worker_id` that is not a string (before:
    `WORKER_PING_FAILED`); a non-positive `limit` of
    `get_worker_state_history` (before: `MONITORING_QUERY_FAILED`); both
    `enqueued_at` and `enqueue_delay_seconds`, a future `sent_at` without
    either, or malformed args or kwargs JSON passed to `enqueue()` (before:
    `ENQUEUE_FAILED`).
  - `LISTENER_DISABLED`: `ping_workers` on a broker built with
    `assume_initialized=True` (before: `WORKER_PING_FAILED`).
- **Malformed `task_options` JSON passed to `enqueue()` returns
  `INVALID_TASK_OPTIONS`.** Before, it returned `ENQUEUE_FAILED`.
  `ENQUEUE_FAILED` now means that schema initialization failed, or that the
  enqueue write failed or could not be confirmed.
- **Breaking: `enqueue_async` refuses bad input before the database, with its
  own code, and a send or schedule that the broker refuses with
  `INVALID_INPUT` or `INVALID_TASK_OPTIONS` returns
  `TaskSendValidationFailed`.** A refused input used to fall into the
  `except Exception` of the write, so a direct call got `ENQUEUE_FAILED`,
  whose contract says the write may have happened, and a send got an error
  that the retry methods accepted. These now give `INVALID_INPUT` and write
  nothing, and a send gets `VALIDATION_FAILED`: an empty task or queue name, a
  priority outside 1..100, a naive `good_until`, a negative
  `enqueue_delay_seconds`, an empty `retention_class_key`, an empty
  idempotency key or one over 255 bytes, a naive `sent_at`, and a naive
  `enqueued_at`. A naive `sent_at` raised a raw `TypeError` before, and a
  naive `enqueued_at` was stored under the session time zone with no error.
  `args_json` must be null or an empty array, because the worker refuses every
  other row, and `kwargs_json` must be an object or null. An empty string is
  refused for both, and a falsy value no longer turns into an empty container.
  The broker refused the input before the write: nothing was written, and the
  same payload is refused again. The retry methods do not accept
  `TaskSendValidationFailed`; correct the input and send again. Before, the
  send returned `ENQUEUE_FAILED` with `retryable=False`, which the retry
  methods accept.
- **Breaking: `send_async()`, `schedule_async()`, their retry methods and
  `TaskHandle.get_async()` let an exception from the broker call propagate, as
  the sync forms do.** The broker still returns its database and connection
  failures as an `Err`, so these methods still return `TaskSendEnqueueFailed`
  or a `BROKER_ERROR` result for them. Before, they returned any other
  exception as `ENQUEUE_FAILED` or as a `BROKER_ERROR` result.
- **Breaking: a failed broker construction propagates from every send and
  schedule method.** `app.get_broker()` raises `HorsiesError` with
  `BROKER_INIT_FAILED` (`HRS-211`), a configuration error. `send()`,
  `send_async()`, `schedule()`, `schedule_async()` and their retry methods let
  it propagate. Before, they returned it as `ENQUEUE_FAILED` with
  `retryable=False`. Correct the broker configuration; a retry does not clear
  this error.
- **Breaking: a code defect in the enqueue write crashes loud.** The write now
  catches database, network and history-contract errors only, so any other
  exception leaves `enqueue_async`, and so leaves `send()`. Schema init keeps its
  catch: an incomplete cutover is still `ENQUEUE_FAILED`.

#### `TaskError` contract and retired codes

- **Breaking: `ContractCode.PYDANTIC_HYDRATION_ERROR` is removed.** The
  library has not returned it since 0.1.2. Code that names it raises
  `AttributeError`; match on `RESULT_DESERIALIZATION_ERROR`,
  `BrokerErrorCode.INVALID_JSON_PAYLOAD` or `RETURN_TYPE_MISMATCH`. A stored
  error code `{"__builtin_task_code__": "PYDANTIC_HYDRATION_ERROR"}` does not
  decode: `TaskHandle.get()` returns `RESULT_DESERIALIZATION_ERROR` and
  `app.get_result()` returns `INVALID_JSON_PAYLOAD`, each with `Unknown
  built-in task code` in the message. A result stored before 0.1.2 already
  fails to decode, because it has no `__h_task_result__` marker.
- **The string `PYDANTIC_HYDRATION_ERROR` is no longer reserved.**
  `TaskError(error_code='PYDANTIC_HYDRATION_ERROR')` makes a user code. An
  `exception_mapper` or `default_unhandled_error_code` value
  `PYDANTIC_HYDRATION_ERROR` no longer fails `horsies check` with `HRS-212`.
  The monitoring API and the web UI put a stored code
  `PYDANTIC_HYDRATION_ERROR` in the `DOMAIN` category, not `CONTRACT`.
- **Breaking: the alias `ErrorCode.WORKFLOW_EXCESS_POSITIONAL_ARGS` is
  removed.** Use `ErrorCode.WORKFLOW_POSITIONAL_ARGS_NOT_SUPPORTED`; the value
  `HRS-026` does not change. Code that names the alias raises
  `AttributeError`.
- **Breaking: `TaskError` refuses a key that it does not declare.** The rule
  applies at construction and at decode, and `SubWorkflowError` inherits it. A
  stored error with an unknown key is stored data that does not parse: the
  refusal names the key, and each reader folds it as for any other stored
  error that does not decode. Before, the key was dropped, so `{"nope": 1}`
  read as an error with no code and no message. A task that returns a
  `TaskError` subclass with its own fields fails with
  `WORKER_SERIALIZATION_ERROR`. Before, those fields were dropped.
- **Breaking: `TaskError.error_code` is required and must not be null, on the
  wire and in the type.** `message`, `data` and `exception` stay optional, and
  `error_code` stays `BuiltInTaskCode | str`. Before, `TaskError(message='m')`
  built an error with no code, and `TaskError()` built an empty one. Now each
  raises `ValidationError` (a `ValueError`). In a task body, that exception ends
  the task with `UNHANDLED_EXCEPTION`. Pyright reports these calls.
- **Breaking: a stored error without a code does not decode.** This includes
  rows that an earlier version wrote with a null `error_code`. No migration
  rewrites them. `TaskHandle.get()`, `WorkflowHandle.get()` and `result_for()`
  return `RESULT_DESERIALIZATION_ERROR` with the cause. `app.get_result()` and
  `app.get_task_info(include_result=True)` return
  `Err(BrokerInvalidJsonPayload)`. `app.get_raw_result()` still returns the
  stored value.

#### Sync calls and the event loop

- **Breaking: a sync call inside a running event loop returns
  `ASYNC_CONTEXT`.** Every sync facade fails closed on a thread that runs an
  event loop. It returns `ASYNC_CONTEXT` in its own error type, runs nothing,
  and does not start the broker's sync runner. The message names the `*_async`
  form of the function that was called. Code that makes a sync call from a
  coroutine or a Jupyter cell must call the `*_async` form. Before, the call
  blocked that loop until the broker answered. An exhaustive `match` on
  `BrokerErrorCode`, `WorkflowStartErrorCode`, `HandleErrorCode` or
  `RetrievalCode` needs an `ASYNC_CONTEXT` case. The error type of each
  facade:
  - `BrokerErrorCode` for `PostgresBroker.enqueue()`, `.get_task_info()`,
    `.get_raw_result_record()` and `.close()`, for `app.get_result()`,
    `app.get_raw_result()`, `app.get_task_info()`, `app.ping_database()`,
    `app.ping_workers()`, `app.list_worker_states()`,
    `app.get_worker_state()` and `app.get_worker_state_history()`, and for
    `TaskHandle.info()`.
  - `RetrievalCode`, not cached, for `TaskHandle.get()`,
    `WorkflowHandle.get()` and `WorkflowHandle.result_for()`. A
    `TaskHandle` that already holds its result still returns it.
  - `HandleErrorCode` for the sync `WorkflowHandle` methods `status()`,
    `results()`, `tasks()`, `cancel()`, `pause()` and `resume()`, and for
    `pause_workflow_sync()` / `resume_workflow_sync()`.
  - `WorkflowStartErrorCode` for `spec.start()` and `spec.retry_start()`.
    `await spec.retry_start_async(err)` completes that start with the
    error's workflow id.

  `send()`, `schedule()` and their sync retries already returned
  `TaskSendErrorCode.ASYNC_CONTEXT`. A broker `ASYNC_CONTEXT` that reaches
  `send()` keeps that code instead of becoming `ENQUEUE_FAILED`.
- **`ASYNC_CONTEXT` is now a reserved built-in code
  (`RetrievalCode.ASYNC_CONTEXT`).** An `exception_mapper` or
  `default_unhandled_error_code` value `ASYNC_CONTEXT` fails `horsies check`
  with `HRS-212`, and `TaskError(error_code='ASYNC_CONTEXT')` is refused.
- **An event loop limit at schema initialization returns
  `EVENT_LOOP_LIMIT`.** Before, a workflow start returned it as
  `ENQUEUE_FAILED`, which `retry_start()` accepted.
- **Breaking: a sync method returns an `Err` only for a failure of the
  broker's sync runner; every other exception propagates.** This covers the
  sync methods of `PostgresBroker` and `Horsies`, the sync `WorkflowHandle`
  methods, `start_workflow()` and `spec.start()`, `pause_workflow_sync()`,
  `resume_workflow_sync()`, and the sync `TaskHandle.get()`, `.send()` and
  `.schedule()`. The called coroutine still returns its expected failures as
  an `Err`. Before, the sync method returned any exception as its
  operation's error: an `Err` with `TASK_INFO_QUERY_FAILED`,
  `ENQUEUE_FAILED`, `CLOSE_FAILED`, `DB_PING_FAILED`, `WORKER_PING_FAILED`,
  `MONITORING_QUERY_FAILED` or `INTERNAL_FAILED`, or a `BROKER_ERROR`
  result.
- **Breaking: `LOOP_RUNNER_FAILED` is a new member of `BrokerErrorCode`,
  `WorkflowStartErrorCode` and `TaskSendErrorCode`, and
  `WorkflowStartErrorCode.INTERNAL_FAILED` is removed.** A sync method returns
  it when the broker's sync runner cannot run the call: the runner is stopped,
  its thread did not start, or scheduling failed. Nothing ran. `retryable` is
  `False`, and `exception` is the `LoopRunnerError`. `close()` and
  `close_async()` stop the runner, and a stopped runner does not start again;
  call the `*_async` form or use a new broker. Before, the sync broker and app
  methods returned this failure as their operation's code (for example
  `CLOSE_FAILED`), and `start_workflow()` returned `INTERNAL_FAILED`. An
  exhaustive `match` on `BrokerErrorCode`, `WorkflowStartErrorCode` or
  `TaskSendErrorCode` needs a `LOOP_RUNNER_FAILED` case.
  - A runner failure in `start_workflow()` returns `LOOP_RUNNER_FAILED`; any
    other exception propagates. Code that names `INTERNAL_FAILED` fails
    pyright.
  - A sync send or schedule whose broker runner cannot run the enqueue returns
    `TaskSendLoopRunnerFailed(task_id, payload, message, exception)`, not
    `TaskSendEnqueueFailed`. It has no `retryable` field and keeps the task id
    and the payload. Nothing ran and nothing was written. The retry methods
    accept it: a stopped runner does not start again, so a sync retry returns
    the same error, and `retry_send_async(err)` or `retry_schedule_async(err)`
    completes the send. Before, the send returned `ENQUEUE_FAILED` with
    `retryable=False`.
  - `TaskHandle.get()` maps it to `BROKER_ERROR`, not cached.
  - `HandleErrorCode.LOOP_RUNNER_FAILED` is unchanged.

#### Codec and JSON boundary

- **Breaking: the codec raises `ValueValidationError`, not pydantic
  `ValidationError`.** `encode_value`, `decode_value` and the task-result
  and kwargs functions in `horsies.core.codec` raise `ValueValidationError`
  when a value fails its declared type, or when pydantic cannot serialize
  it. It is a subclass of `SerializationError` and of `ValueError`, so
  `except ValueError` still catches it; `except ValidationError` around
  these calls must catch `ValueValidationError`.
  `TaskSendValidationFailed.exception` is a `ValueValidationError` for a
  kwarg that fails its declared type.
- **Breaking: `RETURN_TYPE_MISMATCH` does not store the returned value.**
  `data` no longer has `actual_value`, and `exception` is `None`. `data`
  adds `actual_type` and `validation_error_count`. Each
  `validation_errors` entry holds only `loc`, `msg` and `type`, at most 10
  entries. A returned value that fails its declared type and is not
  JSON-encodable now stores `RETURN_TYPE_MISMATCH`. Before, the mismatch
  error carried the value, could not be encoded, and the worker stored
  `WORKER_SERIALIZATION_ERROR`.
- **Breaking: `encode_value` refuses a lone surrogate in a string or in a
  dict key, at any depth.** It raises `StrictJsonError`, so it agrees with
  `dumps_json`. The text names the kwarg and holds no input value. A dict
  key is the larger change. Before, `dump_python(mode='json')` wrote U+FFFD
  in place of the surrogate of a key with a declared type: the send and the
  task succeeded with a changed key, and two keys could become one. For a
  key without a declared type, a raw `UnicodeEncodeError` left `encode_value`.
  What each caller gets now:
  - A workflow node kwarg fails spec construction with
    `WORKFLOW_KWARGS_NOT_SERIALIZABLE` (`HRS-031`). A child node in
    `build_with()` fails the `SubWorkflowNode` with
    `WORKFLOW_ENQUEUE_FAILED`. Before, for a string, `spec.start()` returned
    `VALIDATION_FAILED`, and a child start failed the `SubWorkflowNode` with
    `WORKER_SERIALIZATION_ERROR`.
  - `.send()` returns `TaskSendValidationFailed`, with the
    `StrictJsonError` as `exception`.
  - `prepare_schedules` refuses the schedule at boot with
    `CONFIG_INVALID_SCHEDULE`.
  - A task that returns such a value ends with
    `WORKER_SERIALIZATION_ERROR`.
- **Breaking: a lone surrogate in the error text of a validator raises
  `StrictJsonError` from `encode_value` and `decode_value`.** A validator
  that writes the refused value in its text, such as `raise
  ValueError(f'bad name {value}')`, is the usual cause. Pydantic cannot
  build such a text. The new text names the kwarg and holds no input value.
  Before, a raw `UnicodeEncodeError` left both functions. What each caller
  gets now:
  - `.send()` returns `TaskSendValidationFailed`, with the
    `StrictJsonError` as `exception`. Before, it raised.
  - `prepare_schedules` refuses the schedule with `CONFIG_INVALID_SCHEDULE`.
    Before, it raised.
  - A workflow node kwarg fails spec construction with
    `WORKFLOW_KWARGS_NOT_SERIALIZABLE` (`HRS-031`). Before, `app.workflow()`
    raised.
  - A task whose return value hits this ends with `RETURN_TYPE_MISMATCH`, in
    a direct call and in a worker. The task wrapper refuses the value, as it
    refuses any other value that does not validate, and the value is not
    stored. Before, the task ended with `UNHANDLED_EXCEPTION`, or in a worker
    with `TASK_EXCEPTION` for the context of a `PydanticCustomError`.
  - A decode of the kwargs of a task ends with `WORKER_SERIALIZATION_ERROR`,
    not `TASK_EXCEPTION`.
  - A decode of a stored result gives `RESULT_DESERIALIZATION_ERROR`. Before,
    the raw error left the read.
- **Breaking: `encode_value` raises `ValueValidationError` for a dict key
  without a JSON form.** Such a key is a `frozenset`, or an Enum member whose
  value is a list, a dict or a set. The text names the kwarg and the type.
  Before, a raw `TypeError` left `encode_value`. Registration refuses these
  types in a task signature (`HRS-105`), so `.send()` and a schedule do not
  reach this. A `SubWorkflowNode` kwarg fails spec construction with
  `WORKFLOW_KWARGS_NOT_SERIALIZABLE` (`HRS-031`). Before, `app.workflow()`
  raised. A task whose `TaskError.data` holds such a key ends with
  `WORKER_SERIALIZATION_ERROR`, not `TASK_EXCEPTION`. Any other `TypeError`
  from the dump is a defect and propagates, for example from a computed
  field.
- **Breaking: `encode_value` raises `ValueValidationError` for a value that
  holds itself, at a position that is not a `JsonValue`.** Such a value is a
  list or a dict that contains itself, or an instance of a self-referencing
  model that links to itself. The text names the kwarg. Before, a raw
  `ValueError` left `encode_value`. What each caller gets now:
  - `.send()` returns `TaskSendValidationFailed`, with the
    `ValueValidationError` as `exception`. Before, it raised.
  - `prepare_schedules` refuses the schedule with `CONFIG_INVALID_SCHEDULE`.
    Before, it raised.
  - A workflow node kwarg fails spec construction with
    `WORKFLOW_KWARGS_NOT_SERIALIZABLE` (`HRS-031`). Before, `app.workflow()`
    raised.
  - A task that returns such a value, or whose `TaskError.data` holds one,
    ends with `WORKER_SERIALIZATION_ERROR`, not `TASK_EXCEPTION`.

  Any other `ValueError` from the dump propagates. At a `JsonValue` position
  the JSON boundary refuses the value; the entry on nesting depth states that
  outcome.
- **Breaking: the JSON boundary refuses nesting deeper than 300 levels, and
  `encode_value` raises `ValueValidationError` for a value that is nested too
  deep.** `MAX_JSON_DEPTH` in `horsies.core.codec.json_value` is the bound. It
  counts nested lists and dicts.
  - Pydantic refuses a dump above 255 levels of nesting, and it says
    `Circular reference detected (depth exceeded)` also for a finite value.
    `encode_value` raises `ValueValidationError` for such a value, and the
    text names the kwarg. Before, a raw `ValueError` left `encode_value`. Each
    caller gets the same outcome as for a value that holds itself:
    `TaskSendValidationFailed` from `.send()`, `CONFIG_INVALID_SCHEDULE` from
    `prepare_schedules`, `WORKFLOW_KWARGS_NOT_SERIALIZABLE` (`HRS-031`) from
    `app.workflow()`, and `WORKER_SERIALIZATION_ERROR` for a task, not
    `TASK_EXCEPTION`.
  - `dumps_json` returns `Err`, and `encode_value` raises `StrictJsonError` at a
    `JsonValue` position, for a deeper value and for a value that holds itself.
    Before, `RecursionError` left `dumps_json`, which returns a `SerdeResult`,
    and `.send()`, `prepare_schedules` and `app.workflow()`. These now give
    `TaskSendValidationFailed`, `CONFIG_INVALID_SCHEDULE` and
    `WORKFLOW_KWARGS_NOT_SERIALIZABLE` (`HRS-031`).
  - `loads_json` and `loads_json_bytes` return `Err` for a deeper text. Before,
    a text of 1,000 or more levels raised `RecursionError` out of the parse or
    out of the next walk. A stored task or workflow result is now
    `RESULT_DESERIALIZATION_ERROR`, kwargs in a worker are
    `WORKER_SERIALIZATION_ERROR`, and `enqueue_async` returns
    `BrokerInvalidInput`.
  - Each value that `encode_value` accepts stays inside the bound, because
    pydantic refuses a dump above 255 levels. A text of 301 or more levels
    that a `dumps_json` caller stored before this release no longer parses.
- **Breaking: `encode_value` raises `ValueValidationError` for `bytes` that
  are not UTF-8.** This holds at a declared `bytes` position and at `Any`,
  also for a dict key. The text is fixed and holds no byte value. Before, a
  raw `UnicodeDecodeError` left `encode_value`. A `build_with()` kwarg fails
  spec construction with `WORKFLOW_KWARGS_NOT_SERIALIZABLE` (`HRS-031`). A
  `TaskError.data` ends the task with `WORKER_SERIALIZATION_ERROR`, not
  `TASK_EXCEPTION`. Registration refuses `bytes` in a task signature, so
  `.send()` and a schedule do not reach this. A `UnicodeDecodeError` from a
  decode in a computed field propagates.

#### Workflow start

- **Breaking: `WorkflowStartError` is a union of frozen variants, one per
  `WorkflowStartErrorCode` member.** Every variant has `code`, `message`,
  `retryable`, `workflow_name` and `workflow_id`. Code that reads
  `err.exception` must match on the variant first; pyright reports each
  site. `exception` is `BaseException` on `WorkflowStartEnqueueFailed` and
  `WorkflowStartLoopRunnerFailed`, and `BaseException | NoCause` on
  `WorkflowStartValidationFailed`; the other variants have no cause.
  `WorkflowStartError(code=..., ...)` in tests becomes a variant
  constructor. `isinstance(err, WorkflowStartError)` is not valid on a type
  alias; match on the variants.
- **New code `WorkflowStartErrorCode.WORKFLOW_ID_CONFLICT`.** A start whose
  workflow id exists for another workflow name returns
  `WorkflowStartIdConflict`, with the other name in
  `existing_workflow_name`. Nothing was written; use another id. Before, it
  returned `VALIDATION_FAILED`. An exhaustive `match` on
  `WorkflowStartErrorCode` needs a case for it.
- **Breaking: `retry_start()` and `retry_start_async()` take
  `WorkflowStartRetryable`.** It is `WorkflowStartEnqueueFailed |
  WorkflowStartAsyncContext | WorkflowStartLoopRunnerFailed`; each carries
  the id of its start, and the retry starts again with that id. Another
  variant is a type error, and at run time it fails an assertion that
  names the variant. Before, the retry methods took every code and
  returned `VALIDATION_FAILED` for a code other than `ENQUEUE_FAILED`. An
  error of another workflow still returns `VALIDATION_FAILED`.
- **Breaking: a defect in the workflow start transaction propagates.** The
  start transaction catches only `sqlalchemy.exc.SQLAlchemyError` and
  `psycopg.Error`, and returns them as `WorkflowStartEnqueueFailed`. Any other
  exception propagates. Before, the start returned `SerializationError` and
  `ValueError` as `VALIDATION_FAILED`, and every other exception as
  `ENQUEUE_FAILED`.
- **Breaking: a workflow task node with a `priority` outside 1–100 or a
  naive `good_until` is refused when the spec is built.**
  `app.workflow()`, `WorkflowDefinition.build()` and `WorkflowSpec(...)`
  raise `WorkflowValidationError` with `WORKFLOW_INVALID_PRIORITY`
  (`HRS-034`) or `WORKFLOW_NAIVE_GOOD_UNTIL` (`HRS-035`). The check covers
  every task node, root or not, and `horsies check` reports it. A child
  spec with such a node fails its build, and the engine marks the
  subworkflow node `WORKFLOW_ENQUEUE_FAILED`. Before, a root node made the
  start return `VALIDATION_FAILED`, and a node that is not a root started
  and failed later, when the engine enqueued it.
- **Breaking: a defect in the workflow start checks propagates.** The checks
  before the start transaction return only a `WorkflowValidationError` as
  `WorkflowStartValidationFailed`. Any other exception propagates, a
  `ValueError` included. A node that has positional args when it reaches the
  start transaction (only possible through `object.__setattr__` after
  construction) fails an `assert` that names the node. A task node with
  `priority=None`, in a spec that `app.workflow()` did not build, gets
  `WorkflowStartValidationFailed` from the checks, with
  `WORKFLOW_UNRESOLVED_PRIORITY`. Before, the start returned a `ValueError`,
  `MultipleValidationErrors` or `SerializationError` from the checks, and a
  `ValueError` from the transaction, as `VALIDATION_FAILED`.
- **An exhaustive `match` on `ErrorCode` needs cases for
  `WORKFLOW_INVALID_PRIORITY`, `WORKFLOW_NAIVE_GOOD_UNTIL`,
  `WORKFLOW_INVALID_DEFINITION_CONFIG`, `TASK_ASYNC_FUNCTION_NOT_SUPPORTED`
  and `CHECK_LIVE_ASYNC_CONTEXT`.**
- **Breaking: a `SerializationError` from the workflow start, a child workflow
  start or the workflow engine propagates.**
  - The workflow start transaction encodes only values that the process built
    and validated before the start: the options that the task decorator
    serialized, and the node kwargs that spec construction encoded and
    decoded. A failure there is a defect, for example `task_options_json` that
    was changed after registration. Before, the start returned it as
    `VALIDATION_FAILED`. The transaction rolls back as before, and nothing is
    written.
  - The workflow start transaction raises `SerializationError` for task
    options that are JSON but not an object when it merges the `good_until` of
    a node. The options are the task decorator's serialization of a validated
    `TaskOptions`, so such a value is a defect, for example
    `task_options_json` that was changed after registration. The message names
    the node and the type of the value. The transaction rolls back, and
    nothing is written. Before, the start replaced the options with `{}` and
    stored only `good_until`. The child workflow start already raises for the
    same value.
  - When the engine starts the child workflow of a `SubWorkflowNode`, it
    parses the task options of each child root and of each child task with
    `good_until`. It reads them from the task function, as the workflow start
    transaction does. Options that do not parse to a JSON object are a defect,
    for example `task_options_json` that was changed after registration. The
    child start raises `SerializationError` with the node name before it
    writes a row. The caller rolls back its transaction: `start_workflow()`
    and `resume()` raise the error, the worker's workflow finalize phase
    returns a finalize error, and the reaper logs the recovery candidate as
    failed and counts the raise toward `workflow_recovery_failure_limit`.
    Before, a child root with such options ended `FAILED` inside the child
    workflow, and a child task with `good_until` failed the `SubWorkflowNode`
    with `WORKER_SERIALIZATION_ERROR`. The promotion of a node whose stored
    options do not parse still fails only that node.
  - A child workflow start raises `SerializationError` when the kwargs of a
    child node do not encode. Spec construction in `build_with()` encodes and
    decodes every child kwarg, so a refusal at the child start is a defect.
    The message names the child node. Before, the child start failed the
    `SubWorkflowNode` with `WORKER_SERIALIZATION_ERROR`. Stored kwargs of the
    parent node that do not decode still fail only that node.
  - A value that the workflow engine built and that does not serialize raises
    `SerializationError`. This is true for the kwargs of a promoted node, for
    each value that a child workflow start writes, for the result of a
    completed node, for the parent node result and the summary of a finished
    child workflow, and for the workflow error. The engine builds these values
    in the process, some of them from values that it parsed from stored rows,
    so a failure is a defect. The message names the value. The caller rolls
    back its transaction: the worker's workflow finalize phase returns a
    finalize error, the reaper logs the recovery candidate as failed and
    counts the raise toward `workflow_recovery_failure_limit`, and
    `start_workflow()` and `resume()` raise the error. Before, the engine
    logged the failure and stored the text `null` or NULL in the result or
    error column, or failed the node with `WORKER_SERIALIZATION_ERROR`. The
    outputless workflow result keeps its fallback.

#### Workflow handle and result reads

- **Breaking: `HandleOperationError` is a union of frozen variants, one per
  `HandleErrorCode` member.** `HandleResult[T]` and the method signatures
  do not change. Every variant has `code`, `message`, `retryable` and
  `workflow_id`. Code that reads `err.exception` must match on the variant
  first; pyright reports each site. `exception` is `BaseException` on
  `HandleDbOperationFailed`, `HandleStoredDataInvalid`,
  `HandleResumeRecoveryFailed` and `HandleLoopRunnerFailed`; the other
  variants have no cause. `HandleEventLoopLimit` carries `loop_limit`.
  `HandleOperationError(code=..., ...)` in tests becomes a variant
  constructor. `isinstance(err, HandleOperationError)` is not valid on a
  type alias; match on the variants.
- **Breaking: `HandleErrorCode.INTERNAL_FAILED` is removed, and a defect in
  `pause_workflow()` or `resume_workflow()` propagates.** They catch only
  `sqlalchemy.exc.SQLAlchemyError`. Before, they returned every other
  exception, also a failed `assert`, as `INTERNAL_FAILED`. Code that names
  `INTERNAL_FAILED` fails pyright. The web pause and resume routes answer
  such a defect with HTTP 500, not 503.
- **New code `HandleErrorCode.STORED_DATA_INVALID`.** `tasks()` returns
  `HandleStoredDataInvalid` with the parse error for a subworkflow summary
  that does not parse; before, it returned `DB_OPERATION_FAILED` with
  `retryable=False` and no cause. `status()` and `cancel()` return it for a
  stored workflow status that is not a `WorkflowStatus`; before, the
  `ValueError` propagated. Nothing changed, and the same call returns the
  same error. `get()` folds it into `BROKER_ERROR`. The web routes answer it
  with HTTP 500. An exhaustive `match` on `HandleErrorCode` needs a case
  for it.
- **New code `HandleErrorCode.RESUME_RECOVERY_FAILED`.** `resume()` returns
  `HandleResumeRecoveryFailed` when the resume committed and the recovery
  pass for the workflow tree, which runs after the commit in a second
  transaction, fails with a database error. The workflow is `RUNNING`; the
  worker reaper runs the same pass over all workflows. Before, it returned
  `DB_OPERATION_FAILED`, the code of a failure before the commit. The web
  resume route answers it as resumed with the `post_resume_recovery_failed`
  warning and does not read the status again; a `DB_OPERATION_FAILED` from
  resume is always HTTP 503. An exhaustive `match` on `HandleErrorCode`
  needs a case for it.
- **Breaking: `WorkflowHandle.results()` and `tasks()` return
  `HandleWorkflowNotFound` for an id that has no workflow.** The same is
  true for `results_async()` and `tasks_async()`. Each method reads the
  workflow row and its nodes in one statement. Before, an unknown id gave
  `Ok({})` and `Ok([])`, the same values as an existing workflow without
  results or nodes. An existing workflow before its first stored result
  still gives `Ok({})`.
- **Breaking: `WorkflowHandle.get()` returns
  `RetrievalCode.WORKFLOW_NOT_FOUND` when the workflow row is removed after
  its status was read.** Retention can delete a terminal workflow between the
  status read and the result read or the error read. Before, `get()` returned
  `TaskResult(ok=None)`, a success, for a completed workflow, and
  `OutcomeCode.WORKFLOW_FAILED` for a failed, cancelled or expired workflow. A
  terminal workflow without a stored error gets the `OutcomeCode` of the
  status that `get()` read (`WORKFLOW_FAILED`, `WORKFLOW_CANCELLED` or
  `WORKFLOW_EXPIRED`), and `get()` no longer makes a free-text
  `WORKFLOW_<status>` code.
- **Breaking: `WorkflowHandle.get()` returns `RESULT_DESERIALIZATION_ERROR`
  for a stored workflow error that is JSON but not an object.** This is
  true for a failed, cancelled or expired workflow. The message names the
  Python type of the decoded value, for example `got list`. Before, `get()`
  read such a value as no stored error and returned the `OutcomeCode` of
  the status (`WORKFLOW_FAILED`, `WORKFLOW_CANCELLED` or
  `WORKFLOW_EXPIRED`).
- **Breaking: a defect in the stored-error decode of `WorkflowHandle.get()`
  propagates.** `get()` returns `RESULT_DESERIALIZATION_ERROR` only for
  the two refusals of the decode, `StrictJsonError` and
  `ValueValidationError`. Before, it returned `RESULT_DESERIALIZATION_ERROR`
  for every exception from the decode.
- **Breaking: `WorkflowHandle.get()` returns `RESULT_DESERIALIZATION_ERROR`
  for a `COMPLETED` workflow whose stored result is NULL or empty, and for
  an empty stored workflow error.** The library stores a result in the
  statement that sets `COMPLETED`, and it does not store an empty error. So
  these values are stored data that does not parse. The message names the
  case, and `data` holds the workflow id. Before, the result case returned
  `TaskResult(ok=None)`, a success, and an empty error returned the
  `OutcomeCode` of the status. A NULL error still gives the `OutcomeCode` of
  the status: a cancel does not write the error.
- **Breaking: `WorkflowHandle.get()` returns
  `OutcomeCode.WORKFLOW_OUTPUT_SKIPPED` for a `COMPLETED` workflow whose
  output node is `SKIPPED`.** A success case that does not require the output
  node lets this state occur. The workflow stores an error envelope with the
  new code, and `data` names the workflow and the output node. A
  `SubWorkflowNode` of such a child holds that error, so `result_for()`, a
  dependent with `allow_failed_deps=True` and the `get()` of a parent see the
  same code. Before, the workflow stored the text `null`, `get()` returned
  `RESULT_DESERIALIZATION_ERROR`, and a downstream node received
  `RESULT_DESERIALIZATION_ERROR` with `Stored TaskResult JSON corrupt`. Code
  that reads this state through `RESULT_DESERIALIZATION_ERROR` must match on
  the new code. A workflow that already stored the text `null` keeps it, and
  `get()` returns `RESULT_DESERIALIZATION_ERROR` for it. A `FAILED` output
  node does not change: the workflow stores that node's error. An exhaustive
  `match` on `OutcomeCode` needs a `WORKFLOW_OUTPUT_SKIPPED` case. The code
  string is now reserved: an `exception_mapper` or
  `default_unhandled_error_code` with that value fails `horsies check` with
  `HRS-212`.
- **Breaking: the `WorkflowHandle.get()` map of an outputless workflow holds
  `OutcomeCode.WORKFLOW_OUTPUT_SKIPPED` for a `SKIPPED` terminal node.** A
  success case that does not require the node lets this state occur. `data`
  names the workflow and the node. Before, the entry held
  `RESULT_DESERIALIZATION_ERROR`, although nothing is corrupt. An entry of a
  `COMPLETED` or `FAILED` node that does not parse keeps
  `RESULT_DESERIALIZATION_ERROR`, and so does a stored entry of a workflow that
  already completed.
- **Breaking: result waits refuse a `timeout_ms` that no wait can use.**
  `TaskHandle.get()` / `get_async()` and `WorkflowHandle.get()` / `get_async()`
  return the new `RetrievalCode.INVALID_INPUT`, not cached.
  `PostgresBroker.get_raw_result_record()` / `_async()` and
  `Horsies.get_result()` / `get_raw_result()` and their `_async` forms return
  `BrokerInvalidInput` (`INVALID_INPUT`). Each refuses before any read: a
  negative value, a bool, a value that is not an int, or a value above
  `MAX_TASK_TIMEOUT_MS`. `0` still checks once with no wait. Before, a negative
  value worked like `0`, and a value above the float range raised
  `OverflowError` from `WorkflowHandle.get_async()` and came back as
  `BROKER_ERROR` from `TaskHandle.get()`. Add an `INVALID_INPUT` case to each
  exhaustive `match` on `RetrievalCode`.

#### Workflow recovery limit

- **Breaking: a workflow whose recovery raises on every pass now fails.**
  After `workflow_recovery_failure_limit` reaper passes (default 25) with a
  persistent raise, the workflow fails closed with
  `WORKFLOW_RECOVERY_LIMIT_REACHED`. A persistent raise is a defect, stored
  data that the engine cannot use, or a SQL error outside `OperationalError`.
  Before, the reaper logged the raise on each pass, and the workflow stayed
  `RUNNING`.
  - At the limit, the node that raised goes `FAILED`, other `PENDING` and
    `READY` nodes go `SKIPPED`, a stored first error stays, and live nodes
    finish.
  - The new setting `RecoveryConfig.workflow_recovery_failure_limit` has the
    default 25 and the range 3–1000.
  - A workflow in that state when you upgrade reaches the limit and fails: at
    the default check interval, that is about 720 seconds after the first
    pass. Set a higher limit to get more time for a fix.
  - A connection, lock or timeout error does not count, so a database outage
    cannot fail a workflow.
  - The count is stored in the new table `horsies_workflow_recovery_failures`,
    so a worker restart keeps it, and all workers share it. The count has no
    reset, so a later unrelated raise after a repair reaches the limit sooner.
  - The worker health surface gets `failures_counted` and `limit_reached` per
    case, `over_failure_limit` for each workflow recovery pass, and
    `raised_counted` for each phase-2 pass.
- **Breaking: a phase-2 row whose progression raises a persistent error now
  counts toward `phase2_quarantine_after_attempts`.** At that bound the row moves
  to quarantine, and the workflow fails with
  `WORKFLOW_RECOVERY_LIMIT_REACHED`. Before, the raise did not count, and the
  row was retried on every pass.
- **An exhaustive `match` on `OperationalErrorCode` needs a
  `WORKFLOW_RECOVERY_LIMIT_REACHED` case.** The code string is now reserved: an
  `exception_mapper` or `default_unhandled_error_code` with that value fails
  `horsies check` with `HRS-212`.
- **Schema v52 adds the table `horsies_workflow_recovery_failures`.** The
  table is new and empty, and there is no data step. The first schema check of
  a 0.6.0 broker applies v52. A `horsies worker` or `horsies scheduler` start
  runs that check. So do `Scheduler.start()`, a workflow start, an enqueue, a
  result read and a task info read, so a process that only sends tasks can
  apply v52. A broker built with `run_schema_migrations=False` or
  `assume_initialized=True` does not apply it. A 0.5.5 `horsies worker` or
  `horsies scheduler` refuses to start on a v52 database, with
  `database schema v52 is newer than this build supports (v51)`.

#### Subworkflow node outcome

- **Breaking: a `SubWorkflowNode` is `FAILED` when its child is `COMPLETED`
  with an err output.** A node is `COMPLETED` only when its result is ok, as for
  a task node. A success case that does not require the child's output node
  lets that node end `SKIPPED` or `FAILED`. The parent node holds that err, so
  `on_error` runs, a dependent with `allow_failed_deps=False` is `SKIPPED`,
  `join="any"` and `join="quorum"` do not count the node, a `SuccessCase` that
  requires the node is not met, and a parent without a success policy is
  `FAILED`. `SubWorkflowSummary.status` stays `COMPLETED`. Before, the node was
  `COMPLETED`, and a dependent with the default options ran and received the
  err. To let a parent complete, keep the node out of its success cases. To run
  a dependent, set `allow_failed_deps=True`. A child with no output node is not
  affected.
- **Breaking: a `SubWorkflowNode` is `FAILED` with
  `RESULT_DESERIALIZATION_ERROR` when the stored result of its `COMPLETED` child
  is not a well-formed result envelope, or is NULL or empty.** The node holds an
  error envelope that names the child and the cause, so each reader and the
  `get()` of the parent report that code. The stored text stays on the child
  workflow row. Before, the node was `COMPLETED` and held that text.

#### Schedules

- **Breaking: a schedule whose kwargs exceed `payload.reject_bytes` fails at
  scheduler start.** `Scheduler.start()` raises `ConfigurationError`
  (`HRS-205`, `CONFIG_INVALID_SCHEDULE`), and `horsies check` reports the
  schedule. The notes give the size and the limit. Disabled schedules are not
  checked. Before, the scheduler started and skipped every slot of that
  schedule.
- **Breaking: schedule kwargs are encoded once, at scheduler start.** Every
  slot sends that text until the next start. A kwargs model field with a
  `default_factory`, or a validator that reads the clock, runs once per start
  and not once per fire, so the task receives the same value on every fire.
  If such a validator refuses the value after the start, the scheduler still
  enqueues the task, and the task fails at the worker with
  `WORKER_SERIALIZATION_ERROR`. Before, the scheduler logged an error and
  skipped the slot.

#### Monitoring, task actions and rerun

- **Breaking: `RerunSourceAbsent.predates_retained_floor` is now
  `RerunSourceAbsent.reason`, a `TaskAbsenceReason`.** `True` is
  `PREDATES_RETAINED_HISTORY`, `False` is `WITHIN_RETAINED_HISTORY` and `None`
  is `NOT_CLASSIFIED`. `TaskAbsenceReason` is the enum that
  `TaskDetailNotFound.reason` uses; import it from `horsies` or
  `horsies.monitoring`.
  Code that reads `predates_retained_floor` must match on `reason`.
- **Breaking: `MonitoringQueryError` is a union of three frozen variants,
  one per `MonitoringQueryErrorCode` member.** Every variant has `code`,
  `message` and `retryable`. `exception` is `BaseException` on
  `MonitoringQueryDbOperationFailed` and
  `MonitoringQueryHistoryContractViolation`. `MonitoringQueryEventLoopLimit`
  has no `exception` and carries `loop_limit`. Code that reads
  `err.exception` must match on the variant first; pyright reports each
  site. `MonitoringQueryError(code=..., ...)` in tests becomes a variant
  constructor. `isinstance(err, MonitoringQueryError)` is not valid on a
  type alias; match on the variants.
- **New codes for stored data that does not parse:
  `MonitoringQueryErrorCode.HISTORY_CONTRACT_VIOLATION` and
  `TaskActionErrorCode.STORED_DATA_INVALID`.**
  - A monitoring query that reads history data that does not decode returns
    `MonitoringQueryHistoryContractViolation`, with the `HistoryContractError`
    in `exception`. `list_tasks` returned it before as `DB_OPERATION_FAILED`
    with `retryable=False`. `get_task_detail` and `get_workflow_node` raised
    `HistoryContractError` before; now they return the variant. An exhaustive
    `match` on `MonitoringQueryErrorCode` needs a case for it. The web read
    routes answer 500 for it, and 503 for the other two codes, as before.
  - `cancel_task` returns `TaskActionStoredDataInvalid` when stored data does
    not parse: `exception` is the `HistoryContractError` of the history read
    or the `OutcomeDecodeError` of the cancel outcome. Nothing changed.
    Before, both exceptions propagated. An exhaustive `match` on
    `TaskActionErrorCode` needs a case for it.
    `POST /api/tasks/{task_id}/cancel` answers 500 for it.
  - A history row whose stored status is not a `TaskStatus` member is stored
    data that does not parse. The history detail read parses the status one
    time and raises `HistoryContractError` for such a value. `get_task_detail`
    and `get_workflow_node` return `HISTORY_CONTRACT_VIOLATION`; before, they
    returned the text as the status. `cancel_task` returns
    `STORED_DATA_INVALID`; before, it returned `TASK_NOT_CANCELLABLE` with
    `current_status=None`. `rerun_task` returns `RerunSourceCorrupt`; before,
    it treated the row as a source that is not `COMPLETED`.
- **Breaking: `TaskActionError` is a union of six frozen variants, one per
  `TaskActionErrorCode` member.** Every variant has `code`, `message`,
  `retryable` and `task_id`. `current_status` is only on
  `TaskActionNotCancellable` and `TaskActionWorkflowTask`, and it is a
  `TaskStatus`. Before, every error had `current_status: TaskStatus | None`.
  `TASK_IS_WORKFLOW_TASK` now carries the status.
  `TaskActionDbOperationFailed.exception` holds the database error, and
  `TaskActionEventLoopLimit.loop_limit` holds the limit.
  `TaskActionError(code=..., ...)` in tests becomes a variant constructor.
  `isinstance(err, TaskActionError)` is not valid on a type alias; match on
  the variants.
- **`TaskActionErrorCode` is a `str` enum.**
  `TaskActionErrorCode.TASK_NOT_FOUND == 'TASK_NOT_FOUND'` is now true.
- **Breaking: `get_task_detail` returns `TaskDetailNotFound` for a task that
  does not exist, not `Ok(None)`.** Its `reason` is a `TaskAbsenceReason`:
  `PREDATES_RETAINED_HISTORY` (retention can have removed the task),
  `WITHIN_RETAINED_HISTORY` (retained history covers the id and has no row)
  or `NOT_CLASSIFIED`. Both are exported from `horsies.monitoring`. Code
  that checks `detail is None` must match on `TaskDetailNotFound`. The web
  route still answers 404; for `PREDATES_RETAINED_HISTORY` the detail text
  says that the id is older than the retained task history.
  `get_task_detail` and `get_workflow_node` now read in one REPEATABLE READ
  snapshot. Before, a task row that was committed between the live read and
  the history read gave `Ok(None)`.
- **New rerun outcome `RerunSourceCorrupt`.** `rerun_task` returns it, with
  the `HistoryContractError` as `exception`, when the source history row
  does not decode: for example a stored status that is not a `TaskStatus`
  member. Nothing is written. Before, `rerun_task` raised the error into
  the caller's transaction. It is exported from `horsies`. An exhaustive
  `match` on `RerunOutcome` needs a case for it.
- **Breaking: `list_tasks`, `task_breakdown` and `list_workflow_runs` take a
  page value.** `list_tasks` takes `page: TaskPage` in place of `offset` and
  `limit`, `task_breakdown` takes `limit: BreakdownLimit`, and
  `list_workflow_runs` takes `limit: WorkflowRunsLimit`. Build each with
  `parse`, which returns `Err(PageRefused)` for a value outside its bounds:
  `offset` 0 or more, `limit` 1 to 200 and `offset + limit` at most 500 for
  `list_tasks`, `limit` 1 to 500 for `task_breakdown`, and `limit` 1 to 200 for
  `list_workflow_runs`. `list_tasks` no longer raises `ValueError`. Before, a
  negative `limit` gave a different result in each read, and a direct
  `list_tasks` call with a `limit` from 201 to 500 ran; it is now refused. Web
  answers do not change.

### Changed

- **`/api/tasks/facets` scans the window once.** A poll ran four group-bys and four
  category counts over the history window. It is now one statement. On 1.4M history
  rows, one poll over the default 24 hours falls from 46,750 buffers to 5,187, and
  from 90–108 ms to 16–17 ms. The answer does not change.
- **Open dashboards share `/api/tasks/facets` and `/api/tasks/breakdown`.** Both
  answer through a 10-second cache per scope, as the status cards do. One load
  serves every concurrent request, and each count is at most 10 seconds old.
- **A worker claims once per wake.** The main loop ran two claim passes for each
  wake. With 8 children and 20 tasks/s, `horsies_claim` calls for 400 tasks fall
  from 1,524–1,602 to 799–807, and the start lag does not change. A stop no longer
  runs one more claim. With `--max-claim-batch`, a pass that claims runs the next
  pass with no wait, because no `NOTIFY` announces work that a limited pass leaves.
- **The first runner heartbeat is part of the RUNNING statement.** Each task start
  costs one round trip fewer. A start that does not apply writes no beat.

- **Worker children on Linux start in milliseconds and share memory.** A
  preload parent imports code once, and each child is a fork of it. Each pair
  below compares `--child-preload=none` of this release with the default
  `library`, or with `app` where the text names it. With 8 children and task
  work against Postgres, on a small app: next child 618 ms to 27 ms, summed
  PSS 461 MiB to 169 MiB. With `--child-preload=app`, on an app that imports
  pandas: next child 1,174 ms to 26 ms, summed PSS 715 MiB to 236 MiB. With
  the default `max_tasks_per_child=100` and 10,000 no-op tasks, throughput
  goes from 437 to 803 tasks/s with a hard cap, and from 484 to 1,032 tasks/s
  with prefetch 8. The worker stays the real parent of each child, and a dead
  preload parent stops no running task.
- **`WorkerConfig.drain_timeout_s` and `horsies worker --drain-timeout` set the
  shutdown drain.** The default stays 300 seconds. At the deadline the worker
  kills the children that still run a task, and each task takes the crash path,
  so its row does not wait for the reaper. Set it below the stop window of your
  supervisor.
- The top-level `errors` of the `workflow_recovery` health counts every recovery
  case. Before, it left out `case_0`, `case_1`, `case_1_5` and `case_1_6`.
- The parent advancement after a global workflow completion runs in its own
  SAVEPOINT. A raise there no longer rolls back the completion of the child, so
  the child ends, and recovery counts the raise on the parent workflow.
- **`SuccessCase.required` and `SuccessPolicy.optional` accept any node.**
  The element type is `AnyNode` (`TaskNode[Any] | SubWorkflowNode[Any]`).
  Before, it was `TaskNode[Any]`, but spec validation already accepted a
  `SubWorkflowNode` there, so the call needed a cast. The change widens a
  public type. A caller that passes `TaskNode` values is not affected.
- **Action responses no longer carry `next_attempt_number`.** The field was
  always `null` after the manual retry was removed. The web UI action
  responses keep `outcome`, `was_status` and `warning`.
- New command `horsies skills install --target DIR [--force]`. It copies
  the skill folder from the installed package to `DIR/horsies/`. `--target`
  is required, because each agent tool reads a different skills directory.
  The command leaves an identical copy as it is, refuses to replace a copy
  that differs unless `--force` is given, and exits with code 1 on any
  failure. `get-docs` has a new option `--ref main`.
- The release workflow checks that the built wheel contains the skill
  folder.
- Three operations guides are new: Atomic Enqueue and Topology, Deploying Code
  Changes and Testing. The Testing guide documents `HORSIES_SUPPRESS_SENDS`.
  Two guides are new: Async Frameworks and Start a Workflow Once per Entity.
- **`TaskSendErrorCode.IDEMPOTENCY_KEY_CONFLICT` is a new member.** A send
  whose idempotency key is reserved by another task with a different
  command returns `TaskSendIdempotencyKeyConflict` instead of
  `ENQUEUE_FAILED`. Its `owner_task_id` names the task that holds the key.
  The retry methods accept the error; a retry after the reservation ends
  is accepted. An exhaustive `match` on `TaskSendErrorCode` needs an
  `IDEMPOTENCY_KEY_CONFLICT` case.
- **The `retryable` flag of a failed conflict verification follows the
  cause.** When an enqueue's task id conflicts and the query that compares
  the stored payload fails, `ENQUEUE_FAILED` carries the driver
  classification of that error, as at every other driver site. Before,
  `retryable` was always `True`.
- **A retry that changes the idempotency key of a sent task id returns
  `PAYLOAD_MISMATCH`.** Before, it returned `ENQUEUE_FAILED`, which the
  retry methods accept, and a retry of it could not succeed while the task
  row was live.
- **Sync `close()` inside a running event loop closes nothing.** It returns
  `ASYNC_CONTEXT`, and the sync runner keeps its state. Before, it ran on the
  sync runner, returned `CLOSE_FAILED` after 5 s when that loop had made
  broker calls, and then stopped the runner.
- **`app.check(live=True)` inside a running event loop reports `HRS-217`
  (`CHECK_LIVE_ASYNC_CONTEXT`)** and does not connect. Before, it reported
  `BROKER_INVALID_URL` (`HRS-203`), which named the wrong cause.
- **`PostgresBroker.run_sync()` fails an assertion when it is called on a
  thread that runs an event loop.** Nothing runs, and the sync runner does
  not start. Before, it blocked that loop until the call completed.
- **The async send, schedule and result methods call the broker without an
  `except Exception`.** This matches their sync forms. The send and schedule
  methods also call `app.get_broker()` without a catch. The only other
  call inside a `try` is the `horsies scheduler` command, a process
  boundary: it logs the error, closes the broker and exits with status 1.
- **Statement errors do not show bound values.** The broker's engines are
  created with `hide_parameters=True`. A failed statement shows
  `[SQL parameters hidden due to hide_parameters=True]` in place of its
  values in `err.message`, in `str(err.exception)`, in tracebacks, and in
  `echo=True` logs. Before, the error text held up to 300 characters of each
  value, which included task arguments and results. The values stay in the
  exception's `params` attribute.
- **The worker's finalize error log does not print the task result.** The
  three log lines for a finalize stage that fails print the result's length
  as `result_json_chars` in place of `result_json_str`. The retry still
  reads the full result from the error data.
- **Validation failure text does not contain the refused value.** Before,
  the text of a pydantic `ValidationError`, with each input value, went
  into stored `TaskError` messages and data, the attempt error text,
  workflow node errors, log lines and returned errors. Now each failure is
  `<loc>: <msg> [<type>]`, at most 10 per error, then `(+N more)`. A
  message part that comes from the input is written as `<input>`; text
  that a validator writes is kept as written. For a task kwarg, `<loc>`
  starts with the kwarg name. A flattened `TaskError.exception` uses the
  same text in `message`, `repr` and the traceback, for each
  `ValidationError` in the printed chain or in an exception group. A key
  from the input can still be part of `<loc>`: for a dict or mapping
  type, and for a key that `extra='forbid'` refuses.
- **The Syce Overview page states that Syce shows live tasks only.** Syce code
  and SQL do not change.

### Removed

- **`ErrorCode.WORKFLOW_SUBWORKFLOW_BUILD_WITH_BINDING` (`HRS-023`).** No
  code raised it. The number is retired and is not used again. The skill
  rule that `build_with()` must accept `*_args` and `**_kwargs` is removed;
  no such check exists.
- **Unused history codecs.** `core/history/archive/rerun_input.py`,
  `encode_result_envelope` and `encode_attempt_snapshot` had no caller in the
  library. SQL functions write the stored bytes, and `decode_input_envelope`
  reads a stored rerun input.
- **Unused archive helpers.** `select_result_payload`, its result types,
  `decode_history_row_version`, and the registry accessors `is_retained` and
  `retained_versions` had no caller in the library. `RETAINED_ARCHIVE_VERSIONS`
  stays: the transcode decoder set reads it.
- **The docs page Operational Indexes.** It indexed terminal rows of
  `horsies_tasks`, and the live table no longer holds them.

### Fixed

- **A timeout or a crash in one child no longer touches other tasks on the
  worker.** Before, one lost child broke the shared pool, and every started
  task on that worker failed with `WORKER_CRASHED`. Now only the task of that
  child is recovered, and only that slot starts a new child. (#375)
- **A child stops when its worker dies.** Before, the child ran its task to the
  end, sent heartbeats, and wrote to the row with no parent to read the result.
  (#410)
- **SIGTERM to every process no longer fails running tasks.** Heroku and systemd
  `KillMode=control-group` signal the whole tree. Children now ignore SIGTERM
  and SIGINT, and the worker drains them. (#411)
- **A timeout kill cannot reach the next task.** The kill is bound to the task,
  so it does nothing once the result is read. (#413)
- **A timeout kill reaches the subprocesses of the task.** The kill goes to the
  session of the child. A subprocess that calls `setsid` leaves that session.
  (#414)
- **A forked helper cannot hide a dead child.** The worker takes a child's death
  from the process exit, not from the socket. (#415)
- **The docs say what `SuccessPolicy.optional` does.** The field records which
  nodes may fail, and it has no runtime effect: the engine stores it and reads
  only the required nodes of each case. A node that no case requires does not
  change the result, with or without `optional`. Before, the docs said that
  `optional` excludes a node from failure accounting.
- **Phase-2 recovery progresses a failed node whose stored error does not
  decode as a `TaskError`, and it records the cause.** The recovery records
  `RESULT_DESERIALIZATION_ERROR` with the cause in the message. A stored
  result envelope that does not validate and stored text that is not JSON get
  the same error. The log names the refusal. Before, the
  `ValueValidationError` of the decode rolled back the recovery of that row
  on each pass, and the node did not progress. Text that is not JSON recorded
  the error that the terminal status names.
- **A workflow keeps the cause when the stored result of its first failed task
  does not parse.** This applies to text that is not JSON, a result envelope
  that does not validate, and an error that does not decode. The workflow
  error is `RESULT_DESERIALIZATION_ERROR` with the cause in the message.
  Before, the cause was lost, and the workflow took a NULL error or
  `WORKFLOW_SUCCESS_CASE_NOT_MET`.
- **A lone surrogate in the text of a node failure no longer loses the
  text.** The text of an exception from `build_with()` can hold one, for
  example a file name. The node now fails with the text, with the surrogate
  written as a `\udXXX` escape. Before, the node stored the fixed text
  `secondary serialization failure`. A node whose completion result does not
  encode keeps its failure text in the same way. Before, that node stored
  the text `null`.
- **The web UI no longer shows a Retry action that the server cannot run.**
  The server removed the manual task retry route, so the Retry button on a
  task detail panel could only fail. The button, its confirm text, the
  `TASK_NOT_RETRYABLE` and `TASK_EXPIRY_PASSED` conflict codes in the UI
  types, and the `--enable-actions` help text for retry are removed. To run
  a terminal task again, use the rerun API.
- **A task cancel accepts every form of a task id that Python reads as a
  UUID.** A form such as `urn:uuid:<id>` returned `DB_OPERATION_FAILED`. The
  cancel now uses the canonical id text, and the result carries it.
- **A cancel of a task in history reads only the status and the workflow
  flag.** A history row whose attempt snapshot does not decode no longer
  fails the cancel.
- **The web UI banner in the `CUTOVER_REQUIRED` schema state no longer
  reports a version mismatch.** The stored and expected versions are equal in
  this state. The banner now names the one version, says that the offline
  task-history cutover is not complete, and tells the operator to run the
  cutover stages through tighten and validation. The `MISMATCH` banner is
  unchanged. `GET /api/meta` has a new field `schema_state` (a `SchemaState`
  value); the UI reads it and no longer derives the state from the versions.
- **The agent skills in the wheel and the docs state the codes and signatures
  that the code uses.** A raised exception in a task gives
  `UNHANDLED_EXCEPTION`; `TASK_EXCEPTION` means the task returned `None`, or
  the worker caught an exception outside the task wrapper. An `auto_retry_for`
  that lists only `TASK_EXCEPTION` does not retry a raised exception, so the
  examples now list `UNHANDLED_EXCEPTION`. The skills also list
  `schedule_async` and `retry_schedule_async`, state the `RetryPolicy`
  constructor rules, type the broker URLs as `SecretStr`, put
  `paused_workflow_auto_cancel_after` on `AppConfig.retention`, and give
  `HandleResult` as the return type of `WorkflowHandle.status()` and
  `.tasks()`.
- **Each docs list of an enum's members holds every member.** The docs
  site, the skills files and `llms.txt` now list `OutcomeCode.TASK_EXPIRED`,
  `TASK_TIMEOUT` and `WORKFLOW_EXPIRED`, `ContractCode.NO_TYPE_AVAILABLE`,
  all 21 `BrokerErrorCode` members, and `SchemaState.CUTOVER_REQUIRED` where
  they were missing. The errors page adds HRS-105 and HRS-213 to HRS-215,
  and tables for
  `WorkflowStartErrorCode` and `HandleErrorCode`. `llms.txt` adds HRS-016,
  HRS-017, HRS-031, HRS-032, HRS-104, HRS-105 and HRS-213 to HRS-216.
  HRS-104 means a pre-decorated task function (it has a `__wrapped__`
  chain), not a function decorated by another app. A unit test reads each
  list and fails when a member is missing or extra, or when a member list
  has no marker comment.
- **`TaskHandle.get_async()` at the event loop limit returns
  `RetrievalCode.EVENT_LOOP_LIMIT`, not cached.** In 0.5.5 it returned
  `OperationalErrorCode.BROKER_ERROR`, with `broker_code` `EVENT_LOOP_LIMIT`
  in `data`. `WorkflowHandle.get_async()` already returned
  `RetrievalCode.EVENT_LOOP_LIMIT`. The sync `TaskHandle.get()` runs on the
  sync runner loop, which never reaches the limit.
- **`close_async()` does not block its event loop while it stops the sync
  runner.** The stop joins the runner thread for up to 2 s; it now runs on a
  worker thread through `asyncio.to_thread()`.
- **The sync bridge debug log no longer holds call arguments.**
  `LoopRunner.call` logged `Calling <function> with args: ... and kwargs:
  ...` at `DEBUG`. For a sync `send()` or `schedule()` the arguments hold
  the task's serialized kwargs, so task input went into the debug log. The
  line now names the function only, and it no longer formats every argument
  on each call when `DEBUG` is off.
- **Every JSON parse in the library goes through `codec/json_io.py`, and
  `loads_json` refuses a number outside the finite binary64 range and a lone
  UTF-16 surrogate.**
  - A literal such as `1e9999` parsed to `inf`, because `parse_constant` sees
    only the tokens `NaN`, `Infinity` and `-Infinity`. An enqueue from raw
    JSON text then stored the token `Infinity` in the rerun-input envelope,
    which is not JSON, and a rerun copied it into a new row that the worker
    refused. Each reader now refuses the literal: `enqueue_async` returns
    `INVALID_INPUT` or `INVALID_TASK_OPTIONS` and writes nothing, the worker
    returns `WORKER_SERIALIZATION_ERROR`, and cutover preparation counts the
    row as a decode failure. A rerun of a stored envelope with a non-finite
    number returns `RerunInputCorrupt` and writes nothing. A literal that
    underflows, such as `1e-9999`, still parses to `0.0`.
  - An escape such as `\ud800` decoded to a string that UTF-8 cannot encode,
    so the failure came later: one such row aborted a cutover preparation
    batch, and a rerun of a stored envelope raised `UnicodeEncodeError`. Each
    reader now refuses the value: `enqueue_async` returns `INVALID_INPUT` and
    writes nothing, the worker returns `WORKER_SERIALIZATION_ERROR`, cutover
    preparation counts the row as a decode failure, and a rerun returns
    `RerunInputCorrupt`. `dumps_json` already refused such a string. A history
    read refuses it too, as `invalid_json`. A surrogate pair such as
    `\ud83d\ude00` is one valid character and stays accepted.
  - A history read refuses a stored result or attempt snapshot that is not
    strict JSON: `NaN`, `Infinity`, a number outside the finite binary64
    range, an integer over 4300 digits, an empty payload, or bytes that are
    not UTF-8. A result read returns `INVALID_JSON_PAYLOAD`, as a read of a
    live task does, and `get_task_detail` returns
    `HISTORY_CONTRACT_VIOLATION`. Before, the archive reader accepted `NaN`
    and `Infinity`, and an oversized integer raised a raw `ValueError`.
    `CorruptArchiveValue.detail` for these failures is now `invalid_json`, not
    an exception class name. `plan_rows_from_explain` raises
    `HistoryContractError` for the same text.
- **`decode_input_envelope` returns `InputEnvelopeCorrupt` for an integer
  over the parse limit of 4300 digits.** Before, it raised `ValueError`.
- **`prepare_legacy_batch` no longer aborts on a row that breaks an enqueue
  rule.** An empty task or queue name, or a priority outside 1..100, raised a
  raw `ValueError` out of the batch, so one row stopped every row around it and
  the error did not name it. The row now stays unprepared, and
  `PreparationBatch.refused_rows` names it with the rule. The walk ends in the
  new `PreparationBlocked`, which counts the rows that remain, not in
  `PreparationComplete`. Repair the rows and run preparation again; the tighten
  refuses while any remain.

## 0.5.5 — 2026-10-28

### Upgrade notes

- **No schema change.** The schema stays at v51.
- **Code that reads `PostgresBroker.session_factory`, `.async_engine` or
  `.listener` must change.** Call `await broker.select_resources()` on the
  event loop that uses the resources, and match its `Ok` or
  `Err(EventLoopLimit)`.
- **An exhaustive `match` on `BrokerErrorCode`, `TaskSendErrorCode`,
  `WorkflowStartErrorCode`, `HandleErrorCode`, `MonitoringQueryErrorCode`,
  `TaskActionErrorCode` or `RetrievalCode` needs an `EVENT_LOOP_LIMIT` case.**

### Changed

- **Sync workflow calls stop when the broker's sync runner stops.** After
  sync `close()`, or `close_async()` after any sync call, `spec.start()`
  returns `INTERNAL_FAILED`, the sync `WorkflowHandle` wrap methods and
  `pause_workflow_sync` / `resume_workflow_sync` return `LOOP_RUNNER_FAILED`,
  and `WorkflowHandle.get()` / `result_for()` return a `BROKER_ERROR`
  result. Sync task calls already behaved this way. Before, sync workflow
  calls continued on a process-wide event loop.
- **A broker keeps one resource set per open event loop.** A set is a
  runtime engine with its pool, a session engine when `session_database_url`
  differs, and a listener. Sync calls use the set of the broker's own sync
  runner loop. A set is built on the first call from its loop, the set of a
  loop that closed is released at the next broker call, and `close_async()` /
  `close()` close every set. A process that makes broker calls from two loops
  can open twice the connections of one loop; Broker Config → Event Loops
  gives the ceiling.
- **`EVENT_LOOP_LIMIT` is a new member of `BrokerErrorCode`,
  `TaskSendErrorCode`, `WorkflowStartErrorCode`, `HandleErrorCode`,
  `MonitoringQueryErrorCode`, `TaskActionErrorCode` and `RetrievalCode`.** A
  broker serves at most 5 open event loops besides its sync runner loop. A
  call from one more open loop returns this code and runs nothing; repeating
  it on that loop returns the same code until one of those loops closes.
  `send()` keeps the code instead of folding it into `ENQUEUE_FAILED`, `get()`
  does not cache it, and the web task actions return HTTP 503.
- **`PostgresBroker.session_factory`, `.async_engine` and `.listener` are
  removed.** `await broker.select_resources()` returns the running loop's
  `BrokerResources` (engine, session factory, session engine, partition
  maintenance database, and `ListenerEnabled` or `ListenerDisabled`), or
  `Err(EventLoopLimit)`.
- **A `PostgresListener` call from a loop other than its owner loop fails an
  assertion** instead of raising `RuntimeError`. `listen()`,
  `listen_payload()` and `listen_many()` return
  `Err(LISTENER_SUBSCRIBE_FAILED)` when a concurrent reset tears down the
  dispatcher connection during the call; before, they raised `RuntimeError`.

### Fixed

- **Sync workflow calls and sync task calls share one sync runner.**
  `spec.start()`, the sync `WorkflowHandle` methods and
  `pause_workflow_sync` / `resume_workflow_sync` now run on the broker's own
  runner, the same one that `send()`, `TaskHandle.get()` and the app's sync
  pings use. Before, they ran on a second, process-wide event loop that
  shared the broker's connection pool and listener. A sync call that waited
  for a pool connection returned by a call on the other loop waited until
  `pool_timeout` (30 s by default); after that, every pool wait from the
  other loop failed at once with "bound to a different event loop"
  (`ENQUEUE_FAILED` from `send()`, `INTERNAL_FAILED` from a handle). The
  listener bound to the first loop that used it: after a sync workflow
  `get()`, `app.ping_workers()` returned `WORKER_PING_FAILED` for the rest of
  the process, and result waits from the other loop fell back to polling.
- **Sync and async calls in one process no longer share a pool or a
  listener.** Before, an async call that held the only free pool connection
  made a sync call wait until `pool_timeout` (30 s by default); after that,
  pool waits from the other loop failed at once with "bound to a different
  event loop". The listener bound to the first loop that used it: result
  waits from the other loop fell back to polling, and `ping_workers()` from
  the other loop returned `WORKER_PING_FAILED`.
- **A broker used from successive event loops**, such as repeated
  `asyncio.run()` calls or function-scoped pytest loops, gets a new pool and
  listener on each loop. Before, after one pool wait on an earlier loop, every
  pool wait from a later loop failed with "bound to a different event loop".
- **`PostgresListener.close()` from another loop after the owner loop closed
  closes both listener connections.** Before, it logged a warning and left
  them open.

## 0.5.4 — 2026-10-20

### Upgrade notes

- **The schema advances from v36 to v51** when the first 0.5.4 process starts.
  Mixed 0.5.3 and 0.5.4 fleets are not tested: stop every horsies process
  (workers, schedulers, web), then start 0.5.4.
- **Schema v37 refuses unknown workflow node statuses.** Before it adds a
  CHECK for the seven `WorkflowTaskStatus` values, activation reads every
  node. A node with another status (for example `CANCELLED`, which the
  phase-two function accepted before) stops the upgrade with
  `WorkflowNodeStatusMigrationError` and changes nothing. Correct those rows,
  then start again.
- Index removals (`DROP INDEX CONCURRENTLY`) and index builds
  (`CREATE INDEX CONCURRENTLY`) do not block claims, enqueues or finalizes.

### Changed

- **A FAILED workflow stores no result.** `MARK_WORKFLOW_FAILED_SQL` writes
  `result = NULL`, and the final result is built only for a COMPLETED
  workflow. For a FAILED sub-workflow, `SubWorkflowSummary.output` is `None`.
  The Rust runtime stores `NULL` in the same case.
- **Enqueue validates the whole `retry_policy`.** `enqueue_async`, workflow
  node promotion and the workflow fast-path root validate the policy as
  `RetryPolicy` in strict mode (no type coercion, no unknown fields, the
  model's strategy rules). A malformed policy is refused with
  `INVALID_TASK_OPTIONS` before any write; the message names each failing
  field. Refused now, accepted before: a partial policy such as
  `{"max_retries": 3}`, which stored 3 retries but never retried because
  `auto_retry_for` was missing; `max_retries` outside 1..20 inside a policy
  (no policy still means 0 retries); and a policy that is not an object.
  Options built from `RetryPolicy` (every `.send()`, workflow and scheduler
  path) always pass.
- **`PostgresConfig.tcp_user_timeout_ms`, default 30 000.** Sets libpq
  `tcp_user_timeout` on the broker pools, the child-process pools, the
  `LISTEN` connections and the monitoring listener. A write to a connection
  that died without a reset now fails after 30 s instead of the kernel
  retransmission limit (about 924 s on Linux with `tcp_retries2=15`); the
  pool then opens a new connection. A long query is not affected. With
  keepalives on, an idle dead connection is closed at about 40 s instead of
  60 s. `0` uses the operating system default. Applies on Linux only.
- **Broker connections run with `jit = off`** where the session keeps the
  setting: the runtime pool (not in PgBouncer transaction mode), the session
  pool, and the single-connection engine. On a fresh database the partition
  coverage probe costs 123,447, above the default `jit_above_cost` (100,000).
- **The monitoring status cards are cached for 10 seconds per scope.**
  `/api/tasks/stats` counts can be up to 10 seconds old.
- **Worker health reports `completion_candidate_yield`**: completion
  candidates per workflow scanned by the global recovery audit.
- **`forever` history uses one open-ended leaf.** Partition coverage stops
  creating one daily `forever` leaf per day. Closed, empty daily `forever`
  leaves are detached and dropped by the prune pass, at most 32 per pass.

### Fixed

- **Partition maintenance under a session time zone other than UTC.**
  Catalog anchors are decoded to UTC. Before, under `Europe/Berlin`, the
  leaves whose bound is in the repeated hour of 2026-10-25 failed with
  `METADATA_MISMATCH` on every pass; the heartbeat and `forever` sweeps
  failed on the fold day; and relocation west of UTC named leaves for the
  wrong day. Leaf bounds and names now refuse a value that is not in UTC.
- **A pause that races a resume no longer strands a node.** The abandon
  functions lock the workflow row and apply only while the workflow is still
  `PAUSED`. Before, a resume that committed between the status read and the
  abandon left the node `READY` with no task while the workflow was
  `RUNNING`, until workflow recovery ran (30 s by default).
- **The child pre-start stop writes the node only when its transition
  applied.** For a PAUSED workflow, the node is reset to `READY` only when the
  abandon applied; for a CANCELLED workflow, the node is marked `SKIPPED` only
  when the cancel applied, and after it. Before, a lost claim or a row that
  ended another way still had its node rewritten.
- **Worker start no longer fails when its children start at different
  times.** Each warmup call waits at a barrier with one party per child, so
  one round of calls reaches every child. Before, a child that finished its
  initializer more than about 0.6 s after the others failed the start with
  `worker child warmup started 1/2 process(es)`, and the start path does not
  retry that error. A child later than 20 s now fails with a
  `WarmupIncompleteError` that names the barrier.
- **Schema lock waits do not hold a snapshot.** A broker that waits for the
  schema lock polls `pg_try_advisory_lock` every 25 ms, so it cannot block
  the lock holder's `CREATE INDEX CONCURRENTLY`.
- **The finalizing marker is fenced to the claim generation**, so a stale
  attempt cannot stamp a re-claimed row.
- **A retried task keeps its node's first `started_at`.** The node handoff
  writes the node only when it is not already `RUNNING`.
- **The scheduler runs with a one-connection runtime pool.** Its lock
  transactions use a private single-connection engine.
- **The claim loop wakes when a finalizer ends**, so a requeue to `PENDING`
  or an expiry before start does not wait for the next poll.
- **Workflow node status is constrained to the seven `WorkflowTaskStatus`
  values**, and the phase-two function no longer accepts `CANCELLED`.
- **Pending-expiry outcomes come back in deadline order.**
- **A transcode target must be a version this build can decode.**
- **History writers that take outside values check the history column
  rules first.** Cutover relocation refuses a legacy row that breaks a rule
  with `RelocationRuleViolation`; transcode refuses a target version below 1,
  a codec outside 1..64 bytes, and a forward rerun-input frame that would not
  fit.
- **Rendered staged readers carry the manifest stamp they were rendered
  from.** Publication health and the coverage pass compare it, so a reader
  rendered by an older release is republished.

### Performance

- **Claim.** Each eligibility arm and the merge are limited to the smallest
  of the claim budget, the queue's remaining cap and the batch limit, and the
  claimed rows come back in order. The candidate selection runs as a
  generic-plan helper. The paused or cancelled workflow lookup reads each
  workflow by primary key.
- **Recovery.** A partial index on nonterminal workflow nodes serves the
  recovery probes: a workflow with 1,001 terminal nodes no longer scans its
  terminal entries. The global audit probes for any node only when no
  nonterminal node exists (a page of 200 workflows examines 200 node rows
  instead of 400).
- **Phase two** plans its history lookup once per connection.
- **Result reads.** `get_result` and `TaskHandle.get` read a task result
  through one staged reader statement (`horsies_task_result_staged`): a
  terminal live task takes 1 statement instead of 2, a task in history 1
  instead of 3.
- **Workflow finalize** reads its inputs once and the parent link with the
  status. The pause paths and finalize leave the `workflow_done` NOTIFY to
  the status trigger.
- **History moves** encode each attempt snapshot once and hash a result once.
  A batch move hashes its result once per batch instead of once per row.
  Cutover relocation encodes each snapshot once.
- **The duplicate-identity guard** probes only the leaves that can hold the
  id (by UUIDv7 birth time); ids from a producer clock ahead of the terminal
  time are recorded in an exception table.
- **Reader publication.** The manifest is written in one statement; a
  coverage pass publishes once instead of once per created leaf (2 new
  classes × 61 leaves: 241 publications and 53.7 s became 1 publication and
  6.1 s); a detach republishes only when the readers changed. A partial index
  serves the leaf catalog's active records.
- **Removed objects with no reader:** 2 task retention indexes, 3 redundant
  workflow-node indexes, the task update notify trigger on cut-over
  databases, the 24 single-column CHECKs of the history table (the writers
  hold those rules; the 8 cross-column CHECKs stay), and the task retention
  statistics.

## 0.5.3 — 2026-08-26

### Fixed

- **Global recovery scans now have bounded work.** Durable `(created_at, id)`
  cursors give each scan cycle a fixed upper bound. A global pass audits at
  most 200 `RUNNING` workflows. An orphan-task pass audits at most 500 live
  workflow tasks. Page claims prevent duplicate global scans, while
  workflow-tree recovery stays uncapped inside the requested tree. Schema v36
  adds exact partial recovery indexes and serializes their concurrent repair.
  `RecoveryConfig.orphan_task_audit_interval_ms` sets the orphan-task audit
  interval and defaults to 60 seconds. Worker health reports scan work,
  duration, refusals, and errors.

- **Partition maintenance now requires the session-capable database path.**
  It uses the same direct engine as schema DDL and `LISTEN`/`NOTIFY`.
  Leaf advisory locks are nonblocking. Relation lock waits return a typed busy
  result after a bounded wait. Cancellation closes a connection when lock
  ownership is not certain. Each changed leaf commits before the next leaf or
  retry starts. A healthy complete coverage check uses one set-based catalog
  query. Ten declared retention classes with the default horizons stay within
  three SQL statements on this path.

- **Partition coverage now verifies complete physical conformance.** The
  physical partition bound must match both the catalog and the requested
  interval. Task lookup and enqueue-order indexes must have the required
  validity, columns, collation, operator class, and sort order. Index repair
  locks and rechecks the exact index relation before removal. Loader
  publication uses a final transaction and compares all manifest metadata.
  Partition health uses the same bound and index conformance rules.

### Changed

- **Fresh unkeyed enqueues now use one constant SQL statement and one
  `AUTOCOMMIT` round trip.** The keyed reservation transaction and conflict
  checks are unchanged. Task options are parsed once per enqueue. With
  `send_async`, 64-way concurrency, a pool size of 10, and local PostgreSQL 18,
  throughput increased from 880 to 2,105 sends per second and CPU time fell
  from 1.08 ms to 0.43 ms per send.

## 0.5.2 — 2026-08-12

### Added

- **Per-queue retention: `AppConfig.retention.queue_retention`.** Maps a
  queue name to how long a task sent on it keeps its history record, or to
  `None` to keep it forever. A queue with no entry is unchanged and takes
  the immutable 30-day class. The duration is part of the class the mapping
  derives (`emails` at seven days is `q_emails_7d`), so remapping mints a new
  class rather than redefining one and records enqueued under the previous
  mapping age out under the promise they were given. `q_` is reserved: a
  `retention_classes` key may not use the prefix. The class is resolved at
  the send and snapshotted on the row, so a retry replays the class its
  original send chose. Precedence is the explicit `retention_class_key`
  (including an explicit `standard_30d`), then the queue's mapping, then
  `standard_30d` — omitting the argument now means "the queue's mapping if
  there is one", which is the behaviour change for anyone who maps a queue.
  The direct successor to 0.4.x's
  `RecoveryConfig.queue_terminal_record_retention_hours`.

### Fixed

- **A monitoring filter change no longer evicts the panels it scopes.** Every
  aggregate is keyed by the filters it is scoped to, so changing one started a
  query with nothing cached under the new key and the panel rendered nothing
  until it landed — taking its row off the page and putting it back, shifting
  the page below it twice per filter change. `useTaskStats`, `useFacets` and
  `useWorkflowRuns` now keep the previous scope's data across a key change, as
  `useTasks` and `useBreakdown` already did. The status strip also holds its row
  before any counts exist, since `task_stats` always returns all seven lifecycle
  statuses including zeros.

- **Schema v35 is an offline upgrade for existing 0.5.0 and 0.5.1
  databases.** Stop producers, workers, schedulers, and monitoring/web before
  the first v35 migration starts, and keep them stopped through validation;
  there is no rolling-upgrade path. The `forever` conversion uses
  non-concurrent partition DDL and rebuilds the legacy leaf's task-ID and
  enqueue-order indexes in the migration transaction. Its window therefore
  depends on blocking transactions and the complete legacy `forever`
  population, even though only current-day rows move. A 0.5.1 worker does not
  create the daily `forever` coverage required by v35 and must not remain
  connected after conversion. Do not rerun the 0.5.0 cutover: after migration,
  run `validate_cutover` in a committing transaction and restart only after it
  writes `task_history_v1_validated_v1`. Fresh databases require no offline
  conversion.

- **Schema v35 separates migration completion from offline-cutover
  completion.** The integer schema watermark no longer authorizes a fleet by
  itself. Post-cutover validation writes the versioned
  `task_history_v1_validated_v1` attestation only after every structural check
  passes; tighten no longer writes it, and the earlier `task_history_v1`
  marker is not accepted. Worker startup and monitoring actions require both
  the exact supported schema version and the validated attestation. A database
  at a newer schema version is refused.

- **Bounded history windows can prune the `forever` class.** The class is a
  RANGE-subpartitioned parent. Existing pre-v35 rows before the current UTC
  day remain in one bounded legacy leaf; only current-day rows move during
  conversion, and subsequent rows use daily leaves. Offline relocation routes
  older classless rows into that existing legacy leaf instead of attempting an
  overlapping daily partition. This removes the per-request scan of the
  complete forever population without another terminalization-path index.

- **UUIDv7 birth time is a lookup hint, not an absence proof.** Staged history
  readers probe birth-compatible leaves first, then every skipped leaf before
  returning absence. A caller-supplied task UUID whose embedded clock differs
  from the enqueue clock remains readable.

- **A task-ID conflict cannot leave a live idempotency reservation without an
  owning task or an unbound successful key.** After exact-ID payload
  verification, a keyed retry atomically binds the existing live task to the
  claimed key. A later fresh-ID retry replays that task, and a task already
  bound to a different key is refused.

- **`WorkflowStatus.EXPIRED` is terminal across result waits, notifications,
  and subworkflow propagation.** Paused-workflow expiry stores a structured
  `WORKFLOW_EXPIRED` error. Handles also decode the plain-text expiry value
  written by 0.5.0 and 0.5.1.

- **Monitoring pagination and aggregates no longer return plausible but false
  results.** Requests with `offset + limit > 500` are refused explicitly
  instead of querying only 500 rows and returning an empty later page.
  Nullable descending history sorts use `NULLS LAST`, matching the live-side
  merge. Facet counts are summed across live and history before global ranking
  and capping, selected error families are filtered before their code cap, and
  error-category totals use uncapped category counts.

- **History task detail verifies result envelopes before decoding them.** The
  task-info path now enforces the stored result digest and envelope metadata,
  matching the raw-result path.

- **Partition detach and finalize always carry a statement timeout.** The
  heartbeat sweep's detach and the interrupted-detach finalize both took an
  unbounded wait: `statement_timeout_ms` defaulted to `None`, so a call site
  that omitted it waited on a conflicting lock with no bound while holding the
  cluster-wide maintenance gate. A blocked `DETACH PARTITION ... FINALIZE` is
  the worse of the two — PostgreSQL refuses every further detach on a parent
  while one is pending finalization, so the stall propagates to that parent's
  whole retention sweep. The finalize command gained the field, the executor
  applies and restores it, and the default is gone from both commands: `None`
  still means unbounded, but only where a call site writes it.

- **A leaf the catalog names and the database no longer has stops failing
  every finalize.** The staged history readers are generated from the leaf
  catalog, and PostgreSQL does not validate PL/pgSQL bodies at `CREATE`, so a
  reader naming a relation dropped out of band built successfully and failed at
  execution — inside the provenance probe on the terminalization path, which
  made one missing leaf fail every finalize in every queue and every retention
  class. The probe list is now filtered by relation existence when the manifest
  is built, so republication is self-correcting, and the maintenance pass
  republishes when the published readers name a relation that no longer
  resolves rather than only when a leaf was created. The vanished leaf is named
  on the coverage health surface and logged at warning level. The catalog row
  is left untouched: a leaf that disappeared behind the manager's back is an
  operator's decision, and stamping it dropped would erase the evidence. The
  history that leaf held is unreadable. A leaf inside the coverage horizon
  cannot be recreated while its catalog row survives, so that class gains no
  new partitions until an operator resolves the conflict; other classes are
  unaffected.

- **A destroyed leaf's tasks are no longer reported as too old to keep.**
  `predates_retained_floor`, which reaches the rerun surface, is derived from
  the attached leaf catalog rather than from the published probe list. The two
  differ by exactly the leaves whose relation was dropped out of band, and
  those leaves did retain history until someone removed it, so answering from
  the probe list would present an accidental drop as ordinary ageing.

- **Retention configuration errors carry their own error code.** Every refusal
  from `AppConfig.retention` — an unusable queue name or class key, a
  non-positive or fractional duration, a reserved or duplicated class key, a
  key too long for the relation names it is spliced into, and a `queue_retention`
  mapping naming a queue the deployment does not have — now reports
  `CONFIG_INVALID_RETENTION` (`HRS-216`). These answered with
  `CONFIG_INVALID_RECOVERY` (`HRS-204`), left over from when the fields lived on
  `RecoveryConfig`, and the queue cross-check answered with
  `CONFIG_INVALID_QUEUE_MODE` (`HRS-200`). Setting a moved field on
  `RecoveryConfig` still reports `CONFIG_INVALID_RECOVERY`: that refusal belongs
  to the object that no longer has the field.

- **The e2e suite honours a database URL override.** Its modules built the
  local fallback URL as the `default` argument of `os.environ.get`, so the
  fallback was evaluated before the override was chosen and a missing
  `DB_PASSWORD` raised `KeyError` at import even when the override was set and
  was the value that would have been used. Resolution is lazy and shared, and
  the failure names both ways out.

- **A worker ready-check that raises is reported, not swallowed.** The e2e
  helper retried a raising probe and discarded the exception, so a probe that
  could never succeed was indistinguishable from a slow worker and surfaced as
  a startup timeout. The last failure is now carried into the timeout message.

- **Per-queue retention now applies on every enqueue path.** `.schedule()`,
  `.schedule_async()`, a `TaskSchedule` firing on its cron, and a workflow
  node's backing task resolve the queue mapping exactly as `.send()` does,
  with the class chosen at enqueue. Previously only the immediate sends
  resolved it, so the same task landed a different retention class
  depending on how it was enqueued, and nothing reported the divergence.
  A cron fire resolves from the scheduler process's own configuration; a
  workflow node from the queue its node runs on.

- **An explicit retention choice on a delayed send is honored.**
  `with_options(retention_class_key=None).schedule(...)` asked for the
  record to be kept forever and the record was deleted at 30 days; a named
  class was discarded the same way. The delayed methods never carried the
  option. `idempotency_key` rode the same gap and is carried with it.

- **Worker startup registers queue-derived classes.** Startup registered
  declared classes only, so a task sent on a mapped queue before any
  maintenance pass had no partition to move into at terminalization. The
  window is not one tick: the periodic pass sits behind the cluster-wide
  maintenance gate, which can deny.

- **A failing retention class no longer stops heartbeat coverage or the
  classes after it.** Containment previously covered raised exceptions in
  history-class leaf coverage and nothing else. A *returned* refusal still
  ended the pass, and every queue-derived key sorts before `standard_30d`,
  so the feature made the adverse ordering systematic rather than
  incidental. Heartbeat coverage ran after the failure report and so was
  skipped entirely — and heartbeat leaves gate worker startup, so one
  poisoned class row could leave a restarted fleet unable to come back.
  Each class now runs inside a savepoint, so a database-level error rolls
  back to that savepoint instead of poisoning the caller's transaction and
  taking the pass down with it.

- **A queue named in `queue_retention` must be a queue the deployment
  has.** A misspelled queue was accepted, minted a class, and grew leaves
  and indexes on every pass forever while nothing routed into it — and the
  queue the adopter meant kept the 30-day default. Checked in both queue
  modes, refused at construction naming the configured queues.

- `RetentionChoice` is exported from `horsies`. It appears in the
  `with_options` signature, so it was a type a reader could see and not
  import.

- **A retention class key longer than 31 characters could stop partition
  coverage across a deployment.** Configuration accepted any key up to
  PostgreSQL's 63-byte identifier limit, but the key is interpolated into
  the relations the class owns and the longest of those adds 45 bytes, so
  the class registered and every later maintenance pass then raised on its
  leaf name. The pass reads registered classes from the database rather than
  from configuration, so removing the declaration did not recover it. Keys
  are now bounded at 18 characters — the point past which a derived name
  exceeds the limit — and refused at configuration with the arithmetic. Two
  shorter bands also break and are inside the bound: from 19 the index name
  is silently truncated, and at 30 and 31 both of a leaf's index names
  truncate to identical bytes and the second `CREATE INDEX` fails on a
  duplicate.

- **A failing retention class no longer denies coverage to the others.**
  Classes are served in key order and a failure inside one escaped the loop,
  so every class sorting after it stopped receiving partitions. Each class is
  now bounded on its own: the failure is recorded against its key, the
  remaining classes are served, and the pass reports a refusal naming every
  class that failed. This also restores the health signal — the refusal is a
  value the caller matches on, where a raised failure skipped that match and
  left coverage health reporting whatever the previous pass had put there.

### Changed

- **Retention configuration moved to `AppConfig.retention`.** Nine fields
  leave `RecoveryConfig` for a new `RetentionConfig`: `retention_classes`,
  `terminal_record_retention_hours`, `worker_state_retention_hours`,
  `retention_sweep_interval_s`, `retention_delete_batch_size`,
  `history_leaf_horizon_days`, `heartbeat_leaf_horizon_hours`,
  `partition_maintenance_interval_s`, and
  `paused_workflow_auto_cancel_after`.

  The two answer different questions. Recovery is about work that went
  wrong — stale claims, dead runners, the thresholds for noticing.
  Retention is about work that went right and is now history: how long
  its record survives, how partitions are kept ahead of writes, and how
  they are reclaimed. `paused_workflow_auto_cancel_after` moves with them
  because expiring a workflow that has sat paused past a declared age is
  a policy about how long a record stays actionable, not a response to a
  crash.

  Setting a moved field on `RecoveryConfig` fails at construction and
  names its new home; every misplaced field in a config is reported at
  once. There is no alias and no deprecation shim, per the pre-1.0
  posture.

  `RetentionConfig` and `RetentionClassConfig` export from `horsies`
  directly. No schema change, and the worker-state monitoring payload
  keeps its existing keys.

## 0.5.1 — 2026-08-10

### Added

- **Declared retention classes.** A deployment may declare additional
  finite retention classes in `RecoveryConfig.retention_classes`, each a
  key and a duration. The maintenance owner registers every declared
  class at startup and on each maintenance pass, exactly as it registers
  the classes the library ships, so partition DDL stays out of adopter
  hands and registration keeps a single owner. Tasks are then sent into a
  declared class with `with_options(retention_class_key=...)`.

  Declarations are validated where they are written: a key must be a
  usable identifier, must not be one the library owns (`standard_30d`,
  `forever`, `heartbeats`), must not repeat, and its duration must be
  positive. Every problem in a config is reported together rather than
  one per run. Re-declaring an existing key with a different duration is
  refused by the registration machinery and named at startup — classes
  are immutable.

  `duration` is a minimum, not an exact age: history leaves span one day
  and a leaf is dropped only once its whole day is past the duration, so
  a row survives between `duration` and `duration + 1 day`. Sub-day
  durations are accepted and never under-retain, but cannot expire faster
  than daily partition granularity allows.

### Changed

- Send-time retention validation widens from the two shipped classes to
  the set this deployment declares. The check stays process-static and
  costs no database round trip, which makes the contract per-process:
  a process whose config omits a class refuses it even if another
  deployment registered that class in the same database. The rerun
  path's registry lookup is unchanged.

## 0.5.0 — 2026-08-10

Task-history live/history split. Schema v34. **This release requires an
offline cutover for existing deployments**: stop all units, upgrade the
package, run migrations, run the cutover program, start units. Fresh
installs are born at the cutover's end state; the history subsystem is
dormant until invoked and adds no cost to deployments before cutover.

### Changed

- **Workflow retention removes unconsumed phase-2 evidence with the
  workflow.** A terminal task hands its workflow node's progression to
  an outbox, and deleting the workflow deletes any evidence still
  waiting there — the same disposition the consumer would have reached
  for a workflow that is already terminal. Retention is not held up by
  a stalled consumer.
- **Enqueue-time facts are required columns on a fresh install.** The
  retention class, command fingerprint, rerun-input flag and prepared
  disposition are added nullable so that an upgraded deployment's
  running fleet cannot violate them before the cutover backfills; the
  cutover's tighten stage makes them required. A database created by
  this release has no such fleet and never runs that stage, so it
  applies the same tightening at creation: the columns are required and
  their declared checks present from the first row. Upgraded
  deployments are unchanged — the columns tighten at the cutover, where
  they always did. The cutover now refuses to tighten while any live row
  carries no retention class, naming the count.
- **Terminal task records move to a partitioned history archive at
  terminalization.** The live table holds only live rows (`PENDING`,
  `CLAIMED`, `RUNNING`); completed, failed, cancelled, and expired
  tasks live in `horsies_task_history`, partitioned by retention class
  and day. Task and workflow identity columns are `uuid`; task ids are
  UUIDv7. Retention works by dropping whole partitions instead of
  deleting rows. The default retention class keeps terminal records
  30 days; passing `retention_class_key=None` at enqueue keeps a
  record forever.
- **Crashed-worker workflow recovery flows through the terminalization
  outbox.** A worker that dies between recording a task's terminal state
  and advancing its workflow node used to be found by scanning the live
  table for terminal tasks; terminalization now records the owed
  progression as it moves the task, and the reaper consumes those
  records. Same outcome, different mechanism, and the same grace window
  and per-pass bound as before.
- **Manual retry of a terminal task is removed.** A terminal record is
  immutable; re-execution is a new request through the rerun API, with
  a new task id and recorded lineage. The dashboard's retry action is
  replaced by rerun.
- **Tasks cancelled by a workflow-level cancellation carry no error
  summary of their own.** The terminal record's `error_code` and
  `failed_reason` describe the terminalization itself; requeue residue
  from earlier attempts stays in the attempt history instead of being
  frozen beside a status it does not describe.
- **Attempt rows purge with their task's history record.** At
  terminalization the attempts are archived into the history record's
  snapshot and the live attempt rows are deleted; the snapshot is the
  attempt history's only home from then on, and it ages with the
  record's retention class.
- **The dashboard's task totals are live rows plus a bounded terminal
  window.** Monitoring reads default to the last 24 hours of terminal
  history (`since`/`until` accepted, 30-day maximum); a request over
  the maximum is refused with the bound named, never silently clamped.
- **Monitoring history reads ride a per-leaf enqueue-order index.**
  Every task-history leaf carries a btree on `enqueued_at`
  (schema v34); the dashboard list's default sort merge-appends leaves
  in index order and stops at its LIMIT instead of sorting every
  matched row per call. The migration builds the index on each
  existing leaf at upgrade. The unfiltered total's history side
  becomes the planner estimate the surface already documents; totals
  under any active filter stay exact.
- **Pausing a workflow relocates its claimed tasks' terminal
  records.** Pause abandons a claimed internal task row, and the
  abandoned row terminalizes to history as `CANCELLED` with a message
  naming the pause; resume enqueues fresh rows. A node still pending
  moves nothing, and the paused workflow itself is unchanged — only
  its abandoned claimed tasks gain history records.

### Added

- **`WorkflowStatus.EXPIRED` and `paused_workflow_auto_cancel_after`.**
  A workflow paused longer than the configured age is expired by
  policy: `CANCELLED` continues to mean someone decided, `EXPIRED`
  means time ran out. The policy is opt-in (default `None`); the
  workflow's `error` column records the policy name and configured
  age. An expired child propagates to its parent exactly as a
  cancelled one. Exhaustive matches over `WorkflowStatus` gain a
  member.
- Rerun and idempotency API: re-execute a terminal task by reference
  with recorded lineage; scoped idempotency keys with a reservation
  window.
- Workers own partition coverage and pruning: heartbeat and history
  partitions are created ahead of writes at worker startup and by a
  periodic maintenance pass, and the same pass detaches and drops
  leaves whose retention class duration has elapsed — a refusal (a
  partition pinned by recovery evidence, a reader outliving the 5 s
  detach timeout) skips that leaf, surfaces with its reason in the
  `partition_pruning` health payload, and retries next pass. The
  worker role needs `CREATE` on the partition parents; a deployment
  that withholds it must run an external coverage cron.
  `run_schema_migrations` continues to govern versioned migrations
  only.
- **`retention_class_key` at enqueue.** `with_options` and both send
  paths accept it: omitted lands the immutable 30-day default class,
  explicit `None` is the only route to a forever record, and an
  unknown class name is refused at the send statement with nothing
  written.
- **Unresolvable crashed-worker recovery evidence quarantines after a
  bounded attempt count.** A phase-2 pending row whose disposition
  keeps refusing to resolve is retried for
  `phase2_quarantine_after_attempts` recovery passes (default 25,
  bounds 3–1,000), then moved to a quarantine table with its evidence
  preserved; discovery stops retrying it. Quarantined counts, rows
  over the attempt bound, and the quarantine function's refusals join
  the worker health surface beside the phase-2 pass summary.
- **`rerun_task` is importable from `horsies` directly**, with its
  command, policy, exhaustive outcome union, and `NotEligibleReason`.

### Removed

- `queue_terminal_record_retention_hours` and
  `heartbeat_retention_hours`: terminal task records age by retention
  class and heartbeats drop with their partitions. Setting either now
  fails validation naming the successor.
  `terminal_record_retention_hours` narrows to workflow records only.

### Known incompatibilities

- `syce` is not compatible with this release; compatibility returns in
  a post-0.5.0 release.

## 0.4.7 — 2026-08-05

Terminal failure-summary cleanup. Schema v26.

> Every worker calls the shared terminalization functions, so the corrected
> summaries take effect fleet-wide as soon as the first upgraded process
> migrates the schema to v26. They do not roll out worker by worker.

### Fixed

- Terminal writers own the complete final-attempt summary. Automatic retry
  clears `error_code` when it requeues a task but never `failed_reason`, so a
  task that failed, was retried, and then reached a different terminal outcome
  carried the earlier attempt's reason beside that outcome: a completed task
  could show a stale failure reason, and an expired task kept one beside
  `TASK_EXPIRED`. Locked failure now assigns its reason unconditionally — a
  NULL reason clears the column instead of preserving the old value — and the
  completion and expiry operations clear `failed_reason` at the transition.
  Per-attempt reasons remain in `horsies_task_attempts`.

### Documentation

- Corrected the retention description for workflow-backing task rows: they use
  the global window and are protected while their workflow is non-terminal;
  once the workflow is terminal, each row ages from its own terminal
  timestamp. The previous wording claimed a workflow and its task rows are
  retained as a unit.

## 0.4.6 — 2026-08-05

Task terminalization consolidation. Schema v25.

> **Rolling-upgrade prerequisite:** complete the 0.4.5 rollout on every worker
> in a deployment before installing 0.4.6. This release adds a constraint that
> requires terminal tasks to carry a terminal timestamp. The first upgraded
> process enforces it on new writes as soon as it migrates the shared schema;
> workers older than 0.4.5 do not set that timestamp, so their terminal
> transitions would fail. This ordering is per deployment, not a calendar
> delay. A full-stop deployment may upgrade directly from an earlier version
> because no older worker remains active when the migration begins.

### Added

- `horsies_tasks.terminalization_kind` records which operation ended each
  task. Replays are recognized only when the committed operation is equivalent
  to the requested transition; a terminal row produced by another operation is
  reported as a conflict rather than inferred from its status alone.

### Changed

- Terminal task transitions are owned by fifteen database functions behind one
  typed boundary. Callers receive explicit applied, replay, lost-claim,
  source-conflict, or absent outcomes instead of inferring them from row counts.
  Refusal diagnostics carry the locked values used to evaluate claim,
  staleness, deadline, and workflow-link guards.
- The schema program advances from v17 to v25 in one startup migration,
  including a one-time backfill of `terminal_at` for existing terminal rows
  before the terminal-status/timestamp constraint is validated. Installations
  may upgrade directly from v17 through every intermediate schema step.
- The measured completion, failure, workflow-success, and expiry paths remained
  within their declared statement-count, transaction, latency, and WAL budgets;
  the evidence and conditions are committed under `tests/perf/results`. The
  orphan, workflow-scoped, child-stop, and administrative-cancellation paths
  ship under correctness-only verification; their measurements remain
  available through the manual performance workflow.

### Fixed

- Sub-second task-staleness thresholds are honored at millisecond precision
  instead of being truncated to whole seconds.

## 0.4.5 — 2026-08-03

Task lifecycle release. Schema v17 (additive).

**0.4.6 adds a CHECK constraint tying `terminal_at` to terminal status.
Complete your 0.4.5 rollout on every worker before deploying 0.4.6.** The
constraint rejects terminal writes that omit `terminal_at`, which is what a
pre-0.4.5 worker produces; a deployment still running mixed versions would
fail those workers' finalize statements. The requirement is per deployment,
not a release gate — 0.4.6 ships when ready, and each deployment applies it
once its own 0.4.5 rollout is complete. A full-stop upgrade (all workers
stopped) may move to 0.4.6 from any version directly; the rollout requirement
applies to rolling restarts, where pre-0.4.5 workers would keep writing
terminal rows during the migration.

### Changed

- Workflow pause and cancellation no longer terminalize a task whose claim
  has been replaced. A task whose lease lapsed, was requeued by the reaper,
  and was re-claimed carries a new claim generation; the abandon or cancel
  now applies only to the generation it was issued against. Batch statements
  fence per task, so one batch spanning several claim transactions rejects
  only the entries whose generation moved. The child pre-start branches fence
  to their own claim. A requeued `PENDING` row under a cancelled workflow
  carries no claim to fence and is still cancelled.

### Added

- `horsies_tasks.terminal_at TIMESTAMPTZ` (schema v17): the canonical instant
  a task became terminal, assigned from database time in the same transaction
  as the terminal transition and cleared by manual in-place retry. Every
  terminal transition from this release forward records it. Eight of the
  terminal paths previously recorded no end timestamp at all, leaving terminal
  age to fall through to `updated_at`. Nothing reads the column yet;
  `completed_at` and `failed_at` are unchanged.

## 0.4.4 — 2026-08-02

Workflow retention performance release. No schema change. At 40k workflows
(35k eligible, 1-2 nodes each) / 460k tasks, a full backlog drain drops
from 12.0s across 177 statements to 0.5s across 107 (per 500-node batch:
~49k buffer reads → ~4.2k, 9ms).

### Changed

- Workflow retention batches by workflow, not by node row, in a single
  statement. Candidates come from the workflows retention index; each is
  guarded once per statement against a materialized set of workflows with
  non-terminal backing tasks, computed from the non-terminal side (served
  by the tasks status index) instead of a per-candidate `NOT terminal`
  heap walk. Node rows purge set-wise in the same statement; a workflow
  with more nodes than the whole batch budget drains alone instead of
  starving. Deletion semantics unchanged.
- Finalize logs scope their claim to the finalize-retry loop; the
  broken-pool message states that the task was already recovered per its
  retry policy and the pool replaced. The old wording read as task loss
  when no task is lost.

### Fixed

- The agent skill's task-info example steered readers to the broker-level
  `get_task_info_async`, whose `decoded_result` is always empty; it now
  shows `app.get_task_info_async` (typed decode) as the primary path.

## 0.4.3 — 2026-08-02

Monitoring read-path performance release. Schema v16
(`idx_horsies_tasks_enqueued_at`, `idx_horsies_tasks_task_name`). At 1M
rows / 1.3GB heap, the task list drops from ~167k buffer reads (full seq
scan + top-N sort per page view) to 53, and the unfiltered task-name facet
from ~167k to ~1.2k (index-only scan).

### Added

- Schema v16: indexes for the monitoring read path — `enqueued_at` (task
  list default sort) and `task_name` (facet index-only scan). Neither
  column appears in any worker-path predicate or leading sort key; a plan
  test pins the claim statement to `idx_horsies_tasks_claim_pending`.

### Changed

- The monitoring task list loads only the columns the list view renders;
  `args`, `kwargs`, `result`, and `task_options` are no longer fetched,
  so a list page stops shipping task payloads (previously up to several
  MB of egress per 50-row page) and stops detoasting large results.
- The list's `total` is a planner estimate (`pg_class.reltuples`) on the
  unfiltered view; any active filter keeps the exact count. A
  never-sampled table falls back to the exact count.
- Sort ordering wraps only nullable sort keys in `NULLS LAST`; on the
  NOT NULL `enqueued_at` the wrapper blocked index-order scans while
  changing no results.
- Web UI: the task aggregates (stats, facets, breakdown) no longer
  refetch on every task event. They refresh on their existing cadences
  (10s/12s/30s) in both live and fallback modes, on stream reconnect,
  and on explicit user action. SSE keeps driving the task list, task
  detail, and workflow run/node views.

### Fixed

- The docs changelog frontmatter failed YAML parsing (a `: ` sequence in
  the 0.4.2 summary); the docs site had not deployed since the v0.4.2
  merge.

## 0.4.2 — 2026-08-01

Retention and payload-path performance release. Schema v15
(`idx_horsies_tasks_queue_retention`). Retention sweep defaults changed:
5-minute cadence and 500-row batches replace hourly 5,000-row batches.

### Added

- Per-queue terminal retention windows:
  `RecoveryConfig.queue_terminal_record_retention_hours` maps queue names
  to override windows (hours) for plain (non-workflow) tasks. Queues not
  listed use the global window; overrides apply even when the global
  window is `None`; workflow-backing task rows always age under the
  global window and are protected while their workflow is non-terminal.
  After workflow termination, each task row ages from its own terminal
  timestamp.
  Override keys must name declared queues — an unknown key fails config
  construction (and therefore `horsies check`) with HRS-200. Override
  deletes are served by the new queue-leading composite partial index
  (schema v15); the global delete keeps the v11 index.
- Payload-size guardrail: `AppConfig.payload` (`PayloadPolicy`, exported
  from `horsies`). `warn_bytes` (default 1 MiB, `None` disables) logs a
  warning rate-limited to once per task name and payload kind per
  process; `reject_bytes` (default `None` — off) fails an enqueue closed
  before any row is written — `.send()` returns
  `Err(TaskSendError(PAYLOAD_TOO_LARGE))`, a scheduled fire fails its
  slot. Results are never rejected. The check is one integer comparison
  against the already-serialized string. Coverage by boundary is
  documented on the [app-config page](../configuration/app-config).
- `RecoveryConfig.retention_sweep_interval_s` (default 300, 30s–24h) and
  `RecoveryConfig.retention_delete_batch_size` (default 500, 50–10,000)
  replace the previously hardcoded hourly cadence and 5,000-row batch
  size.

### Changed

- Retention deletes purge `horsies_task_attempts` set-wise in the same
  statement as the parent task batch instead of relying on the per-row
  FK `ON DELETE CASCADE` (which remains as a correctness net). The
  row-level cascade cost more in aggregate than the parent delete itself
  (at 37,500 deletes/day: 20.6 s/day cascade versus 17.6 s/day parent
  batch).
- Retention batch statements are bounded to tens of milliseconds by the
  new defaults; the previous hourly 5,000-row batches ran 0.5–1.6 s each
  while holding row locks.
- The result-wait terminal fetch selects only `task_name`, `status`, and
  `result` instead of the full task row, so args/kwargs no longer ship
  with result polls — for kwargs-heavy tasks this removes nearly all
  poll egress. Same `RawResultRecord` contract.
- The scheduler's missing-row existence check runs on a ~60 s wall-clock
  cadence (every tick while a row is missing or a re-init failed)
  instead of every tick. At 108 schedules on a 1 s tick the per-tick
  check read 9.1M rows/day from a 108-row table for an answer that
  changes only on rare events; worst-case detection of an externally
  deleted state row moves from one tick to ~60 s.

## 0.4.1 — 2026-07-27

Worker lifecycle fix: a timeout kill landing while the replacement process
pool warmed no longer stops the worker. No schema change (v14).

### Fixed

- Executor replacement published the new pool before its children finished
  warming, so dispatch ran real tasks on the warming pool; a per-task
  timeout SIGKILL landing on one of them — or warm rounds finding too few
  distinct children because real tasks occupied them — failed the warmup
  itself, and the worker exited fail-closed
  (`worker child warmup started X/N process(es)`). A backlog of ~12 queued
  timeout-prone tasks crash-looped the worker at any pool size. The pool is
  now published only after warmup completes: dispatch waits on the restart
  lock instead of feeding a warming pool, and no timeout kill can target
  one. Present since 0.1.8.
- A dispatch-path "executor missing" request that lost the race with a
  concurrent restart could destroy the healthy pool that restart had just
  built. Ensure and replace are now separate operations: the dispatch path
  creates a pool only when none is published and never tears one down;
  force-replace requires the failed pool and is identity-guarded.
- Warmup interruptions are classified by type: `BrokenProcessPool` and the
  new `WarmupIncompleteError` retry the create+warm cycle (3 attempts,
  stop-aware delay) before failing closed; child-hook failures still stop
  the worker without retrying; OS-level and memory-baseline failures stay
  immediately fatal.
- Cancellation during warmup (the 30s start-attempt timeout) tears the
  unpublished pool down instead of leaking its children; a stop requested
  during warmup discards the pool unpublished.

## 0.4.0 — 2026-07-27

The web monitoring dashboard: a typed monitoring API in core, registry-free
task cancel/retry primitives, a mountable FastAPI app plus a `horsies web`
CLI behind the new `web` extra, and the Acme Clothing showcase application.
No schema change (v14).

### Added

- `horsies.monitoring` (core, no extra): typed read-query API over tasks,
  workflows, workers, and schedules, with `error_category` filtering expanded
  server-side from the built-in code registry. An absent row is `Ok(None)`;
  `Err` is reserved for database failures.
- `cancel_task` / `retry_task`: registry-free, single-transaction
  compare-and-set task actions. A committed cancel cannot be overwritten by
  claim, finalize, auto-retry, or reaper paths. Retry reuses the task row,
  preserves attempt history, never modifies `max_retries` or `good_until`,
  and emits the queue NOTIFY the insert trigger does not fire for updates.
  Cancelling a RUNNING task requires `include_running=True`: the row flips
  durably but the process keeps executing. Workflow-bound rows are refused.
- `horsies[web]` extra: `create_monitoring_app(app, *, auth_policy, config)`
  and the `horsies web` CLI (app-path form, or registry-less
  `--database-url` form — the latter supports all reads, task actions, and
  workflow pause/cancel, but not resuming runs whose next nodes carry
  `args_from`). The dashboard SPA ships inside the wheel; no Node at runtime.
  The library never owns identity: mounted mode requires an explicit
  `MonitoringAuthPolicy`; the CLI is fail-closed (loopback default,
  trusted-header auth required off-loopback, actions off unless
  `--enable-actions`).
- No-DDL guarantee: brokers constructed by the web layer skip schema
  migrations; schema state is probed and reported as MATCH / MISMATCH /
  ABSENT / UNKNOWN. Mismatch serves reads and refuses actions; absence is
  reported, never initialized; an unreachable database is UNKNOWN, never
  conflated with absence.
- Live updates over SSE from the existing monitoring NOTIFY channels
  (one listener per web process, coalesced invalidation events); client
  polling is a fallback only.
- `showcase/`: Acme Clothing, a runnable demonstration application — 35
  tasks, 12 workflow definitions, 31 schedules, 8 scenarios — with
  deterministic failure draws. See the Quick Start showcase page.
- CI: `webui` and `showcase` jobs; the release workflow blocks unless the
  wheel carries the built dashboard assets.

### Fixed

- `args_from` envelopes now decode for optional targets: the
  `TaskResult[T, TaskError] | None` annotation — the documented requirement
  for `join='any'`/`'quorum'` targets — previously failed
  `WORKER_SERIALIZATION_ERROR` whenever the source resolved in time. Unions
  are unwrapped before the envelope passthrough test.

## 0.3.1 — 2026-07-24

The workflow retention DELETEs plan onto their v13 index. Schema v14 — two
expression-statistics objects plus an ANALYZE, applied automatically by the
broker's advisory-locked schema init on next startup. Documented PostgreSQL
floor raised from 12+ to 14+.

The planner never uses statistics gathered on a partial index for
whole-table selectivity, so the v11/v13 retention indexes provided no
estimate for their own COALESCE expressions and the retention cutoff was
costed at the default 1/3 selectivity. Index-vs-walk then depends on table
size alone: at 1M retained tasks the heap walk is expensive enough that the
index wins regardless; at 36k retained workflows the planner kept a
full-table walk — estimate 12,245 vs 13 actual, 4–5 s per statement, two
statements per hourly reaper pass, independent of eligible-row count — and
the same misestimate degraded the NOT EXISTS guard into a seq scan of the
1M-row tasks table whenever the outer side did use the index. v14 creates
`CREATE STATISTICS ... ON (<retention COALESCE>)` objects for
`horsies_tasks` and `horsies_workflows` — whole-table expression statistics
the planner does use — and runs ANALYZE in the same migration transaction;
extended statistics are empty until the table is analyzed after their
creation, and ANALYZE is sampled, takes SHARE UPDATE EXCLUSIVE, and never
blocks reads or writes. Measured at 1M tasks / 36k workflows / 144k
workflow_tasks with the shipped statements: workflows delete 98 ms →
7.7 ms, workflow_tasks delete 413 ms → 34 ms. No statement changes.

`CREATE STATISTICS ON (expression)` requires PostgreSQL 14, so the
documented floor moves from 12+ to 14+ (12 and 13 are past end-of-life).

## 0.3.0 — 2026-07-23

Sync send fails closed on a running event loop (breaking for callers that
silently blocked their loop), service-loop death is process-fatal, and three
child-process expiry/recycle defects are fixed. Schema v13 (one partial
index, applied automatically by the broker's advisory-locked schema init on
next startup).

**Breaking**: sync `.send()`, `.schedule()`, `.retry_send()`, and
`.retry_schedule()` called inside a running event loop return
`Err(TaskSendError(ASYNC_CONTEXT))` before any broker work. The sync
executors are blocking database round trips; inline on a loop they stall
every coroutine on it for the duration of the enqueue. The error carries the
prepared `task_id` and payload — complete the dispatch with
`retry_send_async(err)` / `retry_schedule_async(err)`, or call the matching
`*_async` entry point with the original arguments. Off-loop callers are
unaffected. `schedule_async()` and `retry_schedule_async()` are new, on task
functions and `with_options(...)` builders, with the same delay validation
as their sync counterparts.

Service-loop death is process-fatal. The four worker-lifetime loops (claimer
heartbeat, worker-state snapshot, ping responder, reaper) contain their own
per-iteration errors, so ending with no shutdown requested is a defect — and
a worker that keeps claiming with a dead heartbeat loop stops renewing claim
leases, disappears from monitoring, and contributes no reaper passes while
looking healthy. Previously one log line; now `ServiceLoopDiedError` is
captured, the worker stops, and `run_forever` re-raises for a non-zero exit
and supervisor restart.

TASK_EXPIRED workflow finalize gap: a claimed workflow task whose
`good_until` passed before child start was marked EXPIRED by the child, but
the parent's finalize skipped phase 2 — the workflow node stayed ENQUEUED
against a terminal task row until reaper recovery case 1.7 repaired it
10–40 s later at default thresholds. Phase 1 now loads the child-persisted
terminal result and proceeds to phase 2, so the workflow resolves per
`on_error` without waiting for the reaper.

Recycle spawn-failure containment: a failed replacement spawn during child
recycle (fork ENOMEM/EMFILE) killed the executor manager thread with no
containment — `submit()` kept accepting work and pending futures hung
PENDING forever. The pool is now marked broken, pending futures fail with
`BrokenProcessPool`, and the worker's existing recovery requeues and
restarts the executor. Recycling children also exit via `os._exit(0)` after
flushing output: the result is on the wire before exit, and skipping
teardown of the very heap that triggered the recycle stops head-of-line
blocking sibling results (~35 ms per million heap objects).

Schema v13 adds `idx_horsies_workflows_retention`: both workflow retention
deletes filter `horsies_workflows` on terminal status +
`COALESCE(completed_at, updated_at, created_at) < cutoff`; unindexed, every
hourly retention pass full-walked the workflows table twice, serial under
`FOR UPDATE`, regardless of eligibility (36k retained workflows ≈ 4–5 s per
statement with zero eligible rows). See the new
operational indexes page for opt-in DDL
covering adopter-side history queries.

## 0.2.9 — 2026-07-16

Two correctness fixes on the workflow-cancel and task-finalize paths, plus a
retention index. Schema v12 (`horsies_claim` return type + one index, applied
automatically by the broker's advisory-locked schema init on next startup;
rolling deploys are safe — pre-v12 workers select named columns and never bind
the new fence parameter).

Cancel/completion deadlock: the cancel transaction locked `horsies_tasks` →
`horsies_workflow_tasks` → `horsies_workflows`, while task completion locks
`horsies_workflows` → `horsies_workflow_tasks`. A task completing while its
workflow is cancelled deadlocked; Postgres aborted one side with SQLSTATE
40P01 — a spurious `DB_OPERATION_FAILED` on `cancel()` or an aborted
completion transaction. Cancel now takes the workflow row lock first, for the
parent and for each descendant in the cascade, matching the invariant every
other lifecycle path already followed: lock `horsies_workflows` before
`horsies_workflow_tasks`.

Stale finalize could clobber a live attempt. Finalize and recovery statements
fenced on `(status, worker_id)` alone cannot reject a stale actor when the
same worker re-claims its own reaper-requeued task: a runner heartbeat starved
past `running_stale_threshold_ms` gets requeued, the retry NOTIFY wakes the
same worker, it re-claims — and the stalled first attempt, finishing later,
marked the task COMPLETED with its own result while the second attempt was
still executing (attempt history attributed to the wrong attempt). Every
statement acting on a row the worker believes it owns — the fused ok-path
finalize, the err-path context lock, the timeout-handler and future-failure
row locks, the standalone unclaim, orphan termination, and the child's
CLAIMED→RUNNING ownership confirm — is now fenced to the claim generation:
`claimed_at`, returned by the claim statements and cleared by every requeue.
The confirm fence also closes soft-cap same-worker double dispatch after
lease expiry.

Schema v12 also adds `idx_horsies_heartbeats_sent_at`: heartbeat retention
deletes filter `sent_at < cutoff`, but the composite
`(task_id, role, sent_at DESC)` index cannot serve a leading-column `sent_at`
range, so every hourly retention pass scanned the heartbeats heap — the
highest-insert-rate table in the schema. The v11 retention indexes covered
tasks and worker_states and omitted heartbeats.

Docs: the soft-cap concurrency page states the real overshoot bound (with
`prefetch_buffer > 0`, RUNNING can exceed a queue's cap for the duration of
the excess tasks, up to N workers × cap), replacing the short-lived-bursts
description.

## 0.2.8 — 2026-07-09

Removes the two remaining full-table scans on the monitoring/retention path and
bounds retention deletes. Schema v11 (two indexes, applied automatically by the
broker's advisory-locked schema init on next startup).

`list_worker_states` previously ran `DISTINCT ON (worker_id)` over the whole
`horsies_worker_states` timeseries — Postgres has no loose index scan, so the
read cost scaled with total retained snapshots, not worker count. At 118k
retained rows across 6 workers the call took 10.3 s. It now runs a recursive
skip-scan (one `(worker_id, snapshot_at DESC)` index probe per worker): 9.2 ms
on the same table, dead/idle workers still listed. On the write side of the
same table, the snapshot cadence is now configurable
(`RecoveryConfig.worker_state_snapshot_interval_ms`, 1 s–5 min) and its default
moves from the previously hardcoded 5 s to 30 s — ~20k rows per worker per week
at the 7-day default retention instead of ~120k. Set it to `5_000` to keep the
old chart resolution.

The hourly retention pass previously seq-scanned the full `horsies_tasks` and
`horsies_worker_states` heaps on every run — even with zero eligible rows — and
ran all five DELETEs unbounded in a single transaction, so enabling retention
on a long-running database meant one DELETE of the entire backlog (WAL burst,
`task_attempts` cascades, full rollback on any failure). Schema v11 adds
`idx_horsies_tasks_retention` (a partial expression index over terminal
statuses; a row enters it once, at its finalize transition — claim and
lease-renewal updates never maintain it) and
`idx_horsies_worker_states_snapshot_at`. Deletes now run in 5,000-row batches,
one transaction per batch, under a 60 s per-pass budget; a larger backlog
drains across consecutive hourly passes, and concurrent passes drain disjoint
batches via `FOR UPDATE SKIP LOCKED`.

Two fixes. Per-queue `max_concurrency` is enforced when `queue_priorities` is
not configured: a cap-only queue previously either ran uncapped (empty priority
map — concurrent claimers over-claimed past the cap) or was never serviced
(partial priority map omitting the capped queue). And workflow finalization
phase-2 replay accepts EXPIRED rows: an expired-before-start task writes
terminal EXPIRED plus a `TASK_EXPIRED` err result, but the replay reload only
accepted COMPLETED/FAILED and discarded it as "terminal task result
unavailable", wedging in-process replay for the expired case.

## 0.2.7 — 2026-06-24

Collapses the worker claim critical section into a single server-side statement.
Each claim pass previously held the cap-serialization advisory lock across many
client round trips — one `pg_advisory_xact_lock` per capped queue, the cap-counts
query, per-queue claims, then `COMMIT` — so at pooled-connection RTT a
client-side stall (GC/CPU starvation, a hung pooled connection) while holding the
lock froze every claimer cluster-wide. The new `horsies_claim(...)` SQL function
(schema v10, applied automatically by the broker's advisory-locked schema init on
next startup) acquires the locks, computes the cap/budget accounting, and runs
the windowed claim in one statement, so the lock is held only across that
statement plus the commit, never across a client round trip. The claim pass now
issues one statement under the lock instead of 7–9; at ~33 ms RTT with 16
concurrent claimers the worst single advisory-lock wait drops from ~5 s to ~0.5 s
and throughput scales with worker count instead of flat-lining at the lock's
serialization ceiling. Cap enforcement is unchanged: the function never
over-claims (under `SKIP LOCKED` contention it may claim fewer rows per pass,
deferring them to the next pass). One behavior change: when two queues share the
same priority, the tie-break was previously the configured queue order; the claim
now pools the equal-priority band and orders by task priority, then enqueue time
(FIFO), so equal-importance tasks across such queues are claimed FIFO while an
explicit task/workflow-node priority still preempts within the band. Distinct
queue priorities are unaffected.

## 0.2.6 — 2026-06-23

Subworkflow tasks now persist at their queue's configured priority. A
parameterized sub-workflow whose `build_with()` returns a direct
`WorkflowSpec(...)` bypassed `app.workflow()` binding, so its `TaskNode`s reached
the engine with `priority=None`; the engine then defaulted them to a literal
`100`. On a CUSTOM queue (e.g. `scraping` at priority 30) the child task landed
on the right queue but at the wrong intra-queue claim order
(`ORDER BY priority ASC, enqueued_at ASC`). Queue and priority resolution is now
centralized in a single bind boundary (`resolve_node_queue_and_priority`) shared
by `app.workflow()`, the engine subworkflow child branch, and `check()`,
replacing three divergent `else 100` fallbacks. An explicit `node.priority` is
preserved; `None` inherits the queue priority. DEFAULT-mode queues are unchanged
(priority 100). An invalid child queue is now contained with
`WORKFLOW_ENQUEUE_FAILED` rather than guessing a default. No schema change
(still v9). Also rolls in dev and website dependency bumps via Dependabot.

## 0.2.5 — 2026-06-17

The workflow reaper no longer races healthy finalizers. Task finalization is two
phases (Phase 1 commits the task terminal; Phase 2 advances the workflow DAG),
and the reaper's Case 1.7 recovery fired the instant a task went terminal — so
under load (amplified by frequent child recycling) it "recovered" tasks whose
Phase 2 was merely in flight, adding up to one reaper interval of latency and
noisy `crashed worker` logs. Recovery now honours a grace window
(`RecoveryConfig.crashed_worker_recovery_grace_ms`, new, default 10s, independent
of the heartbeat-coupled thresholds): a task terminal within the window is left
for its in-flight finalizer; only genuinely-stuck tasks are recovered (a genuine
crash recovers after the grace plus one reaper sweep). Correctness was never at
risk (recovery replays the stored result idempotently; the task body never
re-runs) — this is a latency and log-noise fix.

Idle pooled broker connections reaped server-side (e.g. PlanetScale's PgBouncer
pooler, which drops idle connections within ~1–2h) surfaced as a mid-query
`OperationalError` on the next claim or heartbeat — `pool_pre_ping` and
`pool_recycle` are checkout-time guards and cannot catch a connection that dies
in-flight. New TCP keepalive fields on `PostgresConfig` (`tcp_keepalives`,
default on, with `tcp_keepalives_idle`/`interval`/`count`) keep idle sockets
warm at the socket layer. libpq enables keepalives by default but leaves the
idle interval at the OS default (often 7200s); Horsies sets it to 30s, applied
to the broker engine pool and each child-process pool. No configuration is
required for remote/pooled deployments.

A direct `WorkerConfig(pgbouncer_transaction_mode=True)` built without
`child_connect_kwargs` left child pools with prepared statements enabled against
a transaction-pooled PgBouncer. `WorkerConfig.__post_init__` now ensures
`prepare_threshold=None` in `child_connect_kwargs` when the flag is set (without
overriding an explicit value), so the flag alone is sufficient; the CLI path was
unaffected.

## 0.2.4 — 2026-06-17

Per-child memory recycling complements count-based `--max-tasks-per-child`: a
task count is a poor proxy for a bytes budget, so the correct recycle point
depends on a child's RSS. New `--max-memory-per-child-mb N` (off by default,
CPython-only, forces `spawn`) recycles a child once its own resident memory
reaches N MB — the child samples RSS after each task and exits cleanly via the
stdlib `exit_pid` marker, replacing only that child. A startup baseline guard
fails the worker if the threshold is at or below the warmed child baseline.
Also fixes a latent CPython gh-115634 hang in the existing count-recycle path:
count recycling now overrides `_adjust_process_count` so a recycled child is
always replaced, falling back to the stock pool if the internals are absent.

Worker logging no longer writes raw ANSI color escapes to non-TTY sinks (log
drains, container logs, journald, files), which broke grep and log parsers.
Color is gated by stream `isatty()`, with `NO_COLOR` / `FORCE_COLOR` overrides;
non-TTY output is plain text with the same layout. Task execution log lines also
stop wrapping the id/name in one-element lists; both the start and completion
lines now read `task_name (task_id)`.

## 0.2.3 — 2026-06-16

Worker child processes can now be recycled to bound memory. Long-lived
executor children accumulate memory the OS never reclaims (allocator
high-water from heap fragmentation, C-extension caches, leaks), which crashes
memory-quota platforms (containers, PaaS dynos). `--max-tasks-per-child` (default `100`)
recycles each child after N tasks; new `children_memory_mb` telemetry exposes
the per-child footprint the parent-only `memory_usage_mb` metric hid. Schema
bumped to v9 (additive). **Behavior change:** recycling is on by default and
forces the `spawn` start method (incompatible with `fork`); set
`--max-tasks-per-child=0` to keep `fork`/no recycling.

### Added

- `--max-tasks-per-child N` worker flag (`WorkerConfig.max_tasks_per_child`,
  `N >= 2`, **default `100`**): recycle each worker child process after N tasks
  (per-child and staggered) to bound memory for workloads that retain it
  (allocator high-water, C-extension caches, leaks). `0` disables recycling.
  **Behavior change:** because the stdlib budget is incompatible with `fork`,
  any non-zero value (including the default) forces the `spawn` start method —
  on Linux this replaces `fork`, so children re-import the app instead of
  fork-cloning the parent (higher baseline RSS, slower child startup). Set
  `--max-tasks-per-child=0` to keep `fork`/no recycling.
- `children_memory_mb` column on `horsies_worker_states` and field on
  `WorkerStateSnapshot`: summed RSS of the executor child processes. The
  existing `memory_usage_mb` is the parent process only; per-child memory
  growth (the memory-quota driver) was previously invisible. Schema bumped to
  v9 (additive, idempotent `ADD COLUMN`).

## 0.2.2 — 2026-06-15

Producer-side strictness lands on both axes: task parameters must be
keyword-only, and `encode_value` validates a value against its declared type
before serializing — so a positional or mistyped task call fails at the type
checker or at `app.check` instead of returning an ignorable `Err` that silently
drops the send. Schedules become kwargs-only and `app.check()` validates them
as a preflight. Orphaned workflow tasks self-heal instead of churning the
requeue loop. No schema change (still v8).

### Fixed

- Orphaned workflow tasks (a `CLAIMED` workflow task whose `workflow_task`
  linkage is missing or terminal) are no longer requeued and re-dispatched
  forever. They are cancelled — at finalization when detected, and by a reaper
  self-heal step — which frees in-flight budget and lets retention sweep them.
- Retention no longer orphans a live task row: a terminal, expired workflow is
  retained until every backing task is terminal, instead of deleting the
  workflow/`workflow_task` rows while a backing task is still non-terminal.
- `encode_value` validates a value against its declared type before serializing.
  `dump_python` alone only serialized — a mistyped value (a `dict`/`int`/`list`
  in a `str` slot) passed through with a warning. The producer now fails closed,
  symmetric with `decode_value` on the consumer; mistyped task kwargs, results,
  and `args_from` bindings are rejected at send / at `app.check`. (#146)

### Added

- `RecoveryConfig.auto_terminate_orphaned_workflow_tasks` (default `True`):
  cancel orphaned workflow tasks at finalization and in the reaper. When
  `False` they are left `CLAIMED` for inspection (never requeued or
  retention-deleted).
- `app.check()` validates configured schedules (timezone, task registration,
  queue, and the kwargs wire contract) as a preflight phase, shared with
  scheduler boot. Skipped for the worker role, which never enqueues schedules.
  Previously a malformed schedule passed `check` and only failed at scheduler
  startup.

### Changed

- Task parameters must be keyword-only. `check_task_signature` now rejects
  `POSITIONAL_OR_KEYWORD` params, so a task is declared `def f(*, x: T)`.
  `ParamSpec` then carries the keyword-only-ness, turning a positional call
  (`f.send(42)`) into a call-site type error instead of a runtime
  `Err(VALIDATION_FAILED)` that an unchecked caller silently drops. The
  producer-side runtime guard stays as defense-in-depth. **Breaking**: add a
  bare `*,` before the first parameter of every task definition. Execution is
  unaffected (the worker already passes every argument by keyword).

### Removed

- `TaskSchedule.args` removed; schedules are kwargs-only (strict-serde has no
  positional wire form). `TaskSchedule` now sets `extra='forbid'`, so `args`
  or any unknown field raises a validation error at construction instead of
  being silently dropped. **Breaking**: pass every scheduled argument as a
  `kwargs` entry.

## 0.2.1 — 2026-06-14

A failed outputless child workflow used through a `SubWorkflowNode` leaked the
internal terminal-results envelope into the parent node, raising a strict-serde
reserved-key error that wedged the parent and, via the recovery loop, starved
recovery for every stuck workflow. The propagation path and recovery isolation
are both fixed. No schema change (still v8).

### Fixed

- Outputless child workflows no longer leak the internal terminal-results
  envelope into parent `SubWorkflowNode` results or `SubWorkflowSummary.output`.
  Completed outputless children propagate as `TaskResult[None, TaskError]`
  with `ok=None`.
- Workflow recovery now isolates candidate failures so one poison workflow row
  cannot abort the whole recovery pass.

### Changed

- `WorkflowDefinition[T]` with no `Meta.output` is now rejected for concrete
  `T`. Use `WorkflowDefinition[None]` for outputless orchestration workflows,
  or set `Meta.output` to a node producing the declared type.

## 0.2.0 — 2026-06-12

Worker hot-path statement budget halved (27.2 -> 12.8 statements per task
measured at 33ms RTT): optional per-checkout health checks, child pre-exec
collapsed to one transaction, and plain-task ok-path finalization fused into
a single statement. Remote soft-cap throughput 2.35x; local 1.15-1.36x.
Fixes a reaper-breaker misclassification that could strand CLAIMED tasks
after connection-slot exhaustion. No schema change (still v8).

### Performance

- Child pre-exec runs one transaction instead of three: the redundant
  pre-flight expire/workflow check is deleted (the RUNNING transition's
  guards and miss-path diagnosis already enforce it atomically) and the
  first runner heartbeat rides the RUNNING transaction. (#134)
- Plain-task ok-path finalization is one statement
  (`FINALIZE_TASK_COMPLETED_SQL`): lock, attempt upsert, COMPLETED CAS,
  and capacity notify in a single transaction; phase 2 is skipped for
  this path. Err results, workflow tasks, and decode failures keep the
  multi-statement flow. (#134)
- The child result payload is decoded before any SQL; `WORKFLOW_STOPPED`
  results finalize without opening a session. (#134)

### Added

- `worker_child_pool_check` (`PostgresConfig`, default `true`): disable
  the per-checkout health check on child pools; pairs with
  `pool_pre_ping=false` for high-RTT deployments (~20% of the per-task
  statement budget at 30ms+ RTT). (#134)
- Remote PostgreSQL deployment guide: connection-budget formula, pooled
  multi-worker setup, prefetch at high RTT, health-check trade-offs.
  (#136)

### Fixed

- `sqlalchemy.exc.TimeoutError` (engine pool checkout timeout) now
  classifies as retryable. Previously three consecutive reaper passes
  during connection-slot exhaustion latched the stale-CLAIMED requeue
  breaker off for the process lifetime, leaving orphaned CLAIMED tasks
  without their designed backstop after the pressure cleared. The
  mark-failed breaker had the same exposure. (#135)

### Changed

- The first runner heartbeat commits atomically with the RUNNING
  transition: a task row is never observable as RUNNING without
  heartbeat coverage. The heartbeat thread no longer sends an immediate
  beat. (#134)
- Capacity notify for plain ok-path tasks fires on the finalize commit
  instead of a separate phase-2 transaction. (#134)

### Tests

- Reaper breaker state machine pinned: counter resets on transient
  failures and successes, 3-failure latch, latched operations skipped,
  breaker independence, pool-timeout-counts-as-transient end to end.
  (#137)

## 0.1.10 — 2026-06-12

Round-trip elimination across every workflow hot path (completion,
dependent promotion, subworkflow child start) and claim-pass cap
accounting; the per-workflow completion ceiling roughly 2.4x at
remote-database RTTs. No schema change (still v8).

### Performance

- Claim-pass cap accounting is one statement. The worker-local claimed
  and in-flight counts, the optional cluster-wide count, and every capped
  queue's hard/soft count arrive in a single FILTER-aggregate read
  (`CLAIM_PASS_COUNTS_SQL`) instead of 2 + Q (+1) sequential statements
  under the claim advisory locks: an empty pass over Q=3 capped queues
  drops from 11 statements to 7. Count predicates are unchanged (verified
  column-for-column against the single-purpose statements, which remain
  for health snapshots); all counts now share one now() instant instead
  of one per statement.
- Subworkflow child start is bulk-inserted. Starting a SubWorkflowNode's
  child workflow now writes all child node rows in one executemany over
  the same bulk statement the batched workflow start uses, and child
  TaskNode roots are inserted directly as ENQUEUED with their task rows
  in a second executemany (child roots cannot carry
  `args_from`/`workflow_ctx_from` — spec validation requires both to
  reference `waits_for`). The parent workflow's name rides the enqueue
  CAS RETURNING instead of a separate read. Statements: 4 + C + 3R ->
  5 flat; measured against a remote (~33-45ms RTT) Postgres, a 50-child
  flat child start dropped from ~9.3s to ~0.3s. SubWorkflowNode roots
  still recurse; a root whose task_options fail to parse demotes to the
  per-node path so corruption keeps failing that child root, not the
  parent.
  A slow root's failure that pauses the workflow (its `on_error=PAUSE`)
  now gates the fast roots: their task rows are inserted only if the
  workflow is still RUNNING after slow roots ran and any queued
  child-to-parent propagation was drained; otherwise they revert to READY
  with task_id cleared — a paused workflow gains no runnable task rows
  (the same strengthened pause contract as batched promotion). This also
  closes the identical pre-existing corner in the batched workflow START
  (shipped in 0.1.9), where fast-root task rows landed before the
  slow-root loop and before synchronously failed child propagation.
- Dependent promotion is batched per skip-cascade level. Completing a
  task that unblocks F plain-TaskNode dependents (args_from included)
  now runs a fixed pipeline — one grouped config+dependency-status
  evaluation, batched PENDING->READY / ->SKIPPED CAS writes, one grouped
  dependency-results read, one batched READY->ENQUEUED CAS returning the
  insert payloads, one bulk task INSERT and one bulk LINK — instead of 7
  statements per dependent under the workflow lock. Statements are flat
  in F (8 vs 6+7F+2); measured against a remote (~33-45ms RTT) Postgres,
  a 1-root -> 119-dependent promotion dropped from ~34s to ~0.6s of
  lock-held time. SubWorkflowNode and `workflow_ctx_from` dependents
  keep the per-node path. Join semantics, skip cascades, pause/cancel
  guards, per-row CAS, and per-node failure isolation are unchanged; the
  payload builder is shared with the per-node path so they cannot
  diverge.
  One strengthening vs the sequential path: under `on_error=PAUSE`, a
  payload-build failure in a promotion level (a horsies bug path —
  corrupt persisted rows) pauses the workflow, stops the level, and
  reverts the level's already-CAS'd-but-uninserted siblings to READY —
  a paused workflow gains no new runnable task rows, and the siblings
  sit in the recovery-covered shape (resume re-enqueues READY nodes).
  The sequential loop's post-pause state depended on processing order
  (siblings processed before the failure were already enqueued). Pinned
  by test_pause_policy_build_failure_reverts_siblings_to_ready.
- Task completion runs in half the round trips. The completion path's
  locate -> lock -> CAS-update triple is one statement
  (`COMPLETE_WORKFLOW_TASK_SQL`: locate the node by backing task id, take
  the workflow row's FOR UPDATE lock, CAS to terminal status, return the
  progression context), the post-update status/depth reads are gone (the
  held lock freezes the workflow row, so the locked row's values are
  authoritative), the completion check no longer re-acquires the
  already-held lock, and the failure path no longer re-acquires it a
  third time or re-reads `on_error`. Per success completion with one
  pending dependent: 10 statements -> 5; failed completion
  (on_error=FAIL): 14 -> 7. Measured against a remote (~33-45ms RTT)
  Postgres: 491ms -> 328ms per completion (failure path 654ms -> 335ms).
  Completions of the same workflow serialize on the workflow row lock,
  so the shorter lock-held window raises the per-workflow completion
  ceiling from ~2.3-3/s to ~3.2-4.3/s.

### Changed

- `on_workflow_task_complete` requires a keyword-only `task_name`
  (callers read it from the task row they already hold); the result
  envelope is encoded before the first statement. The worker threads
  `task_name` through dispatch and both finalize retry stages; the
  phase2 pre-flight workflow-task existence check is removed (the merged
  statement self-detects non-workflow tasks at the same cost).
- The completion-encode failure fallback (a horsies bug path: the result
  envelope cannot be encoded) now stores
  `TaskError.data={'task_id','task_name'}` instead of
  `{'workflow_id','task_index'}` — the workflow context is not known
  before the merged statement runs.

## 0.1.9 — 2026-06-11

Workflow-start batching and per-queue claim-lock scoping: round-trip
elimination on the two hot multi-statement paths.

### Performance

- Workflow start is batched: node rows and fast-path root tasks (plain
  TaskNodes without `args_from`/`workflow_ctx_from`) are built in memory
  and inserted in a fixed handful of pipelined statements instead of one
  INSERT per node plus three statements per root. Measured against a
  remote (~33ms RTT) Postgres: starting a 119-root workflow dropped from
  ~16s to ~0.35s; statement count is flat in workflow size. Subworkflow
  roots and `args_from`/`ctx_from` roots keep the per-row path. Start
  semantics are unchanged: `Ok(handle)` still means durably persisted,
  one transaction, idempotent restart by workflow_id, whole-start
  rollback on failure.

### Changed

- The claim advisory lock is scoped per capped queue (cluster_wide_cap
  keeps the single global key): workers claiming disjoint capped queues
  no longer serialize against each other. During a rolling deploy, old
  and new workers do not contend with each other, so a per-queue cap can
  briefly overshoot by up to one pass's batch until the fleet is on one
  version.

## 0.1.8 — 2026-06-11

Workflow-completion performance redesign, supervisor-contract fixes,
scheduler state self-healing, and the close of the raise-contract
documentation track. Schema migrates v7 → v8 automatically on first
broker start.

### Changed

- Workflow completion at scale: terminal-set resolution rewritten as a
  payload-free edge read plus in-process set difference (finalizing
  completion at 1000 tasks: 168.7ms → 11.7ms under the workflow lock);
  child-workflow info collapsed to a single-pass query; new composite
  index `(workflow_id, status, task_index)` (schema v8) removes the
  per-failure first-failed scan.
- Subworkflow parent propagation is de-nested: each ancestor level now
  advances in its own transaction instead of recursing root-ward while
  holding every descendant's `FOR UPDATE` lock. A child workflow's
  `workflow_done` NOTIFY is therefore visible slightly before its parent
  node advances (waiters re-read their own workflow's status on wake).
  A crash between propagation levels is healed by workflow recovery;
  full self-healing requires `recovery_config` (the CLI wires it;
  programmatic workers should too).

### Breaking

- `TaskSchedule.timezone` is validated at scheduler startup: an invalid
  IANA name now exits 1 at boot (`CONFIG_INVALID_SCHEDULE`) instead of
  leaving the schedule silently dormant with a per-tick init failure.

### Fixed

- A worker whose executor restart failed from a background finalizer
  path now exits non-zero for supervisor restart instead of running on
  as an executorless zombie that claims nothing.
- `horsies worker` exits 1 (was 0) when startup times out after
  exhausting the resilience retry budget — a clean exit suppressed
  supervisor restarts.
- Listener `UNLISTEN` failures during unsubscribe no longer raise into
  result-waiter cleanup paths, and the channel is always untracked so a
  reconnect cannot resurrect a ghost `LISTEN`.
- `app.check()`: a workflow builder whose signature cannot be
  introspected now folds into the validation report instead of crashing
  the check phase.
- Schedule state rows self-heal: a schedule whose state-row creation
  failed at scheduler startup (or whose row was deleted externally) was
  invisible to the tick loop and stayed dormant until a restart. Each
  tick now recreates missing rows for enabled schedules.

### Removed

- `ScheduleStateManager.delete_state` — dead since schedulers stopped
  deleting foreign schedule-state rows at startup; no production caller.

### Documentation

- Raise-contract docstrings across the worker package, workflow engine,
  scheduler, app/CLI boundary, and listener: every fallible function now
  names the seam that recovers from its failure and how (the
  fallible-audit Result-conversion track is closed).

## 0.1.7 — 2026-06-10

Correctness and performance hardening from a full-project review, plus task
timeouts, child-process hooks, and uncapped queue concurrency.
Schema migrates from v2 to v7 automatically on first broker start.

### Added

- `CustomQueueConfig.max_concurrency` accepts `None` as an explicit
  uncapped sentinel (mirroring `cluster_wide_cap=None`): no per-queue
  limit is enforced and the claim pass skips that queue's in-flight
  count query. `0` remains valid (pauses claiming); negative values are
  now rejected at config validation.
- Per-child-process hook: `@app.on_child_process_start` registers sync
  zero-argument functions that run once in every worker child, after
  task imports and before horsies opens its own child pool. The
  supported seam for disposing fork-inherited app engines and setting
  worker-specific pool policy (Celery `worker_process_init` /
  Dramatiq `after_process_boot` parity). Fail-closed: a raising or
  hung hook (10 s budget) exits the child with a dedicated code and
  the worker stops with the hook named instead of restart-looping.
- Per-task execution timeout: `@app.task(..., timeout_ms=...)` (minimum
  1000 ms, measured from dispatch). On expiry the worker records a
  `TASK_TIMEOUT` attempt, fails the task — or schedules a retry when
  `"TASK_TIMEOUT"` is in `auto_retry_for` — and kills the child
  process. The kill restarts the worker's process pool; sibling tasks
  in flight recover through crash recovery. A deadline that fires
  before user code starts requeues the task instead.

### Breaking

- `catch_up_missed=False` now matches its documentation: after scheduler
  downtime, only the most recent due slot fires (skipped slots are
  logged) and the schedule resumes strictly in the future. The previous
  behavior accidentally replayed the entire backlog one run per tick;
  deployments relying on that replay must set `catch_up_missed=True`.
- `PostgresConfig.database_url` and `session_database_url` are now
  pydantic `SecretStr` — `repr()`/`model_dump()` mask credentials. Code
  reading these fields must call `.get_secret_value()`. String inputs
  validate as before.
- Producer pool defaults dropped from `30 + 30` to SQLAlchemy's `5 + 10`
  (`pool_size` / `max_overflow`); raise them explicitly for
  high-throughput producers.
- Scheduler startup no longer deletes `horsies_schedule_state` rows
  absent from its config (this broke rolling deploys and shared-database
  topologies); orphan rows are kept and logged.
- `TaskSchedule` positional `args` are rejected at scheduler startup
  (they always failed at enqueue; now they fail fast).
- Spec validation rejects `join='any'`/`'quorum'` nodes whose
  `args_from` targets a parameter without a default
  (`WORKFLOW_INVALID_JOIN`), and `@app.task` registration rejects Enums
  with non-JSON-native member values.

### Fixed

- Worker finalize/retry SQL now requires claim ownership: a stale
  finalizer (its task reaper-requeued and re-claimed by another worker)
  could overwrite the new owner's in-flight attempt, corrupt the attempt
  history, or trigger a third execution.
- Workflow terminal marks require `status='RUNNING'`: a task left
  running through `cancel()` could flip a CANCELLED workflow to
  COMPLETED/FAILED on completion and cascade the resurrection into
  parent workflows.
- `resume_workflow` / `cascade_resume_to_children` decode stored
  dependency results with the app registry again — resumed `args_from`
  consumers received `RESULT_DESERIALIZATION_ERROR` sentinels instead of
  the real upstream results.
- `stop()` shuts the executor down before draining finalizers: a task
  finishing after the drain timeout had its completed result discarded
  and was recorded (and possibly re-executed) as `WORKER_CRASHED`.
- Subworkflow completion takes the parent workflow lock before promoting
  dependents, closing a fan-in race that left nodes PENDING with all
  dependencies terminal until the next reaper sweep.
- `TaskHandle.get()` no longer caches transient errors: one broker
  hiccup or a not-found racing the enqueue poisoned the handle
  permanently.
- Schedules no longer wedge on permanent enqueue errors (e.g.
  `PAYLOAD_MISMATCH` after a deploy changed kwargs): the doomed slot is
  skipped and the schedule keeps running.
- `_schedule_retry` reads the queue name from the already-locked row
  instead of a second pooled session (pool-starvation deadlock under
  mass failure), and finalize retryability is keyed on the recovery DB
  outcome instead of the child-future exception type.
- `import_file_path` rolls back `sys.modules` and its cache when module
  execution fails (a broken module was silently returned as success on
  the next import) and no longer registers basename aliases that shadow
  other importable modules.
- A deterministic result-encode failure during workflow completion now
  degrades to a FAILED node with a serialization-error envelope instead
  of looping phase-2 finalize retries forever.

### Performance

- Claim path: partial composite indexes for both eligibility arms plus
  a split-arm `CLAIM_SQL` — measured ~430× faster claim passes at a
  50k-row pending backlog. The pending arm walks its composite in
  `ORDER BY` order and stops at the limit; the expired arm carries two
  complementary partial indexes (expiry filter for the few-expired
  steady state, ordered composite for deep expired backlogs — measured
  30.7ms → 0.11ms at 50k expired rows) with the planner choosing per
  data distribution. The cluster-wide claim advisory lock is taken only when
  cluster/queue caps require serialized accounting, and its key is a
  fixed constant (DSN-derived keys silently split the lock between
  workers using different DSN spellings of the same database).
- Workers subscribe to their queue channels only: the global `task_new`
  channel woke every worker for every insert cluster-wide (thundering
  herd). The trigger still emits `task_new` for external observers.
- Notify triggers split into INSERT/UPDATE pairs gated by
  `WHEN (OLD.status IS DISTINCT FROM NEW.status)` — lease renewals no
  longer invoke plpgsql per row.
- Result waiters get payload-keyed dispatch on `task_done` (one shared
  LISTEN, per-task delivery) and the wait loop polls a slim status
  probe instead of the full row with TOASTed payload columns.
- Reaper passes are gated by a cluster-wide try-advisory-lock (the passes
  of a cluster run one at a time instead of overlapping), stale-claim
  requeue locks only genuinely stale rows, pending expiry runs in
  bounded SKIP LOCKED batches, and two per-iteration session-churn
  sites are gone.
- Six write-amplifying single-column indexes on `horsies_tasks` dropped
  (every lifecycle UPDATE wrote entries into all of them); dependency
  lookups use `@>` so the GIN index actually applies; heartbeat and
  worker-state timeseries PKs widened to BIGINT (int4 sequences
  exhausted in months at heartbeat rates).
- Listener notification connections enable TCP keepalives so silently
  dropped connections surface within ~60s instead of hanging the
  dispatcher.

### Changed

- Global workflow-recovery passes are capped at 200 rows per candidate
  query per pass; resume-scoped passes remain uncapped. Successive
  passes converge on large backlogs without one pass holding its
  session and transaction throughout.
- In-process task calls return the lax-coerced ok value (e.g. `Ok('5')`
  for a declared `int` returns `5`), matching what wire consumers
  decode.
- `WorkerConfig.__repr__` masks its DSN fields.
- New docs: datetime round-trip caveats, scheduler DST behavior,
  exception-mapper exact-class matching, and the database trust
  boundary.

## 0.1.6 — 2026-06-04

### Added

- Schema v2 task lifecycle metadata: `is_workflow_task`, `finalizing_at`, and
  `finalizing_by_worker_id`. Existing workflow-linked task rows are backfilled
  once during migration; new direct task sends and workflow enqueues write the
  flag explicitly.
- `RecoveryConfig.finalizing_stale_threshold_ms` to protect the child-to-parent
  finalization handoff without disabling stale child recovery.
- Worker-specific broker pool settings:
  `worker_pool_size`, `worker_max_overflow`,
  `worker_child_pool_min_size`, and `worker_child_pool_max_size`.

### Changed

- Worker claim batching now defaults to filling available local/global capacity
  (`max_claim_batch=0`), while a positive `max_claim_batch` remains an explicit
  per-queue fairness cap.
- Soft-prefetch local budgeting counts already-owned `CLAIMED` rows, preventing
  a worker from hoarding beyond `processes + prefetch_buffer`.
- Plain tasks skip workflow-specific child preflight/finalize checks using the
  persisted `is_workflow_task` flag.
- Worker processes now use a smaller coordinator pool by default (`3 + 2`
  overflow) while producer/web broker defaults remain unchanged (`30 + 30`).
- Child worker psycopg pools now default to `min_size=0`, `max_size=2` instead
  of `1..5`, and are configurable from `PostgresConfig`.
- Worker child processes are warmed before the parent opens long-lived database
  sockets, and replacement executors use a non-inheriting start method after
  startup, avoiding fork inheritance of psycopg connections.

### Fixed

- `BrokenProcessPool` and child-future failures now distinguish `CLAIMED` work
  from `RUNNING` work. `RUNNING` tasks respect `WORKER_CRASHED` retry policy or
  persist a terminal `WORKER_CRASHED` result instead of being blindly requeued.
- Finalization failure handling now preserves queue/workflow context across
  retries, schedules phase-2 retries after terminal state is committed, and
  returns synthetic `TaskResult` payloads for worker-failure/corrupt-result
  terminal paths so workflow advancement and capacity notifications are not
  skipped.
- The reaper skips recent `finalizing_at` handoffs, recovers stale finalizing
  rows after `finalizing_stale_threshold_ms`, and still recovers hung child
  processes even when the parent worker coordinator is alive.
- Workflow pause now cancels claimed-but-not-started internal task rows and
  resets their workflow nodes to `READY`, including retry-window nodes already
  marked `RUNNING`, so resume enqueues fresh task rows instead of leaving
  orphan claims.

## 0.1.5 — 2026-06-02

### Added

- `ping_workers(min_responses=N)` / `ping_workers_async(min_responses=N)`:
  return as soon as `N` distinct workers reply instead of waiting the full
  `timeout_seconds`. `min_responses=1` is a fast fail-open liveness gate — a
  healthy fleet answers in milliseconds; only a degraded fleet pays the
  timeout. Removes the latency floor for high-frequency `/health` probes.
  Pongs are de-duplicated by `worker_id`. See
  [Worker & Database Health](/horsies/monitoring/worker-health/).

## 0.1.4 — 2026-06-02

0.1.4 adds a typed worker & database health API: active ping-pong liveness for
workers, a database reachability probe, and typed reads over the worker-state
timeseries (including idle workers). It retires the untyped `get_worker_stats`.

### Added

- Database reachability probe: `app.ping_database_async()` / `ping_database()`
  run `SELECT 1` through the live broker pool and return
  `BrokerResult[DatabasePing]` with measured round-trip latency. Callable from a
  running event loop.
- Active worker ping-pong: `app.ping_workers_async(target_worker_id=None,
  timeout_seconds=2.0)` / `ping_workers()` broadcast a ping over LISTEN/NOTIFY
  and collect `WorkerPong` replies within the window. A reply proves the
  worker's event loop is responsive and that it can reach Postgres. Pass
  `target_worker_id` to probe one worker.
- Typed worker-state reads over the `horsies_worker_states` timeseries:
  `app.list_worker_states_async()` (latest snapshot per worker, including idle
  workers), `get_worker_state_async(worker_id)`, and
  `get_worker_state_history_async(worker_id, limit=None)` returning
  `WorkerStateSnapshot`. See [Worker & Database Health](/horsies/monitoring/worker-health/).
- New exports: `DatabasePing`, `WorkerPong`, `WorkerStateSnapshot`.
- New broker error codes: `DB_PING_FAILED`, `WORKER_PING_FAILED`.

### Removed

- `broker.get_worker_stats()` (untyped `list[dict]`, RUNNING-tasks only, missed
  idle workers). Use `app.list_worker_states_async()` — typed and inclusive of
  idle workers.

## 0.1.3 — 2026-05-31

0.1.3 adds `CronSchedule`, a typed 5-field cron-style schedule pattern. It brings
wall-clock alignment and minute-offset load staggering that `IntervalSchedule`
cannot express — without cron strings.

### Added

- `CronSchedule`: a typed 5-field cron-style schedule pattern (`minute`, `hour`,
  `month` term lists plus a `DaySelector`). Provides wall-clock alignment and
  minute-offset staggering that `IntervalSchedule` cannot express, with no cron
  strings. The day-of-month vs day-of-week ambiguity is explicit through
  `EitherDay` (OR) and `BothDays` (AND). See
  [Schedule Patterns](/horsies/scheduling/schedule-patterns/). New exports: `CronSchedule`,
  `Month`, `CronEvery`, `CronStep`, `CronValues`, `CronRange`, `CronEnumValues`,
  `CronEnumRange`, `CronEnumStep`, `DaySelector`, `EveryDay`, `ByMonthDay`,
  `ByWeekday`, `EitherDay`, `BothDays`.

## 0.1.2 — 2026-05-29

0.1.2 is a **breaking** release headlined by the strict-serde redesign: the wire
stops carrying class identity, and every task parameter and return type must
classify into a concrete declared shape. It also closes a large batch of
workflow, worker, scheduler, and broker correctness bugs found in the
2026-05-24 audit.

For mechanical, copy-paste upgrade steps, see the
[Migrating to 0.1.2](/horsies/migrations/migration-to-0-1-2/) guide.

### Breaking Changes

**Serialization (strict-serde)**

- The wire format no longer encodes class identity. The receiver's declared
  type drives every decode through `pydantic.TypeAdapter`; values carry only a
  single envelope marker, not per-value class tags. Banned types (`Any`,
  `object`, bare `dict`/`list`/`tuple`, `TypeVar`, bare `BaseModel`,
  `TypedDict`, `bytes`, `set`/`frozenset`, `Callable`, `pathlib.PurePath`
  subclasses) are rejected at `@app.task` registration. (#54)
- Legacy `codec/serde.py` (`to_jsonable` / `rehydrate_value` / class-tag
  envelopes) is removed. The strict `codec/json_io` (`dumps_json` /
  `loads_json`) is the only JSON boundary; `serialize_error_payload` and
  `serialize_task_options` moved to dedicated modules. (#84)
- `broker.get_result` / `broker.get_result_async` are removed. Use
  `app.get_result(_async)` for a typed decode (returns an outer `BrokerResult`
  wrapping `TaskResult[Any, TaskError]`) or `broker.get_raw_result_record_async`
  for the raw envelope. (#84)
- `dumps_json` rejects tuples and non-string dict keys instead of silently
  coercing them to lists / string keys. Tuple-annotated parameters still
  round-trip through the typed path. (#82)
- `dumps_json` rejects non-UTF-8 output (lone surrogates) up front instead of
  failing later on the Postgres `TEXT` insert. (#71)
- `SubWorkflowNode.kwargs` and `SubWorkflowSummary.output` are now typed, and a
  `SubWorkflowNode`'s result type resolves by unique `definition_key`. Child
  workflow definitions must declare a stable `definition_key`. (#63, #68)
- `SubWorkflowSummary.from_json` fails closed (raises `ValueError`) on a
  corrupt or unknown status instead of silently coercing to `FAILED`. (#70)

**Workflow API**

- Subworkflow enqueue now requires an explicit `broker` argument. (#55)
- `WorkflowHandle.get()` / `get_async(timeout_ms=0)` now returns immediately —
  the result if the workflow is already terminal, otherwise `WAIT_TIMEOUT` —
  instead of blocking forever. Only `timeout_ms=None` disables the timeout.
  (#86)

**Tasks, scheduling & CLI**

- `.schedule(delay=...)` rejects negative and non-integer delays at the wrapper
  boundary (`delay=0` still means "enqueue now"). (#73)
- Scheduled tasks validate kwargs-encodability at startup and reject positional
  arguments (kwargs-only contract), instead of failing on every tick. (#80)
- The CLI rejects a conflicting `-m/--module` flag and positional module path
  instead of silently preferring the flag. (#76)

### Added

- Opt-in `RetryPolicy.max_delay_seconds` cap so exponential backoff no longer
  grows unbounded. (#44)
- `encode_task_error` codec helper and a public `decode_task_error` that
  polymorphically preserves `SubWorkflowError`. (#59, #60)
- Err-only fast path in recovery and `get_task_info` (failed tasks surface
  without a local `ok_type`). (#61)
- `__wrapped__` on the task wrapper so `inspect.signature` / `inspect.unwrap`
  resolve the original function. (#75)

### Fixed

**Workflow engine & recovery**

- Duplicate `waits_for` edges no longer falsely trip cycle detection. (#22, #30)
- Partial child-workflow commits are prevented on a mid-loop validation
  failure, so recovery can no longer miss an orphaned `RUNNING` child. (#24)
- Terminal-state CAS guards added to the workflow-task-failed and
  parent-node-result updates. (#25, #26)
- First-failure error semantics preserved: per-failure error selection is
  serialized and recovery recomputes the first-by-index error. (#27, #29)
- `on_error=PAUSE` cascades the pause to running child workflows. (#28)
- Subworkflow cycle detection is keyed on definition identity, not the display
  name. (#33)
- `WorkflowContext` private result/summary state survives dump/restore. (#31)
- Ready subworkflows stay ready without a broker, and recovery re-evaluates
  demoted nodes in the same pass. (#62)
- Workflow tasks are locked before cancellation, closing a worker-pickup race.
  (#65)
- All `args_from` type errors are surfaced in a single pass. (#69)
- `app.workflow()` no longer mutates the caller's `TaskNode`. (#79)
- `WorkflowContext.result_for` accepts `SubWorkflowNode` in its type signature.
  (#81)

**Worker**

- Finalize retries are tracked as finalizers, so they are no longer cancelled
  at shutdown (workflow advancement is not dropped). (#35, #52)
- `RUNNING` tasks are requeued after a `BrokenProcessPool` crash. (#37)
- Concurrent executor restarts are serialized (no leaked pools). (#49)
- Nonrunnable-task cleanup is guarded by worker ownership. (#51)

**Broker, listener & scheduler**

- The racing `add_reader` on the dispatcher fd is dropped, and the dispatcher is
  paused during a health-disconnect reset. (#45, #47)
- Unverifiable enqueue conflicts fail instead of assuming idempotent success.
  (#48)
- Normal-branch schedule advancement is anchored to slot time, eliminating
  interval drift on late ticks. (#46)

**Persistence**

- ORM `datetime` defaults are evaluated per row instead of being captured at
  import, so `updated_at` advances on ORM updates. (#23)

**Models, codec & app**

- `TaskError.model_dump(mode='json')` flattens a live exception instead of
  raising. (#72)
- `SubWorkflowError` subtype and fields are preserved through error
  round-trip. (#59)
- Per-task and global `exception_mapper` reserved-code collisions are detected
  (the check matches `Mapping`, not just `dict`). (#85)
- Workflow package `__all__` drift fixed; the init log no longer asserts a
  role. (#83)

**CLI & utils**

- The CLI installs signal handlers before schema init and closes brokers on a
  startup failure. (#41, #43)
- Tasks may close over helper functions without a false
  `TASK_PREDECORATED_NOT_SUPPORTED` rejection. (#40)
- The docs tarball fetch has a download timeout and a verified prefix guard.
  (#74)
- `LoopRunner.stop()` no longer leaves the runner half-stopped, and retry
  jitter is floored before the spread, then applied upward (no lower-half
  collapse). (#78)

### Internal

- Dead-code removal, regression-test additions, fixture migrations to the
  strict envelope, and review follow-up tightenings. (#32, #34, #36, #38, #39,
  #42, #67, #77, #87)
