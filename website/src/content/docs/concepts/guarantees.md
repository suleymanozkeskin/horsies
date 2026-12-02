---
title: Guarantees
section: shared
summary: Each guarantee that horsies claims, the precondition that it needs, and the proof of it today - the tests and fault rows that you can run, what they prove, and what they do not prove.
related: [../operations/deployment-topology, ../configuration/remote-postgres, fencing-token, task-lifecycle, ../workers/heartbeats-recovery]
tags: [guarantees, proof, fault tests, durability, preconditions, replication, fault harness, faults/run]
---

# Guarantees

This page lists each guarantee that horsies claims. Each row gives the precondition of the guarantee and its proof today. The proof is a test or a fault row that you can run.

## Why and When

Read this page before you depend on a guarantee. Read it again before a change to your replication, failover or worker stop settings.

A guarantee holds only under its precondition. A row that says "Not proven" means that no test or fault row proves the claim today. The claim is still the behaviour that the documentation states. It has no proof.

## How to Read the Tables

Each row has these columns:

- **Id**: the name of the guarantee. It is the argument of `faults/run --guarantee`.
- **Guarantee**: what horsies claims.
- **Precondition**: what must be true for the claim to hold.
- **Proven today**: what the runnable proof shows.
- **Not proven today**: what has no runnable proof, and the limit that a fault row showed.

Words for proof status:

| Status | Meaning |
| ------ | ------- |
| Proven | Every proof of the guarantee runs and passes |
| Partly proven | Some proofs run and pass. The column "Not proven today" lists the others |
| Not proven | No proof runs today |
| Limit shown | A fault row ran with verdict `AMBER` (the limit holds as the documentation states it) or `RED` (the documentation does not state it, or an invariant failed). The limit is in the row and in [Limits That Fault Rows Show](#limits-that-fault-rows-show) |

A proof is one of these:

- A **test**: a test of the core, of the Python client, of the Rust client or of the TypeScript client. It needs a disposable PostgreSQL server.
- A **fault row** (`L1`, `L5` and so on): a run of the fault harness in `faults/tier1/`. It injects a fault into real processes in Docker: a kill, a pause, a blackhole, a reset or a restart. It needs Docker.

## Run a Proof

The file `faults/manifest.toml` maps each guarantee to its proofs. Run the proofs of one guarantee:

```bash
export HORSIES_TEST_DATABASE_URL=postgresql://postgres@127.0.0.1:5432/postgres
faults/run --guarantee task-end-once --i-understand-this-drops-databases
```

Rules:

- Use a disposable PostgreSQL server. The runner creates and drops databases with the prefix `horsies_test_`. It refuses a server that holds any other database, and exits with code 2.
- The runner reads the server URL from `HORSIES_TEST_DATABASE_URL` only.
- A proof that injects a fault into a process or a network needs Docker and Toxiproxy. A proof that cannot run on your host reports `NOT_EXERCISED`.
- Give a comma list or repeat `--guarantee` to select more than one guarantee.
- Check that every proof resolves, with no database and no execution: `faults/run --resolve-only`.
- Choose the timing of the fault rows with `--profile fast` (the default) or `--profile default-bounds`. The `default-bounds` profile uses the production defaults of `RecoveryConfig`. Rows `L1`, `L5`, `L7`, `L17` and `L22` are calibrated for `default-bounds`. Row `L7` is `INCONCLUSIVE` in `fast`: its 60 s liveness bound is longer than the 4 s window of that profile. Row `L22` is `INCONCLUSIVE` in `fast`: its fault must be longer than the regain overhead (17 s in that profile) and shorter than the declared outage duration (8 s).
- The runner writes `report.json` and `report.md` to `faults/out/<run id>`.

Each run gives one verdict for each proof:

| Verdict | Meaning |
| ------- | ------- |
| `GREEN` | The fault hit its window. The invariants hold. The property holds |
| `AMBER` | The fault hit its window. The invariants hold. The property holds only with a limit that the documentation states |
| `RED` | An invariant fails after the fault, or the guarantee shows a limit that the documentation does not state |
| `INCONCLUSIVE` | The fault was injected, but the run cannot prove that it hit the required window |
| `SETUP_FAILED` | The run failed before the fault |
| `NOT_EXERCISED` | No run reached the fault. The proof is not built, or the host cannot run it |

Only `GREEN` and `AMBER` count as proof. An `AMBER` verdict proves the guarantee with its stated limit only.

Every fault row also checks these invariants after the fault:

1. Each sent task has no live row and exactly one terminal history row.
2. A task has at most `max_retries + 1` attempts, numbered without a gap.
3. No two attempts of a task both commit to the fenced external table.
4. No workflow node stays unfinished after its workflow ended, and no pending record of a workflow advance remains.
5. Each worker exit code is one that its lifecycle allows.
6. Each keyed send has at most one task, and each schedule points to an existing task.

## Task Execution

| Id | Guarantee | Precondition | Proven today | Not proven today |
| -- | --------- | ------------ | ------------ | ---------------- |
| `task-end-once` | A task has one terminal record. A late write of an older attempt to a horsies table is refused | No lost commit: synchronous replication, or no failover | Partly proven. Row `L5`: the writes of attempt 1 are refused and the history has one record. Fence logic: three core tests and one Python test. Invariant 1 in every row | The classification of a stale end (no test). A failover under asynchronous replication |
| `task-end-survives-outage` | A result that the task body returned is stored once across a database outage or a lost reply | The outage is shorter than the end-write span: the smaller of the regain bound of the worker and `finalizing_stale_threshold_ms`, with `OutageTolerance.tolerate`. With `OutageTolerance.none()`, or for a result larger than the free part of `held_results_budget`, the end gets one send | Limit shown. Row `L1-refuse` (`GREEN` in `default-bounds`): outages of 5 s and 30 s end `COMPLETED`, one stored result for each task. Row `L1-modes` (`GREEN`): an outage of 5 s. Rows `L1-blackhole` and `L1-pause` (`GREEN`): a fault of 30 s, of which 20 s is the bound of the child mark, so the held end waits about 10 s. Row `L20` (`GREEN` in both profiles): a `SIGTERM` 1 s into an outage waits for the held ends, stores each result once and exits 0. Row `L21` (`GREEN` in both profiles): with only held ends and an outage longer than the regain bound, the worker exits 79, and the reaper recovers the rows after the exit, not before. Row `L2` (`AMBER`): after a kill during the end, recovery ends the attempt with one history record. Row `L1-lock` (`GREEN` in `default-bounds`): a lock on `horsies_tasks` held past the end-write span blocks the end write; the span ends with `EndWriteSpanEnded` (`last_send` `ROW_UNCHANGED`), the worker stays alive and runs a later task, and recovery ends the attempt `FAILED` with `WORKER_CRASHED` and one attempt. Row `L36` (`GREEN` in `fast`): with resets of the replies of the end writes in `ISOLATED`, `SHARED_ASYNC` and `SHARED_THREAD` children and in a batch of 64 rows, every task completes with one attempt, and the worker runs on. Replay logic: three core tests and one Python test | An outage longer than the span, or the death of the worker process, loses the result. See [the span limit](#a-result-is-lost-when-the-outage-outlasts-the-end-write-span) and [the process death](#a-kill-during-the-end-can-repeat-an-external-write). A held end that waits longer than 10 s under a blackhole or a pause is not proven. Row `L27` (a lost standby) is not built. The kill rows `L37-rust-L2` and `L37-ts-L2` are mapped; this page lists no verdict for them |
| `crash-at-most-once` | Without `WORKER_CRASHED` in `retry_for` (the default), a crash during the body ends the task `FAILED` with `WORKER_CRASHED`. The body started at most once. The body may have run in part, and the error does not tell which part. A crash is any end of an attempt without its result: a process kill, an out-of-memory kill, a kill at the drain deadline, an owner judged gone, a beat that is too old, a lost task end, a body stopped after its claim was lost. A claimed task whose body did not start is not a crash: it goes back to `PENDING`. `horsies check` prints the rule of each task | No lost commit of a claim or of a start. Under asynchronous replication a failover can lose them, and a second run can start while the first runs. See [What an Asynchronous Failover Can Lose](/horsies/operations/deployment-topology/#what-an-asynchronous-failover-can-lose) | Partly proven. A task of a killed worker ends `WORKER_CRASHED` (Python, Rust, TypeScript). A drain past its timeout records the crash at once (Python, Rust, TypeScript). Python, Rust and TypeScript: a crash in the middle of a body gives one attempt row and one body start. Row `L6-isolated` and row `L6-shared-async` (Linux, capped memory): an out-of-memory kill of the child ends each task `FAILED` with `WORKER_CRASHED`, with one attempt and one body start. Rows `L5-after-beats-isolated-default` and `L5-before-first-beat-isolated-default`: with a stopped worker parent, the child exits with code 83 inside the bounds of its claim lease, the task ends `FAILED` with `WORKER_CRASHED` with one attempt, and the parent exits 79 after `SIGCONT`. The rule that `check` prints: core, Python and TypeScript unit tests, and a Rust check test | A failover under asynchronous replication (row `L46` is not built). A lost start reply while the database stays unreachable for the whole end-write span: see [the limit](#a-lost-start-reply-whose-release-cannot-be-written) |
| `crash-retry-bounded` | With `WORKER_CRASHED` in `retry_for`, a crash starts a new attempt, at most `max_retries + 1` attempts | As for `crash-at-most-once` | Partly proven. Core: a retry by policy, and a retry at or after `good_until` that fails the task (two tests). Python: stale cleanup with a retry policy | The bound of a task that crashes at each attempt, end to end (row `L10` exists and is `GREEN` in the baseline, and is not yet mapped as a proof). The Rust and TypeScript clients |
| `unstarted-is-not-a-crash` | A claimed task whose code never ran goes back to `PENDING` and runs later. This includes a start whose commit landed and whose reply was lost | The database is reachable again within the end-write span of the release | Partly proven. A stale claim is requeued and completed (Python, Rust, TypeScript). Core and Python: a start refused or not reported puts the task back with no attempt. Row `L3` (`GREEN`), lost claim reply: the orphan `CLAIMED` rows are claimed again and all 20 tasks complete. Rows `L3-start`, `L37-rust-L3-start` and `L37-ts-L3-start` (`GREEN`), lost start reply: the row goes back to `PENDING` with no attempt charged, and the task runs once | A start reply that is lost while the database stays unreachable for the whole span: the release is not written, and the task ends `FAILED` with `WORKER_CRASHED` after stale recovery, with zero body runs. See [the limit](#a-lost-start-reply-whose-release-cannot-be-written) |
| `no-overlapping-attempts` | A retry never starts while the earlier attempt still runs, inside one live worker | The parent of the worker runs its threads. No lost claim commit | Partly proven. Row `L7`, network blackhole: `GREEN` in `default-bounds`. Row `L17`, lock on `horsies_tasks` past the fail-closed window: `GREEN` in `default-bounds`. A timed-out thread task does not overlap its retry (Python, Rust). Core tests of the claim lease, of the claim-state read and of the stop in each slot kind. Row `L5` (stalled worker parent, `GREEN`, both profiles): in `ISOLATED`, `SHARED_ASYNC` and `SHARED_THREAD`, and at both stop points (after the first runner beat, and before it), the child exits with code 83 inside the bounds of its claim lease, strictly before attempt 2 starts on the database clock. No attempt overlaps its retry, the unfenced write is `[2]`, and after `SIGCONT` the parent exits 79 | Rows `L18` (a peer with a smaller threshold) and `L19` (a database clock step) are not built. Not proven: a network cut, a suspend of the host (on Linux the worker sees a suspend that its kernel goes through and runs a heartbeat pass at once; a hypervisor pause is not seen as a suspend), a power loss, a failover under asynchronous replication. The TypeScript client. See [the limits](#a-stalled-worker-parent-and-a-lost-claim-leave-an-overlap) |
| `fencing-token` | Two reads in one attempt give the same value. A later attempt gives a strictly greater value. The value depends on no clock | You compare the values of one task id only | Partly proven. Python: three tests. Rust: two tests. TypeScript: one test. Row `L5`: a fenced store commits `[2]` and refuses `[1]` | The second TypeScript suite. A read outside a run in the Rust client |
| `crash-detected` | A child crash is seen at once. A killed worker process is recovered within the detection time of [Recovery Time After a Worker Stops](/horsies/workers/heartbeats-recovery/#recovery-time-after-a-worker-stops) | The default `RecoveryConfig`. For the case of a network that does not end the session: a server TCP keepalive or `tcp_user_timeout` | Partly proven. A child crash leaves its siblings running (Python, Rust). A killed worker process is recovered within the detection time (core test) | A network loss that ends no session. A power loss. A child that does not exit |
| `worker-fails-closed` | A worker with no landed heartbeat for half of `running_stale_threshold_ms` kills its children and exits 1 (77 after 120 s). A worker that holds a task, or the held end of a finished task, and has no lock for its regain bound (60 s with a 25 s outage tolerance) kills its children and exits 79 | `fail_stale_running=True` | Partly proven. Row `L7` (exit 79 at the 60 s regain bound of the default profile) and row `L17` (children killed, exit 1) are `GREEN` in `default-bounds`. Row `L21` (`GREEN` in both profiles): exit 79 at the regain bound of a worker that holds only ends. Three core tests of the exit codes. Row `L22` (`GREEN` in `default-bounds`, `INCONCLUSIVE` in `fast`): a lock on `horsies_tasks` and a paused server for a time between the regain overhead and the declared outage duration end no worker, the beats are cancelled at their deadline and land after the fault. Row `L23` (`GREEN` in both profiles): an online migration that waits behind a reader gives up at its lock wait (SQLSTATE 55P03) and tries again, a keyed send that waits behind it goes on, the install ends `LOCK_WAIT_EXHAUSTED` when the reader stays, and an outage duration of 0 gives a lock wait of 1 ms | A frozen server beyond the declared duration, connection exhaustion, a full disk, a lapse of partitions. Row `L23` does not exercise the runner beats or a migration that locks `horsies_tasks` |
| `owner-gone-rule` | An owner is gone only after two reaper passes at least its recorded regain bound plus 15 s apart find its lock free at one generation. A worker that takes its lock again is not judged gone | A recorded generation | Partly proven. Three core tests of the rule | A real session loss. A failover (rows `L24` and `L25`, not built). An older worker that loses its session during an advance (row `L33`, not built) |
| `child-containment` | A crash, a timeout or an exit in one isolated child affects only its task. A crash of a shared child ends every task in it | None | Partly proven. Isolated children: Python, Rust and core tests. A child stops when its parent dies (Python) | The "every task in it" case of a shared child. A memory-limit kill. The TypeScript client for isolated children. The parent-death case in Rust and TypeScript |
| `timeout-per-mode` | `ISOLATED`: killed at `timeout_ms` with its session. `SHARED_ASYNC`: cancelled at the next `await`. `SHARED_THREAD`: runs on, and the child takes no new task | None | Proven. Core, Python and Rust tests for each mode. Parity tests of the Rust and TypeScript clients against the Python client | None |
| `cancel` | A cancel of a `PENDING` or `CLAIMED` task writes `CANCELLED` and no attempt. A cancel of a running task records the attempt and moves the task in one statement. A lost notice reaches the code within one `runner_heartbeat_interval_ms` | The worker heartbeats land (for the bound of the lost notice) | Partly proven. Row `L16` (`pg_terminate_backend` of the `LISTEN` backend, then a cut of the session proxy; sub-case 16B): the cancel reaches the body within one heartbeat interval. The code of each mode sees the cancel (Python, Rust, TypeScript). A grace kill (three clients). Three core tests of the cancel SQL | A cancel against a task end that lands late. A lost cancel reply. A kill of the listener backend as a mapped proof (row `L16` exists and is `GREEN` in the baseline; sub-case 16A is not yet mapped) |
| `expiry` | A task that did not start before `good_until` never runs. A retry at or after `good_until` is refused | The clock of the producer agrees with the clock of the database, because the client builds `good_until` | Partly proven. Python, Rust and TypeScript tests | A producer clock that differs from the database clock |
| `db-clock` | Times of schedules come from the database clock, so host skew does not move them | One database clock that does not step back | Partly proven. A core test for the scheduler | Stale, lease and retry times under a worker clock skew, a clock step, a failover. The source of `next_retry_at` |
| `beats-independent-of-task-code` | Task code cannot stop the runner heartbeats, and no other work of the worker process delays them. A CPU-bound task needs no extra margin while the worker process gets the CPU it asks for; under a CPU limit that the tasks fill, see [For CPU-Heavy Tasks](/horsies/workers/heartbeats-recovery/#for-cpu-heavy-tasks) | The worker process gets CPU time | Partly proven. Python: a task that holds the GIL is not failed as stale | A host with no CPU time for the worker |
| `drain-on-stop` | After `SIGTERM`, claims stop and running tasks drain up to `drain_timeout`. Then the worker kills the children, and each task takes the crash path. The stop then waits for every end write to settle | The grace time of the supervisor is at least the worker stop bound ([Stop Grace of the Supervisor](/horsies/workers/worker-architecture/#stop-grace-of-the-supervisor)) | Partly proven. Python (two tests), Rust and TypeScript. Row `L20` (`GREEN` in both profiles): the stop waits for the held ends of an outage, stores each result once and ends within the worker stop bound | A rolling deploy with long tasks |
| `retry-schedule` | The delay follows the policy. Jitter adds 0 to 25 %. The cap applies last. The delay is at least 1 s | None | Partly proven. Three core unit tests | That `next_retry_at` uses the database clock |

## Send, Start and Rerun

| Id | Guarantee | Precondition | Proven today | Not proven today |
| -- | --------- | ------------ | ------------ | ---------------- |
| `send-resend-same-task` | A resend uses the same task id. A resend of an enqueue that committed returns the same task, also after it finished. `resend_on_transient_error` makes at most 4 broker calls | The resend is in the same process | Partly proven. A core test: a repeat send of a finished task answers from history. Python: the resend gives up after its bound. Parity tests of the Rust and TypeScript clients | A lost reply of a send, end to end (row `L9` exists and is `GREEN` in the baseline, and is not yet mapped as a proof). The bound in the Rust and TypeScript clients. A failover under asynchronous replication |
| `send-key-once` | For a task name and a key, the same command returns the first task and another command is a conflict. This holds while the task is live and for the key horizon after its end. After the horizon the key is free, and a send with it starts a new task. The horizon is the key's, else the task's, else the app's. It is 1 microsecond to 1825 days, and at most the period of the retention class of the task. A repeat with another horizon is still a replay: the horizon of the first reservation stays. In a caller's transaction, a rollback releases the key | The commit that reserved the key is not lost. The task name is the same | Partly proven. Concurrent sends of one key commit one task (core, Python). The key horizon at the app, task and key level, to the microsecond (core, Python). The bounds of the horizon and its cap by the retention period (core unit tests, Python unit tests, a Rust send test). A conflict names the owner (Rust, Python; parity for Rust and TypeScript). In a caller's transaction: two sends of one key wait for each other, and the second enqueues when the first rolls back (core SQL tests) | A lost reply of the send. A producer clock skew (row `L8` is not built). A failover under asynchronous replication |
| `send-refused-writes-nothing` | A wrong value is refused at send, before anything is stored | None | Partly proven. Core: two tests of a refusal before any row. Python: an unregistered period is refused with no row | Invalid arguments of a task in the three clients |
| `send-in` | A send in the caller's transaction commits or rolls back with the caller's writes. After the commit, the task, or the recorded answer, exists once. After a rollback, or a connection lost before the commit, neither exists, and the key reservation of the send does not exist. A refusal that the statement knows is returned at the call and never as `Queued`. The call commits nothing, rolls back nothing and never sends again. `command_result` never answers "pending". See [What Joins a Caller Transaction](/horsies/operations/atomic-enqueue-and-topology/#what-joins-a-caller-transaction) | The horsies tables are in the database of the caller's transaction. The commit of the caller is not lost: synchronous replication, or no failover. Under `REPEATABLE READ` and `SERIALIZABLE`, the schema is installed on the app's handle before the snapshot of the transaction | Partly proven. Core SQL tests: the answer is recorded at the caller's commit; a rollback leaves no task, no key reservation and no answer; two sends of one key wait for each other; a `REPEATABLE READ` send of a key that another transaction committed after the snapshot fails with a serialization failure; a replayed or refused send holds no lock that the end of the key's task or a plain send waits for. Python (SQLAlchemy, psycopg 3), Rust (sqlx) and TypeScript (`pg`, `postgres.js`): commit, rollback, key replay, key conflict at the call with a usable transaction, an unregistered retention class that writes nothing, another installation, and a missing schema. Python and Rust: a serialization failure under `REPEATABLE READ` is retried as the whole transaction. Python: a lost psycopg connection too. Row `L47` (`GREEN`, Python with psycopg and SQLAlchemy): the connection is reset at the `COMMIT`; no order row, no task and no answer exist (`CommandNotRecorded`), and the retried transaction creates one task. Row `L48` (`GREEN`, Python with psycopg and SQLAlchemy): the reply of the `COMMIT` is lost; `command_result` tells that the transaction committed, and a repeat of the key gives the key replay with one task for the key | Rows `L47` and `L48` are not built for the Rust and TypeScript producers. Row `L35` (a send in a transaction while the release line advances) is not built. No TypeScript test runs a `REPEATABLE READ` send against a database. A failover under asynchronous replication. A horsies database that is apart from the application database has no send in a transaction |
| `rerun-in-caller-tx` | The rerun runs in the transaction of the caller. After the commit, the new task or the recorded refusal exists once. After a rollback, neither exists. A refusal that the statement knows is returned at the call, and the transaction stays usable | The horsies tables are in the database of the transaction. The commit of the caller is not lost | Partly proven. A core test: a rerun rolls back with the caller's transaction. Rust: sqlx and tokio-postgres commit and roll back with the caller. Python: commit, rollback, refusals, key replay and key conflict with SQLAlchemy and psycopg. TypeScript: commit and rollback through `pg` and `postgres.js` against a database. Row `L48` (`GREEN`, Python with psycopg and SQLAlchemy): the reply of the `COMMIT` is lost; `command_result` and the key replay give one rerun for the key | Row `L48` is not built for the Rust and TypeScript producers. A failover under asynchronous replication |
| `workflow-start-once` | With a fixed `workflow_id`, the same command returns the existing workflow and another command is `WORKFLOW_COMMAND_CONFLICT`. Two concurrent starts write one workflow | The workflow row is not deleted by retention. The start commit is not lost | Partly proven. Concurrent starts: core (two tests), Python (two tests), Rust | The TypeScript client. A lost start reply. A start after retention. A failover under asynchronous replication |

## Workflows

| Id | Guarantee | Precondition | Proven today | Not proven today |
| -- | --------- | ------------ | ------------ | ---------------- |
| `node-advance-once` | Each finished node is written once and enqueues each dependent once | No lost commit | Partly proven. Row `L4`: after a restart of PostgreSQL, eight diamond workflows complete, each node once. The row does not always show that a workflow advance was in flight at the restart. Row `L36` (`GREEN` in `fast`): with resets of the replies of the workflow advances, 10 diamond workflows complete, each node with one attempt. Core: two tests. Python: a workflow recovers after a worker crash | A worker kill between the result write and the workflow advance. A large workflow. A failover under asynchronous replication |
| `workflow-terminates` | Recovery completes a node whose task is terminal. A workflow is `FAILED` once all its nodes are terminal after a failure. A recovery limit ends a workflow that keeps raising | None | Partly proven. Core: five tests of the limit and of the reconcile | A long real database outage. Synthesized results |
| `pause-resume` | A pause blocks new enqueues. A claimed task that did not start is abandoned. A resume enqueues new rows | None | Proven. Python and core tests. Parity tests of the Rust and TypeScript clients | None |
| `workflow-cancel` | A cancel moves `PENDING` and `READY` nodes to `SKIPPED`. Executing nodes run to completion and do not advance the workflow | None | Partly proven. Parity tests of the Rust and TypeScript clients | A worker crash while a node drains. [Action Semantics](/horsies/monitoring/action-semantics/) states that such a node can persist |
| `workflow-limits` | At most 10,000 nodes. A child depth of at most 32 | None | Proven. Core, Python, Rust and TypeScript tests | None |

## Schedules

| Id | Guarantee | Precondition | Proven today | Not proven today |
| -- | --------- | ------------ | ------------ | ---------------- |
| `schedule-slot-once` | A committed slot never fires again. A repeat of a committed slot writes no second task | The earlier task of the slot is live | Partly proven. A core test: concurrent fires of one slot write one task | Schedulers under a kill or a network fault. A lost fire reply. A slot whose task is in history. A clock step |
| `schedule-catch-up` | With catch-up off, only the latest due slot fires. With catch-up on, missed slots fire, at most `max_catch_up_runs` per tick | The scheduler state row exists | Partly proven. Core: two tests. Python and Rust tests. Parity tests of the Rust and TypeScript clients | A long scheduler outage |

## Topology and Operations

| Id | Guarantee | Precondition | Proven today | Not proven today |
| -- | --------- | ------------ | ------------ | ---------------- |
| `sync-replication-no-loss` | A failover loses no commit. A task end that the worker records as written is on the standby. An answer that reports an earlier commit (a task end, a send or a command sent again finds it) commits with a wait for the standby, so that earlier commit is on the standby too | A named synchronous standby, `synchronous_commit` `on` or `remote_apply`, promotion of a synchronous standby only, and a fenced old primary. Each statement deadline is longer than the round trip of a commit to the standby: `runner_heartbeat_interval_ms` for the end of a task. See [Settings That Lose No Commit](/horsies/operations/deployment-topology/#settings-that-lose-no-commit) and [Statement Deadlines Longer Than the Standby Round Trip](/horsies/operations/deployment-topology/#statement-deadlines-longer-than-the-standby-round-trip) | Partly proven. Core tests: each answer that reports an earlier commit (the end writes of a worker and of the reaper, the admin cancel, the workflow node finish, a send sent again, the command reads, the first release line, pause and resume) takes a transaction id and writes WAL before its commit. A core test: a cancelled wait for the standby keeps the end of a task held, and a later send settles it | A short failover, a long failover, a frozen old primary, a lost standby, a failover under load. A failover while the standby round trip is longer than the end-write deadline (rows `L24` and `L25`) |
| `async-failover-loss-bounded` | Under asynchronous replication, a failover loses only the transactions of the table in [What an Asynchronous Failover Can Lose](/horsies/operations/deployment-topology/#what-an-asynchronous-failover-can-lose), with the effects that it states | An asynchronous standby | Not proven | A fault row that fails over with an asynchronous standby |
| `liveness-after-failover` | After a failover each worker takes its lock again with a new generation. A worker that does so within its regain bound is not judged gone. Else it exits 79 and its tasks recover as after a crash | `fail_stale_running=True` | Not proven | A failover with a regain within the regain bound (row `L24`), one past it (row `L25`) and one with a frozen old primary (row `L26`). These rows are not built |
| `pooler-support` | Transaction-mode PgBouncer works with `pgbouncer_transaction_mode=True` and a session-mode `session_database`. A worker refuses a session URL that is not session-capable | Separate URLs for the pool and the session. Several PgBouncer processes behind one address need peering. See [PgBouncer and the Cancel Request](/horsies/operations/deployment-topology/#pgbouncer-and-the-cancel-request) | Partly proven. A Python test and a TypeScript test through PgBouncer. Two core tests, one of them for the refusal | A restart of PgBouncer. A cancel through the pooler with and without peering (row `L28`, not built) |
| `connection-bounds` | The core bounds its connections. A dropped idle socket is found within about 40 s (60 s if `tcp_user_timeout` is off). A write that stays unacknowledged fails within 30 s | Linux. The default settings | Partly proven. Unit tests check that the settings reach each pool. Row `L44-socket` measures both default times on Linux under a silent direct-network cut (active write failure at ~30 s and idle socket drop at ~40 s) | The 60 s idle time with `tcp_user_timeout` off. Connection exhaustion. Refusal of a wrong setting in the Python client |
| `schema-version-gate` | A process of an earlier build that starts after a migration is refused, unless the stored release line is its own line and does not migrate, and the newer migrations follow its own chain: those are `Online` migrations of a later build of the same line, and it starts beside them. A newer database is refused and is not changed. Migrations run under an advisory lock. A change of the release line goes through `horsies upgrade`: the workers of the older line drain and exit 82, the producers of the older line send during the drain and are refused from `MIGRATING`, and a build of the newer line is refused before the settle. See [Upgrading the Release Line](/horsies/operations/upgrading-the-release-line/) | Every process of the database runs a build with the release line. The first upgrade from an earlier build needs one stop: [The First Upgrade](/horsies/operations/upgrading-the-release-line/#the-first-upgrade) | Partly proven. Two core tests of the refusal of the version gate. Four core tests of an older build of a line beside later `Online` migrations of its line: it starts while the line is settled or in a drain, and is refused at another line or while the advance migrates (one of the four through the schema probe of the web UI). Core tests of the line decision, the fence and the upgrade run | A running older process during a migration, and the whole advance with live processes: a release that keeps the line with live workers (row `L29`), a contract change with no migration, workers of a build before the release line, a dead command, an older worker that loses its session during the drain (row `L33`), a newer worker before the settle, and older producers across the advance, with plain sends and with `send_in` (row `L35`). None of these rows is built, and some are not in the manifest yet |
| `partition-coverage` | Workers create partitions ahead. A detach never blocks readers and is retried | The role can `CREATE` on the partition parents, or an external job does it | Partly proven. Two core tests of a bounded detach and a prune | The coverage alarm. A lapse of partitions |
| `retention-horizons` | A guarantee that reads a record holds only while the record exists. A key horizon is at most the period of the retention class of its task. An answer row of a send or rerun in the caller's transaction (key replay, key conflict, rerun refusal) expires at its `recorded_at` plus the period of its class, and never for the `forever` class. After it, `command_result` answers "not recorded". See [Guarantees That End with Retention](/horsies/configuration/retention-config/#guarantees-that-end-with-retention) | None | Partly proven. A core test: a key replays its task after the history record is gone. Core unit tests: the cap of a horizon by the retention period, for a period, the default and `forever` | The expiry of an answer row (no test reads an answer after its expiry). A workflow start after retention |
| `caps-and-priority` | A hard cap bounds the in-flight tasks across the cluster. A per-queue `max_concurrency` is checked during the claim | Hard cap mode. One release on the fleet | Partly proven. A cap race (Python, core, TypeScript) | A saturated queue. Priority has no proof, and its wording is scoped in [Concurrency](/horsies/workers/concurrency/) |
| `web-under-db-failure` | A database failure that may clear answers 503. A failed request is not proof that nothing happened. The monitoring layer never runs DDL | None | Partly proven. A core test and a TypeScript test of the mapping | A real database stop. The Python client |
| `telemetry-never-affects-tasks` | Telemetry never changes a task outcome. Events are best effort and at most once | None | Not proven | A crash of a handler. A full event queue |
| `config-refused-at-boot` | An invalid configuration is refused at boot. `horsies check` runs the same validation | None | Not proven | All clients |
| `type-contract` | A type that cannot survive the trip is refused at definition. A wrong value is refused at send | None | Not proven | All clients |

## Limits That Fault Rows Show

Each limit below is a result of a fault row on the current code. The result stays until the product changes.

### A Result Is Lost When the Outage Outlasts the End-Write Span

The end of a task has two writes. The first write stores the result. The second write advances the workflow of the task (the workflow advance).

With `OutageTolerance.tolerate`, the worker holds the end of a task and sends the first write again until the end-write span ends. The span is the smaller of the regain bound of the worker and `finalizing_stale_threshold_ms`, counted from the read of the end. With the default `finalizing_stale_threshold_ms` (300 s) and a tolerance of 60 s, the regain bound is 95 s on one host. With `OutageTolerance.none()`, and for a result larger than the free part of `held_results_budget`, the worker sends the end once.

When the span ends before a send applied, the worker drops the result. The task stays `RUNNING`, with its finalizing mark when the mark landed. The reaper ends it as `FAILED` with `WORKER_CRASHED`. The attempt records `recorded_by` `RECOVERY`. The worker records the event value `EndWriteSpanEnded`.

| Outage | Result |
| ------ | ------ |
| Shorter than the span | The task is `COMPLETED`, with the stored result |
| Longer than the regain bound, the worker holds only ends, `fail_stale_running=True` | The worker exits with code 79. The reaper ends each task `WORKER_CRASHED` after the lock of the worker is free for its owner-gone span |
| Longer than `finalizing_stale_threshold_ms`, which is smaller than the regain bound | The worker runs on. The reaper ends each task `WORKER_CRASHED` when the mark is older than `finalizing_stale_threshold_ms` and no heartbeat is newer than `running_stale_threshold_ms` |
| Longer than the regain bound, `fail_stale_running=False` | The worker runs on. No reaper ends the rows: use a [manual recovery](/horsies/workers/heartbeats-recovery/#manual-recovery) |
| Any length, with `OutageTolerance.none()` | One send. A failed send leaves the task to the reaper |

The attempt takes the crash path: the retry policy applies, and `WORKER_CRASHED` in `retry_for` retries the task. A supervisor must restart a worker that exited. See [The End of an Attempt](/horsies/workers/heartbeats-recovery/#the-end-of-an-attempt) and [Deployment Topology](/horsies/operations/deployment-topology/).

### A Lost Start Reply Whose Release Cannot Be Written

The worker sends the start of an attempt and waits for the reply. When the commit lands and the reply is lost, the child ran no task code. The worker releases the attempt: the row goes back to `PENDING`, and no attempt is charged. The release is an end that the worker holds and sends again for the end-write span.

When the database stays unreachable for the whole span, the release is not written. The row stays `RUNNING` with no finalizing mark. Stale recovery ends the task `FAILED` with `WORKER_CRASHED`, with no body run. Rows `L3-start`, `L37-rust-L3-start` and `L37-ts-L3-start` show the release inside the span. No row shows this limit.

### A Stalled Worker Parent and a Lost Claim Leave an Overlap

A paused worker parent (for example `SIGSTOP`) keeps its connection and its lock. With `fail_stale_running=True`, each child that holds a task ends itself when its claim lease ends, before the reaper may retry the task. See [The Claim Lease of a Child](/horsies/workers/heartbeats-recovery/#the-claim-lease-of-a-child). Row `L5` (`GREEN`, both profiles) proves it: the child exits with code 83 inside the bounds of its claim lease, before attempt 2 starts, in every execution mode and at both stop points. No attempt of the task overlaps its retry. Without the lease, attempt 2 would complete while attempt 1 ran, and the unfenced writes would be `[2, 1]`. A store that follows the [Fencing Token](/horsies/concepts/fencing-token/) recipe commits `[2]` and refuses `[1]`.

When a claim is lost and the worker runs, the worker stops the body. The old body can still run in these cases:

- An `ISOLATED` task with a declared `cancel_grace_ms` runs up to that grace after the stop (at most 10 s). Without a declared grace, the worker kills the child at once.
- A `SHARED_THREAD` body runs until it returns, or until its `timeout_ms`. A thread cannot be stopped.
- A `SHARED_ASYNC` body runs until it ends at its next `await`, or until the cancel rounds end.
- A body runs from the loss of the claim until the stop. With a reachable database, that is at most `2 × runner_heartbeat_interval_ms + 17 s`: 77 s with the default interval.
- With `fail_stale_running=False` on the worker, and a reaper with `fail_stale_running=True` in another process, the reaper recovers the rows of a stopped worker while their bodies run.

In every case the writes of the old body to horsies tables are refused, and its unfenced writes to other systems happen. Guard them with the fencing token. See [A Lost Claim Stops Its Run](/horsies/workers/heartbeats-recovery/#a-lost-claim-stops-its-run).

While the old body runs, a new attempt of its task runs only on another worker. A worker claims no row of a task while a child of that worker runs it or may still run it (until the child reported the end, or its exit is seen), and it counts that child or seat as taken. See [Budgets per Execution Class](/horsies/workers/concurrency/#budgets-per-execution-class).

### A Kill During the End Can Repeat an External Write

A held end lives in the memory of the worker process only. A kill of the process (`SIGKILL`, an out-of-memory kill, a supervisor kill after the stop grace) or an exit with code 79 loses it. Row `L2` kills the worker during the end commit, after the task wrote to an external store. Recovery ends the attempt with one history record. With `WORKER_CRASHED` in `retry_for`, the body runs again. An unfenced external write then happens twice. Delivery of the effects of a task is at least once. Key each external write, or fence it with the token. The limit is stated at [What a Process Death Loses](/horsies/workers/heartbeats-recovery/#what-a-process-death-loses).

### Fault Rows With No Result Today

- Row `L7` is `INCONCLUSIVE` in `fast`. Run it with `--profile default-bounds`.
- Rows `L18`, `L19`, `L24` to `L29`, `L33`, `L35` and `L46` are listed in the manifest and are not built. They report `NOT_EXERCISED`. Rows `L47` and `L48` are built for the Python producers only: the Rust and TypeScript producers report `NOT_EXERCISED`.
- Rows that the manifest lists and that are not built report `NOT_EXERCISED`. A guarantee whose only proofs are such rows is "Not proven" in the tables.

## Stated Limit: What Joins Your Transaction

A plain send and a workflow start take a connection from the broker pool and commit alone. This is a limit, not a guarantee. Commit your write, then send.

A send and a rerun in the caller's transaction (`send_in`, `rerun_task_in`) join the transaction of the caller. They need the horsies tables in the database of that transaction. When the horsies database is apart from the application database, no send or rerun joins a transaction: the call gives `HorsiesSchemaMissing` (the transaction is aborted: roll back), or `TransactionOnOtherDatabase`, and writes nothing. You reach these by declaring the app database as `SameAsHorsiesDatabase` and passing a transaction of the application database. A path for a separate database is not built. See [Atomic Enqueue and Topology](/horsies/operations/atomic-enqueue-and-topology/#the-two-topologies).

## Things to Avoid

**Don't treat "Not proven" as "false".** It means that no test proves the claim.

**Don't depend on a guarantee without its precondition.** Check the precondition column. For replication, read [Replication Preconditions](/horsies/operations/deployment-topology/#replication-preconditions).

**Don't read an `AMBER` verdict as `GREEN`.** It proves the guarantee with its limit only.
