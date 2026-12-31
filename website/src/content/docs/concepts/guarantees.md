---
title: Guarantees
section: shared
summary: The guarantees of Perennial 0.9.0 that a test proves, each with its precondition and the named test that proves it, and the intended behaviour that no test run proves yet.
related: [fencing-token, task-lifecycle, ../workers/heartbeats-recovery, ../operations/deployment-topology, ../operations/send-in-your-transaction, ../quick-start/first-durable-function, ../configuration/remote-postgres, ../benchmarks]
tags: [guarantees, proof, tests, durable functions, replay, signals, caller transaction, outbox, fault harness, preconditions]
---

# Guarantees

This page states a guarantee only when a test proves it. Each row gives the guarantee, its precondition and the name of the test. The tests are in this repository, and you can run the Python ones.

## Why and When

Read this page before you depend on a guarantee. Read it again before a change to your replication, failover or worker stop settings.

A guarantee holds only under its precondition. The section [Proven by Core Tests](#proven-by-core-tests) has claims about the engine itself. The section [Proven by the Fault Harness](#proven-by-the-fault-harness) gives the behaviour in an outage and a failover. The section [Not Proven](#not-proven) lists the intended behaviour that has no proof that ran. Do not depend on an item of that section as a guarantee.

## What the Guarantees Cover

Perennial has two forms of workflow on one engine: a graph, and a durable function. A durable function is an async or a blocking function whose calls on its context are recorded. After a wait or a crash, it replays the record and continues where it stopped. Each form runs its steps as tasks on the same queues, with the same execution modes.

| Area | What the guarantees say |
| ---- | ----------------------- |
| Task execution | A crash, a timeout, a cancel and a stop end an attempt in a stated way. A later attempt has a greater fencing token. Caps hold across workers |
| Graphs | After a crash of the engine at a named point, a graph completes or fails with the stored result. A failure in a child graph fails every parent |
| Durable functions | A replay gives the recorded answers. A signal has a buffer limit, a dedup key and one reply. Operator commands move a run |
| Caller transaction | A send, a start or a rerun with no key in your transaction commits or rolls back with your writes. A call after a failed statement writes nothing |
| Keys | The same key with the same input gives the same run. The same key with another input is a conflict |

The [Benchmarks](/perennial/benchmarks/#what-one-step-writes) page shows what the record of a step costs, and what other engines record.

## How to Read the Tables

Each row has these columns:

- **Id**: the name of the guarantee.
- **Promise ids**: the promise ids from `spec/model/promises.toml` that the row states.
- **Guarantee**: what Perennial claims.
- **Precondition**: what must be true for the claim to hold.
- **Python proof**: the status, and the Python tests that ran. The [Proof Index](#proof-index) lists them with their result.
- **Not covered by the proof**: intended behaviour near the guarantee that the listed tests do not check. Do not depend on it.

Words for the status:

| Status | Meaning |
| ------ | ------- |
| Proven | Every listed test exists by name in this tree, ran, and passed. The column "Not covered by the proof" is empty |
| Partly proven | Every listed test ran and passed. The column "Not covered by the proof" lists intended behaviour that no test checks |
| Proven by scenario | The listed live-worker scenario tests (`tests/e2e/scenarios/`) assert the claim. They were not rerun for this page |

A claim with no test that ran and passed is not in a table. It is in [Not Proven](#not-proven).

The status states the Python client only. Core tests that ran are under [Proven by Core Tests](#proven-by-core-tests). Other tests of the core, and the tests of the Rust client and of the TypeScript client, are named under [Named, Not Run](#named-not-run). They give no status.

## Kinds of Proof

| Kind | What it runs | Needs |
| ---- | ------------ | ----- |
| Live-worker test (`tests/e2e/`) | A real worker with its child processes, a real producer, a real PostgreSQL server. Some tests kill a process | A PostgreSQL server |
| Test-runtime test (`tests/integration/`) | The real core and a real PostgreSQL server in one process, with a virtual clock (`TestRuntime`). No worker process runs. A test that names a "crash point" makes the engine stop at that point | A PostgreSQL server |
| Core test | `cargo test` of `core/`. Many tests use a PostgreSQL server | A PostgreSQL server and a Rust toolchain |
| Fault row | The Docker harness in `faults/`: it injects a kill, a pause, a network cut or a restart into real processes | Docker |

## What Ran for This Page

<!-- evidence: run -->

- The Python tests in the [Proof Index](#proof-index) ran on 2026-12-18 from `clients/python` in the 0.9.0 tree, one test at a time, against PostgreSQL 18.2 on macOS arm64 with Python 3.13.5.
- The fault harness ran on 2026-12-28, in the CI run [52396623062](https://github.com/suleymanozkeskin/perennial/actions/runs/52396623062). Its results are in [Proven by the Fault Harness](#proven-by-the-fault-harness).
- The core tests under [Proven by Core Tests](#proven-by-core-tests) ran on 2026-12-29. The other core tests, the Rust tests and the TypeScript tests did not run for this page. They are named, with no result.
- Rows marked "Proven by scenario" name live-worker scenario tests. They were not rerun for this page.

<!-- evidence end -->

To run one Python proof:

```bash
export PERENNIAL_TEST_DATABASE_URL=postgresql://postgres@127.0.0.1:55433/postgres
cd clients/python
python -m pytest tests/e2e/test_cluster_live.py::test_each_execution_seat_gives_the_fencing_token_of_the_first_attempt_of_its_run -q
```

The tests create and drop databases with the prefix `PERENNIAL_TEST_DATABASE_PREFIX` (default `perennial_py_`). They refuse a URL with port 5432 on any host, and a local URL with no port. Use a disposable PostgreSQL server on another port.

## Task Execution

By default, a lost worker ends its running attempts as failed, and no body runs again: a retry policy must name the codes. See [When a Worker Is Lost](/perennial/tasks/retry-policy/#when-a-worker-is-lost).

<!-- evidence: claims Task Execution -->

| Id | Promise ids | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ------------ | ---------------- |
| <a id="guarantee-attempt-lost-with-worker"></a>`attempt-lost-with-worker` | `L2`, `R10`, `RR4`, `C19` | A running task whose worker is killed ends `NotCompleted` with the system failure `ATTEMPT_LOST_WITH_WORKER`, when a worker runs after the kill. When the retry policy of the task retries a lost attempt, the task completes on another worker, and the attempt rows name the first worker first and the other worker last. | Another worker (or the same worker, started again) runs after the kill. No lost commit. | Partly proven. 3 tests, all passed ([index](#proof-attempt-lost-with-worker)) | The time between the kill and the end (set by the death span of the worker). A network cut, a paused database and an out-of-memory kill of a child. |
| `claim-ahead-runs-once` | `C1`, `R7` | A task that a worker claimed ahead and did not start runs once, on a live worker, after the first worker is killed. A second worker that starts while the first holds a claim ahead does not run the body again. With short leases and two workers that claim ahead, each body runs once. | No lost commit. | Partly proven. 3 tests, all passed ([index](#proof-claim-ahead-runs-once)) | A lost reply of a start. |
| `child-crash-one-attempt` | `X1`, `R14`, `R15` | A crash of a child process in the middle of a body gives one attempt and one start. A run of tasks that each kill their own child fails each task as a crash, and the worker keeps serving. | None. | Partly proven. 2 tests, all passed ([index](#proof-child-crash-one-attempt)) | The bound of a task that crashes at each attempt, end to end. |
| `timeout-and-containment` | `X1`, `X5`, `X6`, `R16` | A timeout in one child leaves the healthy sibling children running. A task that times out fails without a retry, and the worker then runs the next task. The kill at the timeout reaches the subprocesses that the task started. A thread task past its timeout ends when its body returns, its neighbour is not lost, and the next task runs on a new child. | None. | Partly proven. 4 tests, all passed ([index](#proof-timeout-and-containment)) | No neighbour outlives `max_drain_time`; no `TASK_STUCK` case in this row. The scenario test `tests/e2e/scenarios/test_mod_02_noisy.py` covers the culprit of a blocked loop. |
| `parent-death` | `L11` | A child process exits within 3 s when its worker parent is killed while the task runs. | None. | Partly proven. 1 test, all passed ([index](#proof-parent-death)) | A parent that is paused instead of killed. |
| `drain-on-stop` | `L12`, `R13` | After `SIGTERM` to every process of the worker, a running task finishes. A task that still runs at the drain deadline ends with the system failure `ATTEMPT_LOST_AT_WORKER_SHUTDOWN` or `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, and the worker records it within 8 s of the stop (drain limit 2 s in the test). A task that holds the GIL past the claim lease is not failed as stale. | None. | Proven. 3 tests, all passed ([index](#proof-drain-on-stop)) | None |
| `cancel-running` | `C16`, `X12` | A cancel that a running body refuses leaves the body running. A cancel that stops it ends the run `Cancelled`. A cancel of a thread run that waits for a seat ends it `Cancelled`, and its body never starts. The body reads the cause `TIMEOUT_PASSED` after a timeout, and a later cancel does not change that cause. | None. | Partly proven. 3 tests, all passed ([index](#proof-cancel-running)) | A lost cancel notice. |
| <a id="guarantee-fencing-token"></a>`fencing-token` | `C19`, `RR5` | A later attempt of a task run that is not a rerun gives a strictly greater token (the token of attempt n is n), and the run id stays the same. Each execution seat gives the token of attempt 1 for the first attempt of its run. Two reads of the token in one attempt give the same token. See [Fencing Token](/perennial/concepts/fencing-token/). | You compare the tokens of one operation key only. No failover loses the begin of an attempt. | Proven by scenario. 1 scenario test asserts that two reads in one attempt agree; 3 other tests passed ([index](#proof-fencing-token)) | The token across a rerun. A store that refuses a stale write after a real pause. |
| `queue-and-cluster-caps` | `C4`, `C5` | A cluster cap holds the number of running tasks across two workers. A queue cap holds the number of running tasks of that queue across two workers. | None. | Partly proven. 2 tests, all passed ([index](#proof-queue-and-cluster-caps)) | Queue priority has no proof of its ordering wording. |
| `database-outage-worker-stays` | `L4`, `L5` | A worker whose database does not answer keeps running for 6 s, and logs that it tries again with the connection error. | None. | Partly proven. 1 test, all passed ([index](#proof-database-outage-worker-stays)) | The stop at `SIGTERM` during the outage: the test sends the signal but does not assert the exit. A result that the body returned during an outage: see [Proven by the Fault Harness](#proven-by-the-fault-harness). |
| `two-token-reads-in-attempt` | `C19` | Two reads of the fencing token in one attempt give the same token; the body raises if they differ. | None. | Proven by scenario. 1 test ([index](#proof-two-token-reads-in-attempt)) | None |

<!-- evidence end -->

## Graphs

<!-- evidence: claims Graphs -->

| Id | Promise ids | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ------------ | ---------------- |
| `graph-fanout-live` | `G1` | A graph that fans out over three files, one of them corrupt, completes on a live worker with 2 good files, 1 corrupt file and 0 unfinished files. | None. | Proven. 1 test, passed ([index](#proof-graph-fanout-live)) | None |
| `graph-crash-recovery` | `W8`, `RR1`, `D04p` | After a crash at a named point of the engine (after the last task ended, after a task failed), the graph still completes or fails with the stored result and error, and no task runs twice. A graph whose worker died while a child graph was open completes, with the child and the parent, after recovery. | No lost commit. | Partly proven. 3 tests, all passed ([index](#proof-graph-crash-recovery)) | A long database outage. A real process kill at each point (these tests inject the crash point in the engine). |
| `graph-cancel-paused` | `G9`, `G7` | A paused graph can be cancelled. The task that still waited is skipped, and the finished task keeps its result. | None. | Proven. 1 test, passed ([index](#proof-graph-cancel-paused)) | None |
| `child-graph-failure` | `W2` | A failure in a nested child graph fails every parent, and each step names its own child run. | None. | Proven. 1 test, passed ([index](#proof-child-graph-failure)) | None |
| `child-graph-cycle-refused` | - | Two graphs that name each other as children are refused when the app is created, as unbounded child graph nesting. | None. | Proven. 1 test, passed ([index](#proof-child-graph-cycle-refused)) | None |
| `keyed-start-once` | `S4`, `S5`, `S6`, `R03p` | A second keyed start with the same input gives the same run. Another input under the same key is a key conflict. Concurrent starts under one key give one run. | The key is inside its keep window. The database clock does not step forward. | Partly proven. 2 tests, all passed ([index](#proof-keyed-start-once)) | A lost start reply (the repair is the same call again). |

<!-- evidence end -->

## Durable Functions

<!-- evidence: claims Durable Functions -->

| Id | Promise ids | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ------------ | ---------------- |
| `durable-order-live` | `R44p` | On a live worker, the program `durable_order` runs a keyed start, takes a payment signal and sends its reply. The program `operator_repair` takes a run that the worker quarantined to completion with the result 42 after the operator unblocks it on a fixed worker. On the test runtime, `durable_order` runs a keyed start, a reserve step, a payment signal with a reply, a sleep of 1 hour on the virtual clock, and a ship step. | None. | Partly proven. 2 tests, all passed ([index](#proof-durable-order-live)) | A durable function across a real worker kill in the middle of a turn. The same programs in the Rust and TypeScript clients are listed under "Named, Not Run". |
| `invoice-lifecycle-live` | - | On a live worker, the program `acme-billing` takes an approval signal, gives its reply, and then waits in its sleep of two days. A cancel ends the run. | None. | Partly proven. 1 test, passed ([index](#proof-invoice-lifecycle-live)) | The charge notice that the program sends after the approval: the test does not read it. |
| `replay-is-deterministic` | `D29p`, `D43p`, `C25p` | `ctx.now`, `ctx.new_id`, `ctx.record` and `ctx.patch_applies` give the same answers on replay. `app.ops.replay_test` replays an open run with zero divergences. A refused `new_segment` (a step is open) gives the same refusal when the wake-up after the wait replays it. | The function makes the same calls with the same inputs. | Partly proven. 2 tests, all passed ([index](#proof-replay-is-deterministic)) | A side effect of a helper that never reaches a recorded call repeats on each replay: no test. |
| `parallel-steps` | `D13p`, `D15p` | An inline step, a fan-out with `start_step` and `wait_all`, and the stop of an extra pending step give the result `Completed(32)` for the input 4. | None. | Partly proven. 1 test, all passed ([index](#proof-parallel-steps)) | Replay of a fan-out after a worker kill. |
| `signals` | `R14p` | A signal with a `dedup_key` and another payload returns `NotSignaled(SignalDedupKeyConflict)`, and the first reply reaches `wait_reply`. A signal over its `buffer_limit` while unconsumed returns `NotSignaled(SignalBufferFull)`. A second reply to one signal is a defect that quarantines the run. | None. | Partly proven. 3 tests, all passed ([index](#proof-signals)) | A signal that arrives at the moment of a suspend, on a live worker. |
| `segments` | `D45p`, `D50p` | `ctx.segment_steps_left()` is at least 1 in each segment that the test runs. `ctx.new_segment` rolls the run into a fresh segment, and the run ends with the result of the last segment. | None. | Partly proven. 1 test, all passed ([index](#proof-segments)) | A run that fills a segment (`SEGMENT_FULL`) and an operator command on it: core test only. |
| `end-request-and-operator-commands` | `P8-7`, `G7`, `G19`, `R33p`, `R42p` | `app.request_end` delivers the request to `EndRequest.arrival()`, and `end_run_cancelled()` ends the run `Cancelled`. `pause` and `resume` move a run to paused and back. A run that crashed its turn up to the limit is quarantined, and the operator commands `fail` and `cancel` end a quarantined run. | The crash limit of the worker policy bounds the turns. | Partly proven. 2 tests, all passed ([index](#proof-end-request-and-operator-commands)) | Quarantine by a real process crash. `move_to_version`. |
| `run-limit-wait-cycle-refused` | `P8-1` | Two durable functions with a run limit that run each other are refused when the app is created, with `RUN_LIMIT_WAIT_CYCLE` for each limit. | None. | Proven. 1 test, all passed ([index](#proof-run-limit-wait-cycle-refused)) | None |
| <a id="guarantee-database-step-atomic"></a>`database-step-atomic` | `O05p`, `O06p`, `O07p` | A database step runs its SQL and `tx.now.send` in one transaction inside a durable function on a live worker. A `tx.now.send_batch` in a database step completes every batch run. A `tx.now.send` commits or rolls back with the caller SQL. | The Perennial tables are in the database of the step. | Partly proven. 3 tests, all passed ([index](#proof-database-step-atomic)) | A `tx.now.send_batch` in a database step is proven in integration only. |
| <a id="guarantee-replay-sends-no-step-again"></a>`replay-sends-no-step-again` | `D04p` | A replay of a recorded step sends no task again. | None. | Proven by scenario. 2 tests ([index](#proof-replay-sends-no-step-again)) | None |
| `journal-mismatch` | `D44p`, `D31p` | A changed call sequence quarantines the run at the first changed position. No run fails, and no step runs twice. | None. | Proven by scenario. 1 test ([index](#proof-journal-mismatch)) | None |
| `versions-and-move-to-version` | `D40p`, `P8-10` | A start of a version that no worker registers is refused. A run keeps its version. `move_to_version` switches a run after a verified replay and leaves it intact on refusal. | None. | Proven by scenario. 1 test ([index](#proof-versions-and-move-to-version)) | None |
| `patches-across-a-deploy` | `D43p` | The replay of a run that was recorded before a patch answers `false` for the patch; a new run gets the patch. | None. | Proven by scenario. 1 test ([index](#proof-patches-across-a-deploy)) | None |
| `worker-kill-during-a-turn` | `D01p`, `G19`, `D60p` | A worker kill during a turn of a durable function retries the turn; a run that crashes its turns up to the limit is quarantined. | The crash limit of the worker policy bounds the turns. | Proven by scenario. 2 tests ([index](#proof-worker-kill-during-a-turn)) | None |

<!-- evidence end -->

## Caller Transaction and Outbox

<!-- evidence: claims Caller Transaction and Outbox -->

| Id | Promise ids | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ------------ | ---------------- |
| `send-and-rerun-in-caller-transaction` | `R07p`, `O15p`, `O22p` | A committed rerun in a caller transaction is a new task that names its source, and it is not visible before the commit. A rolled back rerun writes nothing. A send or a rerun after a failed statement is refused as an aborted transaction (`TRANSACTION_ALREADY_ABORTED`) and writes nothing. A blocking `transaction(...)` commits a send with the caller SQL and rolls it back on abort. | The Perennial tables are in the database of the transaction. The commit of the caller is not lost. | Partly proven. 3 tests, all passed ([index](#proof-send-and-rerun-in-caller-transaction)) | A connection lost before the commit, on a real database failure. |
| `outbox-relay` | `O18p`, `O16p`, `O17p`, `O21p`, `O19p` | A call in a transaction on another database is written into `perennial_app_outbox` of that database, and a relay applies it after the commit. `held_answer` answers `CallNotCommittedYet`, `CallNotYetApplied`, `CallNotCommitted`, `OutcomeUnknowable`, or the answer of the verb of the call. | The app declares the separate database as an app database. That database loses no commit that a worker has read. | Proven by scenario. 4 tests ([index](#proof-outbox-relay)) | None |
| <a id="guarantee-unkeyed-send-in-transaction"></a>`unkeyed-send-in-transaction` | `R07p`, `O22p` | On the Perennial database, a send or a start with no key is written in your transaction. Its run is readable at the commit, and a rollback leaves no run. | The Perennial tables are in the database of the transaction. | Proven by scenario. 3 tests ([index](#proof-unkeyed-send-in-transaction)) | A connection lost before the commit on a real database failure. |
| <a id="guarantee-keyed-send-start-signal-in-transaction"></a>`keyed-send-start-signal-in-transaction` | `R07p`, `O15p`, `O16p` | A keyed send, a keyed start and a signal in your transaction are held in `perennial_caller_commands`, and a relay of the worker applies them after your commit. | The Perennial tables or a declared app database hold the call. A separate app database loses no commit that a worker has read. | Proven by scenario. 4 tests ([index](#proof-keyed-send-start-signal-in-transaction)) | None |

<!-- evidence end -->

## Schedules

<!-- evidence: claims Schedules -->

| Id | Promise ids | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ------------ | ---------------- |
| `schedule-fires-survive-restart` | `SC11` | A scheduler that starts again keeps the fires that it made and fires on with later times. A paused schedule makes no run while a running schedule of the same scheduler does. | One scheduler row set. The database clock does not step back. | Partly proven. 2 tests, all passed ([index](#proof-schedule-fires-survive-restart)) | Two schedulers under a kill or a network fault. A lost fire reply. A clock step. |

<!-- evidence end -->

## Admission and Keys

<!-- evidence: claims Admission and Keys -->

| Id | Promise ids | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ------------ | ---------------- |
| <a id="guarantee-key-replay-window"></a>`key-replay-window` | `S4`, `R03p`, `P8-9` | A key replays inside its keep window after the run ended. A keep of zero frees the key at the end. | The key is inside its keep window. The database clock does not step forward. | Partly proven. 1 test, all passed ([index](#proof-key-replay-window)) | A key after retention removed the run. |
| <a id="guarantee-key-conflict-writes-nothing"></a>`key-conflict-writes-nothing` | `S5` | A second keyed send with another input is a key conflict that names the first run. The conflict is the same answer each time, and it writes no run. The same input again gives the first run. | The key is inside its keep window. | Proven. 1 test, passed ([index](#proof-key-conflict-writes-nothing)) | None |
| `schema-admission` | - | A send to an installed database that is in another state (an edited checksum, the family of another client, a newer schema, no family row) is refused with its deploy code and writes nothing. A later migration that stays compatible with the build admits the database. | None. | Partly proven. 2 tests, all passed ([index](#proof-schema-admission)) | A process of an earlier build that starts after a migration, under load. |
| `configuration-refused-at-create` | - | Each invalid value that the specification lists is an `InvalidConfig` at create. | None. | Proven. Unit and integration tests ([index](#proof-configuration-refused-at-create)) | None |

<!-- evidence end -->

## Proof Index

Each entry lists the Python tests of one row with the result of the run that this page states. A path is relative to `clients/python/`.

<!-- evidence: proofs -->

### Proof: attempt-lost-with-worker

<a id="proof-attempt-lost-with-worker"></a>

- `tests/e2e/test_cluster_live.py::test_a_task_that_ran_when_its_worker_was_killed_fails_as_a_lost_attempt`: passed
- `tests/e2e/test_cluster_live.py::test_a_task_that_a_killed_worker_was_running_completes_on_another_worker_when_the_loss_is_retried`: passed
- `tests/e2e/test_cluster_live.py::test_a_task_that_uses_its_retry_budget_on_two_workers_is_attempted_by_both`: passed

### Proof: claim-ahead-runs-once

<a id="proof-claim-ahead-runs-once"></a>

- `tests/e2e/test_cluster_live.py::test_a_task_claimed_ahead_by_a_worker_that_is_killed_is_taken_by_a_live_worker_and_runs_once`: passed
- `tests/e2e/test_cluster_live.py::test_a_task_never_runs_twice_when_leases_are_short_and_two_workers_claim_ahead`: passed
- `tests/e2e/test_cluster_live.py::test_a_second_worker_that_starts_while_the_first_holds_a_claim_ahead_does_not_run_the_body_again`: passed

### Proof: child-crash-one-attempt

<a id="proof-child-crash-one-attempt"></a>

- `tests/e2e/test_task_processes_live.py::test_a_crash_in_the_middle_of_a_body_gives_one_attempt_and_one_start`: passed
- `tests/e2e/test_task_processes_live.py::test_a_storm_of_tasks_that_kill_their_own_child_fails_each_as_a_crash_and_the_worker_survives`: passed

### Proof: timeout-and-containment

<a id="proof-timeout-and-containment"></a>

- `tests/e2e/test_task_processes_live.py::test_a_timeout_leaves_the_healthy_sibling_children_running`: passed
- `tests/e2e/test_task_processes_live.py::test_a_timeout_fails_the_task_without_a_retry_and_the_worker_then_completes_another_task`: passed
- `tests/e2e/test_task_processes_live.py::test_a_timeout_kill_reaches_the_subprocesses_of_the_task`: passed
- `tests/e2e/test_task_shared_children_live.py::test_a_timed_out_thread_task_ends_when_its_body_returns_its_neighbour_is_not_lost_and_the_next_task_runs_on_a_new_child`: passed

### Proof: parent-death

<a id="proof-parent-death"></a>

- `tests/e2e/test_task_process_lifecycle_live.py::test_a_child_exits_at_once_when_its_parent_is_killed_while_the_task_runs`: passed

### Proof: drain-on-stop

<a id="proof-drain-on-stop"></a>

- `tests/e2e/test_task_process_lifecycle_live.py::test_sigterm_to_every_process_of_the_worker_still_lets_the_running_task_finish`: passed
- `tests/e2e/test_task_process_lifecycle_live.py::test_a_task_still_running_at_the_drain_deadline_fails_as_a_crash_that_the_worker_records_at_once`: passed
- `tests/e2e/test_task_process_lifecycle_live.py::test_a_task_that_holds_the_gil_past_the_claim_lease_is_not_failed_as_stale`: passed

### Proof: cancel-running

<a id="proof-cancel-running"></a>

- `tests/e2e/test_cancel_running_live.py::test_a_cancel_that_refuses_a_running_body_leaves_it_running_and_a_cancel_that_stops_it_ends_the_run_cancelled`: passed
- `tests/e2e/test_second_set2_live.py::test_a_cancel_of_a_thread_run_that_waits_for_a_seat_ends_it_cancelled_and_its_body_never_starts`: passed
- `tests/e2e/test_second_set2_live.py::test_the_timeout_gives_the_body_the_cause_timeout_passed_and_a_later_cancel_does_not_change_that_cause`: passed

### Proof: fencing-token

<a id="proof-fencing-token"></a>

- `tests/e2e/test_live_worker_runtime_behaviours.py::test_live_worker_fencing_token_monotonic_and_task_timeout`: passed
- `tests/e2e/test_cluster_live.py::test_each_execution_seat_gives_the_fencing_token_of_the_first_attempt_of_its_run`: passed
- `tests/integration/test_ss2_bounds_tokens_and_payloads.py::test_the_fencing_token_of_each_attempt_grows_with_the_attempt_number_and_the_run_id_stays_the_same` (3 parameters: `isolated_def`, `isolated_async`, `thread`): passed

- `tests/e2e/scenarios/test_tsk_01_capture.py::test_tsk_01_capture_retries_back_off_and_stop_at_deadlines_with_output_and_published_values_across_attempts`: not rerun for this page

### Proof: queue-and-cluster-caps

<a id="proof-queue-and-cluster-caps"></a>

- `tests/e2e/test_cluster_live.py::test_the_cluster_cap_holds_the_number_of_running_tasks_across_two_workers`: passed
- `tests/e2e/test_cluster_live.py::test_a_queue_cap_holds_the_number_of_running_tasks_of_that_queue_across_two_workers`: passed

### Proof: database-outage-worker-stays

<a id="proof-database-outage-worker-stays"></a>

- `tests/e2e/test_second_set_live.py::test_a_worker_whose_database_does_not_answer_keeps_running_logs_that_it_tries_again_and_stops_at_sigterm`: passed

### Proof: graph-fanout-live

<a id="proof-graph-fanout-live"></a>

- `tests/e2e/test_six_programs_live_worker.py::test_live_worker_graph_fanout`: passed

### Proof: graph-crash-recovery

<a id="proof-graph-crash-recovery"></a>

- `tests/integration/test_flow_recovery_and_commands.py::test_a_crash_after_the_last_task_ended_still_completes_the_graph_with_its_result_and_runs_no_task_twice`: passed
- `tests/integration/test_flow_recovery_and_commands.py::test_a_crash_after_a_task_failed_still_fails_the_graph_with_the_stored_error_and_skips_the_rest`: passed
- `tests/integration/test_flow_recovery_and_commands.py::test_a_lost_worker_while_a_child_is_open_lets_the_child_and_the_parent_complete_after_the_recovery`: passed

### Proof: graph-cancel-paused

<a id="proof-graph-cancel-paused"></a>

- `tests/integration/test_flow_recovery_and_commands.py::test_a_paused_graph_can_be_cancelled_and_the_task_that_was_still_waiting_is_skipped`: passed

### Proof: child-graph-failure

<a id="proof-child-graph-failure"></a>

- `tests/integration/test_flow_child_workflows.py::test_a_failure_in_a_nested_child_fails_every_parent_and_each_step_names_its_own_child_run`: passed

### Proof: child-graph-cycle-refused

<a id="proof-child-graph-cycle-refused"></a>

- `tests/integration/test_flow_start_and_keys.py::test_two_graphs_that_name_each_other_as_children_are_refused_at_create_as_unbounded_nesting`: passed

### Proof: keyed-start-once

<a id="proof-keyed-start-once"></a>

- `tests/integration/test_flow_start_and_keys.py::test_a_second_keyed_start_with_the_same_input_gives_the_same_run_and_another_input_is_a_key_conflict`: passed
- `tests/integration/test_flow_start_and_keys.py::test_concurrent_starts_under_one_key_give_one_run_and_with_two_inputs_one_wins_and_the_other_conflicts`: passed

### Proof: durable-order-live

<a id="proof-durable-order-live"></a>

- `tests/e2e/test_six_programs_live_worker.py::test_live_worker_durable_order_and_operator_repair`: passed
- `tests/integration/test_spec_programs_test_runtime.py::test_program_3_durable_order_on_test_runtime`: passed

### Proof: invoice-lifecycle-live

<a id="proof-invoice-lifecycle-live"></a>

- `tests/e2e/test_six_programs_live_worker.py::test_live_worker_acme_billing_invoice_lifecycle`: passed

### Proof: replay-is-deterministic

<a id="proof-replay-is-deterministic"></a>

- `tests/integration/test_client_behaviours_integration.py::test_durable_replay_determinism_and_ops_replay_test`: passed
- `tests/integration/test_client_behaviours_integration.py::test_durable_refused_new_segment_gives_the_same_refusal_on_replay`: passed

### Proof: parallel-steps

<a id="proof-parallel-steps"></a>

- `tests/integration/test_client_behaviours_integration.py::test_durable_inline_step_parallel_wait_all_and_stop_steps`: passed

### Proof: signals

<a id="proof-signals"></a>

- `tests/integration/test_client_behaviours_integration.py::test_durable_signal_reply_dedup_conflict`: passed
- `tests/integration/test_client_behaviours_integration.py::test_durable_signal_buffer_full_refusal`: passed
- `tests/integration/test_client_behaviours_integration.py::test_durable_second_reply_to_one_signal_is_a_defect_that_quarantines_the_run`: passed

### Proof: segments

<a id="proof-segments"></a>

- `tests/integration/test_client_behaviours_integration.py::test_durable_new_segment_and_segment_steps_left`: passed

### Proof: end-request-and-operator-commands

<a id="proof-end-request-and-operator-commands"></a>

- `tests/integration/test_client_behaviours_integration.py::test_durable_request_end_arrival_and_end_run_cancelled`: passed
- `tests/integration/test_client_behaviours_integration.py::test_durable_lifecycle_commands`: passed

### Proof: run-limit-wait-cycle-refused

<a id="proof-run-limit-wait-cycle-refused"></a>

- `tests/integration/test_wait_edges_create.py::test_create_refuses_two_limited_durable_functions_that_run_each_other_with_run_limit_wait_cycle`: passed

### Proof: database-step-atomic

<a id="proof-database-step-atomic"></a>

- `tests/e2e/test_live_worker_runtime_behaviours.py::test_live_worker_database_step_task_in_durable_workflow`: passed
- `tests/integration/test_client_behaviours_integration.py::test_database_step_send_batch_in_caller_transaction`: passed
- `tests/integration/test_test_runtime_and_caller_tx.py::test_database_step_caller_tx_and_context_named_wire`: passed

### Proof: send-and-rerun-in-caller-transaction

<a id="proof-send-and-rerun-in-caller-transaction"></a>

- `tests/integration/test_caller_transaction_behaviours.py::test_a_committed_rerun_is_a_new_task_that_names_its_source_and_a_rolled_back_rerun_writes_nothing`: passed
- `tests/integration/test_caller_transaction_behaviours.py::test_a_send_and_a_rerun_after_a_failed_statement_are_refused_as_an_aborted_transaction_and_write_nothing`: passed
- `tests/integration/test_client_behaviours_integration.py::test_blocking_caller_transaction_commit_and_rollback`: passed

### Proof: schedule-fires-survive-restart

<a id="proof-schedule-fires-survive-restart"></a>

- `tests/e2e/test_flow_live.py::test_a_scheduler_that_starts_again_keeps_the_fires_it_made_and_fires_on_with_later_times`: passed
- `tests/e2e/test_flow_live.py::test_a_paused_schedule_makes_no_run_while_a_running_schedule_of_the_same_scheduler_does`: passed

### Proof: key-conflict-writes-nothing

<a id="proof-key-conflict-writes-nothing"></a>

- `tests/integration/test_caller_transaction_behaviours.py::test_a_second_send_under_one_key_with_another_input_is_a_key_conflict_that_names_the_first_run_and_writes_nothing`: passed

### Proof: key-replay-window

<a id="proof-key-replay-window"></a>

- `tests/integration/test_execution_class_and_key_storage.py::test_a_key_replays_inside_its_keep_after_the_run_ended_and_a_keep_of_zero_frees_the_key_at_the_end`: passed

### Proof: schema-admission

<a id="proof-schema-admission"></a>

- `tests/integration/test_install_and_admission.py::test_a_send_to_an_installed_database_that_is_in_another_state_is_refused_with_its_deploy_code_and_writes_nothing`: passed
- `tests/integration/test_install_and_admission.py::test_a_later_migration_that_stays_compatible_with_this_build_admits_the_database_and_keeps_the_bookkeeping`: passed

### Proof: two-token-reads-in-attempt

<a id="proof-two-token-reads-in-attempt"></a>

- `tests/e2e/scenarios/test_tsk_01_capture.py::test_tsk_01_capture_retries_back_off_and_stop_at_deadlines_with_output_and_published_values_across_attempts`: not rerun for this page

### Proof: outbox-relay

<a id="proof-outbox-relay"></a>

- `tests/e2e/scenarios/test_transactions.py::test_txn_02_storefront_on_its_own_database`: not rerun for this page
- `tests/e2e/scenarios/test_ctl_payouts.py::test_ctl_03_durable_parents_with_every_kind_of_child_failed_by_the_operator_or_ended_by_the_deadline`: not rerun for this page
- `tests/e2e/test_caller_transactions_live.py::test_install_outbox_on_a_fresh_app_database_is_idempotent_and_refuses_an_old_table`: not rerun for this page
- `tests/e2e/test_caller_transactions_live.py::test_a_held_signal_or_start_is_applied_at_the_relay_notice_that_its_commit_sends`: not rerun for this page

### Proof: unkeyed-send-in-transaction

<a id="proof-unkeyed-send-in-transaction"></a>

- `tests/e2e/test_caller_transactions_live.py::test_start_in_a_caller_transaction`: not rerun for this page
- `tests/e2e/scenarios/test_transactions.py::test_txn_01_order_intake_in_the_applications_own_transaction`: not rerun for this page
- `tests/e2e/scenarios/test_transactions.py::test_txn_02_storefront_on_its_own_database`: not rerun for this page

### Proof: keyed-send-start-signal-in-transaction

<a id="proof-keyed-send-start-signal-in-transaction"></a>

- `tests/e2e/scenarios/test_transactions.py::test_txn_01_order_intake_in_the_applications_own_transaction`: not rerun for this page
- `tests/e2e/test_caller_transactions_live.py::test_a_keyed_send_in_two_transactions_runs_once`: not rerun for this page
- `tests/e2e/test_caller_transactions_live.py::test_start_in_a_caller_transaction`: not rerun for this page
- `tests/e2e/test_caller_transactions_live.py::test_signal_in_a_caller_transaction`: not rerun for this page

### Proof: replay-sends-no-step-again

<a id="proof-replay-sends-no-step-again"></a>

- `tests/e2e/scenarios/test_ctl_06_fleet.py::test_ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill`: not rerun for this page
- `tests/e2e/scenarios/test_faults.py::test_flt_07_the_engine_dies_at_each_commit_point_and_the_batch_ends_the_same`: not rerun for this page

### Proof: journal-mismatch

<a id="proof-journal-mismatch"></a>

- `tests/e2e/scenarios/test_ver_02_claims.py::test_ver_02_a_reorder_quarantines_the_runs_past_it_and_a_fixed_build_and_an_unblock_restore_them`: not rerun for this page

### Proof: versions-and-move-to-version

<a id="proof-versions-and-move-to-version"></a>

- `tests/e2e/scenarios/test_ver_03_pricing.py::test_ver_03_workers_serve_the_versions_they_register_a_move_replays_first_and_a_child_takes_the_newest_version`: not rerun for this page

### Proof: patches-across-a-deploy

<a id="proof-patches-across-a-deploy"></a>

- `tests/e2e/scenarios/test_ver_01_loans.py::test_ver_01_a_patch_keeps_old_runs_on_the_old_path_and_new_runs_on_the_new_one`: not rerun for this page

### Proof: worker-kill-during-a-turn

<a id="proof-worker-kill-during-a-turn"></a>

- `tests/e2e/scenarios/test_composition.py::test_cmp_01_a_graph_of_durable_orders_packing_through_child_graphs_survives_a_worker_kill`: not rerun for this page
- `tests/e2e/scenarios/test_flt_06_poison_wake_up.py::test_flt_06_a_wake_up_that_kills_its_child_is_quarantined_at_the_crash_limit_and_spares_its_neighbour`: not rerun for this page

### Proof: configuration-refused-at-create

<a id="proof-configuration-refused-at-create"></a>

- `tests/unit/test_pu_config_checks.py`: checks the config problems at create
- `tests/unit/test_pu_definition_checks.py`: checks the definition problems at create
- `tests/integration/test_ss2_bounds_tokens_and_payloads.py`: checks the bounds at create

<!-- evidence end -->

## Named, Not Run

These tests exist by name in this tree. They did not run for this page, so they give no status. Run them to extend a row.

### Core (`cargo test -p perennial-core`)

| Area | Test | File |
| ---- | ---- | ---- |
| Fencing token | `a_later_attempt_of_one_task_has_a_greater_value` | `core/model/src/core/task/fencing.rs` |
| Fencing token | `a_rerun_of_a_chain_outranks_every_attempt_of_every_earlier_run` | `core/model/src/core/task/fencing.rs` |
| Fencing token | `the_token_of_the_greatest_epoch_and_attempt_fits_a_u64` | `core/model/src/core/task/fencing.rs` |
| Operation key | `the_operation_key_is_the_chain_root_across_retries_and_reruns_and_differs_per_chain` | `core/model/src/core/task/fencing.rs` |
| Operation key | `a_steps_operation_key_is_the_same_on_every_replay_and_retry` | `core/durable/src/durable/semantics_tests.rs` |
| Replay | `a_replayed_queued_step_writes_no_second_task_run` | `core/durable/src/durable/exactly_once_tests.rs` |
| Replay | `a_body_that_suspends_replays_to_the_same_frontier` | `core/durable/src/durable/host_contract_tests.rs` |
| Replay | `replay_cursor_classifies_all_divergences_and_bounds` | `core/durable/src/durable/tests.rs` |
| Replay | `an_unchanged_body_replays_clean_and_writes_nothing` | `core/src/client/durable_tests/replay_test_op.rs` |
| Patches | `a_patch_added_after_a_runs_history_answers_false_on_its_replay` | `core/durable/src/durable/semantics_tests.rs` |
| Versions | `a_start_of_an_unregistered_version_is_refused_and_writes_no_run` | `core/durable/src/durable/semantics_tests.rs` |
| Segments | `a_segment_full_run_is_failed_cancelled_or_unblocked_by_its_command` | `core/durable/src/durable/semantics_tests.rs` |
| Signals | `a_signal_to_a_paused_run_is_buffered` | `core/durable/src/durable/run_end_tests.rs` |
| Linger | `a_child_run_that_ends_within_the_linger_time_goes_on_in_the_same_wake_up` | `core/worker/src/worker/from_manifest/lingering_wait_tests.rs` |
| Linger | `a_parent_on_the_only_seat_gives_it_to_its_child_run_at_once` | `core/worker/src/worker/from_manifest/lingering_wait_tests.rs` |
| Linger | `a_crash_during_a_lingering_signal_wait_loses_no_signal` | `core/worker/src/worker/from_manifest/lingering_wait_tests.rs` |
| Caller transaction | `same_db_inline_unkeyed_send_and_batch_commit_and_rollback_cleanly` | `core/store/src/broker/outbox.rs` |
| Outbox | `same_db_held_call_blocks_range_close_and_reports_not_committed_after_close_and_drop` | `core/store/src/broker/outbox.rs` |
| Outbox | `separate_app_db_outbox_lock_three_step_call_answer_and_verification` | `core/store/src/broker/outbox.rs` |
| Outbox | `sweep_mark_applies_to_held_calls_only_and_not_inline_calls` | `core/store/src/broker/outbox.rs` |
| Outbox | `only_the_outbox_of_a_listening_relay_notifies_at_commit` | `core/store/src/broker/outbox/app_outbox.rs` |

### Rust Client

| Area | Test | File |
| ---- | ---- | ---- |
| Crash | `crash_mid_body_fails_once_and_worker_stays_healthy` | `clients/rust/tests/worker/tests/child_model.rs` |
| Durable function | `test_durable_function_signal_reply_publish_and_end_hook` | `clients/rust/tests/worker/tests/layer6_workflow_advanced.rs` |
| Durable function | `test_durable_function_rejection_and_cancel` | `clients/rust/tests/worker/tests/layer6_workflow_advanced.rs` |
| Graph and durable function | `test_durable_parent_runs_child_graph_success_and_failure` | `clients/rust/tests/worker/tests/layer7_subworkflows.rs` |

### TypeScript Client

| Area | Test title | File |
| ---- | ---------- | ---- |
| Durable function | `durable function: waitFirst (step vs signal vs timer), signal+reply+waitReply, publish+published+waitPublished, ChangeOf.end & ChangeOf.published` | `clients/typescript/tests/integration/durable_and_graph.test.ts` |
| Durable function | `durable function: newSegment, patchApplies, now/newId/record, EndRequest + app.requestEnd, declared workflow error` | `clients/typescript/tests/integration/durable_and_graph.test.ts` |
| Caller transaction | `CallerTransaction: COMMIT (send, start, sendBatch, sendBatchKeyed, startBatch, signal, rerun, rerunKeyed + HeldCall.parse) and ROLLBACK (zero rows + CALL_NOT_COMMITTED)` | `clients/typescript/tests/integration/caller_tx_and_subsurfaces.test.ts` |
| Live worker | `durable_order: the live worker takes the order to the payment wait, takes the signal and replies (ported waitFirst form)` | `clients/typescript/tests/e2e/spec_programs_live.test.ts` |

## Proven by Core Tests

These rows are about the engine, so they hold for the three clients. Each test runs the engine on a real PostgreSQL server. The tests of `inline-step-lost` also run a real worker with its child processes. The row `worker-stops-before-takeover` also has three rows of the [fault harness](#proven-by-the-fault-harness), which run whole workers in containers.

| Condition | Value |
| --------- | ----- |
| Run | 2026-12-29, `cargo test -p perennial-core --lib` with the names below. All passed |
| Commit | `d7e438b9ef` of the branch `0.9.1` |
| Servers | PostgreSQL 18.7 on Linux x86_64 |
| Compiler | rustc 1.100.1 |
| Fault rows | `L21`, `L25-past-bound` and `L49-past-span` on the same commit and day: Python workers, `self_stop_after` 150 s (the default is 120 s). All `GREEN` |

<!-- evidence: claims Engine -->

| Id | Promise ids | Guarantee | Precondition | Not covered by the proof |
| -- | -- | --------- | ------------ | ---------------- |
| <a id="guarantee-inline-step-lost"></a>`inline-step-lost` | `D07p`, `D11p` | When the child process of an inline step dies while the step runs, the next turn of the function records the attempt as lost: with the code of the loss, the worker, the claim and begin times, and the signal that ended the process. The step runs again only when its retry policy names that code. Without such a policy it ends with the code after one attempt, and the function reads the failure. A step that still runs at the drain deadline of a stopping worker is recorded in the same way, as `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`. | A worker that serves the function runs its next turn. | A kill of the whole worker, or a network cut, while an inline step runs. |
| <a id="guarantee-late-write-refused"></a>`late-write-refused` | `E1`, `C20` | A write to the Perennial tables with a claim that is no longer held changes nothing. This holds for the end of a task, a published value, a send from the body, the end of an inline step, a database step with its SQL, and the return of a durable function. When a worker ends two tasks while recovery ends the work of that worker, each task ends once or is retried once, in every order of their statements with at most two preemptions. | None. | A chunk of live output. A write to another system: use the [fencing token](/perennial/concepts/fencing-token/). |
| <a id="guarantee-worker-stops-before-takeover"></a>`worker-stops-before-takeover` | `L1`, `L5`, `L17` | A worker that cannot confirm its heartbeat stops itself before recovery gives its attempts to another worker. Recovery declares a worker dead only after the [death span](/perennial/workers/heartbeats-recovery/#the-reaper), which is longer than `self_stop_after`. A worker that keeps beating is not declared dead. | The process of the worker runs. A process that is frozen as a whole, for example by a paused virtual machine, cannot stop itself. When it runs again, its late writes are refused: see `late-write-refused`. | A body that still runs when its worker stops: in the three fault rows the bodies had returned and the worker held their results. |

<!-- evidence end -->

The tests of `inline-step-lost` are in `core/worker/src/worker/from_manifest/loss_tests.rs`:

- `an_inline_step_whose_child_dies_is_recorded_lost_by_the_next_wake_up_with_the_code_of_the_loss`
- `an_inline_step_lost_with_a_code_its_policy_does_not_name_ends_with_that_code_and_runs_once`
- `an_inline_step_that_holds_its_thread_at_a_worker_stop_is_lost_at_the_shutdown`
- `an_inline_step_that_holds_its_thread_on_a_shared_child_is_lost_at_the_shutdown`

The tests of `late-write-refused`:

- `core/durable/src/durable/store_call_tests/end_kind.rs`: `ended_by_worker_ends_a_begun_attempt_and_refuses_a_stale_claim_generation`
- `core/store/src/broker/task_contract_tests.rs`: `a_publish_with_the_fence_of_a_lost_claim_is_refused_and_writes_nothing`
- `core/src/sql_tests/v57/races/late_calls.rs`: `a_call_of_an_attempt_that_a_retry_replaced_writes_nothing` and `a_call_of_an_attempt_that_a_drain_gave_back_writes_nothing`
- `core/durable/src/durable/claim_fence_tests.rs`: `an_inline_step_whose_wake_up_lost_its_claim_stops_at_its_next_check_and_writes_nothing` and `a_database_step_of_a_wake_up_that_lost_its_claim_rolls_back_its_sql_and_its_step`
- `core/durable/src/durable/return_settle_tests.rs`: `a_return_whose_wake_up_lost_its_claim_writes_no_ending`
- `core/src/sql_tests/v57/races/explore/pairs/end_reap.rs`: `a_task_end_batch_and_the_reap_of_its_dead_worker_end_each_task_run_once`, which walked all 14 orders

The tests of `worker-stops-before-takeover` are below `core/worker/src/worker/`:

- `liveness/tests.rs`: `watchdog_self_stops_when_beats_blocked_while_main_pool_remains_healthy`
- `from_manifest/death_span_tests.rs`: `the_attempt_of_a_dead_worker_ends_within_the_death_span_and_a_few_beat_intervals` and `a_worker_that_keeps_beating_is_not_declared_dead_at_the_short_wake_interval`

In the three fault rows the database is away for longer than the worker can wait. Each worker had to stop between 119 s and 152.75 s after the start of the outage:

| Row | Fault | Workers stopped after | Then |
| --- | ----- | --------------------- | ---- |
| `L21` | The database refuses connections | 147.1 s | No other worker recovered an attempt before the stop |
| `L25-past-bound` | The primary is killed and its synchronous standby is promoted, with an outage of 160.0 s | 132.0 s | Recovery ended the 2 attempts after the stop and after the failover |
| `L49-past-span` | A failover under load, with an outage of 182.9 s | 147.7 s to 148.4 s, 4 workers | Recovery ended all 32 attempts, and each task had one attempt |

## Proven by the Fault Harness

A row of the harness puts a fault into real processes, shows that the fault happened, and then checks the result. These results are from one run.

| Condition | Value |
| --------- | ----- |
| Run | CI run [52396623062](https://github.com/suleymanozkeskin/perennial/actions/runs/52396623062), 2026-12-28 |
| Commit | `a7aeeb1440`. The folders `core/src` and `faults` are the same as in the tag `v0.9.0`. Some files of the client packages differ |
| Servers | PostgreSQL 18; PgBouncer 1.24.1 in transaction mode, where a row names it |
| Settings | `self_stop_after` 150 s (the default is 120 s) and an outage tolerance of 60 s and 256 MiB. The harness calls this profile `default-bounds` |
| Client | Python. The kill of a worker during an end write also ran with Rust and TypeScript workers |
| Result | 99 rows: 96 `GREEN`, 3 `AMBER`, 0 `RED` |

`AMBER` means that the row holds with a limit that the documentation states. The three rows are `L2`, `L37-rust-L2` and `L37-ts-L2`: a worker that is killed during an end write loses the result, and the attempt ends as lost with its worker.

The numbers in the table are the values of this run. They are no bounds for other settings.

### A Loss of the Database During an End Write

<!-- evidence: faults A Loss of the Database During an End Write -->

| Fault | What happened | Rows |
| ----- | ------------- | ---- |
| The database refuses connections, does not answer, or is paused for 30 s after the body of an isolated task returned | The worker kept the result and stored it once. The task had one attempt | `L1-refuse`, `L1-blackhole`, `L1-pause` |
| The database refuses connections for 5 s after the body of a shared async task or a shared thread task returned, and after 64 bodies returned together | The same | `L1-modes` |
| The connection is reset after the write, before the reply | Each result was stored once, in each execution mode, and in a batch of 64 tasks | `L36` |
| `SIGTERM` 1 s into an outage of 15 s, with 4 results held | The worker stayed until the database answered, stored the 4 results once, and exited with code 0 | `L20` |
| The outage is longer than the bounds of the worker | The worker stopped itself before another worker recovered its attempts. The results that it held were lost, and the attempts ended by recovery | `L21`, `L25-past-bound`, `L49-past-span` |
| The worker is killed during the end write | The attempt ended with `ATTEMPT_LOST_WITH_WORKER`. With a retry on that code, a second attempt completed | `L2` |

<!-- evidence end -->

### Replication and Failover

<!-- evidence: faults Replication and Failover -->

| Fault | What happened | Rows |
| ----- | ------------- | ---- |
| The primary is killed and its synchronous standby is promoted | A send, a keyed send, a task end and a step of a graph were kept, each committed less than 0.05 s before the kill. With synchronous replication off, the same four were lost | `L24-no-loss`, `L25-no-loss` |
| The same, with an outage of 48 s | The worker did not restart, and took its work up again after the failover | `L24-regain` |
| The same under load, through PgBouncer, with an outage of 80 s | 4 workers held 64 results and stored each one once | `L49-count-fill` |
| The primary is paused, and its standby is promoted | A call on the paused primary ended with an unknown outcome after 40 s and did not hang. The results that the worker held were stored | `L26` |
| The synchronous standby stops | A send ended after its bound of 30 s with an outcome that permits the repeat. It did not answer "sent" | `L27-standby-lost`, `B1` |
| The replication to an **asynchronous** standby is cut, and then the standby is promoted | What the standby had was kept. What it had not received was lost: sends, starts, a cancel and a task end. A keyed call that was repeated made a new run | `L46` |
| PostgreSQL restarts while 8 graphs run | All 8 graphs completed with the right results | `L4` |

<!-- evidence end -->

**A wait for the synchronous standby that ends early is a limit.** With synchronous replication, a commit waits until the standby has it. When this wait is cancelled, PostgreSQL leaves the commit applied on the primary only, and other sessions can read it. A failover to that standby then loses the commit. Perennial never cancels it: at its time limit (30 s with the default settings) the call gives an unknown outcome, and nobody reads the write before the standby has it. The wait ends early only when something outside Perennial ends it: an operator, a pooler, a proxy or a tool with a time limit of its own that cancels the statement or ends the session, a stop of PostgreSQL in the fast mode, or the removal of the standby from `synchronous_standby_names`. Give no such component a time limit that can end a commit.

**A crash and a restart of the primary end the wait too.** PostgreSQL marks a commit that waited for the standby as fully committed when the primary has recovered (see [PostgreSQL: Planning for High Availability](https://www.postgresql.org/docs/current/warm-standby.html#SYNCHRONOUS-REPLICATION-HA)). Other sessions can then read it before a standby has it. When the primary dies again before the standby has caught up, a failover loses that commit.

A read can see such a commit before the failover. Then `app.wait` gives `Completed` with a value. After the failover the task is not completed: it can run again and give another value, or end with `ATTEMPT_LOST_WITH_WORKER` when it has no retry.

To make this rare, name more than one standby, for example `synchronous_standby_names = 'ANY 1 (standby_a, standby_b)'`. A commit then waits only when no standby answers.

**With more than one standby, promote the right one.** `ANY 1` confirms a commit when one standby has it, and the other one can lag. Compare the last received WAL position (`pg_last_wal_receive_lsn()`) of every standby in the list, and promote the one with the highest. A promotion of the other one loses commits that Perennial acknowledged. When you cannot read a standby of the list, an acknowledged commit can be on that standby only.

**Set this up for each app database too.** A call on a separate app database holds with your writes only while that database keeps its commits. See [Failover of an App Database](/perennial/operations/send-in-your-transaction/#failover-of-an-app-database).

### The Clock of the Database

Perennial reads the time of a lease, a deadline, a schedule and the keep window of a key from the clock of the database server. A wrong clock on a worker, a scheduler or a producer does not move them; an absolute deadline moves by the clock error of the producer that computed it. No test of this page steps the clock of the database.

A step of that clock has these effects. A failover to a host with another time is such a step.

| The clock steps | What happens |
| --------------- | ------------ |
| Forward | The keep window of a key ends early, so the same keyed call can make a second run. A deadline ends its run early. A schedule fires early. The lease of a claimed run that has not begun expires, and the run goes back to the queue |
| Back | A deadline and a schedule come later. `app.repeat` can answer that the first call did not commit while that call is still on its way and commits later. A new send after that answer makes a second run |

Let the time service of the server change the clock slowly and not in steps, and keep the clocks of the primary and of its standbys equal. The recovery of a dead worker reads no clock of the database: the workers measure it on their own monotonic clocks.

### PgBouncer in Transaction Mode

Each row used a direct session URL for the work that needs a session.

<!-- evidence: faults PgBouncer in Transaction Mode -->

| Fault | What happened | Rows |
| ----- | ------------- | ---- |
| PgBouncer stops for 4 s while 16 tasks end | Each of the 16 results was stored once, and the worker went on | `L41` |
| A statement reaches its time limit, and its cancel arrives at another PgBouncer process | With peered processes the statement was cancelled. With processes that are not peered it stayed on the server, and the call still ended, with a lost reply | `L28-peered`, `L28-unpeered` |
| A failover under load through PgBouncer | See `L49-count-fill` above | `L49-count-fill` |

<!-- evidence end -->

## Not Proven

Each item is the intended behaviour. No test that ran for this page checks it. A named test (core, Rust or TypeScript) exists for some items. It did not run.

- **Every client feature behind a transaction pooler.** The rows above run tasks. The test `test_a_worker_behind_a_transaction_pooler_with_a_direct_session_url_runs_a_task_and_a_graph_to_their_results` in `clients/python/tests/e2e/test_second_set_live.py` runs a task and a graph. It is skipped unless `PERENNIAL_TEST_DATABASE_URL_TRANSACTION` names a transaction pooler, and it did not run for this page.
- **A signal at the moment of a suspend.** The signal is not lost and not used twice. Core tests race the two writes in both orders, for example `a_signal_and_a_durable_suspend_that_run_at_once_lose_no_signal_in_two_hundred_rounds` in `core/src/sql_tests/v57/races/suspend.rs`: not run for this page. The live-worker scenario tests send signals around the suspend, not into the suspend commit.
- **More losses during one end write.** No row cuts the connection again while the worker repeats the write, kills the PostgreSQL server at that moment, or cuts the database from the worker that recovers the attempt.
- **A signal across a failover.** The rows above check sends, keyed sends, task ends and steps of a graph.
- **Two primaries.** No row lets the old primary accept connections after its standby was promoted. In `L26` it is paused.
- **The fencing token across a rerun.** The token of a rerun is greater than every attempt before it. Core tests `a_rerun_of_a_chain_outranks_every_attempt_of_every_earlier_run` and `the_token_of_a_rerun_attempt_outranks_every_attempt_before_it_in_the_chain`: not run. The live rerun scenarios do not read the token of a rerun.

## The Fault Harness

The directory `faults/` holds a Docker harness. It injects a kill, a pause, a network cut (Toxiproxy), a restart or a failover into real processes, and checks invariants after the fault.

<!-- evidence: manifest -->

`faults/manifest.toml` maps 111 promise ids to 600 proof entries. An entry has a runner: `cargo` (226), `harness-row` (124), `missing` (7), `pytest` (151), `ts-e2e` (82), `ts-unit` (10). The runner `missing` marks a proof that is not built: it reports `NOT_EXERCISED`.

<!-- evidence end -->

In this tree:

- Every `pytest` entry names a test file and function that exist.
- Every `cargo` entry names a test function that a file of `core/` or `clients/rust/` defines.

A verdict of a fault row is a proof only for the code and the settings that the row ran against. Do not read an entry of the manifest as a proof: only the rows under [Proven by the Fault Harness](#proven-by-the-fault-harness) have a result on this page.

## Stated Limits

- **A repeated effect after a lost attempt.** A body that ran when its worker was lost can run again, on another worker, when its retry policy retries a lost attempt. A write of the body to another system happens again. Use the [fencing token and the operation key](/perennial/concepts/fencing-token/). Proof: `attempt-lost-with-worker`.
- **A side effect outside a recorded call.** A durable function runs again from its first line on each turn. A helper that has a side effect and does not go through a recorded call repeats on each replay. Put the effect in a step. No test runs this case.
- **A step that an outside system saw.** A step that loses its claim stops at its next recorded call. An effect between the last record and the stop can repeat once. The operation key of the step lets the outside system drop the repeat. No test runs this case.
- **A send with an unknown outcome.** `MaybeSent` and `MaybeKeyedSent` mean that the send may have committed. A keyed send (`MaybeKeyedSent`) is repaired by the same call again or by `app.repeat(maybe)`. An unkeyed send is repaired by `app.repeat(maybe)`. See [Getting Started](/perennial/quick-start/getting-started/). No test of this page runs a lost reply.
- **What joins your transaction.** A plain send commits alone. A send, a start or a rerun with no key in your transaction joins it when the Perennial tables are in the database of that transaction, or when the app declares the database of the transaction as an app database: the call is then written into the outbox of that database. A keyed call and a signal take effect after your commit, when the relay applied them. Proof of the first two cases: `send-and-rerun-in-caller-transaction`; the outbox, unkeyed and held cases are in `outbox-relay`, `unkeyed-send-in-transaction` and `keyed-send-start-signal-in-transaction`.
- **A guarantee that reads a record.** It holds only while the record exists. A key replays only inside its keep window.

## Things to Avoid

**Don't treat an item of "Not Proven" as false.** It means that no test that ran proves the claim. Do not depend on it either.

**Don't depend on a guarantee without its precondition.** Check the precondition column. For replication, read [Deployment Topology](/perennial/operations/deployment-topology/).

**Don't read a test-runtime proof as a live-worker proof.** A test-runtime test has no worker process and no real kill.

**Don't read a named test as a proof.** A test that did not run for this page gives no status.
