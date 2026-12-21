---
title: Guarantees
section: shared
summary: The guarantees of horsies 0.9.0 that a test proves, each with its precondition and the named test that proves it, and the intended behaviour that no test run proves yet.
related: [fencing-token, task-lifecycle, ../workers/heartbeats-recovery, ../operations/deployment-topology, ../operations/send-in-your-transaction, ../operations/rerun-in-your-transaction, ../quick-start/first-durable-function, ../configuration/remote-postgres]
tags: [guarantees, proof, tests, durable functions, replay, signals, caller transaction, outbox, fault harness, preconditions]
---

# Guarantees

This page states a guarantee only when a test proves it. Each row gives the guarantee, its precondition and the name of the test. The tests are in this repository, and you can run the Python ones.

## Why and When

Read this page before you depend on a guarantee. Read it again before a change to your replication, failover or worker stop settings.

A guarantee holds only under its precondition. The section [Not Proven](#not-proven) lists the intended behaviour that has no proof that ran. Do not depend on an item of that section as a guarantee.

## What the Guarantees Cover

horsies has two forms of workflow on one engine: a graph, and a durable function. A durable function is an `async` function whose calls on its context are recorded. After a wait or a crash, it replays the record and continues where it stopped. Each form runs its steps as tasks on the same queues, with the same execution modes.

| Area | What the guarantees say |
| ---- | ----------------------- |
| Task execution | A crash, a timeout, a cancel and a stop end an attempt in a stated way. A later attempt has a greater fencing token. Caps hold across workers |
| Graphs | After a crash of the engine at a named point, a graph completes or fails with the stored result. A failure in a child graph fails every parent |
| Durable functions | A replay gives the recorded answers. A signal has a buffer limit, a dedup key and one reply. Operator commands move a run |
| Caller transaction | A rerun in your transaction commits or rolls back with your writes. A call after a failed statement writes nothing |
| Keys | The same key with the same input gives the same run. The same key with another input is a conflict |

## How to Read the Tables

Each row has these columns:

- **Id**: the name of the guarantee.
- **Guarantee**: what horsies claims.
- **Precondition**: what must be true for the claim to hold.
- **Python proof**: the status, and the Python tests that ran. The [Proof Index](#proof-index) lists them with their result.
- **Not covered by the proof**: intended behaviour near the guarantee that the listed tests do not check. Do not depend on it.

Words for the status:

| Status | Meaning |
| ------ | ------- |
| Proven | Every listed test exists by name in this tree, ran, and passed. The column "Not covered by the proof" is empty |
| Partly proven | Every listed test ran and passed. The column "Not covered by the proof" lists intended behaviour that no test checks |

A claim with no test that ran and passed is not in a table. It is in [Not Proven](#not-proven).

The status states the Python client only. Tests of the core, of the Rust client and of the TypeScript client are named under [Named, Not Run](#named-not-run). They give no status.

## Kinds of Proof

| Kind | What it runs | Needs |
| ---- | ------------ | ----- |
| Live-worker test (`tests/e2e/`) | A real worker with its child processes, a real producer, a real PostgreSQL server. Some tests kill a process | A PostgreSQL server |
| Test-runtime test (`tests/integration/`) | The real core and a real PostgreSQL server in one process, with a virtual clock (`TestRuntime`). No worker process runs. A test that names a "crash point" makes the engine stop at that point | A PostgreSQL server |
| Core test | `cargo test` of `core/`. Many tests use a PostgreSQL server | A PostgreSQL server and a Rust toolchain |
| Fault row | The Docker harness in `faults/`: it injects a kill, a pause, a network cut or a restart into real processes | Docker |

## What Ran for This Page

- The Python tests in the [Proof Index](#proof-index) ran on 2026-12-18 from `clients/python` in the 0.9.0 tree, one test at a time, against PostgreSQL 18.2 on macOS arm64 with Python 3.13.5.
- The core tests, the Rust tests, the TypeScript tests and the fault harness did not run for this page. They are named, with no result.

To run one Python proof:

```bash
export HORSIES_TEST_DATABASE_URL=postgresql://postgres@127.0.0.1:55433/postgres
cd clients/python
python -m pytest tests/e2e/test_cluster_live.py::test_each_execution_seat_gives_the_fencing_token_of_the_first_attempt_of_its_run -q
```

The tests create and drop databases with the prefix `HORSIES_TEST_DATABASE_PREFIX` (default `horsies_py_`). They refuse a URL with port 5432 on a local host. Use a disposable PostgreSQL server on another port.

## Task Execution

| Id | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | --------- | ------------ | ------------ | ---------------- |
| `attempt-lost-with-worker` | A running task whose worker is killed ends `NotCompleted` with the system failure `ATTEMPT_LOST_WITH_WORKER`, when a worker runs after the kill. When the retry policy of the task retries a lost attempt, the task completes on another worker, and the attempt rows name the first worker first and the other worker last. | Another worker (or the same worker, started again) runs after the kill. No lost commit. | Partly proven. 3 tests, all passed ([index](#proof-attempt-lost-with-worker)) | The time between the kill and the end (set by the claim lease). A network cut, a paused database and an out-of-memory kill of a child. |
| `claim-ahead-runs-once` | A task that a worker claimed ahead and did not start runs once, on a live worker, after the first worker is killed. A second worker that starts while the first holds a claim ahead does not run the body again. With short leases and two workers that claim ahead, each body runs once. | No lost commit. | Partly proven. 3 tests, all passed ([index](#proof-claim-ahead-runs-once)) | A lost reply of a start. |
| `child-crash-one-attempt` | A crash of a child process in the middle of a body gives one attempt and one start. A run of tasks that each kill their own child fails each task as a crash, and the worker keeps serving. | None. | Partly proven. 2 tests, all passed ([index](#proof-child-crash-one-attempt)) | The bound of a task that crashes at each attempt, end to end. |
| `timeout-and-containment` | A timeout in one child leaves the healthy sibling children running. A task that times out fails without a retry, and the worker then runs the next task. The kill at the timeout reaches the subprocesses that the task started. A thread task past its timeout ends when its body returns, its neighbour is not lost, and the next task runs on a new child. | None. | Partly proven. 4 tests, all passed ([index](#proof-timeout-and-containment)) | The culprit of a blocked event loop of a shared child (see "Known Gaps"). |
| `parent-death` | A child process exits within 3 s when its worker parent is killed while the task runs. | None. | Partly proven. 1 test, all passed ([index](#proof-parent-death)) | A parent that is paused instead of killed. |
| `drain-on-stop` | After `SIGTERM` to every process of the worker, a running task finishes. A task that still runs at the drain deadline ends with the system failure `ATTEMPT_LOST_AT_WORKER_SHUTDOWN` or `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, and the worker records it within 8 s of the stop (drain limit 2 s in the test). A task that holds the GIL past the claim lease is not failed as stale. | None. | Proven. 3 tests, all passed ([index](#proof-drain-on-stop)) | None |
| `cancel-running` | A cancel that a running body refuses leaves the body running. A cancel that stops it ends the run `Cancelled`. A cancel of a thread run that waits for a seat ends it `Cancelled`, and its body never starts. The body reads the cause `TIMEOUT_PASSED` after a timeout, and a later cancel does not change that cause. | None. | Partly proven. 3 tests, all passed ([index](#proof-cancel-running)) | A lost cancel notice. |
| `fencing-token` | A later attempt of a task run that is not a rerun gives a strictly greater token (the token of attempt n is n), and the run id stays the same. Each execution seat gives the token of attempt 1 for the first attempt of its run. See [Fencing Token](/horsies/concepts/fencing-token/). | You compare the tokens of one operation key only. | Partly proven. 3 tests, all passed ([index](#proof-fencing-token)) | Two reads in one attempt give the same token (see [Not Proven](#not-proven)). The token across a rerun. A store that refuses a stale write after a real pause. |
| `queue-and-cluster-caps` | A cluster cap holds the number of running tasks across two workers. A queue cap holds the number of running tasks of that queue across two workers. | None. | Partly proven. 2 tests, all passed ([index](#proof-queue-and-cluster-caps)) | Queue priority has no proof of its ordering wording. |
| `database-outage-worker-stays` | A worker whose database does not answer keeps running for 6 s, and logs that it tries again with the connection error. | None. | Partly proven. 1 test, all passed ([index](#proof-database-outage-worker-stays)) | The stop at `SIGTERM` during the outage: the test sends the signal but does not assert the exit. A result that the body returned during an outage: it is stored once, or the task ends as an attempt lost with its worker. |

## Graphs

| Id | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | --------- | ------------ | ------------ | ---------------- |
| `graph-fanout-live` | A graph that fans out over three files, one of them corrupt, completes on a live worker with 2 good files, 1 corrupt file and 0 unfinished files. | None. | Proven. 1 test, passed ([index](#proof-graph-fanout-live)) | None |
| `graph-crash-recovery` | After a crash at a named point of the engine (after the last task ended, after a task failed), the graph still completes or fails with the stored result and error, and no task runs twice. A graph whose worker died while a child graph was open completes, with the child and the parent, after recovery. | No lost commit. | Partly proven. 3 tests, all passed ([index](#proof-graph-crash-recovery)) | A long database outage. A real process kill at each point (these tests inject the crash point in the engine). |
| `graph-cancel-paused` | A paused graph can be cancelled. The task that still waited is skipped, and the finished task keeps its result. | None. | Proven. 1 test, passed ([index](#proof-graph-cancel-paused)) | None |
| `child-graph-failure` | A failure in a nested child graph fails every parent, and each step names its own child run. | None. | Proven. 1 test, passed ([index](#proof-child-graph-failure)) | None |
| `child-graph-cycle-refused` | Two graphs that name each other as children are refused when the app is created, as unbounded child graph nesting. | None. | Proven. 1 test, passed ([index](#proof-child-graph-cycle-refused)) | None |
| `keyed-start-once` | A second keyed start with the same input gives the same run. Another input under the same key is a key conflict. Concurrent starts under one key give one run. | The key is inside its keep window. | Partly proven. 2 tests, all passed ([index](#proof-keyed-start-once)) | A lost start reply (the repair is the same call again). |

## Durable Functions

| Id | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | --------- | ------------ | ------------ | ---------------- |
| `durable-order-live` | On a live worker, the program `durable_order` runs a keyed start, takes a payment signal and sends its reply. The program `operator_repair` takes a run that the worker quarantined to completion with the result 42 after the operator unblocks it on a fixed worker. On the test runtime, `durable_order` runs a keyed start, a reserve step, a payment signal with a reply, a sleep of 1 hour on the virtual clock, and a ship step. | None. | Partly proven. 2 tests, all passed ([index](#proof-durable-order-live)) | A durable function across a real worker kill in the middle of a turn. The same programs in the Rust and TypeScript clients are listed under "Named, Not Run". |
| `invoice-lifecycle-live` | On a live worker, the program `acme-billing` takes an approval signal, gives its reply, and then waits in its sleep of two days. A cancel ends the run. | None. | Partly proven. 1 test, passed ([index](#proof-invoice-lifecycle-live)) | The charge notice that the program sends after the approval: the test does not read it. |
| `replay-is-deterministic` | `ctx.now`, `ctx.new_id`, `ctx.record` and `ctx.patch_applies` give the same answers on replay. `app.ops.replay_test` replays an open run with zero divergences. A refused `new_segment` (a step is open) gives the same refusal when the wake-up after the wait replays it. | The function makes the same calls with the same inputs. | Partly proven. 2 tests, all passed ([index](#proof-replay-is-deterministic)) | A side effect of a helper that never reaches a recorded call repeats on each replay: no test. |
| `parallel-steps` | An inline step, a fan-out with `start_step` and `wait_all`, and the stop of an extra pending step give the result `Completed(32)` for the input 4. | None. | Partly proven. 1 test, all passed ([index](#proof-parallel-steps)) | Replay of a fan-out after a worker kill. |
| `signals` | A signal with a `dedup_key` and another payload returns `NotSignaled(SignalDedupKeyConflict)`, and the first reply reaches `wait_reply`. A signal over its `buffer_limit` while unconsumed returns `NotSignaled(SignalBufferFull)`. A second reply to one signal is a defect that quarantines the run. | None. | Partly proven. 3 tests, all passed ([index](#proof-signals)) | A signal that arrives at the moment of a suspend, on a live worker. |
| `segments` | `ctx.segment_steps_left()` is at least 1 in each segment that the test runs. `ctx.new_segment` rolls the run into a fresh segment, and the run ends with the result of the last segment. | None. | Partly proven. 1 test, all passed ([index](#proof-segments)) | A run that fills a segment (`SEGMENT_FULL`) and an operator command on it: core test only. |
| `end-request-and-operator-commands` | `app.request_end` delivers the request to `EndRequest.arrival()`, and `end_run_cancelled()` ends the run `Cancelled`. `pause` and `resume` move a run to paused and back. A run that crashed its turn up to the limit is quarantined, and the operator commands `fail` and `cancel` end a quarantined run. | The crash limit of the worker policy bounds the turns. | Partly proven. 2 tests, all passed ([index](#proof-end-request-and-operator-commands)) | Quarantine by a real process crash. `move_to_version`. |
| `run-limit-wait-cycle-refused` | Two durable functions with a run limit that run each other are refused when the app is created, with `RUN_LIMIT_WAIT_CYCLE` for each limit. | None. | Proven. 1 test, all passed ([index](#proof-run-limit-wait-cycle-refused)) | None |
| `database-step-atomic` | A database step runs its SQL and `tx.send` in one transaction inside a durable function on a live worker. A `tx.send_batch` in a database step completes every batch run. A `tx.send` commits or rolls back with the caller SQL. | The horsies tables are in the database of the step. | Partly proven. 3 tests, all passed ([index](#proof-database-step-atomic)) | `tx.signal` and `tx.start` in a database step (skipped tests, see "Known Gaps"). |

## Caller Transaction and Outbox

| Id | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | --------- | ------------ | ------------ | ---------------- |
| `send-and-rerun-in-caller-transaction` | A committed rerun in a caller transaction is a new task that names its source, and it is not visible before the commit. A rolled back rerun writes nothing. A send or a rerun after a failed statement is refused as an aborted transaction (`TRANSACTION_ALREADY_ABORTED`) and writes nothing. A blocking `transaction(...)` commits a send with the caller SQL and rolls it back on abort. | The horsies tables are in the database of the transaction. The commit of the caller is not lost. | Partly proven. 3 tests, all passed ([index](#proof-send-and-rerun-in-caller-transaction)) | A connection lost before the commit, on a real database failure. A caller transaction on another database than the horsies database: the outbox (see [Not Proven](#not-proven)). |

## Schedules

| Id | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | --------- | ------------ | ------------ | ---------------- |
| `schedule-fires-survive-restart` | A scheduler that starts again keeps the fires that it made and fires on with later times. A paused schedule makes no run while a running schedule of the same scheduler does. | One scheduler row set. The database clock does not step back. | Partly proven. 2 tests, all passed ([index](#proof-schedule-fires-survive-restart)) | Two schedulers under a kill or a network fault. A lost fire reply. A clock step. |

## Admission and Keys

| Id | Guarantee | Precondition | Python proof | Not covered by the proof |
| -- | --------- | ------------ | ------------ | ---------------- |
| `key-replay-window` | A key replays inside its keep window after the run ended. A keep of zero frees the key at the end. | The key is inside its keep window. | Partly proven. 1 test, all passed ([index](#proof-key-replay-window)) | A key after retention removed the run. |
| `key-conflict-writes-nothing` | A second keyed send with another input is a key conflict that names the first run. The conflict is the same answer each time, and it writes no run. The same input again gives the first run. | The key is inside its keep window. | Proven. 1 test, passed ([index](#proof-key-conflict-writes-nothing)) | None |
| `schema-admission` | A send to an installed database that is in another state (an edited checksum, the family of another client, a newer schema, no family row) is refused with its deploy code and writes nothing. A later migration that stays compatible with the build admits the database. | None. | Partly proven. 2 tests, all passed ([index](#proof-schema-admission)) | A process of an earlier build that starts after a migration, under load. |

## Proof Index

Each entry lists the Python tests of one row with the result of the run that this page states. A path is relative to `clients/python/`.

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

## Named, Not Run

These tests exist by name in this tree. They did not run for this page, so they give no status. Run them to extend a row.

### Core (`cargo test -p horsies-core`)

| Area | Test | File |
| ---- | ---- | ---- |
| Fencing token | `a_later_attempt_of_one_task_has_a_greater_value` | `core/src/core/task/fencing.rs` |
| Fencing token | `a_rerun_of_a_chain_outranks_every_attempt_of_every_earlier_run` | `core/src/core/task/fencing.rs` |
| Fencing token | `the_token_of_the_greatest_epoch_and_attempt_fits_a_u64` | `core/src/core/task/fencing.rs` |
| Operation key | `the_operation_key_is_the_chain_root_across_retries_and_reruns_and_differs_per_chain` | `core/src/core/task/fencing.rs` |
| Operation key | `a_steps_operation_key_is_the_same_on_every_replay_and_retry` | `core/src/workflow_engine/durable/semantics_tests.rs` |
| Replay | `a_replayed_queued_step_writes_no_second_task_run` | `core/src/workflow_engine/durable/exactly_once_tests.rs` |
| Replay | `a_body_that_suspends_replays_to_the_same_frontier` | `core/src/workflow_engine/durable/host_contract_tests.rs` |
| Replay | `replay_cursor_classifies_all_divergences_and_bounds` | `core/src/workflow_engine/durable/tests.rs` |
| Replay | `an_unchanged_body_replays_clean_and_writes_nothing` | `core/src/workflow_engine/durable/replay_test_op_tests.rs` |
| Patches | `a_patch_added_after_a_runs_history_answers_false_on_its_replay` | `core/src/workflow_engine/durable/semantics_tests.rs` |
| Versions | `a_start_of_an_unregistered_version_is_refused_and_writes_no_run` | `core/src/workflow_engine/durable/semantics_tests.rs` |
| Segments | `a_segment_full_run_is_failed_cancelled_or_unblocked_by_its_command` | `core/src/workflow_engine/durable/semantics_tests.rs` |
| Signals | `a_signal_to_a_paused_run_is_buffered` | `core/src/workflow_engine/durable/run_end_tests.rs` |
| Caller transaction | `same_db_inline_unkeyed_send_and_batch_commit_and_rollback_cleanly` | `core/src/broker/outbox.rs` |
| Outbox | `same_db_held_call_blocks_range_close_and_reports_not_committed_after_close_and_unknowable_after_drop` | `core/src/broker/outbox.rs` |
| Outbox | `separate_app_db_outbox_lock_three_step_call_answer_and_verification` | `core/src/broker/outbox.rs` |
| Outbox | `sweep_mark_applies_to_held_calls_only_and_not_inline_calls` | `core/src/broker/outbox.rs` |
| Outbox | `only_the_outbox_of_a_listening_relay_notifies_at_commit` | `core/src/broker/outbox/app_outbox.rs` |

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
| Caller transaction | `CallerTransaction: COMMIT (send, start, sendBatch, sendBatchKeyed, startBatch, signal, rerun, rerunKeyed + DeferredCall.parse) and ROLLBACK (zero rows + CALL_NOT_COMMITTED)` | `clients/typescript/tests/integration/caller_tx_and_subsurfaces.test.ts` |
| Live worker | `durable_order: the live worker takes the order to the payment wait, takes the signal and replies (ported waitFirst form)` | `clients/typescript/tests/e2e/spec_programs_live.test.ts` |

## Not Proven

Each item is the intended behaviour. No test that ran for this page checks it. A named test (core, Rust or TypeScript) exists for some items. It did not run.

- **Two reads in one attempt give the same fencing token.** No test reads the token twice in one attempt.
- **Transaction pooler.** A worker behind a transaction pooler with a direct session URL runs a task and a graph. The test `test_a_worker_behind_a_transaction_pooler_with_a_direct_session_url_runs_a_task_and_a_graph_to_their_results` in `clients/python/tests/e2e/test_second_set_live.py` is skipped unless `HORSIES_TEST_DATABASE_URL_TRANSACTION` names a transaction pooler.
- **Outbox relay.** A call in a transaction on another database is written into `horsies_app_outbox` of that database, and a relay applies it after the commit. `call_answer` reports `NotCommittedYet`, `NotYetApplied`, `Applied`, `RefusedAtApply`, `OutcomeUnknowable` or `NotCommitted`. No Python test runs a relay or reads `call_answer` on such a database. Core tests exist: see [Named, Not Run](#named-not-run), rows "Outbox".
- **Unkeyed send in your transaction.** On the horsies database, an unkeyed send runs inline in your transaction. Core test `same_db_inline_unkeyed_send_and_batch_commit_and_rollback_cleanly`: not run.
- **Keyed send, start and signal in your transaction.** They are held in `horsies_caller_commands`, and a relay of the worker applies them after your commit. The Python tests of the held answers are expected failures or skipped: see [Known Gaps](#known-gaps).
- **A replay sends no step again.** Core test `a_replayed_queued_step_writes_no_second_task_run`: not run. No Python test counts the task runs of a replayed run.
- **Journal mismatch.** A changed call sequence blocks the run at the first changed position. No run fails, and no step runs twice. Core test `replay_cursor_classifies_all_divergences_and_bounds`: not run. No Python test changes the sequence of a recorded run.
- **Versions and `move_to_version`.** A start of a version that no worker registers is refused. A run keeps its version. Core test `a_start_of_an_unregistered_version_is_refused_and_writes_no_run`: not run. No Python test moves a run to another version.
- **Patches across a deploy.** The replay of a run that was recorded before a patch answers `false` for the patch. Core test `a_patch_added_after_a_runs_history_answers_false_on_its_replay`: not run. The Python test covers a new run only.
- **A worker kill during a turn of a durable function.** The turn is retried, and a run that crashes its turns up to the limit is quarantined. The Python test of the quarantine makes the function raise on the test runtime. No Python test kills a worker process during a turn.
- **A signal at the moment of a suspend.** The signal is not lost and not used twice. No test races a signal against a suspend.
- **A loss of the database during an end write.** The effect on the result that a body returned during an outage has no test.
- **Replication and failover.** A failover loses no commit under synchronous replication. Under asynchronous replication a failover can lose the last commits. See [Deployment Topology](/horsies/operations/deployment-topology/). No test ran.
- **Configuration refused at create.** Each invalid value that the specification lists is an `InvalidConfig` at create. The suite pins the values that create accepts or raises on, as expected failures: see [Known Gaps](#known-gaps).
- **The fencing token across a rerun.** The token of a rerun is greater than every attempt before it. Core tests `a_rerun_of_a_chain_outranks_every_attempt_of_every_earlier_run` and `the_token_of_a_rerun_attempt_outranks_every_attempt_before_it_in_the_chain`: not run. The Python test that reruns a rerun is an expected failure.

## Known Gaps

Each item below is a case where a test states the specified behaviour and the code does not give it today. A test of this kind is an expected failure (`xfail`, strict): the suite stays green, and the test fails as soon as the behaviour is fixed, until its marker is removed. A skipped test is listed too. Do not rely on the specified behaviour of these cases.

| Area | Specified behaviour | Behaviour today | Test (in `clients/python/tests/`) |
| ---- | ------------------- | --------------- | --------------------------------- |
| Held answer of a send in a caller transaction | A keyed send in a caller transaction answers `SendHeld`. After the commit the answer is the first run or a key conflict | The client raises a defect: the held answer has no pre-assigned run id | `integration/test_caller_transaction_behaviours.py::test_a_keyed_send_in_a_caller_transaction_is_held_and_after_the_commit_the_answer_is_the_first_run_or_a_key_conflict` |
| Held keyed rerun | A keyed rerun in a caller transaction is held, and its call text parses back to the same call | Same defect | `integration/test_caller_transaction_behaviours.py::test_a_keyed_rerun_in_a_caller_transaction_is_held_and_its_call_text_parses_back_to_the_same_call` |
| Held start and held signal | `StartHeld` and a held `tx.signal` in a database step give an answer after the commit | Skipped: the held answers of a start and of a signal carry no pre-assigned answer | `integration/test_test_runtime_and_caller_tx.py::test_start_in_a_caller_transaction_is_held_then_applied_after_commit_and_never_after_rollback`, `::test_database_step_tx_signal_is_delivered_after_the_commit` |
| Send in a transaction with an unreachable handle | `NotSent(CallerTransactionFailed)` with the cause `DATABASE_UNREACHABLE` | `NotSent(TransientError DATABASE_UNREACHABLE)` | `integration/test_caller_transaction_behaviours.py::test_a_send_in_a_caller_transaction_through_a_handle_that_cannot_reach_the_database_is_a_caller_transaction_failure` |
| Blocked event loop of a shared child | The culprit ends `TASK_BLOCKED_EVENT_LOOP` and retries isolated. The neighbour ends `NEIGHBOUR_BLOCKED_LOOP` | The child is killed with no culprit, and both end `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` | `e2e/test_task_shared_children_live.py::test_a_blocked_loop_kills_the_shared_child_and_names_the_culprit` |
| Work that an async body leaves running | An async attempt ends after the asyncio tasks that it started ended, and a graph successor starts after that | The run completes at the return of the body, and the left task ends 0.6 s later | `e2e/test_task_processes_live.py::test_a_graph_successor_starts_only_after_the_work_its_upstream_left_has_ended` |
| Origin of a rerun in its body | `attempt.origin` in the body of a rerun is `RerunOf(source)` | `attempt.origin` is `SentByCaller` (`app.state(rerun).origin` is correct) | `integration/test_task_rerun_and_blocking_sends.py::test_the_body_of_a_rerun_sees_the_source_as_its_origin` |
| Rerun of a rerun | The second rerun runs, and names the first rerun as its origin | `run_until_idle` raises a defect (a panic of the core) in the test runtime | `integration/test_task_rerun_and_blocking_sends.py::test_a_rerun_of_a_rerun_names_the_failed_rerun_as_its_origin_and_keeps_the_first_origin_as_its_root` |
| Outcome of a failed child graph | A later task reads which nodes did not complete, and how many | The task sees an empty list and the total 0 | `integration/test_ss1_child_workflows.py::test_a_later_task_reads_which_node_of_a_failed_child_graph_did_not_complete_and_how_many` |
| Outcome of a member that an any-join left unended | The task reads an outcome | The task ends `UNHANDLED_EXCEPTION` | `integration/test_flow_graph_structure.py::test_an_any_join_task_that_reads_the_outcome_of_a_member_that_has_not_ended_gets_an_outcome_it_can_read` |
| A return value of the wrong type | The attempt fails with `RETURN_TYPE_MISMATCH` and the value is not stored | The value is stored, the run completes, and `app.wait` raises `CodecError` | `integration/test_task_fundamentals.py::test_a_return_value_of_the_wrong_type_fails_as_return_type_mismatch` |
| A stored input that does not decode | The attempt ends `STORED_INPUT_UNREADABLE` with no body run | The attempt ends `UNHANDLED_EXCEPTION` | `integration/test_task_body_surface.py::test_a_stored_input_of_the_wrong_json_type_fails_the_task_as_stored_input_unreadable` |
| Bounds at create | A retry policy outside 2 to 32,767 attempts, a timeout outside 1 s to 49.7 days, a cancel grace of 0, a queue cap below 1, a queue priority outside 1 to 100, a scheduler interval outside 1 to 60 s and a metrics port outside 1 to 65,535 are an `InvalidConfig` | Create accepts the value, or raises an exception that is not an `InvalidConfig` | `integration/test_ss2_bounds_tokens_and_payloads.py`, `unit/test_pu_config_checks.py`, `unit/test_pu_definition_checks.py` |
| Time and duration arguments of a send | A time with no time zone, a delay that does not fit 64 bits and a key that UTF-8 cannot encode are an `InvalidCall` | The call raises `ValueError`, `HorsiesDefect` and `UnicodeEncodeError` | `integration/test_ss_send_arguments.py` |
| Trace spans of ended attempts | A worker that exports traces makes one span for an attempt that it ended | The collector receives no span for such an attempt | `e2e/test_task_ended_spans_live.py` |

## The Fault Harness

The directory `faults/` holds a Docker harness. It injects a kill, a pause, a network cut (Toxiproxy), a restart or a failover into real processes, and checks invariants after the fault. `faults/manifest.toml` maps 45 guarantee ids to 432 proof entries. An entry has a runner: `cargo`, `pytest`, `ts-e2e`, `ts-unit`, `harness-row` or `missing`. The runner `missing` marks a proof that is not built: it reports `NOT_EXERCISED`. 59 entries have it.

The harness did not run for this page. Its manifest describes the guarantees of the 0.8 line. In this tree:

- 53 of the 76 `pytest` entries name a test file that does not exist.
- 36 of the 153 `cargo` entries (34 distinct test functions) name a test function that no file of `core/` or `clients/rust/` defines.
- The guarantee ids use 0.8 names, for example `crash-at-most-once` and `task-end-survives-outage`.

A verdict of a fault row is a proof only for the code that the row ran against. Do not read a row of the manifest as a proof of a 0.9.0 row on this page. The rows of this page name the tests that exist and ran.

## Stated Limits

- **A repeated effect after a lost attempt.** A body that ran when its worker was lost can run again, on another worker, when its retry policy retries a lost attempt. A write of the body to another system happens again. Use the [fencing token and the operation key](/horsies/concepts/fencing-token/). Proof: `attempt-lost-with-worker`.
- **A side effect outside a recorded call.** A durable function runs again from its first line on each turn. A helper that has a side effect and does not go through a recorded call repeats on each replay. Put the effect in a step. No test runs this case.
- **A step that an outside system saw.** A step that loses its claim stops at its next recorded call. An effect between the last record and the stop can repeat once. The operation key of the step lets the outside system drop the repeat. No test runs this case.
- **A send with an unknown outcome.** `MaybeSent` means that the send may have committed. A keyed send is repaired by the same call again. An unkeyed send is repaired by `app.repeat(maybe)`. See [Getting Started](/horsies/quick-start/getting-started/). No test of this page runs a lost reply.
- **What joins your transaction.** A plain send commits alone. A send or a rerun in your transaction joins it when the horsies tables are in the database of that transaction, or when the app declares the database of the transaction as an app database: the call is then written into the outbox of that database. A keyed send, a start and a signal take effect after your commit, when the relay applied them. Proof of the first two cases: `send-and-rerun-in-caller-transaction`. The other cases are in [Not Proven](#not-proven).
- **A guarantee that reads a record.** It holds only while the record exists. A key replays only inside its keep window.

## Things to Avoid

**Don't treat an item of "Not Proven" as false.** It means that no test that ran proves the claim. Do not depend on it either.

**Don't depend on a guarantee without its precondition.** Check the precondition column. For replication, read [Deployment Topology](/horsies/operations/deployment-topology/).

**Don't read a test-runtime proof as a live-worker proof.** A test-runtime test has no worker process and no real kill.

**Don't read a named test as a proof.** A test that did not run for this page gives no status.
