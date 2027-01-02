---
title: Guarantees
section: shared
summary: The guarantees of Perennial 0.10.0 that a test proves, each with its precondition and the named test that proves it, and the intended behaviour that no test run proves yet.
related: [fencing-token, task-lifecycle, ../workers/heartbeats-recovery, ../operations/deployment-topology, ../operations/send-in-your-transaction, ../quick-start/first-durable-function, ../configuration/remote-postgres, ../benchmarks]
tags: [guarantees, proof, tests, durable functions, replay, signals, caller transaction, outbox, fault harness, preconditions]
---

# Guarantees

This page states a guarantee only when a test proves it. Each row gives the guarantee, its precondition and the name of the test. The tests are in this repository, and you can run them.

## Why and When

Read this page before you depend on a guarantee. Read it again before a change to your replication, failover or worker stop settings.

A guarantee holds only under its precondition. The section [Proven by Core Tests](#proven-by-core-tests) has claims about the engine that all clients share. The section [Proven by the Fault Harness](#proven-by-the-fault-harness) gives the behaviour in an outage and a failover. The section [Not Proven](#not-proven) lists the intended behaviour that has no proof that ran. Do not depend on an item of that section as a guarantee.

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
- **Proof**: the status for each client, and the number of its tests. The [Proof Index](#proof-index) lists the tests with their result.
- **Not covered by the proof**: what the tests of a client do not check of the claim and of the behaviour near it. Do not depend on it.

Words for the status:

| Status | Meaning |
| ------ | ------- |
| Proven | Every listed test of the client ran and passed. They cover the whole claim |
| Partly proven | Every listed test of the client ran and passed. The column "Not covered by the proof" says what they do not check |
| No proof | No test of this client is listed for the claim. Another client can have one |

"Engine (all clients)" stands for tests of the core. All clients run the same core, so these tests count for each client.

A claim with no test that ran and passed is not in a table. It is in [Not Proven](#not-proven).

A program writes the tables, the Proof Index and the results from one test run. It writes nothing when a listed test did not pass, or when two results are from different commits.

## Kinds of Proof

| Kind | What it runs | Needs |
| ---- | ------------ | ----- |
| Live-worker test (`tests/e2e/`) | A real worker with its child processes, a real producer, a real PostgreSQL server. Some tests kill a process | A PostgreSQL server |
| Test-runtime test (`tests/integration/`) | The real core and a real PostgreSQL server in one process, with a virtual clock (`TestRuntime`). No worker process runs. A test that names a "crash point" makes the engine stop at that point | A PostgreSQL server |
| Core test | `cargo test` of `core/`. Many tests use a PostgreSQL server | A PostgreSQL server and a Rust toolchain |
| Fault row | The Docker harness in `faults/`: it injects a kill, a pause, a network cut or a restart into real processes | Docker |

## What Ran for This Page

The proofs run on GitHub, against PostgreSQL 18. The Python and the TypeScript proofs run with the release builds of these clients, and the fault rows with the release build of the Python client. The core and the Rust tests are compiled in the test profile.

<!-- evidence: run -->

All results are from the commit `0ea7ad858ea7`.

| Run | Profile | Date |
| --- | ------- | ---- |
| `faults/run 07d5849b2805` | `default-bounds` | 2027-01-02 |
| `faults/run 0b4e70c9cc88` | `default-bounds` | 2027-01-02 |
| `faults/run 0ebddb4b7512` | `default-bounds` | 2027-01-02 |
| `faults/run 1c7874102fd2` | `default-bounds` | 2027-01-02 |
| `faults/run 26ea2cc01046` | `default-bounds` | 2027-01-02 |
| `faults/run 2c0ff19920fa` | `default-bounds` | 2027-01-02 |
| `faults/run 2f1be382c868` | `default-bounds` | 2027-01-02 |
| `faults/run 39f9d0b90076` | `default-bounds` | 2027-01-02 |
| `faults/run 3a8c00d5a6d0` | `default-bounds` | 2027-01-02 |
| `faults/run 3bc95b4b0991` | `default-bounds` | 2027-01-02 |
| `faults/run 3de8f78c5efa` | `default-bounds` | 2027-01-02 |
| `faults/run 4073b3c42f4b` | `default-bounds` | 2027-01-02 |
| `faults/run 415bb20e72d3` | `default-bounds` | 2027-01-02 |
| `faults/run 44e15860089c` | `default-bounds` | 2027-01-02 |
| `faults/run 46a49db8b679` | `default-bounds` | 2027-01-02 |
| `faults/run 4acda970c9a0` | `default-bounds` | 2027-01-02 |
| `faults/run 4c432ddefd08` | `default-bounds` | 2027-01-02 |
| `faults/run 4d29f00bf66a` | `default-bounds` | 2027-01-02 |
| `faults/run 5687e5f7e106` | `default-bounds` | 2027-01-02 |
| `faults/run 5781aaba4a32` | `default-bounds` | 2027-01-02 |
| `faults/run 5a727de83321` | `default-bounds` | 2027-01-02 |
| `faults/run 5ac914e57557` | `default-bounds` | 2027-01-02 |
| `faults/run 61f1daaac874` | `default-bounds` | 2027-01-02 |
| `faults/run 65e1dad8e043` | `default-bounds` | 2027-01-02 |
| `faults/run 7e68c49c6cef` | `default-bounds` | 2027-01-02 |
| `faults/run 80a247d8e7a9` | `default-bounds` | 2027-01-02 |
| `faults/run 9d67fee1f771` | `default-bounds` | 2027-01-02 |
| `faults/run a1e63c181ac0` | `default-bounds` | 2027-01-02 |
| `faults/run a20f13ab6df7` | `default-bounds` | 2027-01-02 |
| `faults/run a565cc3dc608` | `default-bounds` | 2027-01-02 |
| `faults/run b268ed8464cc` | `default-bounds` | 2027-01-02 |
| `faults/run b7bfda0e5e59` | `default-bounds` | 2027-01-02 |
| `faults/run b918a4533375` | `default-bounds` | 2027-01-02 |
| `faults/run c13179684631` | `default-bounds` | 2027-01-02 |
| `faults/run c54a4bdd8704` | `default-bounds` | 2027-01-02 |
| `faults/run cb11499782df` | `default-bounds` | 2027-01-02 |
| `faults/run dbe2338054ca` | `default-bounds` | 2027-01-02 |

The fault rows in the profile `default-bounds`: 1 `AMBER`, 31 `GREEN`.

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

| Id | Promise ids | Guarantee | Precondition | Proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ----- | ------------------------ |
| <a id="guarantee-attempt-lost-with-worker"></a>`attempt-lost-with-worker` | `L2`, `R1`, `R10`, `RR4`, `C19` | A running task whose worker is killed ends `NotCompleted` with the system failure `ATTEMPT_LOST_WITH_WORKER`, when a worker runs after the kill. This is the default, because a task without a retry policy has `Retry.none()`. When the retry policy of the task retries a lost attempt, the task completes on another worker, and the attempt rows name the first worker first and the other worker last. | Another worker (or the same worker, started again) runs after the kill. No lost commit. | Python: partly proven, 3 tests. TypeScript: partly proven, 3 tests. Rust: partly proven, 1 test. [Index](#proof-attempt-lost-with-worker) | Python: The time between the kill and the end (set by the death span of the worker). A network cut, a paused database and an out-of-memory kill of a child.<br>TypeScript: The time between the kill and the end (set by the death span of the worker). A network cut, a paused database and an out-of-memory kill of a child.<br>Rust: The time between the kill and the end (set by the death span of the worker). A network cut, a paused database and an out-of-memory kill of a child. The names of the two workers in the attempt rows. |
| <a id="guarantee-claim-ahead-runs-once"></a>`claim-ahead-runs-once` | `C1`, `R7` | A task that a worker claimed ahead and did not start runs once, on a live worker, after the first worker is killed. A second worker that starts while the first holds a claim ahead does not run the body again. With short leases and two workers that claim ahead, each body runs once. | No lost commit. | Python: partly proven, 3 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 1 test. [Index](#proof-claim-ahead-runs-once) | Python: A lost reply of a start.<br>TypeScript: A lost reply of a start. A second worker that starts while the first holds a claim ahead.<br>Rust: A lost reply of a start. A second worker that starts while the first holds a claim ahead. Two workers that claim ahead with short leases. |
| <a id="guarantee-child-crash-one-attempt"></a>`child-crash-one-attempt` | `X1`, `R1`, `R14`, `R15` | A crash of a child process in the middle of a body gives one attempt and one start. A run of tasks that each kill their own child fails each task as a crash, and the worker keeps serving. A task that kills its child process at each attempt uses its retries and no more: with 20 retries it fails after 21 attempts with `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, and the same worker completes the next task. | None. | Python: partly proven, 3 tests. TypeScript: no proof. Rust: partly proven, 1 test. [Index](#proof-child-crash-one-attempt) | Python: A task that kills a shared child process at each attempt.<br>Rust: The bound of a task that crashes at each attempt, end to end. A run of many tasks that each kill their own child. |
| <a id="guarantee-timeout-and-containment"></a>`timeout-and-containment` | `X1`, `X5`, `X6`, `R16` | A timeout in one child leaves the healthy sibling children running. A task that times out fails without a retry, and the worker then runs the next task. The kill at the timeout reaches the subprocesses that the task started. A thread task past its timeout ends when its body returns, its neighbour is not lost, and the next task runs on a new child. | None. | Python: partly proven, 4 tests. TypeScript: partly proven, 1 test. Rust: no proof. [Index](#proof-timeout-and-containment) | Python: No neighbour outlives `max_drain_time`; no `TASK_STUCK` case in this row. The scenario test `tests/e2e/scenarios/test_mod_02_noisy.py` covers the culprit of a blocked loop.<br>TypeScript: No neighbour outlives `max_drain_time`; no `TASK_STUCK` case in this row. The scenario test `tests/e2e/scenarios/test_mod_02_noisy.py` covers the culprit of a blocked loop. A timeout beside healthy sibling children. A timeout that ends without a retry. The kill of the subprocesses of a task. |
| <a id="guarantee-parent-death"></a>`parent-death` | `L11` | A child process exits within 3 s when its worker parent is killed while the task runs. | None. | Python: partly proven, 1 test. TypeScript: partly proven, 1 test. Rust: partly proven, 1 test. [Index](#proof-parent-death) | Python: A parent that is paused instead of killed.<br>TypeScript: A parent that is paused instead of killed. That the child exits within 3 s: the test only waits for its end.<br>Rust: A parent that is paused instead of killed. That the child exits within 3 s: the test allows 10 s. |
| <a id="guarantee-drain-on-stop"></a>`drain-on-stop` | `L10`, `L12`, `R13`, `D01p` | After `SIGTERM` to every process of the worker, a running task finishes. A task that still runs at the drain deadline ends with the system failure `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`, and the worker records it within 8 s of the stop (drain limit 2 s in the test). A drain, by `SIGTERM` or by `drain_worker`, loses no step and no effect of a durable function: a running step finishes, or it ends with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN` at the drain deadline and runs on another worker when its retry policy names that code. A task that holds the GIL past the claim lease is not failed as stale. | None. | Engine (all clients): partly proven, 2 tests. Python: proven, 4 tests. TypeScript: partly proven, 3 tests. Rust: partly proven, 3 tests. [Index](#proof-drain-on-stop) | Engine (all clients): A signal to a real worker process: the tests stop the worker inside their own process.<br>TypeScript: A body that blocks past its claim lease.<br>Rust: The time in which the end is recorded. A body that blocks past its claim lease. |
| <a id="guarantee-cancel-running"></a>`cancel-running` | `C16`, `X12` | A cancel that a running body refuses leaves the body running. A cancel that stops it ends the run `Cancelled`. A cancel of a thread run that waits for a seat ends it `Cancelled`, and its body never starts. The body reads the cause `TIMEOUT_PASSED` after a timeout, and a later cancel does not change that cause. | None. | Python: partly proven, 3 tests. TypeScript: partly proven, 3 tests. Rust: partly proven, 4 tests. [Index](#proof-cancel-running) | Python: A lost cancel notice.<br>TypeScript: A lost cancel notice. A cancel of a thread run that waits for a seat. The cause that the body reads after a timeout.<br>Rust: A lost cancel notice. A cancel that a running body refuses. A cancel of a thread run that waits for a seat. The cause that the body reads after a timeout. |
| <a id="guarantee-fencing-token"></a>`fencing-token` | `C19`, `RR5` | A later attempt of a task run that is not a rerun gives a strictly greater token (the token of attempt n is n), and the run id stays the same. Each execution seat gives the token of attempt 1 for the first attempt of its run. Two reads of the token in one attempt give the same token. See [Fencing Token](/perennial/concepts/fencing-token/). | You compare the tokens of one operation key only. No failover loses the begin of an attempt. | Python: proven, 4 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 1 test. [Index](#proof-fencing-token) | TypeScript: Two reads in one attempt: the token is a readonly field of the attempt.<br>Rust: Two reads in one attempt. That the first token is exactly 1: the test asks for at least the attempt number. |
| <a id="guarantee-fencing-token-across-reruns"></a>`fencing-token-across-reruns` | `C19`, `C20` | Each attempt of a rerun gives a greater token than every attempt before it, in the run that it reruns and in all earlier runs of the chain. A store that keeps the greatest token refuses the late write of an earlier attempt. | You compare the tokens of one operation key only. No failover loses the begin of an attempt. | Engine (all clients): partly proven, 3 tests. Python: proven, 2 tests. TypeScript: partly proven, 1 test. Rust: partly proven, 1 test. [Index](#proof-fencing-token-across-reruns) | Engine (all clients): A live worker, and a store that refuses a late write.<br>TypeScript: The late write of an attempt whose worker was paused.<br>Rust: A store that refuses a late write. |
| <a id="guarantee-queue-and-cluster-caps"></a>`queue-and-cluster-caps` | `C4`, `C5` | A cluster cap holds the number of running tasks across two workers. A queue cap holds the number of running tasks of that queue across two workers. | None. | Python: partly proven, 2 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 1 test. [Index](#proof-queue-and-cluster-caps) | Python: Queue priority has no proof of its ordering wording.<br>TypeScript: Queue priority has no proof of its ordering wording.<br>Rust: Queue priority has no proof of its ordering wording. A queue cap across two workers. |
| <a id="guarantee-database-outage-worker-stays"></a>`database-outage-worker-stays` | `L4`, `L5` | A worker that cannot reach its database at its start keeps running, logs the connection error and that it tries again, and exits with code 0 at `SIGTERM`. | None. | Python: partly proven, 1 test. TypeScript: partly proven, 1 test. Rust: partly proven, 1 test. [Index](#proof-database-outage-worker-stays) | An outage that begins while the worker runs: see [Proven by the Fault Harness](#proven-by-the-fault-harness). |
| <a id="guarantee-behind-a-transaction-pooler"></a>`behind-a-transaction-pooler` | `P12` | Behind PgBouncer in transaction mode, a worker runs a task and a graph to their results. Calls in a transaction of the application commit and roll back with it, a signal at a suspend starts the next wake-up, a database step survives the kill of its worker, and a cancel stops a running task. | `pooler_session_url` names a direct or session-mode URL of the same database. No other client of the pool changes a setting of the session, for example with `SET synchronous_commit = off`: the next transaction on that server connection, also one of Perennial, runs with it. | Python: partly proven, 5 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 2 tests. [Index](#proof-behind-a-transaction-pooler) | Python: Every other feature behind a pooler.<br>TypeScript: A signal at a suspend, a database step, a cancel, and every other feature behind a pooler.<br>Rust: A call in a transaction of the application, a signal at a suspend, a database step, a cancel, and every other feature behind a pooler. |
| <a id="guarantee-end-write-losses"></a>`end-write-losses` | `E3`, `L5`, `L2` | The end of an attempt is stored once when the worker sends it again while its first statement still runs, and when the answer is lost twice. When the database comes back at about the time that the worker stops itself, the attempt ends in one of two ways: its result is stored, or it ends as lost with its worker. A recovery that loses the answer to its own write ends the lost attempt once. | None. | Python: proven, 4 tests. TypeScript: no proof. Rust: no proof. [Index](#proof-end-write-losses) | None |
| <a id="guarantee-two-token-reads-in-attempt"></a>`two-token-reads-in-attempt` | `C19` | Two reads of the fencing token in one attempt give the same token; the body raises if they differ. | None. | Python: proven, 1 test. TypeScript: no proof. Rust: no proof. [Index](#proof-two-token-reads-in-attempt) | None |

<!-- evidence end -->

## Graphs

<!-- evidence: claims Graphs -->

| Id | Promise ids | Guarantee | Precondition | Proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ----- | ------------------------ |
| <a id="guarantee-graph-fanout-live"></a>`graph-fanout-live` | `G1` | On a live worker, a graph that fans out over the items of its input runs one node for each item, and the node after the fan-out gets the outcome of each one. An item that fails does not stop the others, and the graph completes. | None. | Python: partly proven, 1 test. TypeScript: partly proven, 1 test. Rust: partly proven, 1 test. [Index](#proof-graph-fanout-live) | Python: A fan-out over many items: the test uses three.<br>TypeScript: A fan-out over many items: the test uses three.<br>Rust: A fan-out over many items: the test uses two. |
| <a id="guarantee-graph-crash-recovery"></a>`graph-crash-recovery` | `W8`, `RR1`, `D04p` | After a crash at a named point of the engine (after the last task ended, after a task failed), the graph still completes or fails with the stored result and error, and no task runs twice. A graph whose worker died while a child graph was open completes, with the child and the parent, after recovery. | No lost commit. | Python: partly proven, 3 tests. TypeScript: no proof. Rust: no proof. [Index](#proof-graph-crash-recovery) | A long database outage. A real process kill at each point (these tests inject the crash point in the engine). |
| <a id="guarantee-graph-cancel-paused"></a>`graph-cancel-paused` | `G9`, `G7` | A paused graph can be cancelled. The task that still waited is skipped, and the finished task keeps its result. | None. | Python: proven, 1 test. TypeScript: no proof. Rust: no proof. [Index](#proof-graph-cancel-paused) | None |
| <a id="guarantee-child-graph-failure"></a>`child-graph-failure` | `W2` | A failure in a nested child graph fails every parent, and each step names its own child run. | None. | Python: proven, 1 test. TypeScript: no proof. Rust: no proof. [Index](#proof-child-graph-failure) | None |
| <a id="guarantee-child-graph-cycle-refused"></a>`child-graph-cycle-refused` | `W13` | Two graphs that name each other as children are refused when the app is created, as unbounded child graph nesting. | None. | Python: proven, 1 test. TypeScript: no proof. Rust: no proof. [Index](#proof-child-graph-cycle-refused) | None |
| <a id="guarantee-keyed-start-once"></a>`keyed-start-once` | `S4`, `S5`, `S6`, `R03p` | A second keyed start with the same input gives the same run. Another input under the same key is a key conflict. Concurrent starts under one key give one run. | The key is inside its keep window. The database clock does not step forward. | Python: partly proven, 2 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 2 tests. [Index](#proof-keyed-start-once) | A lost start reply (the repair is the same call again). |

<!-- evidence end -->

## Durable Functions

<!-- evidence: claims Durable Functions -->

| Id | Promise ids | Guarantee | Precondition | Proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ----- | ------------------------ |
| <a id="guarantee-durable-order-live"></a>`durable-order-live` | `R44p` | On a live worker, a durable function that a program started with a key takes a signal and sends its reply. A run that the worker quarantined goes on after an operator unblocks it, and completes on a worker whose code is repaired. On the test runtime, a durable function runs a step, takes a signal and replies, sleeps on the virtual clock, and runs the step after the sleep. | None. | Python: partly proven, 2 tests. TypeScript: partly proven, 2 tests. Rust: no proof. [Index](#proof-durable-order-live) | Python: A durable function across a real worker kill in the middle of a turn.<br>TypeScript: The same function on the test runtime, with its sleep and the step after it. |
| <a id="guarantee-invoice-lifecycle-live"></a>`invoice-lifecycle-live` | `R14p` | On a live worker, a durable function that took a signal and replied stays open in the long sleep that follows, and accepts a cancel there. | None. | Python: partly proven, 1 test. TypeScript: partly proven, 1 test. Rust: no proof. [Index](#proof-invoice-lifecycle-live) | The end of the run after the cancel, and the step before the sleep: the test does not read them. |
| <a id="guarantee-replay-is-deterministic"></a>`replay-is-deterministic` | `D29p`, `D43p`, `C25p` | `ctx.now`, `ctx.new_id`, `ctx.record` and `ctx.patch_applies` give the same answers on replay. `app.ops.replay_test` replays an open run with zero divergences. A refused `new_segment` (a step is open) gives the same refusal when the wake-up after the wait replays it. | The function makes the same calls with the same inputs. | Python: partly proven, 2 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 1 test. [Index](#proof-replay-is-deterministic) | Python: A side effect of a helper that never reaches a recorded call repeats on each replay: no test.<br>TypeScript: A side effect of a helper that never reaches a recorded call repeats on each replay: no test. That `now`, `newId` and `record` give the same answers on replay.<br>Rust: A side effect of a helper that never reaches a recorded call repeats on each replay: no test. That `now`, `new_id` and `record` give the same answers on replay. The replay of a refused `new_segment`. |
| <a id="guarantee-parallel-steps"></a>`parallel-steps` | `D13p`, `D15p` | A durable function runs an inline step, starts several steps before it waits, and gets the outcome of each one from `wait_all`. It can stop a step that it no longer needs with `stop_steps`, and completes without the outcome of that step. | None. | Python: partly proven, 1 test. TypeScript: partly proven, 1 test. Rust: no proof. [Index](#proof-parallel-steps) | Replay of a fan-out after a worker kill. |
| <a id="guarantee-signals"></a>`signals` | `R14p` | A signal with a `dedup_key` and another payload returns `NotSignaled(SignalDedupKeyConflict)`, and the first reply reaches `wait_reply`. A signal over its `buffer_limit` while unconsumed returns `NotSignaled(SignalBufferFull)`. A second reply to one signal is a defect that quarantines the run. | None. | Python: partly proven, 3 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 2 tests. [Index](#proof-signals) | Python: A signal that arrives at the moment of a suspend, on a live worker.<br>TypeScript: A signal that arrives at the moment of a suspend, on a live worker. A second reply to one signal.<br>Rust: A signal that arrives at the moment of a suspend, on a live worker. A second reply to one signal. |
| <a id="guarantee-signal-at-a-suspend"></a>`signal-at-a-suspend` | `D26p` | A signal that arrives while its run suspends is not lost and is taken once: it starts the next wake-up of the run. | No lost commit. | Engine (all clients): partly proven, 3 tests. Python: proven, 2 tests. [Index](#proof-signal-at-a-suspend) | Engine (all clients): A live worker: these tests race the two statements in the database. Only the Python client has a live test of this race. The TypeScript and Rust clients have none. |
| <a id="guarantee-timer-fires-once-and-not-early"></a>`timer-fires-once-and-not-early` | `D22p` | A sleep of a durable function or of a graph does not end before its due time, and it ends once. This holds when its wake-up runs twice, when the worker dies after the sleep ended and before the wake-up did, and when the sleep comes due while no worker runs: the next worker ends it. | The clock of the database does not step forward. | Engine (all clients): partly proven, 4 tests. Python: partly proven, 1 test. TypeScript: partly proven, 1 test. Rust: partly proven, 1 test. [Index](#proof-timer-fires-once-and-not-early) | Engine (all clients): A step of the clock of the database.<br>Python: The time of the end, and a sleep that comes due while no worker runs.<br>TypeScript: The time of the end, and a sleep that comes due while no worker runs.<br>Rust: The time of the end, and a sleep that comes due while no worker runs. |
| <a id="guarantee-segments"></a>`segments` | `D45p`, `D50p` | `ctx.segment_steps_left()` is at least 1 in each segment that the test runs. `ctx.new_segment` rolls the run into a fresh segment, and the run ends with the result of the last segment. | None. | Python: partly proven, 1 test. TypeScript: partly proven, 1 test. Rust: no proof. [Index](#proof-segments) | Python: A run that fills a segment (`SEGMENT_FULL`) and an operator command on it: core test only.<br>TypeScript: A run that fills a segment (`SEGMENT_FULL`) and an operator command on it: core test only. The number of steps that are left in the segment. |
| <a id="guarantee-end-request-and-operator-commands"></a>`end-request-and-operator-commands` | `P8-7`, `G7`, `G19`, `R33p`, `R42p` | `app.request_end` delivers the request to `EndRequest.arrival()`, and `end_run_cancelled()` ends the run `Cancelled`. `pause` and `resume` move a run to paused and back. A run that crashed its turn up to the limit is quarantined, and the operator commands `fail` and `cancel` end a quarantined run. | The crash limit of the worker policy bounds the turns. | Python: partly proven, 2 tests. TypeScript: partly proven, 2 tests. Rust: no proof. [Index](#proof-end-request-and-operator-commands) | Python: Quarantine by a real process crash. `move_to_version`.<br>TypeScript: A run that is quarantined after the crash limit. The commands `fail` and `cancel` on a quarantined run: the test uses them on runs that are not quarantined. |
| <a id="guarantee-run-limit-wait-cycle-refused"></a>`run-limit-wait-cycle-refused` | `P8-1` | Two durable functions with a run limit that run each other are refused when the app is created, with `RUN_LIMIT_WAIT_CYCLE` for each limit. | None. | Python: proven, 1 test. TypeScript: proven, 1 test. Rust: proven, 1 test. [Index](#proof-run-limit-wait-cycle-refused) | None |
| <a id="guarantee-database-step-atomic"></a>`database-step-atomic` | `O05p`, `O06p`, `O07p` | A database step runs its SQL and `tx.now.send` in one transaction inside a durable function on a live worker. A `tx.now.send_batch` in a database step completes every batch run. A `tx.now.send` commits or rolls back with the caller SQL. | The Perennial tables are in the database of the step. No lost commit. The transaction of the step runs at READ COMMITTED: two steps that read the same rows and write different ones can both commit (write skew). Lock the rows that a decision reads. | Python: partly proven, 3 tests. TypeScript: partly proven, 1 test. Rust: no proof. [Index](#proof-database-step-atomic) | Python: A `tx.now.send_batch` in a database step is proven in integration only.<br>TypeScript: A `tx.now.send_batch` in a database step is proven in integration only. A `sendBatch` in a database step. A live worker: the test uses the test runtime. |
| <a id="guarantee-replay-sends-no-step-again"></a>`replay-sends-no-step-again` | `D04p` | A replay of a recorded step sends no task again. | None. | Python: proven, 2 tests. TypeScript: partly proven, 1 test. Rust: partly proven, 1 test. [Index](#proof-replay-sends-no-step-again) | TypeScript: The death of the engine at each commit point.<br>Rust: The death of the engine at each commit point. |
| <a id="guarantee-journal-mismatch"></a>`journal-mismatch` | `D44p`, `D31p` | A changed call sequence quarantines the run at the first changed position. No run fails, and no step runs twice. | None. | Python: proven, 1 test. TypeScript: proven, 1 test. Rust: proven, 1 test. [Index](#proof-journal-mismatch) | None |
| <a id="guarantee-versions-and-move-to-version"></a>`versions-and-move-to-version` | `D40p`, `P8-10` | A start of a version that no worker registers is refused. A run keeps its version. `move_to_version` switches a run after a verified replay and leaves it intact on refusal. | None. | Python: proven, 1 test. TypeScript: proven, 1 test. Rust: proven, 1 test. [Index](#proof-versions-and-move-to-version) | None |
| <a id="guarantee-patches-across-a-deploy"></a>`patches-across-a-deploy` | `D43p` | The replay of a run that was recorded before a patch answers `false` for the patch; a new run gets the patch. | None. | Python: proven, 1 test. TypeScript: proven, 1 test. Rust: proven, 1 test. [Index](#proof-patches-across-a-deploy) | None |
| <a id="guarantee-worker-kill-during-a-turn"></a>`worker-kill-during-a-turn` | `D01p`, `G19`, `D60p` | When the worker is killed while it holds a wake-up of a durable function, another worker runs the function on from its record. A run whose body kills its child process in each wake-up is quarantined at the crash limit, and the other runs of the child go on. | The crash limit of the worker policy bounds the turns. | Python: proven, 2 tests. TypeScript: proven, 2 tests. Rust: proven, 2 tests. [Index](#proof-worker-kill-during-a-turn) | None |
| <a id="guarantee-steps-survive-a-worker-loss"></a>`steps-survive-a-worker-loss` | `D07p`, `D11p`, `D09p`, `O13p` | When a worker is killed or frozen while a durable function runs an inline step or holds the open transaction of a database step, another worker runs the function on from its record. The lost inline step runs again when its retry policy names the loss, and else the function reads the failure. The rows of the database step commit once. The late end writes of a frozen worker change nothing. | Another worker, or the same one started again, runs after the loss. For a frozen worker: `idle_in_transaction_session_timeout` of the server is on, so that the server ends its open transaction. An effect in another system can happen again: use the operation key of the step. | Python: partly proven, 5 tests. TypeScript: partly proven, 5 tests. Rust: partly proven, 4 tests. [Index](#proof-steps-survive-a-worker-loss) | A network partition while a step runs. A failover. |
| <a id="guarantee-step-connection-lost"></a>`step-connection-lost` | `D07p`, `O06p`, `O11p` | When the connection is lost at the begin of an inline step, the begin is sent again and the body runs once. When it is lost at the end write, the end is recorded once. A database step whose connection breaks before its commit commits nothing, and the next wake-up runs it again. When only the answer to the commit is lost, the outcome stands and the body does not run again. A lost connection does not count as a crash of the run. | The worker reaches the database again before it stops itself. When a connection goes silent at the end write of an inline step, the step can run again. | Engine (all clients): partly proven, 5 tests. Python: proven, 3 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 3 tests. [Index](#proof-step-connection-lost) | Engine (all clients): A live worker process.<br>TypeScript: An inline step whose connection is lost: core tests only.<br>Rust: An inline step whose connection is lost: core tests only. |
| <a id="guarantee-signal-wait-survives-a-crash"></a>`signal-wait-survives-a-crash` | `D26p`, `R14p` | When the child process or the worker of a durable function dies while the function waits for a signal, no signal is lost, and the run takes each signal once. | No lost commit. | Engine (all clients): partly proven, 1 test. Python: partly proven, 1 test. TypeScript: partly proven, 1 test. Rust: partly proven, 1 test. [Index](#proof-signal-wait-survives-a-crash) | Engine (all clients): A kill of the whole worker.<br>Python: The test does not assert that a killed worker held the wait: it holds steps of the runs at the kill.<br>TypeScript: The test does not assert that a killed worker held the wait: it holds steps of the runs at the kill.<br>Rust: The test does not assert that a killed worker held the wait: it holds steps of the runs at the kill. |
| <a id="guarantee-child-start-once"></a>`child-start-once` | `D19p` | When the answer to the start of a child workflow is lost, the next wake-up finds the child that was started. It starts no second one. | No lost commit. | Engine (all clients): partly proven, 1 test. [Index](#proof-child-start-once) | A live worker process. |

<!-- evidence end -->

## Caller Transaction and Outbox

<!-- evidence: claims Caller Transaction and Outbox -->

| Id | Promise ids | Guarantee | Precondition | Proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ----- | ------------------------ |
| <a id="guarantee-send-and-rerun-in-caller-transaction"></a>`send-and-rerun-in-caller-transaction` | `R07p`, `O15p`, `O22p` | A committed rerun in a caller transaction is a new task that names its source, and it is not visible before the commit. A rolled back rerun writes nothing. A send or a rerun after a failed statement is refused as an aborted transaction (`TRANSACTION_ALREADY_ABORTED`) and writes nothing. A blocking `transaction(...)` commits a send with the caller SQL and rolls it back on abort. | The Perennial tables are in the database of the transaction. The commit of the caller is not lost. | Python: partly proven, 3 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 2 tests. [Index](#proof-send-and-rerun-in-caller-transaction) | Python: A connection lost before the commit, on a real database failure.<br>TypeScript: A connection lost before the commit, on a real database failure. A send or a rerun after a failed statement.<br>Rust: A connection lost before the commit, on a real database failure. A rerun. A rollback of a send. A blocking transaction. |
| <a id="guarantee-outbox-relay"></a>`outbox-relay` | `O18p`, `O16p`, `O17p`, `O21p`, `O19p`, `O14p` | A call in a transaction on another database is written into `perennial_app_outbox` of that database, and a relay applies it after the commit. `held_answer` answers `CallNotCommittedYet`, `CallNotYetApplied`, `CallNotCommitted`, `OutcomeUnknowable`, or the answer of the verb of the call. It answers `CallNotCommitted` for a call whose commit a failover of the app database lost. A relay does not wait for the lock of another relay, and the calls are applied after the holder is gone. | The app declares the separate database as an app database. That database loses no commit that a worker has read. | Engine (all clients): partly proven, 2 tests. Python: proven, 4 tests. TypeScript: proven, 2 tests. Rust: proven, 2 tests. [Index](#proof-outbox-relay) | Engine (all clients): A real failover: the test makes the state after it by hand. A lost connection while the relay deletes an applied row. |
| <a id="guarantee-unkeyed-send-in-transaction"></a>`unkeyed-send-in-transaction` | `R07p`, `O22p` | On the Perennial database, a send or a start with no key is written in your transaction. Its run is readable at the commit, and a rollback leaves no run. | The Perennial tables are in the database of the transaction. | Python: partly proven, 3 tests. TypeScript: partly proven, 1 test. Rust: partly proven, 1 test. [Index](#proof-unkeyed-send-in-transaction) | Python: A connection lost before the commit on a real database failure.<br>TypeScript: A connection lost before the commit on a real database failure.<br>Rust: A connection lost before the commit on a real database failure. A send: the test makes starts. |
| <a id="guarantee-keyed-send-start-signal-in-transaction"></a>`keyed-send-start-signal-in-transaction` | `R07p`, `O15p`, `O16p` | A keyed send, a keyed start and a signal in your transaction are held in `perennial_caller_commands`, and a relay of the worker applies them after your commit. | The Perennial tables or a declared app database hold the call. A separate app database loses no commit that a worker has read. | Python: proven, 4 tests. TypeScript: partly proven, 1 test. Rust: no proof. [Index](#proof-keyed-send-start-signal-in-transaction) | TypeScript: A keyed send in two transactions that both commit. |

<!-- evidence end -->

## Schedules

<!-- evidence: claims Schedules -->

| Id | Promise ids | Guarantee | Precondition | Proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ----- | ------------------------ |
| <a id="guarantee-schedule-fires-survive-restart"></a>`schedule-fires-survive-restart` | `SC11`, `SC1`, `SC14` | A scheduler that starts again keeps the fires that it made and fires on with later times. A worker that is killed in the middle of a fire leaves no part of it, and no fire time is made twice. A scheduler that gets no free connection writes nothing, and the schedule stays due. A paused schedule makes no run while a running schedule of the same scheduler does. | One scheduler row set. The database clock does not step back. | Engine (all clients): partly proven, 1 test. Python: partly proven, 3 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 2 tests. [Index](#proof-schedule-fires-survive-restart) | Engine (all clients): A live worker whose pool is full.<br>Python: Two schedulers under a network fault. A lost fire reply. A clock step.<br>TypeScript: Two schedulers under a network fault. A lost fire reply. A clock step.<br>Rust: Two schedulers under a network fault. A lost fire reply. A clock step. |

<!-- evidence end -->

## Admission and Keys

<!-- evidence: claims Admission and Keys -->

| Id | Promise ids | Guarantee | Precondition | Proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ----- | ------------------------ |
| <a id="guarantee-key-replay-window"></a>`key-replay-window` | `S4`, `R03p`, `P8-9` | A key replays inside its keep window after the run ended. A keep of zero frees the key at the end. | The key is inside its keep window. The database clock does not step forward. | Python: partly proven, 1 test. TypeScript: partly proven, 1 test. Rust: partly proven, 1 test. [Index](#proof-key-replay-window) | Python: A key after retention removed the run.<br>TypeScript: A key after retention removed the run. A keep of zero.<br>Rust: A key after retention removed the run. A keep of zero. |
| <a id="guarantee-key-conflict-writes-nothing"></a>`key-conflict-writes-nothing` | `S5` | A second keyed send with another input is a key conflict that names the first run. The conflict is the same answer each time, and it writes no run. The same input again gives the first run. | The key is inside its keep window. | Python: proven, 1 test. TypeScript: partly proven, 1 test. Rust: partly proven, 1 test. [Index](#proof-key-conflict-writes-nothing) | TypeScript: That a repeated conflict gives the same answer, and that it writes no run.<br>Rust: That a repeated conflict gives the same answer, and that it writes no run. |
| <a id="guarantee-schema-admission"></a>`schema-admission` | `P11` | A send to an installed database that is in another state (an edited checksum, the family of another client, a newer schema, no family row) is refused with its deploy code and writes nothing. A later migration that stays compatible with the build admits the database. | None. | Python: partly proven, 2 tests. TypeScript: no proof. Rust: no proof. [Index](#proof-schema-admission) | A process of an earlier build that starts after a migration, under load. |
| <a id="guarantee-send-with-a-lost-reply"></a>`send-with-a-lost-reply` | `S23` | A send whose reply is lost once is repaired inside the call. When the reply is lost after the commit and the time for this repair is over, the send answers `MaybeSent`, or `MaybeKeyedSent` with a key. The same keyed send again, and `app.repeat` of a `MaybeSent`, keep one run. | The repair is the same keyed send or `app.repeat`. A new send without a key makes a second run. | Python: partly proven, 3 tests. TypeScript: partly proven, 2 tests. Rust: partly proven, 2 tests. [Index](#proof-send-with-a-lost-reply) | Python: A batch whose reply stays lost.<br>TypeScript: A batch whose reply stays lost. A real reset of the connection: the tests lose the reply in the engine.<br>Rust: A batch whose reply stays lost. A real reset of the connection: the tests lose the reply in the engine. |
| <a id="guarantee-send-to-a-full-disk"></a>`send-to-a-full-disk` | `S24` | A direct app send that PostgreSQL refuses with statement-scoped `ERROR 53100` (`disk_full`) answers `NotSent` with the deploy error `DATABASE_SERVER_DISK_FULL`, and it writes no task run. | PostgreSQL raises statement-scoped `ERROR 53100` on the send (for example, extending a table or TOAST page fails). A send that ends the session (`PANIC 53100`) answers `MaybeSent`; a small send that fits in existing free page space answers `Sent`; a caller-transaction send on the Perennial database answers `NotSent(CallerTransactionFailed)` with cause `DATABASE_SERVER_DISK_FULL`; a separate app database outbox send answers `SentOnCommit`. | Python: partly proven, 1 test. TypeScript: no proof. Rust: no proof. [Index](#proof-send-to-a-full-disk) | The end of a task while the data disk is full; side tables (`perennial_attempt_queue`, `perennial_feed_events`, `perennial_keys`, `perennial_notice_outbox`); recovery after freeing disk space; `send_keyed`, `send_batch`, `tx.now.send`, outbox sends, coalesced group sends, `PANIC 53100`, small sends that fit in existing free page space; TypeScript and Rust. |
| <a id="guarantee-configuration-refused-at-create"></a>`configuration-refused-at-create` | `K12` | Each invalid value that the specification lists is an `InvalidConfig` at create. | None. | Python: proven, 3 tests. TypeScript: no proof. Rust: no proof. [Index](#proof-configuration-refused-at-create) | None |

<!-- evidence end -->

## Proof Index

Each entry lists the tests of one row, by client. A path starts at the root of the repository. A core test and a Rust test are named by their crate and their test path.

<!-- evidence: proofs -->

### Proof: attempt-lost-with-worker

<a id="proof-attempt-lost-with-worker"></a>

Python:

- `clients/python/tests/e2e/test_cluster_live.py::test_a_task_that_ran_when_its_worker_was_killed_fails_as_a_lost_attempt`: passed
- `clients/python/tests/e2e/test_cluster_live.py::test_a_task_that_a_killed_worker_was_running_completes_on_another_worker_when_the_loss_is_retried`: passed
- `clients/python/tests/e2e/test_cluster_live.py::test_a_task_that_uses_its_retry_budget_on_two_workers_is_attempted_by_both`: passed

TypeScript:

- `clients/typescript/tests/e2e/cluster_live.test.ts::a task that ran when its worker was killed fails as a lost attempt`: passed
- `clients/typescript/tests/e2e/cluster_live.test.ts::a task that a killed worker was running completes on another worker when the loss is retried`: passed
- `clients/typescript/tests/e2e/cluster_live.test.ts::a task that uses its retry budget on two workers is attempted by both`: passed

Rust:

- `perennial-test-worker --exact test_a_killed_worker_loses_its_runs_and_a_retry_policy_recovers_them`: passed

### Proof: claim-ahead-runs-once

<a id="proof-claim-ahead-runs-once"></a>

Python:

- `clients/python/tests/e2e/test_cluster_live.py::test_a_task_claimed_ahead_by_a_worker_that_is_killed_is_taken_by_a_live_worker_and_runs_once`: passed
- `clients/python/tests/e2e/test_cluster_live.py::test_a_task_never_runs_twice_when_leases_are_short_and_two_workers_claim_ahead`: passed
- `clients/python/tests/e2e/test_cluster_live.py::test_a_second_worker_that_starts_while_the_first_holds_a_claim_ahead_does_not_run_the_body_again`: passed

TypeScript:

- `clients/typescript/tests/e2e/cluster_live.test.ts::a task claimed ahead by a killed worker is taken by a live worker and runs once`: passed
- `clients/typescript/tests/e2e/cluster_live.test.ts::a task claimed ahead and a task with two workers and short leases never run a body twice`: passed

Rust:

- `perennial-test-worker --exact test_a_prefetched_claim_of_a_killed_worker_runs_once_on_the_other_worker`: passed

### Proof: child-crash-one-attempt

<a id="proof-child-crash-one-attempt"></a>

Python:

- `clients/python/tests/e2e/test_task_processes_live.py::test_a_crash_in_the_middle_of_a_body_gives_one_attempt_and_one_start`: passed
- `clients/python/tests/e2e/test_task_processes_live.py::test_a_storm_of_tasks_that_kill_their_own_child_fails_each_as_a_crash_and_the_worker_survives`: passed
- `L10`: passed

Rust:

- `perennial-test-worker --exact crash_mid_body_fails_once_and_worker_stays_healthy`: passed

### Proof: timeout-and-containment

<a id="proof-timeout-and-containment"></a>

Python:

- `clients/python/tests/e2e/test_task_processes_live.py::test_a_timeout_leaves_the_healthy_sibling_children_running`: passed
- `clients/python/tests/e2e/test_task_processes_live.py::test_a_timeout_fails_the_task_without_a_retry_and_the_worker_then_completes_another_task`: passed
- `clients/python/tests/e2e/test_task_processes_live.py::test_a_timeout_kill_reaches_the_subprocesses_of_the_task`: passed
- `clients/python/tests/e2e/test_task_shared_children_live.py::test_a_timed_out_thread_task_ends_when_its_body_returns_its_neighbour_is_not_lost_and_the_next_task_runs_on_a_new_child`: passed

TypeScript:

- `clients/typescript/tests/e2e/thread_seats_live.test.ts::a timed-out thread task ends when its body returns, its neighbour keeps its value, and the next task runs in a new child`: passed

### Proof: parent-death

<a id="proof-parent-death"></a>

Python:

- `clients/python/tests/e2e/test_task_process_lifecycle_live.py::test_a_child_exits_at_once_when_its_parent_is_killed_while_the_task_runs`: passed

TypeScript:

- `clients/typescript/tests/e2e/thread_seat_isolation_live.test.ts::a child of a CLI worker ends with its parent while a seat body runs`: passed

Rust:

- `perennial-test-worker --exact the_children_of_a_worker_whose_parent_is_killed_while_a_task_runs_stop_within_the_bound`: passed

### Proof: drain-on-stop

<a id="proof-drain-on-stop"></a>

Engine (all clients):

- `perennial-core-worker --exact worker::from_manifest::loss_tests::a_durable_body_that_holds_its_thread_at_a_worker_stop_is_lost_at_the_shutdown`: passed
- `perennial-core-durable --exact durable::inline_end_rules_tests::an_inline_body_that_stops_at_a_worker_stop_runs_again_in_the_next_wake_up`: passed

Python:

- `clients/python/tests/e2e/test_task_process_lifecycle_live.py::test_sigterm_to_every_process_of_the_worker_still_lets_the_running_task_finish`: passed
- `clients/python/tests/e2e/test_task_process_lifecycle_live.py::test_a_task_still_running_at_the_drain_deadline_fails_as_a_crash_that_the_worker_records_at_once`: passed
- `clients/python/tests/e2e/test_task_process_lifecycle_live.py::test_a_task_that_holds_the_gil_past_the_claim_lease_is_not_failed_as_stale`: passed
- `clients/python/tests/e2e/scenarios/test_flt_05_rolling_restart.py::test_flt_05_a_remote_drain_and_a_sigterm_drain_lose_no_step_and_no_effect`: passed

TypeScript:

- `clients/typescript/tests/e2e/worker_drain_deadline_live.test.ts::a running task finishes after SIGTERM to every process of its worker`: passed
- `clients/typescript/tests/e2e/worker_drain_deadline_live.test.ts::a task still running at the drain deadline fails as a crash that the worker records at once`: passed
- `clients/typescript/tests/e2e/scenarios/test_flt_05_rolling_restart.test.ts::flt_05_a_remote_drain_and_a_sigterm_drain_lose_no_step_and_no_effect`: passed

Rust:

- `perennial-test-worker --exact a_running_task_finishes_after_sigterm_to_every_process_of_its_worker`: passed
- `perennial-test-worker --exact a_drain_past_its_timeout_ends_the_task_and_the_worker`: passed
- `perennial-e2e --exact flt_05_isolated`: passed

### Proof: cancel-running

<a id="proof-cancel-running"></a>

Python:

- `clients/python/tests/e2e/test_cancel_running_live.py::test_a_cancel_that_refuses_a_running_body_leaves_it_running_and_a_cancel_that_stops_it_ends_the_run_cancelled`: passed
- `clients/python/tests/e2e/test_second_set2_live.py::test_a_cancel_of_a_thread_run_that_waits_for_a_seat_ends_it_cancelled_and_its_body_never_starts`: passed
- `clients/python/tests/e2e/test_second_set2_live.py::test_the_timeout_gives_the_body_the_cause_timeout_passed_and_a_later_cancel_does_not_change_that_cause`: passed

TypeScript:

- `clients/typescript/tests/e2e/cancel_per_mode_live.test.ts::an operator cancel refuses a running body with ONLY_IF_NOT_RUNNING and stops it with STOP_IF_RUNNING [ISOLATED]`: passed
- `clients/typescript/tests/e2e/cancel_per_mode_live.test.ts::an operator cancel refuses a running body with ONLY_IF_NOT_RUNNING and stops it with STOP_IF_RUNNING [SHARED_ASYNC]`: passed
- `clients/typescript/tests/e2e/cancel_per_mode_live.test.ts::an operator cancel refuses a running body with ONLY_IF_NOT_RUNNING and stops it with STOP_IF_RUNNING [SHARED_THREAD]`: passed

Rust:

- `perennial-test-worker --exact an_isolated_async_body_sees_the_cancel`: passed
- `perennial-test-worker --exact an_isolated_blocking_body_sees_the_cancel`: passed
- `perennial-test-worker --exact a_shared_async_body_sees_the_cancel`: passed
- `perennial-test-worker --exact a_shared_thread_body_sees_the_cancel`: passed

### Proof: fencing-token

<a id="proof-fencing-token"></a>

Python:

- `clients/python/tests/e2e/test_live_worker_runtime_behaviours.py::test_live_worker_fencing_token_monotonic_and_task_timeout`: passed
- `clients/python/tests/e2e/test_cluster_live.py::test_each_execution_seat_gives_the_fencing_token_of_the_first_attempt_of_its_run`: passed
- `clients/python/tests/integration/test_ss2_bounds_tokens_and_payloads.py::test_the_fencing_token_of_each_attempt_grows_with_the_attempt_number_and_the_run_id_stays_the_same`: passed
- `clients/python/tests/e2e/scenarios/test_tsk_01_capture.py::test_tsk_01_capture_retries_back_off_and_stop_at_deadlines_with_output_and_published_values_across_attempts`: passed

TypeScript:

- `clients/typescript/tests/e2e/cluster_live.test.ts::each execution seat gives the fencing token of the first attempt of its run`: passed
- `clients/typescript/tests/integration/old_task_bodies_and_send_options.test.ts::attempt n has the number n and the fencing token n, and the run is the same in every attempt`: passed

Rust:

- `perennial-test-worker --exact test_fencing_tokens_across_execution_modes_and_retry`: passed

### Proof: fencing-token-across-reruns

<a id="proof-fencing-token-across-reruns"></a>

Engine (all clients):

- `perennial-core-model --exact core::task::fencing::tests::a_rerun_of_a_chain_outranks_every_attempt_of_every_earlier_run`: passed
- `perennial-core-model --exact core::task::fencing::tests::the_token_of_a_rerun_attempt_outranks_every_attempt_before_it_in_the_chain`: passed
- `perennial-core --exact client::operation_tests::wire_sends::a_rerun_takes_its_epoch_from_the_sequence_in_its_own_insert_and_a_send_takes_none`: passed

Python:

- `clients/python/tests/e2e/scenarios/test_tok_01_rerun_tokens.py::test_tok_01_each_rerun_outranks_every_attempt_before_it_and_the_store_refuses_their_late_writes`: passed
- `clients/python/tests/e2e/scenarios/test_tok_01_rerun_tokens.py::test_tok_01_the_late_write_of_a_frozen_attempt_is_refused_after_an_operator_rerun`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_tok_01_rerun_tokens.test.ts::tok_01_each_rerun_outranks_every_attempt_before_it_and_the_store_refuses_their_late_writes`: passed

Rust:

- `perennial-test-worker --exact the_fencing_token_of_a_rerun_is_above_every_attempt_before_it_in_the_chain`: passed

### Proof: queue-and-cluster-caps

<a id="proof-queue-and-cluster-caps"></a>

Python:

- `clients/python/tests/e2e/test_cluster_live.py::test_the_cluster_cap_holds_the_number_of_running_tasks_across_two_workers`: passed
- `clients/python/tests/e2e/test_cluster_live.py::test_a_queue_cap_holds_the_number_of_running_tasks_of_that_queue_across_two_workers`: passed

TypeScript:

- `clients/typescript/tests/e2e/cluster_live.test.ts::the cluster cap holds the number of running tasks across two workers`: passed
- `clients/typescript/tests/e2e/cluster_live.test.ts::a queue cap holds across two workers and two queues run at the same time each at its cap`: passed

Rust:

- `perennial-test-worker --exact test_cluster_cap_holds_across_two_workers`: passed

### Proof: database-outage-worker-stays

<a id="proof-database-outage-worker-stays"></a>

Python:

- `clients/python/tests/e2e/test_second_set_live.py::test_a_worker_whose_database_does_not_answer_keeps_running_logs_that_it_tries_again_and_stops_at_sigterm`: passed

TypeScript:

- `clients/typescript/tests/e2e/database_topologies_live.test.ts::a worker whose database does not answer keeps running, logs that it tries again, and stops at SIGTERM`: passed

Rust:

- `perennial-test-worker --exact a_worker_whose_database_does_not_answer_tries_again_and_stops_at_sigterm`: passed

### Proof: behind-a-transaction-pooler

<a id="proof-behind-a-transaction-pooler"></a>

Python:

- `clients/python/tests/e2e/test_second_set_live.py::test_a_worker_behind_a_transaction_pooler_with_a_direct_session_url_runs_a_task_and_a_graph_to_their_results`: passed
- `clients/python/tests/e2e/scenarios/test_transactions.py::test_txn_01_order_intake_in_the_applications_own_transaction`: passed
- `clients/python/tests/e2e/scenarios/test_sig_06_signal_at_suspend.py::test_sig_06_a_signal_that_waits_for_the_suspend_of_its_run_starts_the_next_wake_up`: passed
- `clients/python/tests/e2e/scenarios/test_dur_02_ledger.py::test_dur_02_database_steps_survive_a_worker_kill_in_the_open_transaction`: passed
- `clients/python/tests/e2e/scenarios/test_ctl_04_reviews.py::test_ctl_04_task_cancel_scopes_on_runs_that_a_durable_function_made`: passed

TypeScript:

- `clients/typescript/tests/e2e/pooler_smoke_live.test.ts::a worker behind a transaction pooler with a direct session URL runs a task and a graph to their results`: passed
- `clients/typescript/tests/e2e/scenarios/test_txn_01_order_intake.test.ts::txn_01_order_intake_in_the_applications_own_transaction`: passed

Rust:

- `perennial-test-worker --exact a_worker_behind_a_transaction_pooler_with_a_direct_session_url_runs_a_task_and_a_graph_to_their_results`: passed
- `perennial-test-worker --exact a_worker_behind_a_transaction_pooler_starts_on_server_connections_that_hold_statements_of_another_process`: passed

### Proof: end-write-losses

<a id="proof-end-write-losses"></a>

Python:

- `clients/python/tests/e2e/scenarios/test_flt_11_end_write_losses.py::test_flt_11_an_end_sent_again_beside_its_first_statement_that_still_runs_is_stored_once`: passed
- `clients/python/tests/e2e/scenarios/test_flt_11_end_write_losses.py::test_flt_11_an_end_whose_answer_is_lost_twice_is_stored_once`: passed
- `clients/python/tests/e2e/scenarios/test_flt_11_end_write_losses.py::test_flt_11_a_database_that_comes_back_around_the_self_stop_gives_one_of_the_two_ends`: passed
- `clients/python/tests/e2e/scenarios/test_flt_11_end_write_losses.py::test_flt_11_a_recovery_that_loses_the_answer_to_its_own_write_ends_the_lost_attempt_once`: passed

### Proof: two-token-reads-in-attempt

<a id="proof-two-token-reads-in-attempt"></a>

Python:

- `clients/python/tests/e2e/scenarios/test_tsk_01_capture.py::test_tsk_01_capture_retries_back_off_and_stop_at_deadlines_with_output_and_published_values_across_attempts`: passed

### Proof: graph-fanout-live

<a id="proof-graph-fanout-live"></a>

Python:

- `clients/python/tests/e2e/test_six_programs_live_worker.py::test_live_worker_graph_fanout`: passed

TypeScript:

- `clients/typescript/tests/e2e/spec_programs_live.test.ts::graph_fanout: a graph run of two good files and one corrupt file completes on the live worker`: passed

Rust:

- `standard-programs --exact a_batch_runs_on_a_live_worker`: passed

### Proof: graph-crash-recovery

<a id="proof-graph-crash-recovery"></a>

Python:

- `clients/python/tests/integration/test_flow_recovery_and_commands.py::test_a_crash_after_the_last_task_ended_still_completes_the_graph_with_its_result_and_runs_no_task_twice`: passed
- `clients/python/tests/integration/test_flow_recovery_and_commands.py::test_a_crash_after_a_task_failed_still_fails_the_graph_with_the_stored_error_and_skips_the_rest`: passed
- `clients/python/tests/integration/test_flow_recovery_and_commands.py::test_a_lost_worker_while_a_child_is_open_lets_the_child_and_the_parent_complete_after_the_recovery`: passed

### Proof: graph-cancel-paused

<a id="proof-graph-cancel-paused"></a>

Python:

- `clients/python/tests/integration/test_flow_recovery_and_commands.py::test_a_paused_graph_can_be_cancelled_and_the_task_that_was_still_waiting_is_skipped`: passed

### Proof: child-graph-failure

<a id="proof-child-graph-failure"></a>

Python:

- `clients/python/tests/integration/test_flow_child_workflows.py::test_a_failure_in_a_nested_child_fails_every_parent_and_each_step_names_its_own_child_run`: passed

### Proof: child-graph-cycle-refused

<a id="proof-child-graph-cycle-refused"></a>

Python:

- `clients/python/tests/integration/test_flow_start_and_keys.py::test_two_graphs_that_name_each_other_as_children_are_refused_at_create_as_unbounded_nesting`: passed

### Proof: keyed-start-once

<a id="proof-keyed-start-once"></a>

Python:

- `clients/python/tests/integration/test_flow_start_and_keys.py::test_a_second_keyed_start_with_the_same_input_gives_the_same_run_and_another_input_is_a_key_conflict`: passed
- `clients/python/tests/integration/test_flow_start_and_keys.py::test_concurrent_starts_under_one_key_give_one_run_and_with_two_inputs_one_wins_and_the_other_conflicts`: passed

TypeScript:

- `clients/typescript/tests/integration/concurrent_keyed_workflow_start.test.ts::concurrent keyed starts under one key give one run and with two inputs one wins and the other conflicts`: passed
- `clients/typescript/tests/e2e/scenarios/test_lim_03_keys.test.ts::lim_03_once_keys_replay_conflict_expire_and_name_the_newest_run_on_a_task_a_graph_and_a_durable`: passed

Rust:

- `perennial-test-worker --exact two_concurrent_starts_with_one_id_and_two_commands_write_one_workflow`: passed
- `perennial-e2e --exact lim_03_once_keys_replay_conflict_expire_and_name_the_newest_run_on_a_task_a_graph_and_a_durable`: passed

### Proof: durable-order-live

<a id="proof-durable-order-live"></a>

Python:

- `clients/python/tests/e2e/test_six_programs_live_worker.py::test_live_worker_durable_order_and_operator_repair`: passed
- `clients/python/tests/integration/test_spec_programs_test_runtime.py::test_program_3_durable_order_on_test_runtime`: passed

TypeScript:

- `clients/typescript/tests/e2e/spec_programs_live.test.ts::durable_order: the live worker takes the order to the payment wait, takes the signal and replies`: passed
- `clients/typescript/tests/e2e/spec_programs_live.test.ts::operator_repair: the program's unblockRun and moveRunToVersion repair quarantined runs of a live worker`: passed

### Proof: invoice-lifecycle-live

<a id="proof-invoice-lifecycle-live"></a>

Python:

- `clients/python/tests/e2e/test_six_programs_live_worker.py::test_live_worker_acme_billing_invoice_lifecycle`: passed

TypeScript:

- `clients/typescript/tests/e2e/spec_programs_live.test.ts::acme-billing: invoice_lifecycle takes a finance approval with a reply and cancels in its charge-notice sleep`: passed

### Proof: replay-is-deterministic

<a id="proof-replay-is-deterministic"></a>

Python:

- `clients/python/tests/integration/test_client_behaviours_integration.py::test_durable_replay_determinism_and_ops_replay_test`: passed
- `clients/python/tests/integration/test_client_behaviours_integration.py::test_durable_refused_new_segment_gives_the_same_refusal_on_replay`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_ver_01_loans.test.ts::ver_01_a_patch_keeps_old_runs_on_the_old_path_and_new_runs_on_the_new_one`: passed
- `clients/typescript/tests/integration/durable_and_graph.test.ts::durable function: newSegment, patchApplies, now/newId/record, EndRequest + app.requestEnd, declared workflow error`: passed

Rust:

- `perennial-e2e --exact ver_01_isolated`: passed

### Proof: parallel-steps

<a id="proof-parallel-steps"></a>

Python:

- `clients/python/tests/integration/test_client_behaviours_integration.py::test_durable_inline_step_parallel_wait_all_and_stop_steps`: passed

TypeScript:

- `clients/typescript/tests/integration/durable_and_graph.test.ts::durable function: runStep (ok, declared error, retry, system failure), startStep, waitAll, stopSteps`: passed

### Proof: signals

<a id="proof-signals"></a>

Python:

- `clients/python/tests/integration/test_client_behaviours_integration.py::test_durable_signal_reply_dedup_conflict`: passed
- `clients/python/tests/integration/test_client_behaviours_integration.py::test_durable_signal_buffer_full_refusal`: passed
- `clients/python/tests/integration/test_client_behaviours_integration.py::test_durable_second_reply_to_one_signal_is_a_defect_that_quarantines_the_run`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_sig_01_tickets.test.ts::sig_01_tickets_take_buffered_matched_deduplicated_and_offline_replies_in_order`: passed
- `clients/typescript/tests/e2e/scenarios/test_sig_03_approvals.test.ts::sig_03_signal_wait_nodes_take_buffered_signals_by_match_key_and_time_out`: passed

Rust:

- `perennial-e2e --exact sig_01_tickets_take_buffered_matched_deduplicated_and_offline_replies_in_order_isolated`: passed
- `perennial-e2e --exact sig_03_signal_wait_nodes_take_buffered_signals_by_match_key_and_time_out_isolated`: passed

### Proof: signal-at-a-suspend

<a id="proof-signal-at-a-suspend"></a>

Engine (all clients):

- `perennial-core --exact sql_tests::v57::races::suspend::a_signal_that_waits_for_a_held_durable_suspend_re_arms_the_wake_up_and_is_taken_once`: passed
- `perennial-core --exact sql_tests::v57::races::suspend::a_durable_suspend_that_waits_for_a_held_signal_is_released_and_the_signal_is_taken_once`: passed
- `perennial-core --exact sql_tests::v57::races::suspend::a_signal_and_a_durable_suspend_that_run_at_once_lose_no_signal_in_two_hundred_rounds`: passed

Python:

- `clients/python/tests/e2e/scenarios/test_sig_06_signal_at_suspend.py::test_sig_06_a_signal_that_waits_for_the_suspend_of_its_run_starts_the_next_wake_up`: passed
- `clients/python/tests/e2e/scenarios/test_sig_06_signal_at_suspend.py::test_sig_06_a_signal_that_commits_while_the_suspend_of_its_run_waits_starts_the_next_wake_up`: passed

### Proof: timer-fires-once-and-not-early

<a id="proof-timer-fires-once-and-not-early"></a>

Engine (all clients):

- `perennial-core-durable --exact durable::exactly_once_tests::a_sleep_whose_due_wake_up_runs_twice_completes_once`: passed
- `perennial-core-durable --exact durable::exactly_once_tests::a_graph_sleep_node_completes_once_when_its_due_wake_up_runs_twice`: passed
- `perennial-core-worker --exact worker::from_manifest::timer_tests::a_sleep_ends_at_its_time_on_a_worker_with_nothing_else_to_do`: passed
- `perennial-core-worker --exact worker::from_manifest::timer_tests::a_sleep_that_came_due_while_no_worker_ran_fires_once_when_a_worker_starts`: passed

Python:

- `clients/python/tests/e2e/scenarios/test_sig_03_approvals.py::test_sig_03_a_sleep_node_that_fired_in_a_lost_wake_up_does_not_fire_again`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_sig_03_approvals.test.ts::sig_03_a_sleep_node_that_fired_in_a_lost_wake_up_does_not_fire_again`: passed

Rust:

- `perennial-e2e --exact sig_03_a_sleep_node_that_fired_in_a_lost_wake_up_does_not_fire_again`: passed

### Proof: segments

<a id="proof-segments"></a>

Python:

- `clients/python/tests/integration/test_client_behaviours_integration.py::test_durable_new_segment_and_segment_steps_left`: passed

TypeScript:

- `clients/typescript/tests/integration/durable_and_graph.test.ts::durable function: newSegment, patchApplies, now/newId/record, EndRequest + app.requestEnd, declared workflow error`: passed

### Proof: end-request-and-operator-commands

<a id="proof-end-request-and-operator-commands"></a>

Python:

- `clients/python/tests/integration/test_client_behaviours_integration.py::test_durable_request_end_arrival_and_end_run_cancelled`: passed
- `clients/python/tests/integration/test_client_behaviours_integration.py::test_durable_lifecycle_commands`: passed

TypeScript:

- `clients/typescript/tests/integration/durable_and_graph.test.ts::durable function: newSegment, patchApplies, now/newId/record, EndRequest + app.requestEnd, declared workflow error`: passed
- `clients/typescript/tests/integration/caller_tx_and_subsurfaces.test.ts::Ops (databaseTime, listRuns with all RunFilters, health, registeredWorkflow, checkLive, replayTest, webUi), Attempt (output.write + app.send), reads & commands`: passed

### Proof: run-limit-wait-cycle-refused

<a id="proof-run-limit-wait-cycle-refused"></a>

Python:

- `clients/python/tests/integration/test_wait_edges_create.py::test_create_refuses_two_limited_durable_functions_that_run_each_other_with_run_limit_wait_cycle`: passed

TypeScript:

- `clients/typescript/tests/integration/wait_edges.test.ts::refuses two limited durable functions that run each other with RUN_LIMIT_WAIT_CYCLE`: passed

Rust:

- `perennial-engine --exact wait_edges_e2e::create_refuses_two_limited_durable_functions_that_run_each_other_with_run_limit_wait_cycle`: passed

### Proof: database-step-atomic

<a id="proof-database-step-atomic"></a>

Python:

- `clients/python/tests/e2e/test_live_worker_runtime_behaviours.py::test_live_worker_database_step_task_in_durable_workflow`: passed
- `clients/python/tests/integration/test_client_behaviours_integration.py::test_database_step_send_batch_in_caller_transaction`: passed
- `clients/python/tests/integration/test_test_runtime_and_caller_tx.py::test_database_step_caller_tx_and_context_named_wire`: passed

TypeScript:

- `clients/typescript/tests/integration/caller_tx_and_subsurfaces.test.ts::DatabaseStepTask: atomic app SQL + step record + tx.now.send commit, and savepoint rollback on declared error`: passed

### Proof: replay-sends-no-step-again

<a id="proof-replay-sends-no-step-again"></a>

Python:

- `clients/python/tests/e2e/scenarios/test_ctl_06_fleet.py::test_ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill`: passed
- `clients/python/tests/e2e/scenarios/test_faults.py::test_flt_07_the_engine_dies_at_each_commit_point_and_the_batch_ends_the_same`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_ctl_06_fleet.test.ts::ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill`: passed

Rust:

- `perennial-e2e --exact ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill_isolated`: passed

### Proof: journal-mismatch

<a id="proof-journal-mismatch"></a>

Python:

- `clients/python/tests/e2e/scenarios/test_ver_02_claims.py::test_ver_02_a_reorder_quarantines_the_runs_past_it_and_a_fixed_build_and_an_unblock_restore_them`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_ver_02_claims.test.ts::ver_02_a_reorder_quarantines_the_runs_past_it_and_a_fixed_build_and_an_unblock_restores_them`: passed

Rust:

- `perennial-e2e --exact ver_02_isolated`: passed

### Proof: versions-and-move-to-version

<a id="proof-versions-and-move-to-version"></a>

Python:

- `clients/python/tests/e2e/scenarios/test_ver_03_pricing.py::test_ver_03_workers_serve_the_versions_they_register_a_move_replays_first_and_a_child_takes_the_newest_version`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_ver_03_pricing.test.ts::ver_03_workers_serve_the_versions_they_register_a_move_replays_first_and_a_child_takes_the_newest_version`: passed

Rust:

- `perennial-e2e --exact ver_03_workers_serve_the_versions_they_register_a_move_replays_first_and_a_child_takes_the_newest_version`: passed

### Proof: patches-across-a-deploy

<a id="proof-patches-across-a-deploy"></a>

Python:

- `clients/python/tests/e2e/scenarios/test_ver_01_loans.py::test_ver_01_a_patch_keeps_old_runs_on_the_old_path_and_new_runs_on_the_new_one`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_ver_01_loans.test.ts::ver_01_a_patch_keeps_old_runs_on_the_old_path_and_new_runs_on_the_new_one`: passed

Rust:

- `perennial-e2e --exact ver_01_isolated`: passed

### Proof: worker-kill-during-a-turn

<a id="proof-worker-kill-during-a-turn"></a>

Python:

- `clients/python/tests/e2e/scenarios/test_ctl_06_fleet.py::test_ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill`: passed
- `clients/python/tests/e2e/scenarios/test_flt_06_poison_wake_up.py::test_flt_06_a_wake_up_that_kills_its_child_is_quarantined_at_the_crash_limit_and_spares_its_neighbour`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_ctl_06_fleet.test.ts::ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill`: passed
- `clients/typescript/tests/e2e/scenarios/test_flt_06_poison_wake_up.test.ts::flt_06_a_wake_up_that_kills_its_child_is_quarantined_at_the_crash_limit_and_spares_its_neighbour`: passed

Rust:

- `perennial-e2e --exact ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill_isolated`: passed
- `perennial-e2e --exact flt_06_isolated`: passed

### Proof: steps-survive-a-worker-loss

<a id="proof-steps-survive-a-worker-loss"></a>

Python:

- `clients/python/tests/e2e/scenarios/test_dur_02_ledger.py::test_dur_02_inline_steps_follow_their_retry_policies_through_two_worker_kills`: passed
- `clients/python/tests/e2e/scenarios/test_dur_02_ledger.py::test_dur_02_database_steps_survive_a_worker_kill_in_the_open_transaction`: passed
- `clients/python/tests/e2e/scenarios/test_ctl_06_fleet.py::test_ctl_06_bug_the_worker_dies_while_the_checkpoint_is_an_inline_step`: passed
- `clients/python/tests/e2e/scenarios/test_flt_04_frozen_worker.py::test_flt_04_frozen_wake_up_inside_inline_step_is_replaced_and_late_writes_are_fenced`: passed
- `clients/python/tests/e2e/scenarios/test_flt_04_frozen_worker.py::test_flt_04_frozen_worker_holding_database_step_transaction_recovers_after_server_ends_its_session`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_dur_02_ledger.test.ts::dur_02_inline_steps_follow_their_retry_policies_through_two_worker_kills`: passed
- `clients/typescript/tests/e2e/scenarios/test_dur_02_ledger.test.ts::dur_02_database_steps_survive_a_worker_kill_in_the_open_transaction`: passed
- `clients/typescript/tests/e2e/scenarios/test_ctl_06_fleet.test.ts::ctl_06_bug_the_worker_dies_while_the_checkpoint_is_an_inline_step`: passed
- `clients/typescript/tests/e2e/scenarios/test_flt_04_frozen_worker.test.ts::flt_04_frozen_wake_up_inside_inline_step_is_replaced_and_late_writes_are_fenced`: passed
- `clients/typescript/tests/e2e/scenarios/test_flt_04_frozen_worker.test.ts::flt_04_frozen_worker_holding_database_step_transaction_recovers_after_server_ends_its_session`: passed

Rust:

- `perennial-e2e --exact dur_02_ledger_posting_through_inline_and_database_steps_survives_three_kills_isolated`: passed
- `perennial-e2e --exact ctl_06_the_worker_dies_while_the_checkpoint_is_an_inline_step_isolated`: passed
- `perennial-e2e --exact flt_04_frozen_wake_up_inside_inline_step_is_replaced_and_late_writes_are_fenced`: passed
- `perennial-e2e --exact flt_04_frozen_worker_holding_database_step_transaction_recovers_after_server_ends_its_session`: passed

### Proof: step-connection-lost

<a id="proof-step-connection-lost"></a>

Engine (all clients):

- `perennial-core-worker --exact worker::durable_tests::step_attempt::an_inline_begin_that_lost_its_connection_is_sent_again_and_its_body_runs_once`: passed
- `perennial-core --exact sql_tests::v57::races::inline_begin::an_inline_attempt_whose_begin_lost_its_reply_runs_once_when_a_command_comes_before_the_next_try`: passed
- `perennial-core-worker --exact worker::durable_tests::step_attempt::an_inline_end_that_lost_its_connection_is_written_again_and_recorded_once`: passed
- `perennial-core-worker --exact worker::durable_tests::database_step_fault::a_lost_commit_reply_keeps_the_committed_step_outcome_and_the_next_wake_up_does_not_run_the_body`: passed
- `perennial-core-worker --exact worker::durable_tests::database_step_fault::a_database_step_whose_connection_is_cut_in_its_body_commits_nothing_and_runs_again_in_the_next_wake_up`: passed

Python:

- `clients/python/tests/e2e/scenarios/test_mod_07_silent_end_write.py::test_mod_07_an_end_write_on_a_dead_connection_blames_nobody_and_the_step_runs_again`: passed
- `clients/python/tests/e2e/scenarios/test_dur_02_ledger.py::test_dur_02_a_database_step_whose_connection_breaks_runs_again_in_the_next_wake_up_of_the_same_worker`: passed
- `clients/python/tests/e2e/scenarios/test_dur_02_ledger.py::test_dur_02_a_connection_that_breaks_while_a_step_end_is_written_costs_only_that_wake_up`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_dur_02_ledger.test.ts::dur_02_a_database_step_whose_connection_breaks_runs_again_in_the_next_wake_up_of_the_same_worker`: passed
- `clients/typescript/tests/e2e/scenarios/test_dur_02_ledger.test.ts::dur_02_a_connection_that_breaks_while_a_step_end_is_written_costs_only_that_wake_up`: passed

Rust:

- `perennial-e2e --exact dur_02_a_database_step_whose_connection_breaks_runs_again_in_the_next_wake_up_of_the_same_worker_isolated`: passed
- `perennial-e2e --exact dur_02_a_connection_that_breaks_while_a_step_end_is_written_costs_only_that_wake_up_one_lost`: passed
- `perennial-e2e --exact dur_02_a_connection_that_breaks_while_a_step_end_is_written_costs_only_that_wake_up_as_many_as_the_crash_limit`: passed

### Proof: signal-wait-survives-a-crash

<a id="proof-signal-wait-survives-a-crash"></a>

Engine (all clients):

- `perennial-core-worker --exact worker::from_manifest::lingering_wait_tests::a_crash_during_a_lingering_signal_wait_loses_no_signal`: passed

Python:

- `clients/python/tests/e2e/scenarios/test_flt_10_fleet_churn.py::test_flt_10_a_four_worker_fleet_loses_three_workers_while_ten_runs_fan_out_two_hundred_steps`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_flt_10_fleet_churn.test.ts::flt_10_a_four_worker_fleet_loses_three_workers_while_ten_runs_fan_out_two_hundred_steps`: passed

Rust:

- `perennial-e2e --exact flt_10_a_four_worker_fleet_loses_three_workers_while_ten_runs_fan_out_two_hundred_steps`: passed

### Proof: child-start-once

<a id="proof-child-start-once"></a>

Engine (all clients):

- `perennial-core-worker --exact worker::reply_fault_tests::a_child_start_whose_commit_reply_is_lost_finds_the_same_minted_child_on_its_repeat`: passed

### Proof: send-and-rerun-in-caller-transaction

<a id="proof-send-and-rerun-in-caller-transaction"></a>

Python:

- `clients/python/tests/integration/test_caller_transaction_behaviours.py::test_a_committed_rerun_is_a_new_task_that_names_its_source_and_a_rolled_back_rerun_writes_nothing`: passed
- `clients/python/tests/integration/test_caller_transaction_behaviours.py::test_a_send_and_a_rerun_after_a_failed_statement_are_refused_as_an_aborted_transaction_and_write_nothing`: passed
- `clients/python/tests/integration/test_client_behaviours_integration.py::test_blocking_caller_transaction_commit_and_rollback`: passed

TypeScript:

- `clients/typescript/tests/e2e/caller_transactions_live.test.ts::send, unkeyed, on the perennial form: a commit runs once, a rollback never exists`: passed
- `clients/typescript/tests/e2e/caller_transactions_live.test.ts::rerun of a failed task run, unkeyed, on the perennial form: a commit makes one new run, a rollback none`: passed

Rust:

- `perennial-engine --exact caller_transaction_e2e::a_send_on_an_aborted_caller_transaction_is_refused_with_its_own_cause`: passed
- `perennial-engine --exact caller_transaction_e2e::a_send_on_a_healthy_caller_transaction_commits_with_the_caller`: passed

### Proof: outbox-relay

<a id="proof-outbox-relay"></a>

Engine (all clients):

- `perennial-core-store --exact broker::outbox::tests::a_held_call_whose_commit_a_failover_lost_reads_not_committed`: passed
- `perennial-core-worker --exact worker::relay::relay_lock_tests::a_relay_skips_a_held_relay_lock_without_waiting_and_a_crashed_holder_releases_it`: passed

Python:

- `clients/python/tests/e2e/scenarios/test_transactions.py::test_txn_02_storefront_on_its_own_database`: passed
- `clients/python/tests/e2e/scenarios/test_ctl_payouts.py::test_ctl_03_durable_parents_with_every_kind_of_child_failed_by_the_operator_or_ended_by_the_deadline`: passed
- `clients/python/tests/e2e/test_caller_transactions_live.py::test_install_outbox_on_a_fresh_app_database_is_idempotent_and_refuses_an_old_table`: passed
- `clients/python/tests/e2e/test_caller_transactions_live.py::test_a_held_signal_or_start_is_applied_at_the_relay_notice_that_its_commit_sends`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_txn_02_storefront.test.ts::txn_02_storefront_on_its_own_database`: passed
- `clients/typescript/tests/e2e/scenarios/test_ctl_02_03_payouts.test.ts::ctl_03_durable_parents_with_every_kind_of_child_failed_by_the_operator_or_ended_by_the_deadline`: passed

Rust:

- `perennial-e2e --exact txn_02_storefront_on_its_own_database`: passed
- `perennial-e2e --exact ctl_03_durable_parents_with_every_kind_of_child_failed_by_the_operator_or_ended_by_the_deadline_isolated`: passed

### Proof: unkeyed-send-in-transaction

<a id="proof-unkeyed-send-in-transaction"></a>

Python:

- `clients/python/tests/e2e/test_caller_transactions_live.py::test_start_in_a_caller_transaction`: passed
- `clients/python/tests/e2e/scenarios/test_transactions.py::test_txn_01_order_intake_in_the_applications_own_transaction`: passed
- `clients/python/tests/e2e/scenarios/test_transactions.py::test_txn_02_storefront_on_its_own_database`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_txn_01_order_intake.test.ts::txn_01_order_intake_in_the_applications_own_transaction`: passed

Rust:

- `perennial-test-worker --exact a_start_and_a_start_batch_in_a_transaction_run_after_its_commit_and_never_after_a_rollback`: passed

### Proof: keyed-send-start-signal-in-transaction

<a id="proof-keyed-send-start-signal-in-transaction"></a>

Python:

- `clients/python/tests/e2e/scenarios/test_transactions.py::test_txn_01_order_intake_in_the_applications_own_transaction`: passed
- `clients/python/tests/e2e/test_caller_transactions_live.py::test_a_keyed_send_in_two_transactions_runs_once`: passed
- `clients/python/tests/e2e/test_caller_transactions_live.py::test_start_in_a_caller_transaction`: passed
- `clients/python/tests/e2e/test_caller_transactions_live.py::test_signal_in_a_caller_transaction`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_txn_01_order_intake.test.ts::txn_01_order_intake_in_the_applications_own_transaction`: passed

### Proof: schedule-fires-survive-restart

<a id="proof-schedule-fires-survive-restart"></a>

Engine (all clients):

- `perennial-core-worker --exact worker::store_tests::task_contract::scheduler_tick_with_no_free_db_connection_fails_cleanly_and_writes_nothing`: passed

Python:

- `clients/python/tests/e2e/test_flow_live.py::test_a_scheduler_that_starts_again_keeps_the_fires_it_made_and_fires_on_with_later_times`: passed
- `clients/python/tests/e2e/test_flow_live.py::test_a_paused_schedule_makes_no_run_while_a_running_schedule_of_the_same_scheduler_does`: passed
- `clients/python/tests/e2e/scenarios/test_sch_02_fire_atomicity_and_clock.py::test_sch_02_a_worker_killed_mid_fire_leaves_no_partial_fire_write`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_sch_02_operations.test.ts::sch_02_two_schedulers_pause_resume_fire_by_hand_and_a_data_schedule_through_its_life`: passed
- `clients/typescript/tests/e2e/scenarios/test_sch_02_fire_atomicity_and_clock.test.ts::sch_02_a_worker_killed_mid_fire_leaves_no_partial_fire_write`: passed

Rust:

- `perennial-e2e --exact sch_02_two_schedulers_pause_resume_fire_by_hand_and_a_data_schedule_through_its_life`: passed
- `perennial-e2e --exact sch_02_a_worker_killed_mid_fire_leaves_no_partial_fire_write`: passed

### Proof: key-replay-window

<a id="proof-key-replay-window"></a>

Python:

- `clients/python/tests/integration/test_execution_class_and_key_storage.py::test_a_key_replays_inside_its_keep_after_the_run_ended_and_a_keep_of_zero_frees_the_key_at_the_end`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_lim_03_keys.test.ts::lim_03_once_keys_replay_conflict_expire_and_name_the_newest_run_on_a_task_a_graph_and_a_durable`: passed

Rust:

- `perennial-e2e --exact lim_03_once_keys_replay_conflict_expire_and_name_the_newest_run_on_a_task_a_graph_and_a_durable`: passed

### Proof: key-conflict-writes-nothing

<a id="proof-key-conflict-writes-nothing"></a>

Python:

- `clients/python/tests/integration/test_caller_transaction_behaviours.py::test_a_second_send_under_one_key_with_another_input_is_a_key_conflict_that_names_the_first_run_and_writes_nothing`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_lim_03_keys.test.ts::lim_03_once_keys_replay_conflict_expire_and_name_the_newest_run_on_a_task_a_graph_and_a_durable`: passed

Rust:

- `perennial-e2e --exact lim_03_once_keys_replay_conflict_expire_and_name_the_newest_run_on_a_task_a_graph_and_a_durable`: passed

### Proof: schema-admission

<a id="proof-schema-admission"></a>

Python:

- `clients/python/tests/integration/test_install_and_admission.py::test_a_send_to_an_installed_database_that_is_in_another_state_is_refused_with_its_deploy_code_and_writes_nothing`: passed
- `clients/python/tests/integration/test_install_and_admission.py::test_a_later_migration_that_stays_compatible_with_this_build_admits_the_database_and_keeps_the_bookkeeping`: passed

### Proof: send-with-a-lost-reply

<a id="proof-send-with-a-lost-reply"></a>

Python:

- `clients/python/tests/e2e/scenarios/test_flt_08_lost_replies.py::test_flt_08_a_reply_lost_once_is_repaired_in_the_call_and_each_call_makes_one_run`: passed
- `clients/python/tests/e2e/scenarios/test_flt_08_lost_replies.py::test_flt_08_a_lost_reply_after_the_commit_gives_the_maybe_outcome_and_the_repair_keeps_the_run`: passed
- `L9`: passed

TypeScript:

- `clients/typescript/tests/e2e/scenarios/test_flt_08_lost_replies.test.ts::flt_08_a_reply_lost_once_is_repaired_in_the_call_and_each_call_makes_one_run`: passed
- `clients/typescript/tests/e2e/scenarios/test_flt_08_lost_replies.test.ts::flt_08_a_lost_reply_after_the_commit_gives_the_maybe_outcome_and_the_repair_keeps_the_run`: passed

Rust:

- `perennial-e2e --exact flt_08_a_reply_lost_once_is_repaired_in_the_call_and_each_call_makes_one_run`: passed
- `perennial-e2e --exact flt_08_a_lost_reply_after_the_commit_gives_the_maybe_outcome_and_the_repair_keeps_the_run`: passed

### Proof: send-to-a-full-disk

<a id="proof-send-to-a-full-disk"></a>

Python:

- `L13-data-disk`: passed

### Proof: configuration-refused-at-create

<a id="proof-configuration-refused-at-create"></a>

Python:

- `clients/python/tests/unit/test_pu_config_checks.py`: passed
- `clients/python/tests/unit/test_pu_definition_checks.py`: passed
- `clients/python/tests/integration/test_ss2_bounds_tokens_and_payloads.py`: passed

### Proof: inline-step-lost

<a id="proof-inline-step-lost"></a>

Engine (all clients):

- `perennial-core-worker --exact worker::from_manifest::loss_tests::an_inline_step_whose_child_dies_is_recorded_lost_by_the_next_wake_up_with_the_code_of_the_loss`: passed
- `perennial-core-worker --exact worker::from_manifest::loss_tests::an_inline_step_lost_with_a_code_its_policy_does_not_name_ends_with_that_code_and_runs_once`: passed
- `perennial-core-worker --exact worker::from_manifest::loss_tests::an_inline_step_that_holds_its_thread_at_a_worker_stop_is_lost_at_the_shutdown`: passed
- `perennial-core-worker --exact worker::from_manifest::loss_tests::an_inline_step_that_holds_its_thread_on_a_shared_child_is_lost_at_the_shutdown`: passed

### Proof: late-write-refused

<a id="proof-late-write-refused"></a>

Engine (all clients):

- `perennial-core-durable --exact durable::store_call_tests::end_kind::ended_by_worker_ends_a_begun_attempt_and_refuses_a_stale_claim_generation`: passed
- `perennial-core-store --exact broker::task_contract_tests::a_publish_with_the_fence_of_a_lost_claim_is_refused_and_writes_nothing`: passed
- `perennial-core --exact sql_tests::v57::races::late_calls::a_call_of_an_attempt_that_a_retry_replaced_writes_nothing`: passed
- `perennial-core --exact sql_tests::v57::races::late_calls::a_call_of_an_attempt_that_a_drain_gave_back_writes_nothing`: passed
- `perennial-core-durable --exact durable::claim_fence_tests::an_inline_step_whose_wake_up_lost_its_claim_stops_at_its_next_check_and_writes_nothing`: passed
- `perennial-core-durable --exact durable::claim_fence_tests::a_database_step_of_a_wake_up_that_lost_its_claim_rolls_back_its_sql_and_its_step`: passed
- `perennial-core-durable --exact durable::return_settle_tests::a_return_whose_wake_up_lost_its_claim_writes_no_ending`: passed
- `perennial-core --exact sql_tests::v57::races::explore::pairs::end_reap::a_task_end_batch_and_the_reap_of_its_dead_worker_end_each_task_run_once`: passed

### Proof: retention-counts-seen-time

<a id="proof-retention-counts-seen-time"></a>

Engine (all clients):

- `perennial-core-store --exact history::retention_clock::tests::a_server_clock_that_steps_ahead_drops_and_purges_nothing_early`: passed
- `perennial-core-store --exact history::retention_clock::tests::a_stop_of_all_workers_keeps_the_records_longer_by_its_length`: passed
- `perennial-core-store --exact history::retention_clock::tests::records_go_after_their_retention_when_no_worker_stopped`: passed
- `perennial-core-store --exact history::retention_clock::tests::a_clock_that_is_set_back_opens_no_gap_and_deletes_nothing`: passed
- `perennial-core-store --exact history::retention_clock::tests::a_pause_of_an_hour_counts_and_a_longer_one_does_not`: passed
- `perennial-core-store --exact history::retention_clock::tests::two_passes_at_the_same_moment_record_one_gap`: passed

### Proof: worker-stops-before-takeover

<a id="proof-worker-stops-before-takeover"></a>

Engine (all clients):

- `perennial-core-worker --exact worker::liveness::tests::watchdog_self_stops_when_beats_blocked_while_main_pool_remains_healthy`: passed
- `perennial-core-worker --exact worker::from_manifest::death_span_tests::the_attempt_of_a_dead_worker_ends_within_the_death_span_and_a_few_beat_intervals`: passed
- `perennial-core-worker --exact worker::from_manifest::death_span_tests::a_worker_that_keeps_beating_is_not_declared_dead_at_the_short_wake_interval`: passed

Python:

- `L21`: passed
- `L25-past-bound`: passed
- `L49-past-span`: passed

<!-- evidence end -->

## Proven by Core Tests

These rows are about the engine, so they hold for all clients. Each test runs the engine on a real PostgreSQL server. The tests of `inline-step-lost` also run a real worker with its child processes. The row `worker-stops-before-takeover` also has rows of the [fault harness](#proven-by-the-fault-harness), which run whole workers in containers.

<!-- evidence: claims Engine -->

| Id | Promise ids | Guarantee | Precondition | Proof | Not covered by the proof |
| -- | -- | --------- | ------------ | ----- | ------------------------ |
| <a id="guarantee-inline-step-lost"></a>`inline-step-lost` | `D07p`, `D11p` | When the child process of an inline step dies while the step runs, the next turn of the function records the attempt as lost: with the code of the loss, the worker, the claim and begin times, and the signal that ended the process. The step runs again only when its retry policy names that code. Without such a policy it ends with the code after one attempt, and the function reads the failure. A step that still runs at the drain deadline of a stopping worker is recorded in the same way, as `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`. | A worker that serves the function runs its next turn. | Engine (all clients): partly proven, 4 tests. [Index](#proof-inline-step-lost) | A kill of the whole worker while an inline step runs: see `steps-survive-a-worker-loss`. A lost connection: see `step-connection-lost`. |
| <a id="guarantee-late-write-refused"></a>`late-write-refused` | `E1`, `C20` | A write to the Perennial tables with a claim that is no longer held changes nothing. This holds for the end of a task, a published value, a send from the body, the end of an inline step, a database step with its SQL, and the return of a durable function. When a worker ends two tasks while recovery ends the work of that worker, each task ends once or is retried once, in every order of their statements with at most two preemptions. | None. | Engine (all clients): partly proven, 8 tests. [Index](#proof-late-write-refused) | A chunk of live output. A write to another system: use the [fencing token](/perennial/concepts/fencing-token/). |
| <a id="guarantee-retention-counts-seen-time"></a>`retention-counts-seen-time` | `H1` | A step of the database clock deletes no ended task run before its retention has passed. Retention counts only the time that a worker saw go by: more than one hour between two passes of the workers does not count, whether the clock stepped ahead or no worker ran. The records live longer by that time, and then they go. A clock that is set back deletes nothing early. | Each step ahead is longer than one hour. A shorter step counts as time, so a record can go earlier by its length. The clock does not go back and then ahead again between two passes of the workers. No pass sees such a step, so a run that ends during it can be deleted early. | Engine (all clients): partly proven, 6 tests. [Index](#proof-retention-counts-seen-time) | A step of the clock of a real server, and a real stop of the workers: the tests move the clock that the functions of Perennial read. The runs of a workflow, and the event feed. |
| <a id="guarantee-worker-stops-before-takeover"></a>`worker-stops-before-takeover` | `L1`, `L5`, `L17` | A worker that cannot confirm its heartbeat stops itself before recovery gives its attempts to another worker. Recovery declares a worker dead only after the [death span](/perennial/workers/heartbeats-recovery/#the-reaper), which is longer than `self_stop_after`. A worker that keeps beating is not declared dead. When the worker held returned results, they were lost and the attempts ended by recovery. | The process of the worker runs. A process that is frozen as a whole, for example by a paused virtual machine, cannot stop itself. When it runs again, its late writes are refused: see `late-write-refused`. | Engine (all clients): partly proven, 3 tests. Python: partly proven, 3 tests. [Index](#proof-worker-stops-before-takeover) | A body that still runs when its worker stops: in the three fault rows the bodies had returned and the worker held their results. |

<!-- evidence end -->

## Proven by the Fault Harness

A row of the harness puts a fault into real processes, shows that the fault happened, and then checks the result. [What Ran for This Page](#what-ran-for-this-page) names the run and the commit.

- The rows run Python workers, except where a line names another client.
- A row counts only with the profile `default-bounds` of the harness. It uses the default times of a worker: `beat_interval` 30 s, `self_stop_after` 120 s and `liveness_margin` 30 s.
- `AMBER` means that the row holds with a limit that the documentation states. A worker that is killed during an end write loses the result, and the attempt ends as lost with its worker.
- The numbers in a line belong to the test. They are no bounds for other settings.

### A Loss of the Database During an End Write

<!-- evidence: faults A Loss of the Database During an End Write -->

| Fault | What happened | Rows |
| ----- | ------------- | ---- |
| The database refuses connections, does not answer, or is paused for 30 s after the body of an isolated task returned | The worker kept the result and stored it once. The task had one attempt | `L1-refuse`, `L1-blackhole`, `L1-pause` |
| The database refuses connections for 5 s after the body of a shared async task or a shared thread task returned, and after 64 bodies returned together | The same | `L1-modes` |
| The connection is reset after the write, before the reply | Each result was stored once, in each execution mode, and in a batch of 64 tasks | `L36` |
| `SIGTERM` 1 s into an outage of 15 s, with 4 results held | The worker stayed until the database answered, stored the 4 results once, and exited with code 0 | `L20` |
| The outage is longer than the bounds of the worker | See [worker-stops-before-takeover](#guarantee-worker-stops-before-takeover) | `L21`, `L25-past-bound`, `L49-past-span` |
| The worker is killed during the end write | The attempt ended with `ATTEMPT_LOST_WITH_WORKER`. With a retry on that code, a second attempt completed | `L2` (`AMBER`) |
| The PostgreSQL server is killed inside the end write of two tasks, and starts again on the same data | The worker stored each of the two results once, with one attempt | `L52-server-kill` |

<!-- evidence end -->

### Replication and Failover

<!-- evidence: faults Replication and Failover -->

| Fault | What happened | Rows |
| ----- | ------------- | ---- |
| The primary is killed and its synchronous standby is promoted | A send, a keyed send, a task end and a step of a graph were kept, each committed less than 0.05 s before the kill. With synchronous replication off, the same four were lost | `L24-no-loss`, `L25-no-loss` |
| The same, with an outage of 48 s | The worker did not restart, and took its work up again after the failover | `L24-regain` |
| The same under load, through PgBouncer, with an outage of 80 s | 4 workers held 64 results and stored each one once | `L49-count-fill` |
| The primary is paused, and its standby is promoted | A call on the paused primary ended within its time limit and a margin, with a refusal or an unknown outcome. It did not hang. The results that the worker held were stored | `L26` |
| The synchronous standby stops | A send ended at its time limit with an outcome that permits the repeat. It did not answer "sent". The wait of its commit went on, because Perennial does not cancel it | `L27-standby-lost`, `B1` |
| The synchronous standby stops while two tasks end, and comes back | No end was visible on the primary while the standby was away. Then the worker stored each result once | `L27-task-end` |
| The synchronous standby stops while a task ends and a program waits for the result. Then the primary is killed and the standby is promoted | In 60 s the program got no result, because no standby had it. After the failover the worker stored the result once | `B21` |
| The same, but an operator cancels the wait of the commit with `pg_cancel_backend` | The program got the result, and the failover took it back. Do not cancel a session that waits for the standby | `B21-control` |
| The replication to an **asynchronous** standby is cut, and then the standby is promoted | What the standby had was kept. What it had not received was lost: sends, starts, a cancel and a task end. A keyed call that was repeated made a new run | `L46` |
| PostgreSQL restarts while 8 graphs run | All 8 graphs completed with the right results | `L4` |
| The primary is killed after 6 accepted signals to waiting durable runs, and its standby is promoted | With synchronous replication each run took its signal once. With asynchronous replication, cut before the signals, all 6 were lost | `L50-signals`, `L50-signals-async` |
| The standby is promoted while the old primary lives and takes writes | The old primary acknowledged no task end. Its worker stopped itself, and each of the two runs ended once on the new primary | `L51-two-primaries` |

<!-- evidence end -->

**A wait for the synchronous standby that ends early is a limit.** With synchronous replication, a commit waits until the standby has it. When this wait is cancelled, PostgreSQL leaves the commit applied on the primary only, and other sessions can read it. A failover to that standby then loses the commit. Perennial never cancels it: at its time limit (30 s with the default settings) the call gives an unknown outcome, and nobody reads the write before the standby has it. The wait ends early only when something outside Perennial ends it: an operator, a pooler, a proxy or a tool with a time limit of its own that cancels the statement or ends the session, a stop of PostgreSQL in the fast mode, or the removal of the standby from `synchronous_standby_names`. Give no such component a time limit that can end a commit.

**A commit that waits for the standby holds its connection.** The call ends at its time limit, but its connection stays in use until the standby is back or the connection ends. While no synchronous standby answers, each such call takes one connection out of the pool of the app (`Database.pool_size`, 15 by default). When all of them wait, a later call, also a read, gets no connection and fails after `Database.acquire_timeout` (30 s by default) with `DATABASE_POOL_WAIT_TIMED_OUT`. This call reached no server, so it changed nothing. The connections are free again when the standby is back. A larger pool only delays this: name a second standby, as below.

**A crash and a restart of the primary end the wait too.** PostgreSQL marks a commit that waited for the standby as fully committed when the primary has recovered (see [PostgreSQL: Planning for High Availability](https://www.postgresql.org/docs/current/warm-standby.html#SYNCHRONOUS-REPLICATION-HA)). Other sessions can then read it before a standby has it. When the primary dies again before the standby has caught up, a failover loses that commit.

A read can see such a commit before the failover. Then `app.wait` gives `Completed` with a value. After the failover the task is not completed: it can run again and give another value, or end with `ATTEMPT_LOST_WITH_WORKER` when it has no retry.

To make this rare, name more than one standby, for example `synchronous_standby_names = 'ANY 1 (standby_a, standby_b)'`. A commit then waits only when no standby answers.

**With more than one standby, promote the right one.** `ANY 1` confirms a commit when one standby has it, and the other one can lag. Compare the last received WAL position (`pg_last_wal_receive_lsn()`) of every standby in the list, and promote the one with the highest. A promotion of the other one loses commits that Perennial acknowledged. When you cannot read a standby of the list, an acknowledged commit can be on that standby only.

**Set this up for each app database too.** A call on a separate app database holds with your writes only while that database keeps its commits. See [Failover of an App Database](/perennial/operations/send-in-your-transaction/#failover-of-an-app-database).

### The Clock of the Database

Perennial reads the time of a lease, a deadline, a schedule and the keep window of a key from the clock of the database server. A wrong clock on a worker, a scheduler or a producer does not move them; an absolute deadline moves by the clock error of the producer that computed it. The tests of `retention-counts-seen-time` move the clock that Perennial reads. No test of this page steps the clock of a real server.

A step of that clock has these effects. A failover to a host with another time is such a step.

| The clock steps | What happens |
| --------------- | ------------ |
| Forward | The keep window of a key ends early, so the same keyed call can make a second run. A deadline ends its run early. A schedule fires early, and so does a timer of a workflow. The lease of a claimed run that has not begun expires, and the run goes back to the queue. Retention deletes no record early when the step is longer than one hour: it does not count that time, and the records live longer by it. A shorter step counts as time |
| Back | Retention deletes nothing early, with one exception: a clock that goes back and ahead again between two passes of the workers is not seen, so the record of a run that ends in that time can go early. See [How Records Are Dropped](/perennial/configuration/retention-config/#how-records-are-dropped). A deadline and a schedule come later. `app.repeat` can answer that the first call did not commit while that call is still on its way and commits later. A new send after that answer makes a second run |

Let the time service of the server change the clock slowly and not in steps, and keep the clocks of the primary and of its standbys equal. The recovery of a dead worker reads no clock of the database: the workers measure it on their own monotonic clocks.

### PgBouncer in Transaction Mode

Each row used a direct session URL for the work that needs a session.

<!-- evidence: faults PgBouncer in Transaction Mode -->

| Fault | What happened | Rows |
| ----- | ------------- | ---- |
| PgBouncer stops for 4 s while 16 tasks end | Each of the 16 results was stored once, and the worker went on | `L41` |
| A read reaches its time limit, and its cancel arrives at another PgBouncer process | With peered processes the read was cancelled. With processes that are not peered it stayed on the server, and the call still ended, with an error that permits the repeat | `L28-peered`, `L28-unpeered` |
| A send reaches its time limit | It got no cancel. The call answered `MaybeSent`, and the send was committed once when the server could go on | `L28-peered` |
| A failover under load through PgBouncer | See `L49-count-fill` above | `L49-count-fill` |

<!-- evidence end -->

## Not Proven

Each item is the intended behaviour. No test of this page checks it.

- **Every client feature behind a transaction pooler.** The row `behind-a-transaction-pooler` names the features that a test covers. The other features have no test through a pooler.
- **The fencing token after a failover that lost the begin of an attempt.** Two runs of the body can then have the same token. No test makes this case. See [Fencing Token](/perennial/concepts/fencing-token/#the-fencing-token).
- **A signal during a failover.** With synchronous replication, the row `L50-signals` shows that a signal that was accepted before the kill of the primary is taken once after the promotion. Without it such a signal can be lost, and the control row `L50-signals-async` shows that. No row sends a signal, or the reply to one, while the failover runs.
- **Two primaries.** In the row `L51-two-primaries` the old primary lives on after the promotion: it acknowledges no task end, its worker stops itself, and each run ends once on the new primary. No row lets a client send to the old primary, or gives the old primary a standby of its own that confirms its commits. Such writes are not on the new primary. Fence the old primary before you promote.
- **A machine that loses its power or is suspended.** The tests kill and freeze processes and containers, not machines.
- **A rolling deploy under load.** No test replaces the workers of a fleet one by one while work arrives.
- **Behaviour at a large scale.** No test of this page saturates a server with load.

The column "Not covered by the proof" lists what is missing near each claim.

## The Fault Harness

The directory `faults/` holds a Docker harness. It injects a kill, a pause, a network cut (Toxiproxy), a restart or a failover into real processes, and checks invariants after the fault.

<!-- evidence: manifest -->

`faults/manifest.toml` maps 124 promise ids to 689 proof entries. An entry has a runner: `cargo` (281), `harness-row` (130), `missing` (7), `pytest` (165), `ts-e2e` (96), `ts-unit` (10). The runner `missing` marks a proof that is not built: it reports `NOT_EXERCISED`.

<!-- evidence end -->

A verdict of a fault row is a proof only for the code and the settings that the row ran against. Do not read an entry of the manifest as a proof: only the tests of the [Proof Index](#proof-index) and the rows under [Proven by the Fault Harness](#proven-by-the-fault-harness) have a result on this page.

## Stated Limits

- **A repeated effect after a lost attempt.** A body that ran when its worker was lost can run again, on another worker, when its retry policy retries a lost attempt. A write of the body to another system happens again. Use the [fencing token and the operation key](/perennial/concepts/fencing-token/). Proof: `attempt-lost-with-worker`.
- **A side effect outside a recorded call.** A durable function runs again from its first line on each turn. A helper that has a side effect and does not go through a recorded call repeats on each replay. Put the effect in a step. No test runs this case.
- **A step that an outside system saw.** A step that loses its claim stops at its next recorded call. An effect between the last record and the stop can repeat once. The operation key of the step lets the outside system drop the repeat. No test runs this case.
- **A send with an unknown outcome.** `MaybeSent` and `MaybeKeyedSent` mean that the send may have committed. A keyed send (`MaybeKeyedSent`) is repaired by the same call again or by `app.repeat(maybe)`. An unkeyed send is repaired by `app.repeat(maybe)`. See [Getting Started](/perennial/quick-start/getting-started/). Proof: `send-with-a-lost-reply`.
- **What joins your transaction.** A plain send commits alone. A send, a start or a rerun with no key in your transaction joins it when the Perennial tables are in the database of that transaction, or when the app declares the database of the transaction as an app database: the call is then written into the outbox of that database. A keyed call and a signal take effect after your commit, when the relay applied them. Proof of the first two cases: `send-and-rerun-in-caller-transaction`; the outbox, unkeyed and held cases are in `outbox-relay`, `unkeyed-send-in-transaction` and `keyed-send-start-signal-in-transaction`.
- **A guarantee that reads a record.** It holds only while the record exists. A key replays only inside its keep window.

## Things to Avoid

**Don't treat an item of "Not Proven" as false.** It means that no test that ran proves the claim. Do not depend on it either.

**Don't depend on a guarantee without its precondition.** Check the precondition column. For replication, read [Deployment Topology](/perennial/operations/deployment-topology/).

**Don't read a test-runtime proof as a live-worker proof.** A test-runtime test has no worker process and no real kill.

**Don't read the proof of one client as a proof of another.** Only the tests of the engine count for all clients.
