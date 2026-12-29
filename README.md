# ![Perennial](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/hero.png)

Calling Perennial "a durable execution engine on PostgreSQL" or "a task
queue" is like calling a Ferrari "a car".

Technically true, and completely misses the point.

Perennial is a single Rust execution engine built solely on PostgreSQL, 
with clients for **Python**, **TypeScript (Node and Bun)**, and **Rust**. 

Usually, you are forced to pick which guarantee to give up: 
- Redis-class speed or PostgreSQL durability; 
- plain tasks, declarative DAGs, or durable functions; 
- process isolation or high concurrency; 
- simple operations or real observability. 

Perennial refuses those trade-offs. You get **all** of it.

[**Documentation**](<!-- docs url -->) | [**Guarantees & Proofs**](<!--
guarantees url -->) | [**Benchmarks**](<!-- bench url -->) |
[**Changelog**](<!-- changelog url -->)

---

### What Perennial brings together

- **Strict durability on PostgreSQL alone, with zero shortcuts:** every
run, step start, step result, send, command, schedule slot, and event
commits synchronously as a PostgreSQL row under `fsync = on` and
`synchronous_commit = on`. Only short-lived claim and wake-up writes,
which are reclaimed after a crash, skip the flush. Nothing lives only in
memory, and there is no
separate broker or workflow server to operate.
- **Bidirectional composition of workflow graphs and durable functions:**
standalone tasks, declarative DAGs (with failure edges and success
rules), and imperative durable functions run on the same engine. A graph
node can run a durable function, and a durable function can start and
wait on a graph.
- **Redis-class queue speed and up to 1.88× Temporal throughput, mode for
mode — on PostgreSQL:** with one job in each process, the Rust client is
the fastest of the 10 queue libraries measured, Redis ones included (8,155
jobs/s), and every client is faster than every other PostgreSQL queue.
Durable functions reach 238–272 10-step runs/s with steps in the process,
against 160–199 for Temporal's local activities,
with about 40 % less CPU per step ([benchmarks](<!-- bench url -->)).
- **A redefined worker architecture:** one Rust supervisor managing
isolated single-task child processes alongside shared async seats and
shared thread seats — chosen per task with explicit concurrency tuning,
real crash containment, and monotonic fencing.
- **Zero happy-path assumptions:** function signatures enforced as the
wire contract from definition to read, closed error families instead of
untyped exceptions, explicit repairable outcomes for lost network
replies, and offline static verification before boot.
- **Proven guarantees, not claims:** every documented guarantee names its
precondition, its exact boundary, and the test or fault-injection run
that proves it ([guarantees](<!-- guarantees url -->)).
- **MIT-licensed and free forever:** no Pro tier, no paid add-ons, no
paywalled recovery or retention, and no license trap.



### Execution & composition

![One example program as a drawing beside its code. The graph fulfil has two nodes that are durable functions, and each one runs a graph of its own. The durable function checkout waits for a signal, starts the graph fulfil and a second function, and waits for both.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/composition.png)

- **First-class background tasks:** enqueue single tasks or batches
directly without wrapping simple work inside a workflow.
- **Declarative workflow graphs:** declare nodes, dependencies, failure
handlers, and success rules when the shape of the work is known up front.
Downstream nodes can take an upstream failure as typed input and act on
it.
- **Durable functions:** write ordinary async or blocking code whose
steps (inline or queued), sleeps, signals, and child runs are recorded in
PostgreSQL. At an unresolved wait, the function suspends and holds no
thread or process; when the answer arrives hours or days later, it
replays from stored results without re-running completed work. If a code
change makes a replay diverge, the run is quarantined for inspection
instead of guessing.
- **Bidirectional composition:** graphs embed durable functions as nodes,
and durable functions start and await graphs, nesting arbitrarily deep on
one engine.
- **Transactional with your application data:** send tasks or start
workflows inside your own PostgreSQL transaction so business writes and
queued work commit or roll back together; run atomic database steps
inside PostgreSQL; or bridge a separate application database through the
built-in outbox relay.

![One transaction writes an order and starts its workflow, with the rows that PostgreSQL holds after it. Recommended, two databases: the transaction writes the order and the call into your database, and a relay moves the call from the outbox table to the Perennial database after COMMIT. After ROLLBACK, all tables have 0 rows. Also supported, one database: on COMMIT the order row and the run row have the same transaction id. After ROLLBACK, or a crash before COMMIT, both tables have 0 rows.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/transaction.png)

- **Built-in coordination primitives:** idempotency keys (same key and
input returns the same run; different input is refused as a conflict),
per-queue and cluster concurrency caps, whole or keyed run limits,
deduplicated signals with bounded buffers and replies, and terminal end
hooks.


### Worker architecture & crash safety

![Eighteen exports run in three isolated processes of one worker, in a container with a memory limit of 1 GB. One export is too large, and the kernel kills its process after 1.85 seconds. The two exports beside it complete, a new process takes the place of the killed one, and the worker goes on. The killed attempt is on record with signal 9. In 4 of 7 runs the kernel also ended a neighbour.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/crash-containment.png)

- **Three execution modes inside one worker, chosen per task:**
  - **Isolated child processes:** one task per child process. A segfault or
  a timeout kills that child and nothing else. An out-of-memory kill ends
  that child (and sometimes, in the same kernel event, a second one, which
  is retried) but never the worker. The worker replaces the slot
  immediately.
  - **Shared async seats:** high-concurrency coroutine execution inside
  shared child processes for I/O-bound work.
  - **Shared thread seats:** thread seats inside shared child processes
  for blocking or thread-safe work.

![One worker declares three isolated processes, one shared async process with 64 seats and one shared thread process with 16 seats. Its process tree during a run: 67 tasks at once in 7 processes with 245 MiB of memory in total. 48 of the 64 async seats are busy, because the mail queue has a cap of 48.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/execution-modes.png)

- **Fine-grained concurrency control:** configure child process counts,
seats per process, per-queue caps, cluster caps, drain deadlines, and
periodic child recycling explicitly.
- **Crash-before-start vs. crash-after-start detection:** Perennial
records whether your code began before a crash. An attempt that died
before starting returns to the queue; one that began retries only if your
retry policy allows it, because side effects may already have happened.
- **Solo probation after unexplained shared-child deaths:** when a shared
child process dies unexpectedly, each affected run retries alone in an
isolated process so one bad task cannot repeatedly kill healthy
neighbors.
- **Heartbeats, leases, and monotonic fencing tokens:** if a worker dies,
its children stop with it. If a worker freezes, its heartbeats stop,
another worker marks its attempts lost, and late writes from the old
attempt are refused. Every subsequent attempt receives a strictly greater
fencing token you can pass to your own external stores.
- **Explicit retry boundary:** a retry never starts while an earlier
attempt still runs on a live worker, and a durable function never
advances while its previous wake-up still runs. That covers awaited work
and child tasks on the seat; a detached thread or subprocess that user
code spawns and does not wait for is outside that promise.

![Worker A sends an UPDATE with token 1 and freezes while the request is on its way. Attempt 1 is declared lost, and worker B writes the row with token 2. Three seconds later the old request arrives, and PostgreSQL answers UPDATE 0: the row keeps token 2 and has one write.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/fencing.png)


### Doom, with every second on record

![A recording of the Doom arena. One page shows your match beside the matches of six bots, the two recorders and the two PostgreSQL servers. kill -9 ends one recorder, then the other one, then the PostgreSQL primary. Your game goes on each time, and the matches that waited catch up. At the end, the kills in the database and the kills in a replay of every match are the same number.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/doom-arena.gif)

You play Doom beside six bots, and your game never waits for Perennial. A
durable function per match plays the same input on its own copy of the
game, checks that both copies agree, and writes each second as one row in
PostgreSQL.

Then `kill -9` ends one of the two workers that record, then the other
one, then the PostgreSQL primary. A match that a killed worker held waits
for the takeover; the others go on with the worker that is left. When no
worker is left, the seconds wait in the database until one is back.

At the end, one SQL query counts the kills, and a replay of every match
counts them again. The numbers are equal, with no second lost and none
recorded twice.

<sub>Freedoom game data, doomgeneric engine.</sub>


### Contracts, failure model & verification

![The network goes down after PostgreSQL committed the run of a send and before the reply arrives. After 5 seconds the app gets MaybeSent with the run id, calls app.repeat, and gets Sent with the same run id. The tables hold one run and one charge.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/lost-reply.png)

- **The signature is the wire contract:** input and return types are
checked at definition, at send, at return, and on read. Wiring
incompatible outputs to inputs in a workflow fails statically, not
halfway through a production run.
- **Closed outcomes instead of hidden exceptions:** every task returns a
typed value or a declared error code; every engine call returns a closed
set of outcomes separating database outages, timeouts, contract
violations, refusals, and business errors. Retries target exact codes.
Neither a human nor an AI coding agent can swallow a failure behind a
catch-all.
- **Honest three-way network writes:** when a network reply drops in
flight, Perennial returns an explicit unknown outcome rather than
guessing. Because the run ID is chosen before the first attempt,
repeating the call settles it safely without creating a second job.
- **Offline static checks (`perennial check`):** validates tasks, queues,
retry policies, and workflow graphs in CI with no worker and no database
— running graph builders on example inputs and reporting compiler-style
error codes, source locations, and fixes. Workers and schedulers refuse
to boot on an invalid configuration.
- **Deterministic test runtime (`TestRuntime`):** runs the real Rust core
against a real PostgreSQL instance in a single process with a virtual
clock and injectable crash points, so you can test races, timeouts, and
mid-step crashes without running a worker fleet.

![A graph gives the task ship the value of the task charge, but ship does not wait for charge. perennial check refuses it with no worker and no database: the output names the code NODE_INPUT_NOT_A_DEPENDENCY, the place orders.py:39:15, which is marked in the code, and the fix.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/static-check.png)

### Performance

Measured on PostgreSQL 18 with `fsync = on` and `synchronous_commit = on`
(3 cores for PostgreSQL, 4 cores for workers/engine, 0 lost and 0
duplicate executions — [full benchmark report](<!-- bench url -->)):

![Durable runs per second with 8 and with 96 runs open, 10 steps in each run, every engine with its Python client. Engines that record every step before it runs: Perennial 0.9.0 with inline steps 238 and 272, which is 4.60 and 4.45 times the speed of Temporal's activities, Perennial with queued steps 64.1 and 115, Temporal 1.33.0 with activities 51.9 and 61.2, Hatchet 15.2 and 25.8. Perennial records every attempt from before it starts; Temporal's history has the last attempt, written at the end. Engines that record a step only after it ends, so a crash leaves no trace of the running step and it runs again: DBOS 3.9.0 443 and 457, Temporal with local activities 160 and 199, Inngest 4.83 and 34.8.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/durable-throughput.png)

What is on record for one step, and what a crash does to it:

| | Perennial, inline step | Temporal, activity (its most durable form) |
|---|---|---|
| **Before the step runs** | The step, its input, its first attempt and a started event | The [scheduled activity](https://docs.temporal.io/references/events#activitytaskscheduled), with its input, timeouts and retry policy |
| **While it runs** | Which attempt runs, and since when | No start in its history: it is written [only when the activity closes](https://docs.temporal.io/references/events#activitytaskstarted) |
| **A retry** | Every attempt, with its start, its end and its cause | [Only the last attempt](https://docs.temporal.io/references/events#activitytaskstarted) |
| **After a crash** | A recorded loss. The step runs again only if your retry policy allows it | Runs again [after its timeout](https://docs.temporal.io/encyclopedia/detecting-activity-failures#start-to-close-timeout), under its retry policy |
| **Speed** | **4.60×** at 8 runs open, **4.45×** at 96 | 1× |

- **10-step inline durable workflows:** **238 runs/s** at 8 open runs and
**272 runs/s** at 96. That is **4.60×** and **4.45×** the speed of Temporal
1.33.0's activities, its most durable mode, and it is more durable: a
Perennial inline step is on record before its body runs, with every attempt
and its end and cause. The start of a Temporal activity is written to its
history [only when the activity
closes](https://docs.temporal.io/references/events#activitytaskstarted), and
a retry keeps only the last attempt.
- **10-step queued durable workflows:** **64.1 runs/s** at 8 open runs
(**1.24×** Temporal's 51.9 runs/s) and **115 runs/s** at 96 open runs
(**1.88×** Temporal with raised limits, **4.45×** Hatchet Lite).
- **Engines that record a step only after it ends** write less, and a crash
leaves no trace of the running step. DBOS is the fastest of them, with 443
and 457 runs/s. Temporal's local activities store all results together when
the workflow task completes, so a crash runs the finished steps again;
Perennial's inline steps still have **1.49×** and **1.37×** their speed.
- **No work, 8 processes × 1 job each (20,000 jobs):** **8,155 jobs/s**
steady with the Rust client, **the fastest of the 10 libraries measured**,
on Redis or PostgreSQL. The Python client has 6,384 jobs/s and the
TypeScript client 5,325: **every client is faster than every other
PostgreSQL queue** in this test. All run on isolated processes and store
full results in PostgreSQL.
- **No work, 8 processes × 100 jobs each (20,000 jobs):** **19,729
jobs/s** steady with the Rust client, 19,442 with Python and 19,020 with
TypeScript, on shared async seats, storing full results in PostgreSQL —
faster than Huey, Taskiq and Celery on Redis, and Procrastinate on
PostgreSQL.

![Jobs per second on 8 processes with one job each: Perennial 0.9.0 with the Rust client on PostgreSQL 8,155, ArdiQ 1.2.1 on Redis 7,578, Perennial 0.9.0 with the Python client on PostgreSQL 6,384, Perennial 0.9.0 with the TypeScript client (Bun) on PostgreSQL 5,325, Procrastinate 3.11.0 on PostgreSQL 3,304, Procrastinate 3.12.0 on PostgreSQL 3,182, Dramatiq 2.2.1 on Redis 2,202, Taskiq 0.13.0 on Redis 2,118, AsyncTasQ 1.7.0 on Redis 1,822, Celery 5.7.0 on Redis 1,429, pgqueuer 2.0.0 on PostgreSQL 1,353, pgqueuer 2.4.0 on PostgreSQL 1,288, RQ 3.0.0 on Redis 549, Huey 3.5.4 on Redis 399.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/queue-throughput.png)

**More work from each server you pay for.** Perennial records every step
before it starts and after it ends, and still needs little CPU and little
worker memory:

- **Inline durable steps** use about 40 % less CPU per step than
Temporal's local activities: 2.75 against 4.83 ms at 8 open runs, 2.82
against 4.83 ms at 96.
- **Dispatched durable steps** use the least CPU of all engines measured:
10.3 and 7.93 ms per step, against 13.2 and 12.7 for Inngest, 17.3 and
17.7 for Temporal, and 47.4 and 33.1 for Hatchet.
- **The Python workers** need the least memory of the durable engines, each
with its Python SDK: 222 to 286 MiB, against 332 to 335 for Inngest, 333 to
408 for Temporal, 416 to 430 for DBOS, and 838 to 851 for Hatchet.
- **The Rust client** has the lowest worker memory in every benchmark,
durable and queue: 46 to 152 MiB.

CPU is the time of the workers and the servers together. Memory is that of
the workers, with shared pages counted once.

### Operations, visibility & clients

- **PostgreSQL 16–18 is the only server:** no Redis, no separate workflow
cluster, no external visibility store. Time-partitioned tables retire
expired history by detaching partitions instead of vacuum-heavy bulk
deletes.
- **Embedded web UI & JSON API:** ships inside the client library and
mounts directly in your own server (ASGI in Python; `WebUi.handle` in
TypeScript and Rust). Reads the exact same PostgreSQL tables your workers
write — tasks, attempts, workflow graphs, durable turns, signals,
quarantines, run limits, schedules, workers, and health — with no sidecar
or exporter.
- **Observability built in:** durable event feed, Prometheus metrics,
structured logs, and OpenTelemetry trace propagation.
- **High-availability schedules:** run as many schedulers as you want.
Each fire time takes a lock in PostgreSQL and derives one fixed run ID,
so two schedulers never double-fire a slot.
- **One Rust core, three clients:** Python, TypeScript (Node and Bun),
and Rust share one Rust engine and one specification checked across all
three clients. A database belongs to one client language; the core
refuses a database installed by another.

![The web UI shows a graph run: the child run of the shipping node completed, the capture_payment node failed with PAYMENT_ALREADY_CAPTURED, and the email node still ran.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/web-ui-workflow-graph.png)

![The web UI shows a durable function that waits for a person: its steps are on record, and it held a seat for 6 seconds of its first 1 minute 33 seconds.](https://raw.githubusercontent.com/suleymanozkeskin/perennial/main/docs/assets/readme/web-ui-durable-function.png)

### Free forever

Perennial is **MIT-licensed**. There is no Pro tier, no Enterprise
paywall, and no license trap. Every fix and every feature ships for
everyone, and self-hosting stays first-class.

Perennial is pre-1.0. Breaking API changes can occur before 1.0 and are
recorded in the [changelog](<!-- changelog url -->).