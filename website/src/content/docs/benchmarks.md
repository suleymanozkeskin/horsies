---
title: Benchmarks
section: shared
summary: How fast Perennial 0.10.0 runs durable functions and drains a queue, beside other engines and libraries, what each engine promises after a crash, and how to run the same benchmarks.
related: [concepts/guarantees, concepts/workflows/durable-functions, workers/execution-modes, internals/performance]
tags: [benchmarks, performance, throughput, comparison]
---

This page shows the speed of Perennial beside other engines and libraries, the conditions of each number, and the command that repeats it. The programs and the raw results are in the [benchmark repository](https://github.com/suleymanozkeskin/perennial-benchmarks).

The benchmarks measure the cost of the engine. The steps and most jobs do no work, so a real program is slower than these numbers.

- Every engine and library here runs a Python program, except the TypeScript and Rust clients of Perennial. Compare the Python client with the others when the language must be the same.
- PostgreSQL 18 runs with `fsync` and `synchronous_commit` on.
- Each number is the median of 3 to 6 rounds, from the best session of that engine or library. The rule is the same for all of them. The benchmark repository has every round behind these numbers. See [Conditions](#conditions).
- Perennial is 0.10.0. Its three clients, for Python, TypeScript (Bun) and Rust, have a row each.

## Durable Functions

A durable function records its steps, so it can continue after a crash. One run here is a function with 10 steps, one after the other.

**Open runs** is the load: 8 (or 96) runs are in progress at every moment. When one ends, the next one starts. The number is finished runs per second.

The tables have two groups, because the engines do different work. Engines of the first group write a record before each step and one after it. Engines of the second group write only after a step has ended. Compare only inside a group.

- **Step** is the time from the start of one step to the start of the next one: the whole price of a step, with its record.
- **Send to first step** is how long a new run waits before its code runs a step. **Send to end** is the whole run of 10 steps.
- **p99** means that 99 of 100 are faster.
- **Steps run twice** counts the steps whose code ran more than once, in all rounds of the row. The programs count each start themselves.

### Every Step on Record Before It Runs

A crash leaves a record of the step that was running.

**8 open runs**

| Engine | Version | A step runs | Runs per second | Step, median, ms | Step, p99, ms | Send to first step, median, ms | Send to end, median, ms | Send to end, p99, ms | Steps run twice |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Perennial, Rust client** | 0.10.0 | in the process of the function | 318 | 1.66 | 3.36 | 7.06 | 23.6 | 36.6 | 0 |
| **Perennial, Python client** | 0.10.0 | in the process of the function | 293 | 1.91 | 3.75 | 7.28 | 26.2 | 40.3 | 0 |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | in the process of the function | 290 | 1.89 | 3.95 | 7.57 | 26.5 | 41.5 | 0 |
| **Perennial, Rust client** | 0.10.0 | dispatched to a worker | 73.9 | 9.88 | 15.4 | 11.4 | 107 | 134 | 0 |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | dispatched to a worker | 71.1 | 10.3 | 15.5 | 11.8 | 112 | 137 | 0 |
| **Perennial, Python client** | 0.10.0 | dispatched to a worker | 70.8 | 10.3 | 15.5 | 11.6 | 112 | 136 | 0 |
| Temporal, activities, default request limits | 1.33.0 | dispatched to a worker | 51.9 | 13.0 | 23.2 | 19.6 | 149 | 199 | 0 |
| Hatchet | SDK 2.2.0 | dispatched to a worker | 15.2 | 50.6 | 84.2 | 33.8 | 521 | 658 | 0 |

**96 open runs**

| Engine | Version | A step runs | Runs per second | Step, median, ms | Step, p99, ms | Send to first step, median, ms | Send to end, median, ms | Send to end, p99, ms | Steps run twice |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Perennial, Rust client** | 0.10.0 | in the process of the function | 345 | 8.23 | 23.7 | 190 | 274 | 387 | 0 |
| **Perennial, Python client** | 0.10.0 | in the process of the function | 340 | 8.62 | 24.2 | 189 | 278 | 379 | 0 |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | in the process of the function | 340 | 8.62 | 23.7 | 191 | 280 | 373 | 0 |
| **Perennial, Python client** | 0.10.0 | dispatched to a worker | 135 | 72.7 | 113 | 56.1 | 709 | 961 | 0 |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | dispatched to a worker | 134 | 73.4 | 110 | 57.3 | 715 | 964 | 0 |
| **Perennial, Rust client** | 0.10.0 | dispatched to a worker | 132 | 73.8 | 109 | 63.3 | 731 | 948 | 0 |
| Temporal, activities, raised request limits | 1.33.0 | dispatched to a worker | 61.2 | 129 | 287 | 214 | 1,512 | 2,406 | 0 |
| Temporal, activities, default request limits (requests refused) | 1.33.0 | dispatched to a worker | 54.6 | 100 | 1,033 | 157 | 1,422 | 6,368 | 0 |
| Hatchet | SDK 2.2.0 | dispatched to a worker | 25.8 | 344 | 534 | 146 | 3,584 | 4,184 | 0 |

- Perennial has the fastest rows of this group, in both ways to run a step.
- Steps dispatched to a worker, with the same language, Python: Perennial ends 1.4 times the runs of Temporal with 8 open runs, and 2.2 times with 96. It ends more than 4 times the runs of Hatchet.
- With 96 open runs, the Temporal server refuses requests at its default limit of 2,400 per second. So the page compares with the row that has higher request limits. Nothing else is different in that row.

```sh
./bench run durable perennial_inline perennial_queued temporal temporal_raised_limits hatchet
```

### The Three Clients Side by Side

The Python, TypeScript and Rust clients ran the same workload: a function with 10 steps that do no work. The same PostgreSQL database is under all three, and each client writes the same records. The numbers are from the two tables above.

| Open runs | A step runs | Python, runs per second | TypeScript (Bun), runs per second | Rust, runs per second | Python, step median, ms | TypeScript (Bun), step median, ms | Rust, step median, ms |
|---:|---|---:|---:|---:|---:|---:|---:|
| 8 | in the process of the function | 293 | 290 | 318 | 1.91 | 1.89 | 1.66 |
| 8 | dispatched to a worker | 70.8 | 71.1 | 73.9 | 10.3 | 10.3 | 9.88 |
| 96 | in the process of the function | 340 | 340 | 345 | 8.62 | 8.62 | 8.23 |
| 96 | dispatched to a worker | 135 | 134 | 132 | 72.7 | 73.4 | 73.8 |

- With 96 open runs, the clients are within 2 % of each other for inline steps, and within 3 % for dispatched steps.
- With 8 open runs, the Rust client ends 9 % more inline runs and 4 % more dispatched runs than the Python client.
- The speed of the server changes by up to 15 % between rounds, so these differences do not rank the clients. All rows are from the same two sessions. See [Conditions](#conditions).
- The clients differ more in the [queue with 1 job in each process](#no-work-8-processes--1-job-each): 8,754 jobs per second with Rust, 6,905 with Python and 5,726 with TypeScript. With [100 jobs in each process](#no-work-8-processes--100-jobs-each) they are within 2 %.

### A Step on Record Only After It Ends

A crash leaves no record of the step that was running, and the step runs again.

**8 open runs**

| Engine | Version | A step runs | Runs per second | Step, median, ms | Step, p99, ms | Send to first step, median, ms | Send to end, median, ms | Send to end, p99, ms | Steps run twice |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| DBOS | 3.9.0 | in the process of the function | 443 | 1.46 | 2.05 | 2.51 | 16.6 | 20.4 | 0 |
| Temporal, local activities | 1.33.0 | in the process of the function | 160 | 2.60 | 9.45 | 18.2 | 45.9 | 91.9 | 0 |
| Inngest, self-hosted, Python | 1.57.0 | dispatched to a worker | 4.83 | 149 | 161 | 307 | 1,795 | 1,809 | 0 |

**96 open runs**

| Engine | Version | A step runs | Runs per second | Step, median, ms | Step, p99, ms | Send to first step, median, ms | Send to end, median, ms | Send to end, p99, ms | Steps run twice |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| DBOS | 3.9.0 | in the process of the function | 457 | 17.3 | 30.3 | 31.2 | 199 | 248 | 0 |
| Temporal, local activities | 1.33.0 | in the process of the function | 199 | 33.9 | 163 | 76.2 | 421 | 1,516 | 0 |
| Inngest, self-hosted, Python | 1.57.0 | dispatched to a worker | 34.8 | 220 | 473 | 480 | 2,772 | 3,364 | 0 |

- An engine of this group writes nothing when a step starts. A crash leaves no trace of the step that was running, and the step runs again. That is another job than the one of the first group, so the two groups are not compared.
- DBOS writes one row for a step, after it has ended. Perennial writes seven, and the first three of them before the step runs. The next section shows what they are for.
- Inngest looks at its queue every 150 ms, its default. That time is in each step.

```sh
./bench run durable dbos temporal_local_activities inngest_python
```

### What One Step Writes

| For one step that succeeds | Perennial, inline step | DBOS 3.9.0 | Temporal 1.33.0, local activity |
|---|---|---|---|
| On record before the step runs | **yes**: the step with a digest of its input, its task run, and the event "started" | no | no |
| Commits that write | 2 | 1 | 0 (8 for the whole run) |
| Rows written | 7 | 1 | 0 (18 for the whole run) |
| Statements | 3 | 2 | 0 (39 for the whole run) |
| Round trips to PostgreSQL | 4.3 | 4.3 | 0 (93.5 for the whole run) |
| Time in the statements, ms | 0.43 | 0.05 | 0 (2.67 for the whole run) |
| Written to the log of PostgreSQL, KiB | 1.9 | 0.6 | 0 (65 for the whole run) |
| A crash in the middle of the step | ends with a recorded loss; runs again only when its retry policy lists the loss | runs again | runs again, and so do the finished steps of the same workflow task |
| The step while it runs | **visible**, with its start time | no record of it yet | no record of it yet |

The numbers are counts from PostgreSQL and from its network packets, with 8 open runs. One program counted all three engines. Each engine ran with 10 and with 20 steps in a run; the difference divided by 10 is
one step. DBOS writes one row, the result, after the step. Temporal writes the results of all local activities of a workflow task together.

| The 7 rows of a Perennial step | Commit | For |
|---|---|---|
| the task run | before the body | the attempt is on record, and the running step is visible |
| the step, with a digest of its input | before the body | a replay finds the step and checks its input |
| the event "started" | before the body | every change writes its event in the same transaction |
| the end of the attempt, with the result | after the body | the full facts of the end, and the stored result for a replay |
| the event "ended" | after the body | as above |
| the step: its state and end time | after the body | the step has ended, and its place in the order of the ends |
| a notice | after the body | wakes a caller that waits for this step |

Later, in the background, Perennial moves the two events to the event feed and deletes the notice. That work is not in the 7 rows.

Of a Perennial run with 8 open runs, 26.2 ms in the median, 7.28 ms are the wait before the first step. With 96 open runs the run takes 278 ms, and 189 ms are that wait. A step takes 1.91 and 8.62 ms.

With Perennial, [your retry policy decides](/perennial/concepts/workflows/durable-functions/#the-kinds-of-a-step) if a step that a crash stopped runs again.

### A Step of Perennial and an Activity of Temporal

What is on record for one step, and what a crash does to it:

| | Perennial, inline step | Temporal, activity (its most durable form) |
|---|---|---|
| **Before the step runs** | The step, its input, its first attempt and a started event | The [scheduled activity](https://docs.temporal.io/references/events#activitytaskscheduled), with its input, timeouts and retry policy |
| **While it runs** | Which attempt runs, and since when | No start in its history: it is written [only when the activity closes](https://docs.temporal.io/references/events#activitytaskstarted). The current attempt is in its workflow state |
| **A committed step survives a crash** | [Yes](/perennial/concepts/guarantees/#guarantee-replay-sends-no-step-again) | Yes |
| **Attempt history** | [Every attempt](/perennial/concepts/guarantees/#guarantee-attempt-lost-with-worker), with its start, end and cause (immutable) | [Only the last attempt](https://docs.temporal.io/references/events#activitytaskstarted) (mutable) |
| **Crash semantics** | [A recorded loss](/perennial/concepts/guarantees/#guarantee-inline-step-lost), retried only if your retry policy lists its code. A worker that loses its beat [stops itself before its work goes to another worker](/perennial/concepts/guarantees/#guarantee-worker-stops-before-takeover). Each attempt has a [fencing token](/perennial/concepts/guarantees/#guarantee-fencing-token) | Runs again [after its timeout](https://docs.temporal.io/encyclopedia/detecting-activity-failures#start-to-close-timeout). The default retry policy has [no attempt limit](https://docs.temporal.io/encyclopedia/retry-policies#maximum-attempts) |
| **Durability with your data** | One commit in your own PostgreSQL database: [a workflow start in your transaction](/perennial/concepts/guarantees/#guarantee-unkeyed-send-in-transaction), and [a database step with your rows](/perennial/concepts/guarantees/#guarantee-database-step-atomic) | A [separate service](https://docs.temporal.io/temporal-service): your commit and the workflow start are two writes |
| **Speed** (runs/s, 10 steps each) | **292.6 runs/s** at 8 runs open, **340** at 96 (**5.64×** and **5.56×**) | 51.88 runs/s at 8 runs open, 61.2 at 96 (with raised request limits) |

An inline step runs in the process of the function, and an activity goes to a worker. When Perennial also sends each step to a worker, it has 1.37× the speed of Temporal's activities at 8 open runs and 2.21× at 96, with the same record of every attempt. While an activity runs, Temporal's Describe API shows it with its [attempt count](https://docs.temporal.io/encyclopedia/retry-policies#event-history). The speed is through the Python clients; at 96 open runs Temporal has raised request limits.

The links in the Perennial column go to the rows of the [Guarantees](/perennial/concepts/guarantees/) page. Each row states the claim, its precondition, its tests and what they do not cover.

### What Each Engine Promises

The engines record different things. This is what happens to a step when the process that runs it dies:

| Engine | When a step is on record | The step that was running | Source |
|--------|--------------------------|---------------------------|--------|
| Perennial, both ways | Before it starts, and after it ends | Ends with a recorded loss. It runs again only when its retry policy lists the loss | [Durable Functions](/perennial/concepts/workflows/durable-functions/#the-kinds-of-a-step) |
| DBOS | After it ends | Runs again | [DBOS: architecture](https://docs.dbos.dev/architecture) |
| Temporal, local activities | When the workflow task ends: here, all 10 steps together | Runs again, and so do the finished steps of the same workflow task | [Temporal: local activity](https://docs.temporal.io/local-activity) |
| Temporal, activities | Its schedule before it starts; its start and end after it closes. Not every attempt: the count and the last failure | Runs again after its timeout | [Temporal: events](https://docs.temporal.io/references/events#activitytaskstarted), [activity failures](https://docs.temporal.io/encyclopedia/detecting-activity-failures) |
| Hatchet | Before it starts, and after it ends | Runs again on another worker | [Hatchet: guarantees](https://docs.hatchet.run/v1/architecture-and-guarantees) |
| Inngest | After it ends | Runs again, 4 retries by default | [Inngest: retries](https://www.inngest.com/docs/features/inngest-functions/error-retries/retries) |

## Queue

20,000 jobs are in the queue before the workers start. The number is finished jobs per second while the workers empty it, without the first and the last 10 % of the jobs. Every library uses the settings that its own docs give for speed.

### What a Job Gets in Each Library

Perennial is the only library here with "yes" in every yes-or-no column. This is what a job gets in each library, at the version that ran and with the broker of the tables below:

| Library | Keeps the return value | Types of input and result checked | Idempotency key on send | Every attempt on record | Worker dies during a job | Late worker cannot overwrite | Durable multi-step workflows | Send in your own transaction | Web UI for the runs |
|---|---|---|---|---|---|---|---|---|---|
| **Perennial** 0.10.0 | [**yes**](/perennial/tasks/retrieving-results/#waiting-for-the-end), in PostgreSQL, 7 days by default | [**yes**](/perennial/tasks/errors/), by the type checker and at run time | [**yes**](/perennial/tasks/sending-tasks/#keys), also after the end, for a time that you set | [**yes**](/perennial/tasks/retrieving-results/#input-and-attempts), with start, end and cause | [The loss is recorded](/perennial/workers/heartbeats-recovery/#what-a-lost-run-does-with-a-retry-policy). It runs again only when its retry policy allows it, so no side effect runs a second time without your choice | [**yes**](/perennial/concepts/fencing-token/#why-and-when), [every late write to its tables is refused](/perennial/concepts/guarantees/#guarantee-late-write-refused) | [**yes**](/perennial/concepts/workflows/durable-functions/), durable functions and graphs | [**yes**](/perennial/operations/send-in-your-transaction/) | [**yes**](/perennial/monitoring/web-ui-overview/), in the library |
| ArdiQ 1.2.1 | [**yes**](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/results.md#fetching-the-result), in Redis, 5 minutes by default | [partly](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/tasks.md#type-checking), the input, by the type checker | [partly](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/enqueuing.md#unique-tasks), until the job ends | [no](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/results.md#the-taskresult), a count only | [Runs again](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/architecture.md#delivery-semantics-at-least-once), after 60 s by default | [no](https://github.com/17tayyy/ardiq/blob/v1.2.1/core/src/queue.rs#L564), it writes its result | [no](https://github.com/17tayyy/ardiq/blob/v1.2.1/README.md#features) | [no](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/introduction.md?plain=1#L64), Redis only | [no](https://github.com/17tayyy/ardiq/blob/v1.2.1/README.md#features), a status command |
| AsyncTasQ 1.7.0 | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/src/asynctasq/drivers/redis_driver.py#L243) | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/src/asynctasq/tasks/types/function_task.py#L226) | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/src/asynctasq/core/dispatcher.py#L100), each send gets a new id | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/docs/monitoring.md#event-types), live events only | [Is not run again](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/src/asynctasq/drivers/redis_driver.py#L178), it stays in the list of running jobs | [no such case](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/src/asynctasq/drivers/redis_driver.py#L178), a lost job is not run again | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/README.md#roadmap), on its roadmap | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/docs/queue-drivers.md#redis-driver) | [partly](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/docs/monitoring.md#integration-with-asynctasq-monitor), a separate package |
| Celery 5.7.0 | [**yes**](https://docs.celeryq.dev/en/v5.7.0/userguide/configuration.html#result-expires), in Redis, 1 day by default | [partly](https://docs.celeryq.dev/en/v5.7.0/userguide/tasks.html#argument-validation-with-pydantic), at run time, with `pydantic=True` | [no](https://docs.celeryq.dev/en/v5.7.0/faq.html#can-i-use-natural-task-ids), a repeated id is undefined | [no](https://docs.celeryq.dev/en/v5.7.0/userguide/tasks.html#states), the last state only | [Is lost by default](https://docs.celeryq.dev/en/v5.7.0/getting-started/backends-and-brokers/redis.html#visibility-timeout). Runs again after 1 hour with late acknowledgement | [partly](https://github.com/celery/celery/blob/v5.7.0/celery/backends/base.py#L1369), a stored success stays | [partly](https://docs.celeryq.dev/en/v5.7.0/userguide/canvas.html), chains, groups and chords | [partly](https://docs.celeryq.dev/en/v5.7.0/userguide/tasks.html#database-transactions), sends after the commit, with Django | [partly](https://docs.celeryq.dev/en/v5.7.0/userguide/monitoring.html#flower-real-time-celery-web-monitor), Flower, a separate package |
| Dramatiq 2.2.1 | [**yes**](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/docs/source/cookbook.rst#storing-message-results), in Redis, 10 minutes by default | [partly](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/actor.py#L140), the input, by the type checker | [no](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/brokers/redis/dispatch.lua#L145) | [no](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/middleware/retries.py#L111), a count and the last error | [Runs again](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/brokers/redis.py#L79), after 60 s by default | [no](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/results/backends/redis.py#L105), it writes its result | [partly](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/docs/source/cookbook.rst#pipelines), pipelines and groups | [no](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/docs/source/reference.rst#brokers), RabbitMQ or Redis only | [no](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/docs/source/advanced.rst#grafana-dashboard), metrics for Grafana |
| Huey 3.5.4 | [**yes**](https://github.com/coleifer/huey/blob/3.5.4/docs/api.rst?plain=1#L899), in Redis, until it is read | [no](https://github.com/coleifer/huey/blob/3.5.4/huey/api.py#L1038) | [no](https://github.com/coleifer/huey/blob/3.5.4/docs/recipes.rst#task-deduplication), a recipe skips a repeat while the first one runs | [partly](https://github.com/coleifer/huey/blob/3.5.4/docs/stats.rst?plain=1#L58), an event log that you turn on | [Is lost](https://github.com/coleifer/huey/blob/3.5.4/docs/deployment.rst?plain=1#L62) | [no such case](https://github.com/coleifer/huey/blob/3.5.4/docs/consumer.rst?plain=1#L265), a lost job is not run again | [partly](https://github.com/coleifer/huey/blob/3.5.4/docs/api.rst?plain=1#L785), pipelines, groups and chords | [partly](https://github.com/coleifer/huey/blob/3.5.4/docs/django.rst?plain=1#L332), sends after the commit, with Django | [**yes**](https://github.com/coleifer/huey/blob/3.5.4/docs/django.rst#admin-dashboard), in the admin of Django or Flask-Peewee |
| pgqueuer 2.0.0, 2.4.0 | [no](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/getting-started/when-to-use.md#use-a-different-design-when), the final status | [no](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/getting-started/when-to-use.md#use-a-different-design-when), the payload is bytes | [partly](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/guides/reliability.md#idempotency), until the job ends | [partly](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/guides/retry.md#traceability), each end with its error; a crash leaves none | [Runs again](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/guides/heartbeat.md#heartbeat-timeout), after 30 s by default | [**yes**](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/guides/reliability.md#worker-crash-recovery-stalled-jobs), a late result is dropped | [no](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/getting-started/when-to-use.md#use-a-different-design-when) | [**yes**](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/comparisons/celery-comparison.md) | [**yes**](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/integrations/web-dashboard.md), in the library |
| Procrastinate 3.11.0, 3.12.0 | [no](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/quickstart.md?plain=1#L103), only in the log text | [partly](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/procrastinate/tasks.py#L189), the input, by the type checker | [partly](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto/advanced/queueing_locks.md), while the job waits | [partly](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto/advanced/events.md), start and end, not the error | [Stays marked as running](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto/production/retry_stalled_jobs.md), until a periodic task that you add retries it | [no](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/procrastinate/sql/schema.sql#L302), it ends the job by the id alone | [no](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto_index.md) | [**yes**](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto/production/external_connection.md) | [partly](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto/django/models.md), the tables in the Django admin |
| RQ 3.0.0 | [**yes**](https://github.com/rq/rq/blob/v3.0/docs/docs/results.md#job-results), in Redis, 500 s by default | [no](https://github.com/rq/rq/blob/v3.0/rq/queue.py#L1083) | [**yes**](https://github.com/rq/rq/blob/v3.0/docs/docs/index.md#unique-jobs), until the job is deleted | [partly](https://github.com/rq/rq/blob/v3.0/rq/worker/base.py#L767), the last 10; an error that is retried leaves none | [Ends as failed](https://github.com/rq/rq/blob/v3.0/rq/registry.py#L312). It runs again if it has retries left | [no](https://github.com/rq/rq/blob/v3.0/rq/job.py#L1637), it writes its result | [partly](https://github.com/rq/rq/blob/v3.0/docs/docs/index.md#job-dependencies), a job can wait for other jobs | [no](https://github.com/rq/rq/blob/v3.0/docs/docs/connections.md), Redis only | [partly](https://github.com/rq/rq/blob/v3.0/docs/docs/monitoring.md), RQ Dashboard, a separate package |
| Taskiq 0.13.0 | [**yes**](https://github.com/taskiq-python/taskiq-redis/blob/1.2.4/README.md#redisasyncresultbackend-configuration), in Redis, with no end by default | [partly](https://github.com/taskiq-python/taskiq/blob/0.13.0/docs/guide/cli.md#type-casts), the input, by the type checker; a wrong value still runs | [no](https://github.com/taskiq-python/taskiq/blob/0.13.0/taskiq/kicker.py#L68), a repeated id is not checked | [no](https://github.com/taskiq-python/taskiq/blob/0.13.0/taskiq/result/result.py#L19), the last result | [Runs again](https://github.com/taskiq-python/taskiq-redis/blob/1.2.4/taskiq_redis/redis_broker.py#L304), after 10 minutes by default, with Redis streams | [no](https://github.com/taskiq-python/taskiq-redis/blob/1.2.4/taskiq_redis/redis_backend.py#L94), it writes its result | [partly](https://github.com/taskiq-python/taskiq/blob/0.13.0/docs/extending-taskiq/middleware.md?plain=1#L31), pipelines, a separate package | [no](https://github.com/taskiq-python/taskiq/blob/0.13.0/docs/available-components/brokers.md) | [no](https://github.com/taskiq-python/taskiq/blob/0.13.0/docs/available-components/middlewares.md#prometheus-middleware), metrics for Prometheus |

"Runs again" means that the side effects of the job can happen twice.

The [Guarantees](/perennial/concepts/guarantees/) page has the preconditions and the tests behind these answers of Perennial:

- idempotency key on send: [a key conflict writes nothing](/perennial/concepts/guarantees/#guarantee-key-conflict-writes-nothing), and [a key replays inside its keep window](/perennial/concepts/guarantees/#guarantee-key-replay-window)
- every attempt on record, and a worker that dies during a job: [an attempt that is lost with its worker](/perennial/concepts/guarantees/#guarantee-attempt-lost-with-worker)
- send in your own transaction: [without a key](/perennial/concepts/guarantees/#guarantee-unkeyed-send-in-transaction), and [with a key](/perennial/concepts/guarantees/#guarantee-keyed-send-start-signal-in-transaction), which a relay applies after your commit

Each cell links to its source: the docs or the code of that version. "Partly" says what is missing or what you must add. "No" means that the docs and the code of that version have no such part. A separate package counts only when the docs of the library name it.

### No work, 8 processes × 1 job each

8 processes run one job each at a time. The jobs do no work.

- **Jobs per second** is the steady rate, without the first and the last 10 % of the jobs. **Whole queue** is the rate from the first job to the last one.
- **First job after** is the time from the start of the worker program to its first job.
- **Jobs lost** and **jobs run twice** count, in all rounds of the row, the jobs that never ended and the jobs that ended more than once.

| Library | Version | Broker | Jobs per second | Whole queue, jobs per second | First job after, s | Jobs lost | Jobs run twice |
|---|---|---|---:|---:|---:|---:|---:|
| **Perennial, Rust client** | 0.10.0 | PostgreSQL | 8,754 | 8,585 | 0.07 | 0 | 0 |
| ArdiQ | 1.2.1 | Redis | 7,578 | 7,557 | 0.38 | 0 | 0 |
| **Perennial, Python client** | 0.10.0 | PostgreSQL | 6,905 | 6,979 | 0.87 | 0 | 0 |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | PostgreSQL | 5,726 | 5,821 | 0.31 | 0 | 0 |
| Procrastinate | 3.11.0 | PostgreSQL | 3,304 | 3,279 | 0.33 | 0 | 0 |
| Procrastinate | 3.12.0 | PostgreSQL | 3,182 | 3,164 | 0.34 | 0 | 0 |
| Dramatiq | 2.2.1 | Redis | 2,202 | 2,201 | 0.28 | 0 | 0 |
| Taskiq | 0.13.0 | Redis | 2,118 | 2,111 | 0.32 | 0 | 0 |
| AsyncTasQ | 1.7.0 | Redis | 1,822 | 1,878 | 0.73 | 0 | 0 |
| Celery | 5.7.0 | Redis | 1,429 | 1,443 | 1.72 | 0 | 0 |
| pgqueuer | 2.0.0 | PostgreSQL | 1,353 | 1,362 | 0.50 | 0 | 0 |
| pgqueuer | 2.4.0 | PostgreSQL | 1,288 | 1,288 | 0.50 | 0 | 0 |
| RQ | 3.0.0 | Redis | 549 | 547 | 0.27 | 0 | 0 |
| Huey | 3.5.4 | Redis | 399 | 496 | 0.22 | 0 | 0 |

The Rust client of Perennial is the fastest here, and ArdiQ is next. The Rust client has 2.6 times the speed of the next library on PostgreSQL, the Python client 2.1 times.

### No work, 8 processes × 100 jobs each

8 processes run 100 jobs each at a time, as coroutines or greenlets. The jobs do no work.

| Library | Version | Broker | Jobs per second | Whole queue, jobs per second | First job after, s | Jobs lost | Jobs run twice |
|---|---|---|---:|---:|---:|---:|---:|
| AsyncTasQ | 1.7.0 | Redis | 41,573 | 39,333 | 0.41 | 0 | 0 |
| pgqueuer | 2.4.0 | PostgreSQL | 28,332 | 26,947 | 0.49 | 0 | 0 |
| ArdiQ | 1.2.1 | Redis | 28,216 | 27,257 | 0.38 | 0 | 0 |
| Dramatiq | 2.2.1 | Redis | 23,819 | 18,862 | 0.32 | 0 | 0 |
| **Perennial, Python client** | 0.10.0 | PostgreSQL | 21,606 | 21,071 | 0.92 | 0 | 0 |
| **Perennial, Rust client** | 0.10.0 | PostgreSQL | 21,433 | 20,838 | 0.11 | 0 | 0 |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | PostgreSQL | 21,333 | 20,885 | 0.35 | 0 | 0 |
| Huey | 3.5.4 | Redis | 18,961 | 18,603 | 0.42 | 0 | 0 |
| Taskiq | 0.13.0 | Redis | 14,349 | 14,125 | 0.33 | 0 | 0 |
| pgqueuer | 2.0.0 | PostgreSQL | 12,295 | 11,024 | 0.52 | 0 | 0 |
| Procrastinate | 3.11.0 | PostgreSQL | 4,093 | 4,025 | 0.33 | 0 | 0 |
| Procrastinate | 3.12.0 | PostgreSQL | 3,684 | 3,649 | 0.35 | 0 | 0 |
| Celery | 5.7.0 | Redis | 2,232 | 2,221 | 1.55 | 0 | 0 |

### Mixed I/O and CPU jobs

18,000 jobs wait 100 ms for an HTTP answer, and 2,000 jobs use a processor for about 100 ms.

| Library | Version | Broker | Jobs per second | Whole queue, jobs per second | First job after, s | Jobs lost | Jobs run twice |
|---|---|---|---:|---:|---:|---:|---:|
| AsyncTasQ | 1.7.0 | Redis | 1,008 | 467 | 0.30 | 0 | 0 |
| ArdiQ | 1.2.1 | Redis | 987 | 473 | 0.18 | 0 | 0 |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | PostgreSQL | 982 | 757 | 0.31 | 0 | 0 |
| pgqueuer | 2.0.0 | PostgreSQL | 963 | 458 | 0.51 | 0 | 0 |
| **Perennial, Python client** | 0.10.0 | PostgreSQL | 960 | 452 | 0.87 | 0 | 0 |
| **Perennial, Rust client** | 0.10.0 | PostgreSQL | 955 | 766 | 0.08 | 0 | 0 |
| pgqueuer | 2.4.0 | PostgreSQL | 942 | 467 | 0.52 | 0 | 0 |
| Dramatiq | 2.2.1 | Redis | 696 | 446 | 0.27 | 0 | 0 |
| Huey | 3.5.4 | Redis | 688 | 515 | 0.23 | 0 | 0 |
| Taskiq | 0.13.0 | Redis | 640 | 495 | 0.33 | 0 | 0 |
| Procrastinate | 3.11.0 | PostgreSQL | 437 | 426 | 0.36 | 0 | 0 |
| RQ | 3.0.0 | Redis | 426 | 255 | 0.30 | 0 | 0 |
| Procrastinate | 3.12.0 | PostgreSQL | 399 | 395 | 0.37 | 0 | 0 |
| Celery | 5.7.0 | Redis | 299 | 300 | 1.41 | 0 | 0 |

With real work, the work sets the limit and not the queue: the first seven are close to each other. The CPU job is lighter for the TypeScript and Rust clients, because the Python loop is slower when two processes share a core. That shows in the column "Whole queue".

```sh
./bench run queue                          # every library
./bench run queue perennial procrastinate  # some of them
```

## CPU and Memory

![With 96 runs open, Perennial's inline steps against Temporal's activities, both with Python: 8.23 times less CPU for a step (2.157 ms against 17.75 ms), 1.45 times less memory (959 MiB against 1,392 MiB), 6.34 times shorter p99 of a run (379.3 ms against 2,406.1 ms), 5.56 times more runs per second (340 runs/s against 61.2 runs/s). Durable steps for each second of one CPU core: Perennial 0.10.0 with inline steps 463.5, Perennial 0.10.0 with queued steps 152.6, Temporal 1.33.0 with activities 56.35, Hatchet SDK 2.2.0 with child tasks 30.24.](../../../../docs/assets/readme/resource-efficiency-tiles.png)

Two engines with the same speed can need very different servers. These tables show what the workers and the servers of each engine use while they work.

**Read [what a job gets in each library](#what-a-job-gets-in-each-library) first.** An engine that records less also uses less. So read each number together with the last column, which says what the
engine or library keeps for a step or a job. Each table has two groups, because their promises differ: for a step, if it is on record before it runs; for a job, if it is on disk before the library answers.

- **Workers** are all processes that run your code, with their child processes. **Servers** are PostgreSQL, Redis and the engine's own server.
- **CPU** is processor time for one step or one job. **Memory** is PSS, so a page that several processes share counts once. The page cache is not in it.
- Each row is the median of the rounds of its best session of two. The speed is the speed of these same rounds, so for the other engines it can differ from the tables above, which use more sessions.
- The fastest queue rounds last less than 1 second and have only 2 to 5 memory samples. The durable rounds have 30.

### What the Tables Show

The lines on durable functions compare only engines that have every step on record before it runs: Perennial, Temporal with activities, and Hatchet. DBOS, Temporal with local activities and Inngest have a step on record only after it ends. They are in tables of their own.

- **Inline steps, CPU:** Perennial uses 2.052 ms for a step with 8 open runs and 2.157 ms with 96. Temporal's activities use 17.33 and 17.75 ms: 8.45 and 8.23 times as much. An inline step runs in the process of the function, and an activity goes to a worker.
- **Dispatched steps, CPU:** Perennial uses 8.64 and 6.55 ms, Temporal's activities 17.3 and 17.7, Hatchet 47.4 and 33.1.
- **Worker memory:** the Python workers of Perennial use 226 to 251 MiB, the workers of Temporal's activities 333 to 385, those of Hatchet 838 to 851.
- **The Rust client** has the lowest worker memory in every table, durable and queue: 44 to 106 MiB. With 1 job in each process Huey is close to it.
- **Queue on PostgreSQL:** Perennial has the lowest server memory of the libraries on PostgreSQL. The libraries on Redis use less server memory; Redis runs here with its
  default snapshots, and PostgreSQL writes each commit to disk.
- **What costs memory:** with 96 open runs, PostgreSQL uses 650 to 718 MiB for Perennial, because each of its 64 to 78 connections keeps its own query plans. In the queue tables the
  Python and TypeScript workers use more memory than those of most other libraries.
- **Mixed chart:** the CPU job is lighter for the TypeScript and Rust clients: the Python loop is slower when two processes share a core. So compare their worker CPU
  there only with each other.

### Durable functions, 8 open runs

**Every step on record before it runs**

| | Version | A step runs | Runs/s | Total CPU, ms per step | Worker CPU, ms per step | Worker memory, MiB | Server CPU, ms per step | Server memory, MiB | What it keeps |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| **Perennial, Rust client** | 0.10.0 | in the process of the function | 318 | 1.73 | 0.37 | 60.8 | 1.37 | 402 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| **Perennial, Python client** | 0.10.0 | in the process of the function | 293 | 2.05 | 0.66 | 226 | 1.39 | 411 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | in the process of the function | 290 | 2.13 | 0.70 | 451 | 1.43 | 408 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| **Perennial, Rust client** | 0.10.0 | dispatched to a worker | 73.9 | 7.55 | 2.06 | 65.7 | 5.50 | 404 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | dispatched to a worker | 71.1 | 8.79 | 3.00 | 392 | 5.78 | 393 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| **Perennial, Python client** | 0.10.0 | dispatched to a worker | 70.8 | 8.64 | 2.93 | 229 | 5.71 | 419 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| Temporal, default limits | 1.33.0 | dispatched to a worker | 47.7 | 17.3 | 4.24 | 333 | 13.1 | 811 | On record: the schedule before it starts, and the last attempt at the end. After a crash: runs again after its timeout |
| Hatchet | SDK 2.2.0 | dispatched to a worker | 15.2 | 47.4 | 8.04 | 838 | 39.4 | 856 | On record: the step, before it starts and after it ends. After a crash: runs again on another worker |

**A step on record only after it ends: another job, so no comparison with Perennial**

| | Version | A step runs | Runs/s | Total CPU, ms per step | Worker CPU, ms per step | Worker memory, MiB | Server CPU, ms per step | Server memory, MiB | What it keeps |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| DBOS | 3.9.0 | in the process of the function | 443 | 1.57 | 1.22 | 416 | 0.35 | 200 | On record: the result, after the step ends. After a crash: runs again |
| Temporal, local activities | 1.33.0 | in the process of the function | 156 | 4.83 | 2.61 | 339 | 2.23 | 807 | On record: the results of all 10 steps together, at the end. After a crash: runs again, with the finished steps of the same workflow task |
| Inngest, Python | 1.57.0 | dispatched to a worker | 4.83 | 13.2 | 2.71 | 332 | 10.5 | 254 | On record: the result, after the step ends. After a crash: runs again, 4 retries by default |

### Durable functions, 96 open runs

**Every step on record before it runs**

| | Version | A step runs | Runs/s | Total CPU, ms per step | Worker CPU, ms per step | Worker memory, MiB | Server CPU, ms per step | Server memory, MiB | What it keeps |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| **Perennial, Rust client** | 0.10.0 | in the process of the function | 345 | 1.89 | 0.37 | 88.2 | 1.52 | 697 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| **Perennial, Python client** | 0.10.0 | in the process of the function | 340 | 2.16 | 0.59 | 240 | 1.56 | 718 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | in the process of the function | 340 | 2.21 | 0.65 | 489 | 1.56 | 686 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| **Perennial, Python client** | 0.10.0 | dispatched to a worker | 135 | 6.55 | 2.46 | 251 | 4.08 | 666 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | dispatched to a worker | 134 | 6.65 | 2.54 | 656 | 4.11 | 702 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| **Perennial, Rust client** | 0.10.0 | dispatched to a worker | 132 | 5.75 | 1.74 | 106 | 4.01 | 650 | On record: every attempt, from before it starts. After a crash: a recorded loss, then your retry policy decides |
| Temporal, raised limits | 1.33.0 | dispatched to a worker | 61.2 | 17.7 | 4.48 | 385 | 13.3 | 1,007 | On record: the schedule before it starts, and the last attempt at the end. After a crash: runs again after its timeout |
| Temporal, default limits | 1.33.0 | dispatched to a worker | 54.3 | 18.8 | 4.70 | 383 | 14.1 | 968 | On record: the schedule before it starts, and the last attempt at the end. After a crash: runs again after its timeout |
| Hatchet | SDK 2.2.0 | dispatched to a worker | 25.8 | 33.1 | 7.31 | 851 | 25.7 | 1,178 | On record: the step, before it starts and after it ends. After a crash: runs again on another worker |

**A step on record only after it ends: another job, so no comparison with Perennial**

| | Version | A step runs | Runs/s | Total CPU, ms per step | Worker CPU, ms per step | Worker memory, MiB | Server CPU, ms per step | Server memory, MiB | What it keeps |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| DBOS | 3.9.0 | in the process of the function | 457 | 2.12 | 1.64 | 430 | 0.47 | 433 | On record: the result, after the step ends. After a crash: runs again |
| Temporal, local activities | 1.33.0 | in the process of the function | 199 | 4.83 | 2.67 | 408 | 2.17 | 898 | On record: the results of all 10 steps together, at the end. After a crash: runs again, with the finished steps of the same workflow task |
| Inngest, Python | 1.57.0 | dispatched to a worker | 34.8 | 12.7 | 2.09 | 335 | 10.6 | 331 | On record: the result, after the step ends. After a crash: runs again, 4 retries by default |

### Queue: no work, 8 processes × 1 job each

**On PostgreSQL: the job is on disk before the library answers**

| | Version | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | What it keeps |
|---|---|---:|---:|---:|---:|---:|---|
| **Perennial, Rust client** | 0.10.0 | 8,754 | 0.23 | 44.0 | 0.35 | 140 | Result: kept. Attempts: every one, with start, end and cause. Late worker: refused. Lost job: recorded, then your retry policy decides |
| **Perennial, Python client** | 0.10.0 | 6,905 | 0.50 | 306 | 0.42 | 139 | Result: kept. Attempts: every one, with start, end and cause. Late worker: refused. Lost job: recorded, then your retry policy decides |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | 5,726 | 0.81 | 293 | 0.51 | 140 | Result: kept. Attempts: every one, with start, end and cause. Late worker: refused. Lost job: recorded, then your retry policy decides |
| Procrastinate | 3.11.0 | 3,304 | 0.87 | 265 | 1.11 | 163 | Result: not kept. Attempts: start and end, without the error. Late worker: accepted, it ends the job by its id alone. Lost job: stays marked as running, until a task that you add retries it |
| Procrastinate | 3.12.0 | 3,182 | 0.94 | 265 | 1.13 | 163 | Result: not kept. Attempts: start and end, without the error. Late worker: accepted, it ends the job by its id alone. Lost job: stays marked as running, until a task that you add retries it |
| pgqueuer | 2.0.0 | 1,353 | 1.32 | 348 | 3.83 | 221 | Result: the final status only. Attempts: each end, but no crash. Late worker: refused. Lost job: runs again |
| pgqueuer | 2.4.0 | 1,288 | 1.22 | 327 | 4.12 | 194 | Result: the final status only. Attempts: each end, but no crash. Late worker: refused. Lost job: runs again |

**On Redis: the job is in the memory of the server when the library answers**

| | Version | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | What it keeps |
|---|---|---:|---:|---:|---:|---:|---|
| ArdiQ | 1.2.1 | 7,578 | 0.54 | 231 | 0.13 | 15.8 | Result: kept. Attempts: a count. Late worker: can overwrite the result. Lost job: runs again |
| Dramatiq | 2.2.1 | 2,202 | 0.29 | 239 | 0.06 | 19.3 | Result: kept. Attempts: a count and the last error. Late worker: can overwrite the result. Lost job: runs again |
| Taskiq | 0.13.0 | 2,118 | 0.58 | 89.1 | 0.04 | 15.0 | Result: kept. Attempts: the last result. Late worker: can overwrite the result. Lost job: runs again |
| AsyncTasQ | 1.7.0 | 1,822 | 1.46 | 374 | 0.04 | 16.9 | Result: not kept. Attempts: live events only. Late worker: no such case. Lost job: not run again |
| Celery | 5.7.0 | 1,429 | 0.95 | 268 | 0.09 | 30.6 | Result: kept. Attempts: the last state. Late worker: a stored success stays. Lost job: lost by default |
| RQ | 3.0.0 | 546 | 13.8 | 110 | 0.50 | 67.4 | Result: kept. Attempts: the last 10, without an error that is retried. Late worker: can overwrite the result. Lost job: ends as failed, runs again if it has retries left |
| Huey | 3.5.4 | 399 | 0.25 | 47.1 | 0.06 | 12.7 | Result: kept until it is read. Attempts: an event log that you turn on. Late worker: no such case. Lost job: lost |

### Queue: no work, 8 processes × 100 jobs each

**On PostgreSQL: the job is on disk before the library answers**

| | Version | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | What it keeps |
|---|---|---:|---:|---:|---:|---:|---|
| pgqueuer | 2.4.0 | 28,332 | 0.08 | 334 | 0.18 | 209 | Result: the final status only. Attempts: each end, but no crash. Late worker: refused. Lost job: runs again |
| **Perennial, Python client** | 0.10.0 | 21,606 | 0.13 | 348 | 0.14 | 159 | Result: kept. Attempts: every one, with start, end and cause. Late worker: refused. Lost job: recorded, then your retry policy decides |
| **Perennial, Rust client** | 0.10.0 | 21,433 | 0.09 | 93.8 | 0.14 | 160 | Result: kept. Attempts: every one, with start, end and cause. Late worker: refused. Lost job: recorded, then your retry policy decides |
| **Perennial, TypeScript client (Bun)** | 0.10.0 | 21,333 | 0.20 | 412 | 0.15 | 161 | Result: kept. Attempts: every one, with start, end and cause. Late worker: refused. Lost job: recorded, then your retry policy decides |
| pgqueuer | 2.0.0 | 12,295 | 0.17 | 329 | 0.49 | 504 | Result: the final status only. Attempts: each end, but no crash. Late worker: refused. Lost job: runs again |
| Procrastinate | 3.11.0 | 4,093 | 0.82 | 265 | 1.07 | 176 | Result: not kept. Attempts: start and end, without the error. Late worker: accepted, it ends the job by its id alone. Lost job: stays marked as running, until a task that you add retries it |
| Procrastinate | 3.12.0 | 3,684 | 0.93 | 266 | 1.18 | 177 | Result: not kept. Attempts: start and end, without the error. Late worker: accepted, it ends the job by its id alone. Lost job: stays marked as running, until a task that you add retries it |

**On Redis: the job is in the memory of the server when the library answers**

| | Version | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | What it keeps |
|---|---|---:|---:|---:|---:|---:|---|
| AsyncTasQ | 1.7.0 | 41,573 | 0.19 | 346 | 0.02 | 17.7 | Result: not kept. Attempts: live events only. Late worker: no such case. Lost job: not run again |
| ArdiQ | 1.2.1 | 26,734 | 0.13 | 249 | 0.03 | 17.0 | Result: kept. Attempts: a count. Late worker: can overwrite the result. Lost job: runs again |
| Dramatiq | 2.2.1 | 23,819 | 0.41 | 288 | 0.05 | 34.9 | Result: kept. Attempts: a count and the last error. Late worker: can overwrite the result. Lost job: runs again |
| Huey | 3.5.4 | 18,961 | 0.38 | 295 | 0.05 | 21.1 | Result: kept until it is read. Attempts: an event log that you turn on. Late worker: no such case. Lost job: lost |
| Taskiq | 0.13.0 | 14,349 | 0.54 | 218 | 0.03 | 16.1 | Result: kept. Attempts: the last result. Late worker: can overwrite the result. Lost job: runs again |
| Celery | 5.7.0 | 2,214 | 3.58 | 438 | 0.19 | 43.9 | Result: kept. Attempts: the last state. Late worker: a stored success stays. Lost job: lost by default |

### Queue: mixed I/O and CPU jobs

**On PostgreSQL: the job is on disk before the library answers**

| | Version | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | What it keeps |
|---|---|---:|---:|---:|---:|---:|---|
| **Perennial, TypeScript client (Bun)** | 0.10.0 | 982 | 10.5 | 327 | 0.58 | 171 | Result: kept. Attempts: every one, with start, end and cause. Late worker: refused. Lost job: recorded, then your retry policy decides |
| pgqueuer | 2.0.0 | 963 | 15.9 | 346 | 0.85 | 282 | Result: the final status only. Attempts: each end, but no crash. Late worker: refused. Lost job: runs again |
| **Perennial, Python client** | 0.10.0 | 960 | 17.5 | 343 | 0.81 | 166 | Result: kept. Attempts: every one, with start, end and cause. Late worker: refused. Lost job: recorded, then your retry policy decides |
| **Perennial, Rust client** | 0.10.0 | 955 | 10.2 | 70.3 | 0.52 | 164 | Result: kept. Attempts: every one, with start, end and cause. Late worker: refused. Lost job: recorded, then your retry policy decides |
| pgqueuer | 2.4.0 | 942 | 16.8 | 368 | 0.89 | 226 | Result: the final status only. Attempts: each end, but no crash. Late worker: refused. Lost job: runs again |
| Procrastinate | 3.11.0 | 437 | 17.5 | 297 | 1.06 | 205 | Result: not kept. Attempts: start and end, without the error. Late worker: accepted, it ends the job by its id alone. Lost job: stays marked as running, until a task that you add retries it |
| Procrastinate | 3.12.0 | 399 | 17.4 | 297 | 1.32 | 200 | Result: not kept. Attempts: start and end, without the error. Late worker: accepted, it ends the job by its id alone. Lost job: stays marked as running, until a task that you add retries it |

**On Redis: the job is in the memory of the server when the library answers**

| | Version | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | What it keeps |
|---|---|---:|---:|---:|---:|---:|---|
| AsyncTasQ | 1.7.0 | 1,008 | 16.9 | 417 | 0.05 | 14.9 | Result: not kept. Attempts: live events only. Late worker: no such case. Lost job: not run again |
| ArdiQ | 1.2.1 | 987 | 16.8 | 258 | 0.12 | 17.4 | Result: kept. Attempts: a count. Late worker: can overwrite the result. Lost job: runs again |
| Dramatiq | 2.2.1 | 696 | 17.9 | 290 | 0.08 | 19.2 | Result: kept. Attempts: a count and the last error. Late worker: can overwrite the result. Lost job: runs again |
| Huey | 3.5.4 | 669 | 16.9 | 133 | 0.08 | 13.4 | Result: kept until it is read. Attempts: an event log that you turn on. Late worker: no such case. Lost job: lost |
| Taskiq | 0.13.0 | 609 | 17.5 | 150 | 0.05 | 18.5 | Result: kept. Attempts: the last result. Late worker: can overwrite the result. Lost job: runs again |
| RQ | 3.0.0 | 381 | 34.3 | 1,021 | 0.64 | 112 | Result: kept. Attempts: the last 10, without an error that is retried. Late worker: can overwrite the result. Lost job: ends as failed, runs again if it has retries left |
| Celery | 5.7.0 | 291 | 19.4 | 341 | 0.25 | 34.6 | Result: kept. Attempts: the last state. Late worker: a stored success stays. Lost job: lost by default |

## Conditions

| Condition | Value |
|-----------|-------|
| Server | A dedicated cloud server: 8 cores with 2 threads each (AMD EPYC-Milan), 64 GB memory |
| Processors | 3 cores for the database, 4 for the engine or library with its own server, 1 for the driver |
| PostgreSQL | 18, `max_connections = 200`, every other setting at its default |
| Processes | 8 for every engine and library |
| Perennial | 0.10.0. All three clients are built from commit `babc7e4f08`, which has the engine code of the release, with Bun 1.4.4 and rustc 1.95.0. For the durable functions: 1 worker, 8 shared async child processes, 100 seats each. The program of the Rust worker has 2 runtime threads |
| Durable functions | 3 rounds in each session. The engines of a session are mixed in each round. The sessions of Perennial have only its three clients. Perennial: the first 10 seconds are not counted, and the next 29.8 seconds are. The other engines: the first 5 seconds are not counted, and the next 29.8 seconds are |
| Queue | 3 to 6 rounds |
| Days and server | The rows ran on different days on the same server, whose speed changes by itself by up to 15 % between rounds. These queue rows ran on a second server of the same type: RQ with 1 job in each process; ArdiQ and Celery with 100 jobs in each process; Huey, Taskiq, RQ and Celery with mixed jobs |
| Checks | No other work on the server, no step run twice, no job lost, no job run twice |

DBOS starts its runs inside its own 8 processes. The other engines get each run from a driver process.

## Run It Yourself

You need a Linux server that does nothing else, with 8 cores and root access. The [README of the benchmark repository](https://github.com/suleymanozkeskin/perennial-benchmarks#run-it) has the set-up.

Compare the order and the ratios with this page, not the numbers: your processor and your disk are different. Run the engines that you compare in one command.
