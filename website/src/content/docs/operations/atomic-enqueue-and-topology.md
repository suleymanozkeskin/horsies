---
title: Atomic Enqueue and Topology
section: shared
summary: The two topologies of the horsies database and what each gives. What joins a caller transaction and what does not. The patterns for a send outside a transaction - send after commit, automatic resend, and an idempotency key.
related: [deployment-topology, send-in-your-transaction, rerun-in-your-transaction, ../concepts/guarantees, ../configuration/retention-config, ../tasks/sending-tasks, ../rust/tasks/sending-tasks, ../tasks/errors, ../monitoring/action-semantics]
tags: [operations, topology, enqueue, send_in, rerun_task_in, app_databases, command_result, idempotency, idempotency_key, resend_on_transient_error, transaction, isolation]
---

# Atomic Enqueue and Topology

A task can commit with the application write in one transaction. That needs the horsies tables in the database of the application transaction. A plain send does not join the transaction of its caller. It opens its own connection from the broker pool and commits on its own.

The API is on the client pages:

| Client | Send in a transaction | Rerun in a transaction |
| ------ | --------------------- | ---------------------- |
| Python | [Send in Your Transaction](/horsies/operations/send-in-your-transaction/) | [Rerun in Your Transaction](/horsies/operations/rerun-in-your-transaction/) |
| Rust | [Send in Your Transaction](/horsies/rust/operations/send-in-your-transaction/) | [Rerun in Your Transaction](/horsies/rust/operations/rerun-in-your-transaction/) |
| TypeScript | [Send in Your Transaction](/horsies/typescript/operations/send-in-your-transaction/) | [Rerun](/horsies/typescript/operations/rerun/) |

The plain send is on [Sending Tasks](/horsies/tasks/sending-tasks/#send-after-a-commit) (Python), [Sending Tasks](/horsies/rust/tasks/sending-tasks/) (Rust) and [Sending Tasks](/horsies/typescript/tasks/sending-tasks/) (TypeScript).

The recommended instance for the horsies database, its connections and its failover limits are on [Deployment Topology](/horsies/operations/deployment-topology/).

## Why and When

Read this page when a task must exist if, and only if, an application write is committed. Examples: a receipt after an order row, a sync job after a status change.

Two failure windows exist when the send and the application write are two transactions:

| Order | Failure | Result |
| ----- | ------- | ------ |
| Send, then commit | The commit fails | A task exists for a write that did not happen |
| Commit, then send | The send fails, or the process stops between the two | A write exists without its task |

Two ways close or narrow these windows:

- The horsies tables are in the application database. Send in the caller's transaction. Both windows close: the task and the write commit together, or neither exists.
- The horsies tables are in a separate database. Send after commit, with `resend_on_transient_error` and an idempotency key. The second window narrows. It does not close.

## The Two Topologies

A PostgreSQL transaction runs in one database. A task send in that transaction writes rows of the horsies tables. The topology decides if those tables are in the database of the application transaction.

| Topology | Where the horsies tables are | Send and rerun in the caller's transaction | Plain send |
| -------- | ---------------------------- | ------------------------------------------ | ---------- |
| Horsies tables in the app database | In the database of the application, as `SameAsHorsiesDatabase` (Python), `AppDatabase::same_as_horsies_database()` (Rust) or `AppDatabase.sameAsHorsiesDatabase()` (TypeScript) | Available. The task commits or rolls back with the caller's writes | Available |
| Separate horsies database | In a database that no application transaction uses. This holds also for a second database on the same PostgreSQL instance | Not available. The send in a transaction on the application database finds no horsies schema | Available. The application write and the enqueue are two transactions |

What the first topology gives:

- One commit for the application write and the task. After the commit, the task exists. After a rollback, or a connection lost before the commit, it does not exist.
- No window between the write and the send, and no resend logic for that window.

What the first topology costs:

- The horsies write load shares the instance with the application. The claim, the heartbeats, the attempt and the move to history are writes with a high rate of change. See [Use a Dedicated Instance](/horsies/operations/deployment-topology/#use-a-dedicated-instance).
- The commit durability settings of the horsies tables are the settings of the application database. See [Settings That Lose No Commit](/horsies/operations/deployment-topology/#settings-that-lose-no-commit).
- A caller transaction that sends holds a read lock on `horsies_release_line` until it ends. A release-line change waits for it. Keep these transactions short. See [What Joins a Caller Transaction](#what-joins-a-caller-transaction).
- The application role needs the privileges of the horsies functions and tables.

What the separate database gives:

- The connections, the WAL, the autovacuum workers and the commit settings of horsies are apart from the application.
- The horsies database can have its own replication settings.

What the separate database costs:

- No send or rerun in the caller's transaction. The application write and the enqueue are two transactions, on two databases.
- The patterns [Send After Commit](#send-after-commit), [Resend Transient Failures](#resend-transient-failures) and [Make the Send Repeatable](#make-the-send-repeatable-with-an-idempotency-key) apply.

A transaction on a database without the horsies schema gets the outcome `HorsiesSchemaMissing` (Python `TaskSendInHorsiesSchemaMissing`, TypeScript `horsiesSchemaMissing`). A transaction on a horsies database of another installation than the app's handle uses gets `TransactionOnOtherDatabase`. Both outcomes write nothing. `HorsiesSchemaMissing` is an SQL error: the transaction is aborted, so roll back. To reach either outcome, declare the app database as `SameAsHorsiesDatabase` and pass a transaction of the application database, which is not the horsies database.

A path for the separate database that joins the caller's transaction (an outbox that horsies applies later) is not built. No constructor, no setting and no command for it exist.

## What Joins a Caller Transaction

Two operations take the connection of the caller, in each of the three clients:

| Operation | Python | Rust | TypeScript |
| --------- | ------ | ---- | ---------- |
| Send a task | `task.send_in(AppTransaction(connection, database="core"), **inputs)`; `send_in_async` | `send_receipt::send_in(&app, &mut transaction, order_id)` | `app.sendIn({ transaction, database: "core" }, contract, input, options?)` |
| Rerun a terminal task | `app.rerun_task_in(AppTransaction(connection, database="core"), command, policy)`; `rerun_task_in_async` | `horsies::rerun::rerun_task_in(&app, &mut AppTransaction::new(&mut caller, &core), &command, &policy)` | `app.rerunTaskIn({ transaction, database: "core" }, command, policy)` |
| Read the answer after the commit | `app.command_result(command_id)`; `command_result_async` | `app.command_result(&command_id)` | `app.commandResult(commandId)` |

The app declares the database once, in `AppConfig.app_databases` (Python and Rust) or `appDatabases` (TypeScript). The call names the entry. An undeclared name gives `AppDatabaseNotDeclared` and no statement runs.

No other operation takes the caller's connection:

- A plain send and a delayed send take the task arguments only, and commit alone.
- A workflow start takes an optional workflow id only, and commits alone.
- A rerun outside a transaction (`rerun_task`) commits alone.

### The Rules of a Call

- The call commits nothing, rolls back nothing and changes no setting of the caller's transaction.
- After the caller's `COMMIT`, the task (or the recorded answer) exists, exactly once.
- After `ROLLBACK`, or a connection lost before `COMMIT`, neither exists. The key reservation of the send does not exist.
- The statement proves the release line and the installation of the database before it writes. On a mismatch it writes nothing.
- Every outcome that the statement knows is a returned row, not an SQL error. The caller's transaction stays usable after it.
- Three exits are SQL errors, and they abort the transaction. A missing horsies schema raises `42883` or `42P01`. A command id that is used already raises `23505`, which is a defect of the id source. An argument that the statement refuses raises `22023`.
- The call never sends again. A retry is the caller's retry of the whole transaction.
- A call that returns `Queued` has applied its command in the caller's transaction. A refusal that the statement knows never returns `Queued`.

### The Outcomes

| Outcome at the call | What it means | The caller's transaction after it | Retry rule |
| ------------------- | ------------- | --------------------------------- | ---------- |
| `Queued(command_id)` | The command is part of the caller's transaction. For an enqueue, the command id is the id of the new task. For a key replay, no task has the command id: the answer row names the first task of the key | Usable. The commit keeps the task or the answer | None |
| Refused: key conflict | The key holds another command's task | Usable. A commit records the refusal under `command_id`. A rollback removes it | `NEVER` |
| Refused: retention class not registered | The database has no class row for the retention of the send | Usable. Nothing is written | `IN_NEW_TRANSACTION`: send again in a new transaction after the class is registered |
| Refused (rerun only): source live, source absent, source corrupt, not eligible, input unavailable, input corrupt | The source of the rerun cannot be rerun | Usable. A commit records the refusal under `command_id` | `WHEN_CAUSE_CLEARS` for source live, else `NEVER` |
| Release line advanced | The database admits a newer release line than this build's | Usable. Nothing is written. Aborted when the function is missing | `NEVER` |
| Release line not yet advanced | The database does not admit this build's line yet | Usable. Nothing is written | `AFTER_LINE_SETTLES` |
| Transaction on another database | The database of the transaction is a horsies installation that the app's handle did not read | Usable. Nothing is written | `NEVER` |
| Sends suppressed, validation failed, payload too large, app database not declared, transaction not usable | The call stopped before any statement | Unchanged | `NEVER` |
| Blocking form on an event-loop thread (`AsyncContext`) | The blocking call cannot run on this thread | Unchanged | `USE_ASYNC_FORM`: use the async form |
| Handle connect failed | The app's handle could not connect, install the schema or read the installation id | Unchanged | `WHEN_CAUSE_CLEARS` or `NEVER` |
| Horsies schema missing | `42883` or `42P01`: no horsies schema, an older schema, or a `search_path` that does not reach it | Aborted. Roll back | `NEVER` |
| Release line not read | `42883` or `42P01`, and the read of the stored line failed | Aborted. Roll back | `WHEN_CAUSE_CLEARS` or `NEVER` |
| Statement failed | The driver reported another error | Aborted. Roll back | `WHOLE_TRANSACTION` for class `40` and `08`, the shutdown states `57P01`, `57P02`, `57P03`, the server-state codes `25006`, `25P03` and `58030`, and a lost connection. Else `DRIVER_RULE` |
| Row refused | The statement gave a row that does not fit the call | May have written. Roll back | `NEVER` |

The retry rule is a field of each error. `SendInRetry` has seven values: `NEVER`, `USE_ASYNC_FORM`, `WHEN_CAUSE_CLEARS`, `AFTER_LINE_SETTLES`, `IN_NEW_TRANSACTION`, `WHOLE_TRANSACTION` and `DRIVER_RULE`. `WHOLE_TRANSACTION` means: roll back and run the whole transaction again. After `25006` (a server that takes no writes during a failover), close the connection first: a pool keeps it, and the retry must reach the horsies primary. A transaction that you opened `READ ONLY`, or one on a replica, meets `25006` at every retry. The full table is on the client pages.

### The Answer After the Commit

`command_result` answers from the first source that holds the command id:

| Answer | When |
| ------ | ---- |
| Applied: enqueued | The task of the command exists, live or in history. After the history record is deleted, the answer is not recorded |
| Applied: key replayed | An answer row names the first task of the key |
| Refused | An answer row holds the refusal |
| Not recorded | The caller's transaction has not committed, it rolled back, the call wrote nothing, the task of the command is past its history retention, or the answer row is past its retention |
| Pending | Never, for a send or rerun in the caller's transaction on the horsies database |

`Not recorded` is final only after the session of the caller has ended on the server. After a lost reply to the `COMMIT`, `command_result` tells whether the transaction committed.

### Isolation Level

| Isolation level of the caller | Result |
| ----------------------------- | ------ |
| `READ COMMITTED` | The claim of a key reads committed state again, up to 3 rounds. If no round gives an answer, the claim raises `40001`. This is `WHOLE_TRANSACTION`, and it aborts the caller's transaction |
| `REPEATABLE READ`, `SERIALIZABLE` | The statement reads the snapshot of the caller's transaction. Another transaction can commit the key after that snapshot. The statement then fails with `40001`. The error is `WHOLE_TRANSACTION`. The retry answers with the key replay or the key conflict |
| `SERIALIZABLE` | `40001` can also come at the caller's `COMMIT`, outside the call |

One more rule follows from the snapshot. The statement reads the retention classes of the database in the snapshot of the caller. The schema install of the app's handle registers them, on its own connections. A class that the first install registers after the snapshot is not seen. The call is then refused with "retention class not registered".

Install the schema on the app's handle before the first transaction that sends or reruns: `app.install_schema_async()` (Python), `app.install_schema().await` (Rust), `await app.installSchema()` (TypeScript). A first install inside a running caller transaction also waits for the locks that the transaction holds on horsies tables.

### Locks, Time and Wake-up

- A keyed send that claims a new key holds the reservation row until the caller's transaction ends. Another send of the key waits for that end.
- A keyed send that replays the key, or is refused by it, holds the found reservation `FOR KEY SHARE`. The end of the key's task and other sends of the key do not wait for it.
- The caller's own `lock_timeout` and `statement_timeout` bound the wait. Horsies sets none in the caller's transaction. A send that waits has no other bound.
- The call holds `ACCESS SHARE` on `horsies_release_line` until the transaction ends. A release-line transition waits for it. While it waits, every writer of the fleet queues behind it, at most the `lock_timeout` of the transition.
- The due time of a delayed send counts from the statement, not from the commit. `good_until` is absolute.
- A worker claims the task only after the commit. The queue wait of the task includes the rest of the caller's transaction.
- The caller's transaction runs no `NOTIFY`: the insert stores the wake-up of the workers, and the app's handle sends it after it reads the commit, a few round trips later. See [Notifications](/horsies/internals/database-schema/#notifications).
- A transaction pooler in transaction mode serves the call when the driver runs the statement unnamed. Python with psycopg 3 does. Other drivers can prepare a named statement: see the client pages.

### Inside a Task Body

Send a follow-up task with an idempotency key made from the id of the running task. After a crash between the commit of the body and the end of the task, the retried body gets the key replay. It does not create a second follow-up.

## How To

### Send After Commit

Use this when the horsies tables are not in the database of the application transaction, or when the send is not part of a transaction.

Commit the application transaction. Then send. Handle the error result of the send: after a retryable enqueue failure, repeat the same send with the resend method of the client. The repeat has the same task id and payload.

### Resend Transient Failures

Set `resend_on_transient_error` in the app config. The default is off.

Rules:

- A send makes at most 4 broker calls: 1 first call and 3 resends.
- The wait before a resend starts at 200 ms and doubles. The maximum wait is 2000 ms.
- Only a retryable enqueue failure is resent. Every other error returns at once.
- All resends of one send use the same task id. A resend of an enqueue that did commit returns the same task, also after that task finished: the resend reads the task history and does not run the task a second time.
- The setting applies to sends and to delayed sends.

A resend lives inside one send call. It does not survive a process stop. If the process stops after the commit and before the send, no task exists.

### Make the Send Repeatable with an Idempotency Key

Pass an idempotency key in the send options. Derive the key from the application write, for example `receipt:{order_id}`. A repeat of the same send, from a job rerun or a second process, then returns the first task and does not enqueue a second one, while the key reservation exists.

Rules:

| Property | Value |
| -------- | ----- |
| Scope | The task name. Two task names can use the same key |
| Content | An opaque string. Horsies does not trim, fold case or normalize it |
| Size | 1 to 255 UTF-8 bytes. A key outside this range is an enqueue failure that is not retryable, and nothing is written |
| Same key, same command | The handle of the first task. The handle does not show that it was a repeat. In a caller's transaction the answer is the key replay |
| Same key, different command | An idempotency key conflict that names the first task |
| Rollback of the caller's transaction | The key reservation of a send in that transaction does not exist |

The key holds as long as its task is live (`PENDING`, `CLAIMED` or `RUNNING`). When the task reaches a terminal state, the key horizon starts. During the horizon, the key still returns the first task or a conflict. After the horizon, the key is free for a new request. A send with the key then starts a new task. This is not an error.

The horizon is the key's, else the task's, else the app's ([The Key Horizon](/horsies/tasks/sending-tasks/#the-key-horizon)).

| Property of the horizon | Value |
| ----------------------- | ----- |
| Shortest | 1 microsecond |
| Longest | 1825 days, and at most the period of the retention class of the task. For the `forever` class, 1825 days |
| Over the retention of the task | The app does not build, or the send is refused as a validation failure. Nothing is written |
| A repeat with another horizon | Still a replay. The horizon of the first reservation stays |
| Judged on | The clock of the database, when the repeat claims the key |
| Needs | The commit that reserved the key is not lost: synchronous replication, or no failover |

Why the cap: after the history record of the task is gone, a replay names a task that cannot be read. The cap keeps the key from outliving the record. See [Retention](/horsies/configuration/retention-config/#guarantees-that-end-with-retention).

A rerun does not use the key horizon. It takes its own reservation window in `RerunEnqueuePolicy` (`reservation_window`, or `reservationWindow` in TypeScript), more than 0 and at most 30 days. See the rerun page of the client.

The command compared on a repeat includes the task name, queue, priority, kwargs, `good_until`, delay, retention class, `retain_rerun_input` and task options. A repeat with changed kwargs or another retention is a conflict, not a replay.

A workflow start has no idempotency key. A start with a fixed workflow id compares its start command with the stored one: the same command returns the existing workflow, and another command is a conflict (`WORKFLOW_COMMAND_CONFLICT`). The start command holds the workflow name, the nodes and their kwargs, queues, priorities and task options. See [Start a Workflow Once per Entity](/horsies/guides/start-workflow-once/).

## Things to Avoid

**Don't send before the commit with a plain send.** A rollback leaves a task for a write that does not exist. Use a send in the caller's transaction, or send after the commit.

**Don't commit after an error that leaves the transaction aborted.** Roll back, and run the transaction again by the retry rule of the error.

**Don't use a random key.** A key from `uuid4()` differs on each attempt, so it never matches a repeat. Derive the key from data that the attempts share.

**Don't retry an idempotency key conflict.** It is not retryable, and the retry methods refuse it. While the owner task is live, a repeat returns the same error. After the reservation ends, a repeat starts a second task under the key, with the other command. Send the same command as the owner task, or use another key.

**Don't keep a caller transaction open longer than the write needs.** It holds a lock that a release-line transition waits for.
