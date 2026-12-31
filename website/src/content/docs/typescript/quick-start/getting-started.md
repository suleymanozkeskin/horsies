---
title: Getting Started
summary: Install Perennial, define one task, run a worker, and send the task from a producer.
related: [running-a-worker, first-graph, first-durable-function, ../installation, ../cli]
tags: [typescript, quick start, install, first task, worker, producer]
---

# Getting Started

This page builds a program with one task. The program has three files. `tasks.ts` defines the task. `app.ts` builds the app of the worker. `producer.ts` sends the task and waits for its result.

## Prerequisites

- PostgreSQL 16 to 18. An empty database is enough. The first worker installs the schema.
- Node 26 or later, or Bun 1.4 or later. See [Installation](/perennial/typescript/installation/).
- A database belongs to one client. The core refuses a database that another client installed.

Start a PostgreSQL 18 server with a database `perennial` in Docker:

```bash
docker run -d --name perennial-pg -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=perennial postgres:18
```

On a PostgreSQL server that runs already, `createdb perennial` makes the database. An existing database works too: the role of the URL needs the right `CREATE` on it. See [Rights of the Database Role](/perennial/configuration/database-tls-and-rights/#rights-of-the-database-role).

## Install

Make a new folder with a `package.json` (`bun init -y`, or `npm init -y`), and install Perennial in it:

```bash
bun add perennial-engine@~0.10.0
```

```bash
npm install perennial-engine@~0.10.0
```

The range `~0.10.0` takes each patch release of 0.10 and no other minor release. A minor release can break your code. See [Versions and Breaking Changes](/perennial/operations/versions-and-breaking-changes/).

The package is an ES module. Set `"type": "module"` in the `package.json` of the project. Importing `perennial-engine` starts no thread and opens no database connection.

## 1. Define the Task

`tasks.ts`:

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, h, implement, ok, type TaskResult } from "perennial-engine";

export const greet = defineTask({
  name: "greet",
  input: h.object({ name: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
});

export const greetBody = implement(greet, async (_attempt, input): Promise<TaskResult<string>> => {
  return ok(`hello, ${input.name}`);
});

export const definitions = Definitions({ tasks: [greetBody] });
```

- `defineTask` takes five required fields: `name`, `input`, `output`, `execution` and `timeout`. The name `greet` is the name that the database stores.
- `input` and `output` are schemas. The `h.*` schemas hold the type of the input and the type of the result. Perennial holds every value to them. See [Wire Types](/perennial/typescript/tasks/wire-types/).
- `"SHARED_ASYNC"` runs the task on an async seat in a shared child process. `"SHARED_THREAD"` runs it on a thread seat. `"ISOLATED"` runs it in a child process that runs one task at a time. See [Running a Worker](/perennial/typescript/quick-start/running-a-worker/).
- `timeout` is from 1 second to 49.7 days.
- `implement(task, body)` gives the task its body. The body takes the attempt and the input. The attempt holds facts of this attempt: `attempt.number`, `attempt.fencingToken` and `attempt.operationKey`.
- The body returns `ok(value)`. A task with declared errors returns `err(error)` as well. `TaskResult<string>` declares no error.
- `Definitions` is the registry of the program. Each definition that a process runs or sends belongs in it. `Definitions` takes the implementations.

## 2. Build the App of the Worker

`app.ts`:

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

export function buildApp() {
  return Perennial.create(definitions, {
    database: { url: process.env["DATABASE_URL"] ?? "" },
    worker: {
      name: "docs-worker",
      sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
    },
  });
}
```

- `buildApp` returns the result of `Perennial.create`: `{ kind: "OK", value }` or `{ kind: "ERR", error }`. `error.problems` lists each problem with its code, its subject, its detail and its place in the code. The call opens no connection.
- `worker` describes the child processes of the worker. This worker starts one shared child process with 8 async seats. See [Running a Worker](/perennial/typescript/quick-start/running-a-worker/).
- An app without `worker` can send and read but cannot serve.
- The command line loads the function: `app.ts:buildApp`. It calls the function with no argument. When the configuration is refused, the command prints each problem with its place and its fix. Each child process and each thread seat of the worker calls the function too.
- A local install puts the command `perennial` in `node_modules/.bin`. Start it with `npx perennial` on Node, or with `bunx --bun perennial` on Bun: the command starts Node unless `--bun` is set.

## 3. Check the App

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
npx perennial check app.ts:buildApp
```

```text
check passed: 1 definitions, 0 builders
[DEFAULT] queue (task greet): default (priority 50)
[DEFAULT] retry (task greet): none (at most one attempt)
[DEFAULT] retention (task greet): 7 days
[DEFAULT] cancel_grace (task greet): 5 s
[DEFAULT] output_limit (task greet): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
```

`perennial check` validates the definitions without a database connection. After the passed line, it prints one `[DEFAULT]` line for each option that a definition does not set, and one `[WORKER]` line with the recovery times of the worker. The exit code is 0 when the check lists nothing, 7 for findings only, 8 for a problem, and 64 for a wrong command line. `npx perennial check app.ts:buildApp --live` also reads the database. See [CLI Reference](/perennial/typescript/cli/).

## 4. Run the Worker

```bash
npx perennial worker app.ts:buildApp
```

On Bun: `bunx --bun perennial worker app.ts:buildApp`.

The worker installs the schema if the database has none, registers the definitions, starts its child processes and claims tasks. It writes INFO lines to stderr. When its child processes run, it writes a line of the logger `perennial.worker` with the message `worker child processes ready: 1/1`. Then send the task (step 5). Another line of the start names the stop time of the worker (`worker boot: a graceful stop takes at most ... s`): a process supervisor must give the worker at least that time. See [Deploy Checklist](/perennial/operations/deploy-checklist/).

The worker runs until it gets `SIGINT` (Ctrl+C) or `SIGTERM`. Then it drains and the process exits with the code 0.

A send before the start of a worker is refused and writes nothing. [Health Reads](/perennial/typescript/monitoring/health-reads/) names the codes, and the read `app.ops.health()` that shows when a worker is ready for sends.

## 5. Send the Task and Wait

`producer.ts`:

```ts title="producer.ts"
import { Duration } from "perennial-engine";

import { buildApp } from "./app.ts";
import { greet } from "./tasks.ts";

const created = buildApp();
if (created.kind !== "OK") throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
const app = created.value;

try {
  const sent = await app.send(greet, { name: "world" });
  if (sent.kind !== "SENT") throw new Error(`greet was not sent: ${sent.kind} ${sent.reason.code}`);

  const result = await app.wait(sent.run, { maxWait: Duration.seconds(30) });
  if (result.kind !== "COMPLETED") throw new Error(`greet has no value: ${result.kind}`);

  console.log(result.value);
} finally {
  await app.close();
}
```

The producer calls `buildApp` of `app.ts` and checks its result. An app with a `worker` also sends and reads; only `perennial worker` starts its child processes.

In a second terminal, in the same folder and with the same `DATABASE_URL`:

```bash
bun producer.ts
```

On Node: `node producer.ts`.

```text
hello, world
```

Each call returns an outcome. It does not throw for an expected failure. The `kind` field names the outcome. The program stops at each outcome that is not the success. A program that repairs a failure uses a `switch` over the kinds of this table; one that ends in `satisfies never` fails to compile when a case is missing.

| Call | Outcome | Meaning |
|------|---------|---------|
| `app.send` | `SENT` | The send committed. `run` names the task run. |
| `app.send` | `NOT_SENT` | Nothing was sent, and nothing will be. |
| `app.send` | `MAYBE_SENT` | The send may have committed. Call `app.repeat(maybe)`. (`app.sendKeyed` gives `MAYBE_KEYED_SENT`: make the same call again.) |
| `app.wait` | `COMPLETED` | The task returned `ok(value)`. |
| `app.wait` | `NOT_COMPLETED` | The run ended with no value and no declared error: a failure with a code of Perennial (`BUILT_IN_FAILURE`), a returned failed outcome (`FAILED_OUTCOME_RETURNED`), a cancel or a deadline. |
| `app.wait` | `STILL_OPEN` | `maxWait` passed and the run is still open. |
| `app.wait` | `NOT_READ` | The wait could not read. |

## The Same Task in Other Clients

- Python: [Getting Started (Python)](/perennial/quick-start/getting-started/).
- Rust: [Getting Started (Rust)](/perennial/rust/quick-start/getting-started/).

## Next Steps

- [First Graph](/perennial/typescript/quick-start/first-graph/): tasks wired into a graph.
- [First Durable Function](/perennial/typescript/quick-start/first-durable-function/): a function that waits for a signal.
- [Running a Worker](/perennial/typescript/quick-start/running-a-worker/): the child processes of a worker and the command line.
- [Web UI Mount](/perennial/typescript/monitoring/web-ui-mount/): see your runs in a browser.
- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
- [Task Lifecycle](/perennial/concepts/task-lifecycle/): the states of a task run.
