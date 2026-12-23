---
title: Getting Started
summary: Install horsies, define one task, run a worker, and send the task from a producer.
related: [running-a-worker, first-graph, first-durable-function, ../installation, ../cli]
tags: [typescript, quick start, install, first task, worker, producer]
---

# Getting Started

This page builds a program with one task. The program has three files. `tasks.ts` defines the task. `app.ts` builds the app of the worker. `producer.ts` sends the task and waits for its result.

## Prerequisites

- PostgreSQL 16 to 18. An empty database is enough. The first worker installs the schema.
- Node 26 or later, or Bun 1.4 or later. See [Installation](/horsies/typescript/installation/).
- A database belongs to one client. The core refuses a database that another client installed.

## Install

```bash
bun add horsies
```

```bash
npm install horsies
```

The package is an ES module. Set `"type": "module"` in the `package.json` of the project. Importing `horsies` starts no thread and opens no database connection.

## 1. Define the Task

`tasks.ts`:

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, h, implement, ok, type TaskResult } from "horsies";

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
- `input` and `output` are schemas. The `h.*` schemas hold the type of the input and the type of the result. horsies holds every value to them. See [Wire Types](/horsies/typescript/tasks/wire-types/).
- `"SHARED_ASYNC"` runs the task on an async seat in a shared child process. `"SHARED_THREAD"` runs it on a thread seat. `"ISOLATED"` runs it alone in its own child process. See [Running a Worker](/horsies/typescript/quick-start/running-a-worker/).
- `timeout` is from 1 second to 49.7 days.
- `implement(task, body)` gives the task its body. The body takes the attempt and the input. The attempt holds facts of this attempt: `attempt.number`, `attempt.fencingToken` and `attempt.operationKey`.
- The body returns `ok(value)`. A task with declared errors returns `err(error)` as well. `TaskResult<string>` declares no error.
- `Definitions` is the registry of the program. Each definition that a process runs or sends belongs in it. `Definitions` takes the implementations.

## 2. Build the App of the Worker

`app.ts`:

```ts title="app.ts"
import { Duration, Horsies } from "horsies";

import { definitions } from "./tasks.ts";

const created = Horsies.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "docs-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
  },
});

if (created.kind !== "OK") {
  throw new Error(`invalid horsies config: ${JSON.stringify(created.error.problems)}`);
}

export { definitions };
export const app = created.value;
```

- `Horsies.create` returns `{ kind: "OK", value }` or `{ kind: "ERR", error }`. `error.problems` lists each problem with its code, its subject, its detail and its place in the code. The call opens no connection.
- `worker` describes the child processes of the worker. This worker starts one shared child process with 8 async seats. See [Running a Worker](/horsies/typescript/quick-start/running-a-worker/).
- An app without `worker` can send and read but cannot serve.
- The command line loads the module and reads two exports: `definitions` and `app`.

## 3. Check the App

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/horsies
horsies check app.ts
```

```text
check passed: 1 definitions, 0 builders
[DEFAULT] queue (task greet): default (priority 50)
[DEFAULT] retry (task greet): none (at most one attempt)
[DEFAULT] retention (task greet): 7 days
[DEFAULT] cancel_grace (task greet): 5 s
```

`horsies check` validates the definitions without a database connection. After the passed line, it prints one `[DEFAULT]` line for each option that a definition does not set. The exit code is 0 when the check lists nothing, 1 for findings only, 2 for a problem, and 64 for a wrong command line. `horsies check app.ts --live` also reads the database. See [CLI Reference](/horsies/typescript/cli/).

## 4. Run the Worker

```bash
horsies worker app.ts
```

The worker installs the schema if the database has none, registers the definitions, starts its child processes and claims tasks. It runs until it gets `SIGINT` or `SIGTERM`. Then it drains and the process exits with the code 0.

A new database refuses each send until a worker with the task has started: with `DATABASE_SCHEMA_OBJECT_MISSING` or `TASK_NOT_REGISTERED` before the start, and with `ID_RANGE_NOT_OPEN` during it. A refused send wrote nothing. So a program that starts its worker and sends at once can repeat the send until it answers `SENT`. A program that waits first reads `app.ops.health()`: the worker is ready for sends when its entry is of kind `WORKER_FACTS` and the check `FUTURE_ID_RANGES` passes. See [Health Reads](/horsies/typescript/monitoring/health-reads/).

## 5. Send the Task and Wait

`producer.ts`:

```ts title="producer.ts"
import { Duration, Horsies } from "horsies";

import { definitions, greet } from "./tasks.ts";

const created = Horsies.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });

if (created.kind !== "OK") {
  throw new Error(`invalid horsies config: ${JSON.stringify(created.error.problems)}`);
}

const app = created.value;

try {
  const sent = await app.send(greet, { name: "world" });

  switch (sent.kind) {
    case "SENT": {
      const result = await app.wait(sent.run, { maxWait: Duration.seconds(30) });

      switch (result.kind) {
        case "COMPLETED":
          console.log(result.value);
          break;
        case "NOT_COMPLETED":
          throw new Error(`greet did not complete (${result.reason.code}): ${result.reason.detail}`);
        case "STILL_OPEN":
          throw new Error(`greet is still open: ${result.state}`);
        case "NOT_READ":
          throw new Error(`wait refused (${result.reason.code}): ${result.reason.detail}`);
        default:
          result satisfies never;
      }

      break;
    }
    case "NOT_SENT":
      throw new Error(`send refused (${sent.reason.code}): ${sent.reason.detail}`);
    case "MAYBE_SENT":
      throw new Error(`send outcome unknown (${sent.reason.code}): run ${sent.run.id.toText()} may exist`);
    default:
      sent satisfies never;
  }
} finally {
  await app.close();
}
```

In a second terminal, with the same `DATABASE_URL`:

```bash
bun producer.ts
```

```text
hello, world
```

Each call returns an outcome. It does not throw for an expected failure. The `kind` field names the outcome, and a `switch` that ends in `satisfies never` fails to compile when a case is missing.

| Call | Outcome | Meaning |
|------|---------|---------|
| `app.send` | `SENT` | The send committed. `run` names the task run. |
| `app.send` | `NOT_SENT` | Nothing was sent, and nothing will be. |
| `app.send` | `MAYBE_SENT` | The send may have committed. `reason.retry` says the repair: the same call again when the send has a key, `app.repeat` when it has none. |
| `app.wait` | `COMPLETED` | The task returned `ok(value)`. |
| `app.wait` | `NOT_COMPLETED` | The run ended with no value and no declared error: a system failure, a returned failed outcome (`FAILED_OUTCOME_RETURNED`), a cancel or a deadline. |
| `app.wait` | `STILL_OPEN` | `maxWait` passed and the run is still open. |
| `app.wait` | `NOT_READ` | The wait could not read. |

## The Same Task in Other Clients

- Python: [Getting Started (Python)](/horsies/quick-start/getting-started/).
- Rust: [Getting Started (Rust)](/horsies/rust/quick-start/getting-started/).

## Next Steps

- [Running a Worker](/horsies/typescript/quick-start/running-a-worker/): the child processes of a worker and the command line.
- [First Graph](/horsies/typescript/quick-start/first-graph/): tasks wired into a graph.
- [First Durable Function](/horsies/typescript/quick-start/first-durable-function/): a function that waits for a signal.
- [Task Lifecycle](/horsies/concepts/task-lifecycle/): the states of a task run.
