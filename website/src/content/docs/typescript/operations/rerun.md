---
title: Rerun
summary: Make a new run from the input of a failed, cancelled or expired run with app.rerun, rerun with a key, rerun in your own transaction, and read why a rerun is refused.
related: [send-in-your-transaction, ../tasks/errors, ../tasks/retrieving-results, ../../operations/send-in-your-transaction]
tags: [typescript, rerun, rerunKeyed, repeat, origin, caller transaction]
---

# Rerun

`app.rerun(source, { reason })` makes a new run from the input of a run that failed, was cancelled or passed its deadline. The new run has the origin `RERUN_OF`. A rerun of a task run has the queue, the priority of that queue, the attempts and the run limit that the task has now. A rerun of a workflow run keeps the version and the run limit of its source. The source run is not changed.

## A Rerun

The task below reads the world, not only its input. A rerun with the same input can end another way.

`tasks.ts`:

```ts title="tasks.ts"
import { existsSync } from "node:fs";

import { defineError, defineTask, Definitions, Duration, err, h, implement, ok, Retention, type TaskResult } from "perennial-engine";

export const SourceNotReady = defineError("SOURCE_NOT_READY");

// The body reads the world, not the input: a rerun with the same input can end another way.
export const importFile = defineTask({
  name: "import_file",
  input: h.object({ path: h.string() }),
  output: h.object({ path: h.string() }),
  errors: [SourceNotReady],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

export const definitions = Definitions({
  tasks: [
    implement(importFile, async (_attempt, input): Promise<TaskResult<{ path: string }, ReturnType<typeof SourceNotReady>>> => {
      return existsSync(input.path) ? ok({ path: input.path }) : err(SourceNotReady());
    }),
  ],
});
```

`app.ts`:

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";
import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "rerun-worker",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
  },
});
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}

export { definitions };
export const app = created.value;
```

`rerun.ts`:

```ts title="rerun.ts"
import { writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { Duration, Perennial } from "perennial-engine";
import { Client } from "pg";

import { definitions, importFile } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}
const app = created.value;
const maxWait = { maxWait: Duration.seconds(20) };
const path = join(tmpdir(), `perennial-docs-import-${process.pid}.csv`);

try {
  // The file does not exist: the run ends with the declared error.
  const sent = await app.send(importFile, { path });
  if (sent.kind !== "SENT") {
    throw new Error(`send: ${sent.kind}`);
  }
  const first = await app.wait(sent.run, maxWait);
  console.log("first run:", first.kind);

  // The file exists now. A rerun makes a new run from the input of the failed run.
  writeFileSync(path, "a,b\n");
  const rerun = await app.rerun(sent.run, { reason: "the file arrived" });
  if (rerun.kind !== "RERUN") {
    throw new Error(`rerun: ${rerun.kind}`);
  }
  const second = await app.wait(rerun.run, maxWait);
  console.log("rerun:", second.kind);

  // A run that completed cannot be rerun.
  const again = await app.rerun(rerun.run, { reason: "again" });
  console.log("rerun of a completed run:", again.kind === "NOT_RERUN" ? again.reason.code : again.kind);

  // A rerun in a caller transaction is written with the transaction, or not at all.
  const failed = await app.send(importFile, { path: `${path}.missing` });
  if (failed.kind !== "SENT") {
    throw new Error(`send: ${failed.kind}`);
  }
  await app.wait(failed.run, maxWait);
  const database = new Client({ connectionString: process.env["DATABASE_URL"] ?? "" });
  await database.connect();
  try {
    const outcome = await app.inTransaction(database, async (tx) => tx.now.rerun(failed.run, { reason: "retry in my transaction" }));
    if (outcome.kind === "COMMITTED" && outcome.value.kind === "RERUN_ON_COMMIT") {
      console.log("rerun in a transaction:", outcome.kind, outcome.value.kind);
    } else {
      console.log("rerun in a transaction:", outcome.kind);
    }
  } finally {
    await database.end();
  }
} finally {
  await app.close();
}
```

With the worker running, `bun rerun.ts` prints:

```text
first run: SOURCE_NOT_READY
rerun: COMPLETED
rerun of a completed run: RERUN_REFUSED_SOURCE_COMPLETED
rerun in a transaction: COMMITTED RERUN_ON_COMMIT
```

## Outcomes

| Outcome | Meaning |
|---------|---------|
| `RERUN` | This call made the new run `run`. |
| `ALREADY_RERUN` | `rerunKeyed` only. An earlier, equal rerun made `run`. This call wrote nothing. |
| `NOT_RERUN` | No run was made. `reason.code` says why. |
| `MAYBE_RERUN` | The reply of `app.rerun` was lost. The run may exist. Call `app.repeat(maybe)`. |
| `MAYBE_KEYED_RERUN` | The reply of `app.rerunKeyed` was lost. The run may exist. Make the same call again, or call `app.repeat(maybe)`. |
| `KEY_CONFLICT` | `rerunKeyed` only. The key names a run that is not the rerun of this source. |

| Refusal | Cause |
|---------|-------|
| `RERUN_REFUSED_SOURCE_COMPLETED` | The source completed. Only a failed, cancelled or deadline-passed run can be rerun. |
| `RERUN_REFUSED_SOURCE_NOT_ENDED` | The source has not ended. Retry after it ends (`AFTER_TARGET_STATE_CHANGE`). |
| `RERUN_SOURCE_IS_CHILD` | The source is a child workflow run. Rerun its root: `reason.root`. |
| `RUN_LIMIT_FULL` | The run limit has no free place, and the limit uses `whenFull: "REFUSE"`: the limit that the task has now, or the limit of the source workflow run. With `"WAIT"` the rerun waits for a place. |

`app.rerunKeyed(source, { reason, key })` takes a key made with `Once(text, { keep })`. The same key and the same source give the same run again.

## Rerun in Your Transaction

`tx.now.rerun(source, { reason })` of a `CallerTransaction` is written with the transaction (`RERUN_ON_COMMIT`). `tx.afterCommit.rerunKeyed` is held (`RERUN_HELD`). See [Send in Your Transaction](/perennial/typescript/operations/send-in-your-transaction/) for both forms and the outcome of the transaction.

## Things to Avoid

- Do not rerun a run in a loop without a change in the world. A rerun that ends the same way is a new failed run.
- Do not rerun an unkeyed call after `MAYBE_RERUN` with `app.rerun`. Use `app.repeat`, which keeps the run id.
