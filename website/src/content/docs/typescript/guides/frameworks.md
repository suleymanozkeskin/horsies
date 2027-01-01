---
title: Frameworks
summary: Use the app in an HTTP server, such as Bun.serve, Express or Fastify. Build one app per process, send with a key, repair a lost reply, answer from the outcome, and close the app at shutdown.
related: [../tasks/sending-tasks, ../tasks/retrieving-results, ../operations/send-in-your-transaction, ../configuration/app-config]
tags: [typescript, http, Bun.serve, Express, Fastify, route, producer]
---

# Frameworks

An HTTP server is a producer. It sends runs and reads their state. It runs no task body: a worker process does. The code below uses `Bun.serve`. The same calls work in any framework, because the app is a plain object with async methods.

## One App per Process

Build the app once, at the start of the process. Do not build it in a request. The app holds a small connection pool and opens it on the first call. Close it when the process stops.

An app without a `worker` setting can send and read but cannot serve. The worker is another process, started with `perennial worker app.ts`.

## A Route That Sends

`tasks.ts`:

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, h, implement, ok, Retention, type TaskResult } from "perennial-engine";

export const makeInvoice = defineTask({
  name: "make_invoice",
  input: h.object({ orderId: h.string() }),
  output: h.object({ invoiceNumber: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const definitions = Definitions({
  tasks: [
    implement(makeInvoice, async (_attempt, input): Promise<TaskResult<{ invoiceNumber: string }>> => {
      return ok({ invoiceNumber: `INV-${input.orderId}` });
    }),
  ],
});
```

`app.ts` is the module of the worker:

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";
import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "web-worker",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
  },
});
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}

export { definitions };
export const app = created.value;
```

`server.ts` has two routes. `POST /orders/:id` sends the task with a key and answers 202. `GET /runs/:id` reads the run once.

```ts title="server.ts"
import { Duration, Perennial, Once, TaskRunId } from "perennial-engine";

import { definitions, makeInvoice } from "./tasks.ts";

// One app for the whole process. It holds a small pool and opens it on the first call.
const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}
const app = created.value;

/** The same key on every try of one order, so a retry of the same request cannot make a second run. */
function sendInvoice(orderId: string) {
  return app.sendKeyed(makeInvoice, { orderId }, { key: Once(`invoice-${orderId}`, { keep: Duration.days(1) }) });
}

/** `retry` says what must change before the same request can work. */
function statusOfRefusal(retry: "AFTER_CALL_CHANGE" | "AFTER_DEPLOYMENT_CHANGE" | "AFTER_TARGET_STATE_CHANGE" | "LATER"): number {
  switch (retry) {
    case "AFTER_CALL_CHANGE":
      return 400;
    case "LATER":
      return 503;
    case "AFTER_DEPLOYMENT_CHANGE":
    case "AFTER_TARGET_STATE_CHANGE":
      return 500;
    default:
      return retry satisfies never;
  }
}

async function startInvoice(orderId: string): Promise<Response> {
  let sent = await sendInvoice(orderId);
  if (sent.kind === "MAYBE_KEYED_SENT") {
    // The reply was lost. The call has a key, so the same call again is safe.
    sent = await sendInvoice(orderId);
  }
  switch (sent.kind) {
    case "SENT":
    case "ALREADY_SENT":
      return Response.json(
        { runId: sent.run.id.toText(), alreadySent: sent.kind === "ALREADY_SENT" },
        { status: 202 },
      );
    case "KEY_CONFLICT":
      return Response.json({ error: "KEY_CONFLICT" }, { status: 409 });
    case "NOT_SENT":
      return Response.json({ error: sent.reason.code }, { status: statusOfRefusal(sent.reason.retry) });
    case "MAYBE_KEYED_SENT":
      return Response.json({ error: sent.reason.code }, { status: 503 });
    default:
      return sent satisfies never;
  }
}

async function readInvoice(runId: string): Promise<Response> {
  const parsed = TaskRunId.parse(runId);
  if (parsed.kind === "ERR") {
    return Response.json({ error: parsed.error.code }, { status: 400 });
  }
  // A wait of zero reads the current answer once.
  const answer = await app.wait(makeInvoice.ref(parsed.value), { maxWait: Duration.seconds(0) });
  switch (answer.kind) {
    case "COMPLETED":
      return Response.json({ invoiceNumber: answer.value.invoiceNumber });
    case "STILL_OPEN":
      return Response.json({ state: answer.state }, { status: 202 });
    case "NOT_COMPLETED":
      return Response.json({ error: answer.reason.code }, { status: 500 });
    case "NOT_READ":
      return Response.json({ error: answer.reason.code }, { status: 404 });
    default:
      return answer satisfies never;
  }
}

const server = Bun.serve({
  port: 0,
  async fetch(request) {
    const url = new URL(request.url);
    const order = /^\/orders\/([\w-]+)$/u.exec(url.pathname);
    const run = /^\/runs\/([\w-]+)$/u.exec(url.pathname);
    if (request.method === "POST" && order?.[1] !== undefined) {
      return startInvoice(order[1]);
    }
    if (request.method === "GET" && run?.[1] !== undefined) {
      return readInvoice(run[1]);
    }
    return Response.json({ error: "NOT_FOUND" }, { status: 404 });
  },
});
console.log(`listening on ${server.port}`);

// Close the app when the process is asked to stop.
process.once("SIGTERM", () => {
  void server.stop().then(() => app.close());
});
```

`app.close()` waits up to 5 seconds for the calls in flight that write, so each of them ends with its answer. A write that takes longer can end with a defect, and what it wrote may be stored. The answer of `close` then has the `kind` `"CLOSED_WITH_WRITES_UNFINISHED"` with the count of these writes, and the app logs a warning. A read or a wait in flight can end with a defect. A call after the close is a defect.

Start the worker and the server:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial worker app.ts
bun server.ts
```

With the port that the server prints:

```bash
curl -i -X POST localhost:60970/orders/42
curl -X POST localhost:60970/orders/42
curl localhost:60970/runs/tr_AQEBoomAXQNwAJkI7cqIGtVExssxZA
curl -i localhost:60970/runs/nonsense
```

```text
HTTP/1.1 202 Accepted
{"runId":"tr_AQEBoomAXQNwAJkI7cqIGtVExssxZA","alreadySent":false}
{"runId":"tr_AQEBoomAXQNwAJkI7cqIGtVExssxZA","alreadySent":true}
{"invoiceNumber":"INV-42"}
HTTP/1.1 400 Bad Request
{"error":"TEXT_FORM_MALFORMED"}
```

## Why the Send Has a Key

A client of an HTTP route retries. A proxy retries. A lost reply of the database call can make the route send twice. A keyed send, `app.sendKeyed(task, input, { key })`, gives the same run for the same key. The second request above gives `alreadySent: true` and the same run id.

- Make the key from the business fact (`invoice-42`), not from the request.
- `Once(text, { keep })` keeps the key for `keep` after the run ends. `Once.forever(text)` keeps it for ever.
- A different input with the same key gives `KEY_CONFLICT`: answer 409.

## Read the Outcome

| Outcome | Answer |
|---------|--------|
| `SENT` | 202 with the run id. |
| `NOT_SENT` | Look at `reason.retry`. `AFTER_CALL_CHANGE`: the request is wrong, answer 400. `LATER`: the same request can work later, answer 503. `AFTER_DEPLOYMENT_CHANGE` and `AFTER_TARGET_STATE_CHANGE`: answer 500. |
| `MAYBE_KEYED_SENT` | The reply was lost. The send has a key, so call the same call again once, as the route does. |
| `KEY_CONFLICT` | 409. |

`GET /runs/:id` waits with `maxWait` of zero. A wait of zero reads the current answer once and gives `STILL_OPEN` when the run is open. A route must not wait for a task: answer 202 and let the client ask again, or push the answer by your own means.

## Things to Avoid

- Do not call `app.serve()` in the server process.
- Do not create an app per request. Each app holds its own pool.
- Do not call the app inside a task body. A body uses `attempt.app`.
- Do not hold the HTTP request open while a task runs. Return the run id.
