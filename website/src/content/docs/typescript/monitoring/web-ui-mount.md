---
title: Web UI Mount
summary: Serve the monitoring web UI of an app from your own HTTP server with app.ops.webUi, name who may view and who may command, and call a command route.
related: [monitoring-queries, health-reads, ../cli, ../../monitoring/web-ui-overview, ../../monitoring/web-ui-deployment, ../../monitoring/action-semantics]
tags: [typescript, monitoring, web, ops.webUi, allowCommands, Bun.serve, authorization]
---

# Web UI Mount

`app.ops.webUi({ access, allowCommands })` returns the monitoring web UI of an app: a page and a JSON API that read the database of the cluster. It is not a server. It has one method, `handle(request)`, which takes one HTTP request as plain data and returns one response as plain data. Your server calls it from its own route.

What the pages show and what the commands do is on [Web UI Overview](/perennial/monitoring/web-ui-overview/) and [Action Semantics](/perennial/monitoring/action-semantics/).

## Who Reaches the Web UI

The mount needs `access`. It has two forms:

| `access` | Who gets in |
|----------|-------------|
| `WebAccess.checkedBy(rule)` | Your async rule answers for each read and each command with `ok(level)`: `"NO_ACCESS"` (the answer is 403), `"VIEW"`, or `"VIEW_AND_COMMAND"`. It gets the method, the path below the mount, and the headers with lower-case names. When the rule cannot decide, for example because a session store is down, it gives `err({ cause })`: the answer is 503 `ACCESS_RULE_FAILED`, the log gets the cause once, and the caller does not. An error that the rule throws is a defect of the rule, and the caller gets nothing: `handle` rejects with the error. Catch it in your server and answer 500, because an unhandled rejection can end a Node process. |
| `WebAccess.openToEveryCaller({ hosts })` | Each caller that reaches the server. Use it for a server that checks its callers before the mount, or that only trusted callers reach. |

- **`hosts` is the list of names under which the page is served**, such as `["ops.example.com"]` or `["localhost"]`, with no port. A request with another `Host`, or with none, gets 421 `HOST_NOT_SERVED`. A browser that opens the page gets a short page with the cause. Without this check, a page of another site in the browser of a person near the server can point its own name at the address of the server and read the web UI (DNS rebinding). A server that listens on `localhost` only needs the check too. Behind a proxy, list the name that the proxy puts in `Host`. `X-Forwarded-Host` is not read.
- **A rule that gives `"VIEW"` without a credential is an open door.** A credential is something that another site cannot send: a session cookie, a token. A rule that reads none, for example one that gives every caller `"VIEW"`, must check the host itself: `request.headers.get("host") === "ops.example.com"`. That example compares the whole text, so it also refuses the name with a port. The second form ignores a port, upper case and a final dot.
- **A rule has no time limit of its own.** A rule that never answers keeps its request open. Set a request timeout in your server, because many servers have none by default, or a timeout on the call that the rule makes.
- The page and its files hold no fact of a run, so the rule is not asked for them. A browser sends the cookies of the site with each call of the page, so a rule for people reads the session cookie of your site.
- With `allowCommands: false` no caller gives a command, whatever `access` grants.

`allowCommands` is the switch of the deployment:

| `allowCommands` | Command routes (`POST /api/...`) |
|-----------------|----------------------------------|
| `false` | Answer 403 `NOT_AUTHORIZED`. The page shows command buttons as disabled with a hint explaining why commands are off. |
| `true` | Run for a caller of the level `"VIEW_AND_COMMAND"`, when the request has the header `X-Perennial-Intent: action`. Without the header the answer is 403 `INTENT_HEADER_MISSING`. |

## A First Look on Your Machine

This server shows the runs of [Getting Started](/perennial/typescript/quick-start/getting-started/) in a browser. It is open to each caller on your machine, and it gives no command. It uses `node:http`, so it runs on Node and on Bun.

`local-ops.ts`, in the folder of Getting Started:

```ts title="local-ops.ts"
import { createServer } from "node:http";

import { Perennial, WebAccess } from "perennial-engine";

import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

const webUi = app.ops.webUi({
  access: WebAccess.openToEveryCaller({ hosts: ["localhost", "127.0.0.1"] }),
  allowCommands: false,
});

const server = createServer(async (request, response) => {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(Buffer.from(chunk as Uint8Array));
  const headers = new Map<string, string>();
  for (const [name, value] of Object.entries(request.headers)) {
    if (value !== undefined) headers.set(name, Array.isArray(value) ? value.join(", ") : value);
  }
  const answer = await webUi.handle({
    method: request.method ?? "GET",
    path: request.url ?? "/",
    headers,
    body: new Uint8Array(Buffer.concat(chunks)),
  });
  response.writeHead(answer.status, Object.fromEntries(answer.headers));
  response.end(answer.body);
});

server.listen(8000, "127.0.0.1", () => console.log("web UI on http://localhost:8000/"));
```

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
node local-ops.ts
```

On Bun: `bun local-ops.ts`. Open `http://localhost:8000/`. With the worker of Getting Started running, send the task again, and the page shows the run.

- The server listens on `127.0.0.1`, so no other machine reaches it.
- `hosts` lists the names under which the browser opens the page. The check ignores the port. Another name gets 421 `HOST_NOT_SERVED`.
- `openToEveryCaller` gives each caller the level `"VIEW_AND_COMMAND"`. With `allowCommands: false` no caller gives a command.
- Do not use this form on a server that other people reach. For that, use a rule: see the next section.

## A Server for Scripts: Two Bearer Tokens

The server below gives viewers and operators different levels, with two bearer tokens. A browser sends no `Authorization` header, so this rule serves scripts. A rule for people reads the session cookie of your site. Use the session or token check of your own server in its place.

`tasks.ts` and `app.ts` are the worker of [Monitoring Queries](/perennial/typescript/monitoring/monitoring-queries/). The task `build_report` runs for a number of seconds and stops at a stop request:

```ts title="tasks.ts"
import {
  AllOf,
  Cap,
  defineDurableFunction,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Queue,
  Retention,
  RunDeadline,
  type TaskResult,
  type WorkflowContext,
  type WorkflowResult,
} from "perennial-engine";

export const REPORTS = Queue("reports", { priority: 40, cap: Cap.atMost(2) });

export const PROGRESS = definePublishedValue({ name: "progress", value: h.string() });

export const buildReport = defineTask({
  name: "build_report",
  input: h.object({ name: h.string(), seconds: h.int() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(60),
  queue: REPORTS,
  retention: Retention.days(1),
  published: [PROGRESS],
});

export const buildReportBody = implement(buildReport, async (attempt, input): Promise<TaskResult<string>> => {
  await attempt.publish(PROGRESS, `started ${input.name}`);
  const endsAt = Date.now() + input.seconds * 1000;
  while (Date.now() < endsAt) {
    // A stop request (a cancel, a fail, a drain) is answered at the next check.
    const stop = attempt.stopRequest();
    if (stop.kind === "STOP_REQUESTED") return stop;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  return ok(`report ${input.name}`);
});

export const APPROVAL = defineSignal({
  name: "approval",
  payload: h.object({ by: h.string() }),
  bufferLimit: 10,
});

export const STAGE = definePublishedValue({ name: "stage", value: h.string() });

function approveReportDeclaration(version: number) {
  return {
    name: "approve_report",
    version,
    input: h.object({ name: h.string() }),
    output: h.string(),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(Duration.hours(1)),
    retention: Retention.days(1),
    signals: [APPROVAL],
    published: [STAGE],
  } as const;
}

export const approveReport = defineDurableFunction(approveReportDeclaration(1));
export const approveReportV2 = defineDurableFunction(approveReportDeclaration(2));

async function approve(
  ctx: WorkflowContext,
  input: { readonly name: string },
): Promise<WorkflowResult<string, never>> {
  await ctx.publish(STAGE, "BUILDING");
  const built = await ctx.runStep(buildReport, { name: input.name, seconds: 1 });
  if (built.kind !== "COMPLETED") return built;
  await ctx.publish(STAGE, "AWAITING_APPROVAL");
  const arrival = await ctx.wait(APPROVAL.arrival(), { until: Duration.minutes(30) });
  if (arrival.kind === "TIME_REACHED") return ok("not approved");
  await ctx.publish(STAGE, "APPROVED");
  return ok(`${built.value} approved by ${arrival.payload.by}`);
}

export const approveReportBody = implement(approveReport, approve);
export const approveReportV2Body = implement(approveReportV2, approve);

export const reportBatch = defineGraph({
  name: "report_batch",
  version: 1,
  input: h.object({ names: h.array(h.string()), seconds: h.int() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(1),
});

export const reportBatchBody = implement(reportBatch, {
  checkInputs: [{ names: ["a", "b"], seconds: 1 }],
  build(g, input) {
    const nodes = input.names.map((name, i) => g.task(`report_${i}`, buildReport, { name, seconds: input.seconds }));
    const [first, ...rest] = nodes;
    const last = nodes[nodes.length - 1];
    if (first === undefined || last === undefined) throw new Error("names is empty");
    return g.end({ output: last, completesWhen: AllOf([first, ...rest]) });
  },
});

export const definitions = Definitions({
  tasks: [buildReportBody],
  workflows: [approveReportBody, approveReportV2Body, reportBatchBody],
});
```

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "monitored-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
    workflows: { wakeUpCrashLimit: 3 },
  },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));

export { definitions };
export const app = created.value;
```

`server.ts` serves the web UI with `Bun.serve`. It reads the two tokens from the environment. It does not start when a token is missing or empty, and its rule gives nothing unless an explicit comparison finds the `authorization` header equal to one of the tokens:

```ts title="server.ts"
import { timingSafeEqual } from "node:crypto";

import { ok, type Ok, Perennial, WebAccess, type WebAccessLevel, type WebAccessRequest } from "perennial-engine";

import { definitions } from "./tasks.ts";

/** The `authorization` header of the token in the environment variable `name`. The server does not start without it. */
function requiredHeader(name: string): Buffer {
  const token = process.env[name];
  if (token === undefined || token === "") throw new Error(`${name} is not set: the server does not start without it`);
  return Buffer.from(`Bearer ${token}`);
}

const VIEW_HEADER = requiredHeader("MONITOR_VIEW_TOKEN");
const OPERATOR_HEADER = requiredHeader("MONITOR_OPERATOR_TOKEN");

/** Whether the header `given` is `expected`, compared in constant time. A missing header, or one of another length, is not. */
function isHeader(given: string | undefined, expected: Buffer): boolean {
  if (given === undefined) return false;
  const bytes = Buffer.from(given);
  return bytes.length === expected.length && timingSafeEqual(bytes, expected);
}

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

/** An operator reads and gives commands, a viewer reads, and another caller gets nothing. */
async function levelOf(request: WebAccessRequest): Promise<Ok<WebAccessLevel>> {
  const header = request.headers.get("authorization");
  if (isHeader(header, OPERATOR_HEADER)) return ok("VIEW_AND_COMMAND");
  if (isHeader(header, VIEW_HEADER)) return ok("VIEW");
  return ok("NO_ACCESS");
}

const webUi = app.ops.webUi({ access: WebAccess.checkedBy(levelOf), allowCommands: true });

const server = Bun.serve({
  port: 0,
  // A request of the event stream waits up to 20 seconds. Bun closes a connection after 10 idle seconds by default.
  idleTimeout: 30,
  async fetch(request) {
    const url = new URL(request.url);
    const answer = await webUi.handle({
      method: request.method,
      path: url.pathname + url.search,
      headers: new Map(request.headers.entries()),
      body: new Uint8Array(await request.arrayBuffer()),
    });
    return new Response(answer.body, { status: answer.status, headers: Object.fromEntries(answer.headers) });
  },
});
console.log(`web UI on http://127.0.0.1:${server.port}/`);
```

`probe.ts` sends a run and calls the server as no one, as a viewer and as an operator:

```ts title="probe.ts"
import { Duration, Perennial } from "perennial-engine";

import { buildReport, definitions } from "./tasks.ts";

const base = process.argv[2] ?? "";
const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

async function show(label: string, request: Promise<Response>): Promise<void> {
  const response = await request;
  const text = (await response.text()).slice(0, 80).replace(/\s+/g, " ");
  console.log(`${label}: ${response.status} ${text}`);
}

try {
  const sent = await app.send(buildReport, { name: "ui", seconds: 20 });
  if (sent.kind !== "SENT") throw new Error(`send: ${sent.kind}`);
  const viewer = { authorization: `Bearer ${process.env["MONITOR_VIEW_TOKEN"] ?? ""}` };
  const operator = { authorization: `Bearer ${process.env["MONITOR_OPERATOR_TOKEN"] ?? ""}` };
  const cancel = `${base}/api/tasks/${sent.run.id.toText()}/cancel`;
  const body = JSON.stringify({ reason: "stopped in the web UI", scope: "STOP_IF_RUNNING" });
  const action = { "x-perennial-intent": "action", "content-type": "application/json" };

  await show("no token        ", fetch(`${base}/api/meta`));
  await show("viewer, meta    ", fetch(`${base}/api/meta`, { headers: viewer }));
  await show("viewer, queues  ", fetch(`${base}/api/queues`, { headers: viewer }));
  await show("viewer, cancel  ", fetch(cancel, { method: "POST", headers: { ...viewer, ...action }, body }));
  await show("operator, cancel", fetch(cancel, { method: "POST", headers: { ...operator, ...action }, body }));

  const ended = await app.wait(sent.run, { maxWait: Duration.seconds(10) });
  console.log(`run: ${ended.kind}`);
} finally {
  await app.close();
}
```

Start the worker and the server in two terminals, then run the probe with the address that the server prints:

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
export MONITOR_VIEW_TOKEN=viewer-secret MONITOR_OPERATOR_TOKEN=operator-secret
npx perennial worker app.ts
```

```bash
bun server.ts
```

```bash
bun probe.ts http://127.0.0.1:PORT
```

```text
no token        : 403 {"code":"NOT_AUTHORIZED","detail":"Not authorized."}
viewer, meta    : 200 {"perennial_version":"0.10.0","base_path":"/","actions":"ENABLED","can_act":false,"
viewer, queues  : 200 []
viewer, cancel  : 403 {"code":"NOT_AUTHORIZED","detail":"Not authorized."}
operator, cancel: 200 {"command_id":"01a28987-ab52-7000-b571-cede2ea91c6e","outcome":"APPLIED","at":"2
run: NOT_COMPLETED
```

- The web API writes the id of a run in the text form of the client: `tr_...` for a task run, `wr_...` for a workflow run. A path takes that text (`run.id.toText()`) or the UUID of the run. The [address of a run](/perennial/monitoring/web-ui-overview/#the-address-of-a-run) in the page has the same text.
- A command takes a JSON body. The task cancel takes `reason` and `scope` (`STOP_IF_RUNNING` or `ONLY_IF_NOT_RUNNING`). The answer has the `outcome` of the command: `APPLIED` here.
- `GET /api/meta` reports `actions` for the mount and `can_act` for the caller.

## Routes

| Route | Needs |
|-------|-------|
| `GET /` and every other path that is not an API route | The page (a single-page app). |
| `GET /api/meta`, `/metrics` | View. `/api/meta` reports whether actions are on. `/metrics` holds the fleet metrics. |
| `GET /api/tasks`, `/api/tasks/{id}`, `/api/workflows`, `/api/workflows/{id}`, `/api/quarantines`, `/api/run-limits`, `/api/run-limits/{name}/runs`, `/api/schedules`, `/api/queues`, `/api/workers`, `/api/workers/{id}/history`, `/api/health`, `/api/runs`, `/api/events`, and each other GET path under `/api/` | View. |
| `POST /api/tasks/{id}/cancel`, `/api/workflows/{id}/commands/{name}`, `/api/queues/{name}/{command}`, `/api/schedules/{name}/{command}`, `/api/workers/{id}/drain` | Act, with the intent header. |

`GET /api/health` answers 200 when each check passes and 503 when one fails (`"status": "FAILING"`), so an uptime checker can read the status alone. Both have the checks in the body. A 503 with a `code` and no `checks` is a read that failed, for example with no database.

A query parameter such as `state`, `sort` or `owner` takes one of a closed set of values. Another value is refused with status 400 and the code `QUERY_VALUE_NOT_ACCEPTED`. The body names the parameter, the refused value and every accepted value:

```json
{
  "code": "QUERY_VALUE_NOT_ACCEPTED",
  "detail": "owner \"LOST\" is not accepted; accepted values: CODE, DATA",
  "parameter": "owner",
  "value": "LOST",
  "accepted": ["CODE", "DATA"]
}
```

Every other refusal has the fields `code` and `detail`.

## Mount Under a Path

Give `basePath` in the request to serve the web UI under a path of your site, such as `/ops`: `handle({ method, path, headers, body, basePath: "/ops" })`. The page and its API calls use that path. `path` may have the mount path or not: `/ops/api/meta` and `/api/meta` give the same answer. Without `basePath` the web UI is at the root of its origin.

## Options of the Page

| Option of `webUi` | Effect |
|-------------------|--------|
| `traceLink` | A `TraceLink`: it links the trace id in a task detail. `TraceLink.parse(text)` reads the template, an `http` or `https` URL with one `{trace_id}`, such as `https://traces.example.com/trace/{trace_id}`. It gives `OK` with the link, or `ERR` with an `INVALID_CALL` of the code `TEXT_FORM_MALFORMED` and the rule that does not hold. With no link the page shows the trace id as text. |
| `styleSheetUrl` | Adds the style sheet at this URL to the page, after its own. The URL is a path of your site, or an `http` or `https` URL whose host has only letters, digits, `.` and `-` (a name or an IPv4 address), with a port or none and no user name. A text that is empty, has a space at its start or end, a control character or a `\`, and every other URL, is a `PerennialDefect` where the mount is made, because the browser would block it. |

A request body is limited. A larger body gets 413.

## Hold the Credentials

The web UI shows run data. Serve it only on a network and with an access rule that you trust. The stream `GET /api/events` carries ids, codes and positions only, and no input, output or reason text.

## Next Steps

- [Web UI Deployment](/perennial/monitoring/web-ui-deployment/): what the UI exposes, its headers and limits.
- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
