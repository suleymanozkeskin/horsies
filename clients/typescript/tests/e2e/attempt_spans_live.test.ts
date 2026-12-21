// A live worker with an OTLP trace endpoint makes one span for each attempt: the attempt that its child ended
// (completed, failed, passed its deadline) and a node of a graph, alone or under a durable function. The collector
// reads the spans by hand. The TypeScript client carries no trace on a send, so the spans here have no parent.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";
import { pathToFileURL } from "node:url";

import { Duration, Horsies } from "horsies";

import { workflowRunIdToUuid } from "../../horsies/src/engine/ids.ts";
import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";
import { startSpanCollector, spansOfEach } from "../support/otlp_spans.ts";
import type { SpanCollector, SpanFacts } from "../support/otlp_spans.ts";
import {
  CHAIN_NODE_TASKS,
  definitions,
  graphs,
  spanAsyncHolds,
  spanAsyncThrows,
  spanAsyncValue,
  spanIsolatedRejects,
  spanIsolatedValue,
} from "../support/span_app.ts";

const TEST_TIMEOUT_MS = 120_000;

const SPAN_APP_URL = pathToFileURL(path.resolve(import.meta.dirname, "../support/span_app.ts")).href;
const CHILD_HOST_URL = pathToFileURL(path.resolve(import.meta.dirname, "../../horsies/src/engine/child_host.ts")).href;

const LIVE_WAIT_MS = 30_000;
const POLL_MS = 150;
const WRITE_RETRY_LIMIT = 40;
const WRITE_RETRY_PAUSE_MS = 250;
const END_WAIT = Duration.seconds(30);

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

const WORKER_SCRIPT = `
import { createSpanWorkerApp, definitions } from ${JSON.stringify(SPAN_APP_URL)};
import { serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};


const rawArgs = process.argv.slice(2);
if (rawArgs.length === 2 && /^\\d+$/.test(rawArgs[0] ?? "") && /^\\d+$/.test(rawArgs[1] ?? "")) {
  const code = await serveChildProcess({
    socketFd: Number.parseInt(rawArgs[0], 10),
    workerPid: Number.parseInt(rawArgs[1], 10),
    definitions,
  });
  process.exit(code);
}

const created = createSpanWorkerApp(process.env["HORSIES_E2E_DB_URL"] ?? "", process.env["HORSIES_E2E_OTLP_ENDPOINT"] ?? "");
if (created.kind !== "OK") {
  process.stderr.write("create failed: " + JSON.stringify(created.error.problems) + "\\n");
  process.exit(2);
}
const stopped = await created.value.serve();
await created.value.close();
process.exit(stopped.kind === "OK" ? 0 : 3);
`;

interface SpanWorld {
  readonly client: Horsies;
  readonly collector: SpanCollector;
}

/** Runs `body` with a collector, a live worker that exports to it, and a client of the same database. */
async function withSpanWorld(label: string, body: (world: SpanWorld) => Promise<void>): Promise<void> {
  const collector = await startSpanCollector();

  try {
    await withTempDatabase(label, async (dbUrl) => {
      const tmpDir = mkdtempSync(path.join(tmpdir(), "horsies-attempt-spans-"));
      const script = path.join(tmpDir, "span_worker.ts");

      writeFileSync(script, WORKER_SCRIPT, "utf8");

      const worker = spawn(process.execPath, [script], {
        env: { ...process.env, HORSIES_E2E_DB_URL: dbUrl, HORSIES_E2E_OTLP_ENDPOINT: collector.endpoint },
        stdio: ["ignore", "pipe", "pipe"],
      });

      let workerStderr = "";

      worker.stderr.on("data", (chunk: Buffer) => {
        workerStderr += chunk.toString("utf8");
      });
      worker.stdout.resume();

      const client = assertOk(Horsies.create(definitions, { database: { url: dbUrl } }));

      try {
        const deadline = Date.now() + LIVE_WAIT_MS;
        let live = false;

        while (!live && Date.now() < deadline) {
          assert.equal(worker.exitCode, null, `the worker exited before it was LIVE; stderr=${workerStderr}`);

          const health = await client.ops.health();

          live = health.kind === "FOUND" && health.value.workers.some((w) => w.state === "LIVE");

          if (!live) {
            await sleep(POLL_MS);
          }
        }

        assert.ok(live, `no LIVE worker; stderr=${workerStderr}`);

        try {
          await body({ client, collector });
        } catch (failure) {
          throw new Error(`${String(failure)}; worker stderr=${workerStderr}`, { cause: failure });
        }
      } finally {
        worker.kill("SIGKILL");
        await client.close();
        rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  } finally {
    collector.server.close();
  }
}

/** Repeats a write that a worker that has just become live refused as `LATER`. */
async function untilWritten<O extends { readonly kind: string }>(call: () => Promise<O>): Promise<O> {
  for (let attempt = 1; attempt < WRITE_RETRY_LIMIT; attempt += 1) {
    const outcome = await call();
    // SAFETY: the test narrows the type of this value by the kind checked next to it.
    const reason = (outcome as { readonly reason?: { readonly retry?: string } }).reason;

    if (reason?.retry !== "LATER") {
      return outcome;
    }

    await sleep(WRITE_RETRY_PAUSE_MS);
  }

  return call();
}

function onlySpanOf(spans: ReadonlyMap<string, readonly SpanFacts[]>, taskName: string): SpanFacts {
  const found = spans.get(taskName) ?? [];

  assert.equal(found.length, 1, `${taskName} has ${found.length} spans: ${JSON.stringify(found.map((s) => [...s.attributes]))}`);

  return found[0] as SpanFacts;
}

describe("attempt spans of a live worker with an OTLP trace endpoint", () => {
  const completing = [
    {
      mode: "isolated",
      taskName: spanIsolatedValue.name,
      execution: "ISOLATED",
      send: (client: Horsies) => client.send(spanIsolatedValue, { n: 7 }),
    },
    {
      mode: "shared async",
      taskName: spanAsyncValue.name,
      execution: "SHARED_ASYNC",
      send: (client: Horsies) => client.send(spanAsyncValue, { n: 7 }),
    },
  ] as const;

  for (const { mode, taskName, execution, send } of completing) {
    test(`a ${mode} task that its child completed has one span with no error`, { timeout: TEST_TIMEOUT_MS }, async () => {
      await withSpanWorld(`spans_ok_${mode.replace(" ", "_")}`, async ({ client, collector }) => {
        const sent = assertOk(await untilWritten(() => send(client)));
        const out = assertOk(await client.wait(sent.run, { maxWait: END_WAIT }));

        assert.deepEqual(out, { n: 7 });

        const span = onlySpanOf(await spansOfEach(collector, [taskName]), taskName);

        assert.equal(span.name, `horsies.task.${taskName}`);
        assert.equal(span.attributes.get("horsies.attempt"), 1);
        assert.equal(span.attributes.get("horsies.execution"), execution);
        assert.equal(span.attributes.get("horsies.attempt.end"), "returned");
        assert.equal(span.attributes.has("error.type"), false);
        assert.equal(span.attributes.has("horsies.workflow.id"), false);
        assert.equal(span.statusCode, 0);
      });
    });
  }

  test("a task that failed with a declared error and a task that threw each have one span with their error code", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withSpanWorld("spans_failed", async ({ client, collector }) => {
      const rejected = assertOk(await untilWritten(() => client.send(spanIsolatedRejects, { n: 1 })));
      const thrown = assertOk(await untilWritten(() => client.send(spanAsyncThrows, { n: 2 })));

      assert.equal((await client.wait(rejected.run, { maxWait: END_WAIT })).kind, "SPAN_REJECTED");
      assert.equal((await client.wait(thrown.run, { maxWait: END_WAIT })).kind, "NOT_COMPLETED");

      const spans = await spansOfEach(collector, [spanIsolatedRejects.name, spanAsyncThrows.name]);
      const rejectedSpan = onlySpanOf(spans, spanIsolatedRejects.name);
      const thrownSpan = onlySpanOf(spans, spanAsyncThrows.name);

      assert.equal(rejectedSpan.attributes.get("horsies.attempt.end"), "failed");
      assert.equal(rejectedSpan.attributes.get("error.type"), "SPAN_REJECTED");
      assert.equal(rejectedSpan.statusCode, 2);
      assert.equal(thrownSpan.attributes.get("horsies.attempt.end"), "failed");
      assert.equal(thrownSpan.attributes.get("error.type"), "UNHANDLED_EXCEPTION");
      assert.equal(thrownSpan.statusCode, 2);
    });
  });

  test("a shared task that its child ended at its deadline has one span with its timeout", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withSpanWorld("spans_deadline", async ({ client, collector }) => {
      const sent = assertOk(await untilWritten(() => client.send(spanAsyncHolds, { n: 3 })));
      const ended = await client.wait(sent.run, { maxWait: END_WAIT });

      assert.equal(ended.kind, "NOT_COMPLETED", JSON.stringify(ended));

      const span = onlySpanOf(await spansOfEach(collector, [spanAsyncHolds.name]), spanAsyncHolds.name);

      assert.equal(span.attributes.get("horsies.execution"), "SHARED_ASYNC");
      assert.equal(span.attributes.get("horsies.attempt.end"), "timed_out");
      assert.equal(span.attributes.get("error.type"), "TASK_TIMEOUT");
      assert.equal(span.statusCode, 2);
    });
  });

  /** One span per node, in the two modes; each names the graph run, its own node and the root run. */
  function assertChainSpansNameTheirNodes(
    nodeSpans: readonly SpanFacts[],
    expected: { readonly workflowId?: string | undefined; readonly rootId: string },
  ): string {
    assert.equal(nodeSpans.length, 3, JSON.stringify(nodeSpans.map((s) => [...s.attributes])));

    const workflowIds = new Set(nodeSpans.map((span) => span.attributes.get("horsies.workflow.id")));

    assert.equal(workflowIds.size, 1);

    const [workflowId] = [...workflowIds];

    if (expected.workflowId !== undefined) {
      assert.equal(workflowId, expected.workflowId);
    }

    const indexes: number[] = [];

    for (const span of nodeSpans) {
      assert.equal(span.attributes.get("horsies.workflow.root_id"), expected.rootId);
      assert.equal(span.attributes.get("horsies.attempt.end"), "returned");

      const index = span.attributes.get("horsies.workflow.node_index");

      assert.equal(typeof index, "number");
      indexes.push(index as number);
    }

    const byIndex = [...nodeSpans].sort(
      (a, b) =>
        (a.attributes.get("horsies.workflow.node_index") as number) -
        (b.attributes.get("horsies.workflow.node_index") as number),
    );

    assert.deepEqual(
      byIndex.map((span) => span.attributes.get("horsies.task.name")),
      [...CHAIN_NODE_TASKS],
    );
    assert.equal(new Set(indexes).size, 3, `the nodes share an index: ${indexes.join(",")}`);

    return String(workflowId);
  }

  const chainSpans = async (collector: SpanCollector): Promise<readonly SpanFacts[]> =>
    [...(await spansOfEach(collector, [...new Set(CHAIN_NODE_TASKS)])).values()].flat();

  test("each node of a graph that its children completed has a span that names the graph run, its node and the root run", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withSpanWorld("spans_graph", async ({ client, collector }) => {
      const started = assertOk(await untilWritten(() => client.start(graphs.chainGraph, { n: 1 })));
      const out = assertOk(await client.wait(started.run, { maxWait: END_WAIT }));

      assert.deepEqual(out, { n: 1 });

      const runId = workflowRunIdToUuid(started.run.id);
      const spans = await chainSpans(collector);

      assertChainSpansNameTheirNodes(spans, { workflowId: runId, rootId: runId });
    });
  });

  test("each node of a graph that a durable function ran as a child names the graph run and the root run", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withSpanWorld("spans_graph_child", async ({ client, collector }) => {
      const started = assertOk(await untilWritten(() => client.start(graphs.graphUnderDurable, { n: 1 })));
      const out = assertOk(await client.wait(started.run, { maxWait: END_WAIT }));

      assert.deepEqual(out, { n: 1 });

      const rootId = workflowRunIdToUuid(started.run.id);
      const spans = await chainSpans(collector);
      const graphId = assertChainSpansNameTheirNodes(spans, { rootId });

      assert.notEqual(graphId, rootId, "the child graph is its own run: its nodes name it, and the durable run as the root");
    });
  });
});
