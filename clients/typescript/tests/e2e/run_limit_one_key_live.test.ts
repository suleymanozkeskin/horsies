// One run limit key for a sent run and a durable step of one key value, on a live worker: the step waits for the one
// place of the key that the sent run holds, `limits.listRuns` by the key value finds both, and the step starts when the
// holder ends. Before, a durable step hashed the text of the key under the field name "key": it took a key of its own,
// ran beside the holder, and the list by key did not see it.
// Real worker process (`perennial worker`), real Postgres. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Client } from "pg";

import { defineDurableFunction, Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry, RunDeadline, RunLimit } from "../../perennial/src/index.ts";
import { BIN_PATH, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const POLL_MS = 150;
const LIMIT_NAME = "ts_one_key_tenant";
const KEY = "acme";

/** Every run of the key fits one page: the test makes two. */
const PAGE_SIZE = 10;

/** The definitions, as source: the worker module and this test define them alike. A run with `hold` holds its place
 * until a stop request reaches it (bounded by its loop), so the test frees the place by cancelling the run. */
const DEFINITIONS_SOURCE = [
  `const TENANT = RunLimit(${JSON.stringify(LIMIT_NAME)}, { initialMaxOpen: 1, whenFull: "WAIT" });`,
  `const work = defineTask({ name: "ts_one_key_work", input: h.object({ tenant: h.string(), ref: h.string(), hold: h.bool() }), output: h.none(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1), runLimit: TENANT.perKey({ field: "tenant" }) });`,
  `const flow = defineDurableFunction({ name: "ts_one_key_flow", version: 1, input: h.object({ tenant: h.string(), ref: h.string(), hold: h.bool() }), output: h.none(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), retention: Retention.days(1), otherTargets: [work] });`,
].join("\n");

function moduleSource(): string {
  return [
    `import { defineDurableFunction, Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry, RunDeadline, RunLimit } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    DEFINITIONS_SOURCE,
    `const holdUntilStopped = async (attempt) => { for (let i = 0; i < 800; i += 1) { if (attempt.stopRequest().kind === "STOP_REQUESTED") { return; } await new Promise((resolve) => setTimeout(resolve, 50)); } };`,
    `export const definitions = Definitions({`,
    `  tasks: [implement(work, async (attempt, input) => { if (input.hold) { await holdUntilStopped(attempt); } return ok(null); })],`,
    `  workflows: [implement(flow, async (ctx, input) => { const step = await ctx.runStep(work, input); if (step.kind !== "COMPLETED") { throw new Error("the step did not complete: " + step.kind); } return ok(null); })],`,
    `});`,
    `const created = Perennial.create(definitions, { database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" }, worker: { name: "one-key-worker", sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) }, workflows: { wakeUpCrashLimit: 3 }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(100) } });`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `export const app = created.value;`,
    "",
  ].join("\n");
}

const TENANT = RunLimit(LIMIT_NAME, { initialMaxOpen: 1, whenFull: "WAIT" });

const WORK = defineTask({
  name: "ts_one_key_work",
  input: h.object({ tenant: h.string(), ref: h.string(), hold: h.bool() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  timeout: Duration.seconds(60),
  retry: Retry.none(),
  retention: Retention.days(1),
  runLimit: TENANT.perKey({ field: "tenant" }),
});

const FLOW = defineDurableFunction({
  name: "ts_one_key_flow",
  version: 1,
  input: h.object({ tenant: h.string(), ref: h.string(), hold: h.bool() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

/** The sender defines the same work; it runs none. */
const SENDER = Definitions({
  tasks: [implement(WORK, async () => ok(null))],
  workflows: [implement(FLOW, async () => ok(null))],
});

/** The ids of the runs that hold or wait for a place of `KEY`, in list order. */
async function runsAt(client: Perennial, role: "HOLDS_PLACE" | "WAITS_FOR_PLACE"): Promise<string[]> {
  const page = await client.limits.listRuns(LIMIT_NAME, { role, key: KEY, pageSize: PAGE_SIZE });

  assert.equal(page.kind, "FOUND");

  return page.kind === "FOUND" ? page.value.items.map((item) => item.runId.toText()) : [];
}

async function until<T>(read: () => Promise<T | undefined>, label: string, stderr: () => string): Promise<T> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  for (;;) {
    const value = await read();

    if (value !== undefined) {
      return value;
    }

    assert.ok(Date.now() < deadline, `${label}: not reached within ${String(WAIT_BOUND_MS)} ms; stderr=${stderr()}`);
    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }
}

/** The limit keys that the task runs of the work store, one per run. */
async function storedKeys(pg: Client): Promise<string[]> {
  const rows = await pg.query(
    "SELECT t.limit_key_digest::text AS key FROM perennial.perennial_task_runs t JOIN perennial.perennial_task_names n ON n.task_name_id = t.task_name_id WHERE n.name = $1",
    ["ts_one_key_work"],
  );

  return rows.rows.map((row: { readonly key: string }) => row.key);
}

describe("a run limit keyed by an input field, on a live worker", () => {
  test("a sent run and a durable step of one key value share its one place, and the list by key finds both", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-one-key-"));

    try {
      await withTempDatabase("one_key", async (databaseUrl) => {
        const modulePath = path.join(directory, "worker_module.ts");

        writeFileSync(modulePath, moduleSource(), "utf8");

        const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl);
        const created = Perennial.create(SENDER, { database: { url: databaseUrl } });
        const pg = new Client({ connectionString: databaseUrl });

        assert.ok(created.kind === "OK");
        await pg.connect();

        try {
          const client = created.value;

          await untilLive(client, worker.stderr);

          const sent = await client.send(WORK, { tenant: KEY, ref: "sent", hold: true });

          assert.equal(sent.kind, "SENT", worker.stderr());

          if (sent.kind !== "SENT") {
            return;
          }

          const sentId = sent.run.id.toText();

          await until(async () => ((await runsAt(client, "HOLDS_PLACE")).includes(sentId) ? true : undefined), "the sent run holds the place", worker.stderr);

          const flow = await client.start(FLOW, { tenant: KEY, ref: "step", hold: false });

          assert.equal(flow.kind, "STARTED", worker.stderr());

          if (flow.kind !== "STARTED") {
            return;
          }

          const waiting = await until(async () => {
            const found = await runsAt(client, "WAITS_FOR_PLACE");

            return found.length === 1 ? found : undefined;
          }, "the durable step waits for the place of the key", worker.stderr);

          const stepId = waiting[0]!;

          assert.notEqual(stepId, sentId);
          assert.deepEqual(await runsAt(client, "HOLDS_PLACE"), [sentId]);
          const keys = await storedKeys(pg);

          assert.equal(keys.length, 2, "the sent run and the step");
          assert.equal(keys[0], keys[1], "one key value, one stored key");

          const cancelled = await client.cancel(sent.run, { scope: "STOP_IF_RUNNING", reason: "free the place" });

          assert.equal(cancelled.kind, "APPLIED", worker.stderr());

          const ended = await client.wait(flow.run, { maxWait: Duration.seconds(60) });

          assert.equal(ended.kind, "COMPLETED", `${JSON.stringify(ended)}; stderr=${worker.stderr()}`);
          await until(async () => ((await runsAt(client, "HOLDS_PLACE")).length === 0 ? true : undefined), "the key is free after its last run ended", worker.stderr);
        } finally {
          worker.child.kill("SIGKILL");
          await pg.end();
          await created.value.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, TIMEOUT_MS);
});
