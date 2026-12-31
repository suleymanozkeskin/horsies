// The value codec of a durable function that reads a value of a task run of another tree, on a live TypeScript worker. The
// task run is a step of a workflow run, so its values are encoded for the root of that workflow run. The codec of this
// test gives a value back only for the root that it was encoded for, as a codec with one key for each tree does.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Perennial,
  Retention,
  defineDurableFunction,
  definePublishedValue,
  defineTask,
  h,
  implement,
  ok,
  RunDeadline,
} from "../../perennial/src/index.ts";
import type { AnyDurableRunRef } from "../../perennial/src/api/types.ts";
import type { CodecContext, TaskRunId, ValueCodec } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive } from "../support/cli_worker.ts";
import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;

/** Well above the time of the two workflow runs of the test on a loaded host. */
const RUN_BOUND = Duration.seconds(30);

/** The definitions, as the worker script and the client of this test both make them. */
const DEFINITIONS_SOURCE = [
  `const STAGE = definePublishedValue({ name: "codec_root_stage", value: h.int() });`,
  `const publishes = defineTask({ name: "codec_root_step", input: h.none(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1), published: [STAGE] });`,
  `const parent = defineDurableFunction({ name: "codec_root_parent", version: 1, input: h.none(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), retention: Retention.days(1), otherTargets: [publishes] });`,
  `const watcher = defineDurableFunction({ name: "codec_root_watcher", version: 1, input: h.object({ run: h.string() }), output: h.array(h.string()), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), retention: Retention.days(1), otherTargets: [publishes] });`,
].join("\n");

/** A codec that writes the root before the data, and gives the data back only for the same root. */
const CODEC_SOURCE = [
  `const rootBytes = (context) => new TextEncoder().encode(context.root.toText());`,
  `const codec = {`,
  `  encode(data, context) {`,
  `    const root = rootBytes(context);`,
  `    const out = new Uint8Array(1 + root.length + data.length);`,
  `    out[0] = root.length; out.set(root, 1); out.set(data, 1 + root.length);`,
  `    return out;`,
  `  },`,
  `  decode(data, context) {`,
  `    const root = rootBytes(context);`,
  `    const kept = data.subarray(1, 1 + data[0]);`,
  `    return kept.length === root.length && kept.every((byte, at) => byte === root[at]) ? data.slice(1 + data[0]) : undefined;`,
  `  },`,
  `};`,
].join("\n");

const WORKER_SOURCE = [
  `import { ChangeOf, Definitions, Duration, Perennial, Retention, RunDeadline, TaskRunId, defineDurableFunction, definePublishedValue, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
  DEFINITIONS_SOURCE,
  CODEC_SOURCE,
  `const definitions = Definitions({`,
  `  tasks: [implement(publishes, async (attempt) => { await attempt.publish(STAGE, 7); return ok(8); })],`,
  `  workflows: [`,
  `    implement(parent, async (ctx) => { const step = await ctx.runStep(publishes, null); return ok(step.kind === "COMPLETED" ? step.value : 0); }),`,
  `    implement(watcher, async (ctx, input) => {`,
  `      const parsed = TaskRunId.parse(input.run);`,
  `      if (parsed.kind !== "OK") { throw new Error("the run id does not parse"); }`,
  `      const run = publishes.ref(parsed.value);`,
  `      const bound = { until: Duration.minutes(1) };`,
  `      const text = (answer) => "value" in answer ? answer.kind + " " + String(answer.value) : answer.kind + " " + String(answer.reason?.code);`,
  `      const seen = await ctx.wait(ChangeOf.published(run, STAGE), bound);`,
  `      const ended = await ctx.wait(ChangeOf.end(run), bound);`,
  `      const read = await ctx.published(run, STAGE);`,
  `      return ok([seen.kind === "TIME_REACHED" ? seen.kind : text(seen), ended.kind === "TIME_REACHED" ? ended.kind : text(ended), text(read)]);`,
  `    }),`,
  `  ],`,
  `});`,
  `const created = Perennial.create(definitions, {`,
  `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
  `  valueCodec: codec,`,
  `  worker: { name: "codec-root-worker", sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) }, workflows: { wakeUpCrashLimit: 3 }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(10) },`,
  `});`,
  `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
  `const stopped = await created.value.serve();`,
  `await created.value.close();`,
  `process.exit(stopped.kind === "OK" ? 0 : 3);`,
  "",
].join("\n");

const STAGE = definePublishedValue({ name: "codec_root_stage", value: h.int() });
const SHARED = { execution: "SHARED_ASYNC", retention: Retention.days(1) } as const;

const publishes = defineTask({
  name: "codec_root_step",
  input: h.none(),
  output: h.int(),
  timeout: Duration.seconds(20),
  published: [STAGE],
  ...SHARED,
});

const parent = defineDurableFunction({
  name: "codec_root_parent",
  version: 1,
  input: h.none(),
  output: h.int(),
  deadline: RunDeadline.after(Duration.minutes(5)),
  otherTargets: [publishes],
  ...SHARED,
});

const watcher = defineDurableFunction({
  name: "codec_root_watcher",
  version: 1,
  input: h.object({ run: h.string() }),
  output: h.array(h.string()),
  deadline: RunDeadline.after(Duration.minutes(5)),
  otherTargets: [publishes],
  ...SHARED,
});

const CLIENT_DEFINITIONS = Definitions({
  tasks: [implement(publishes, async () => ok(0))],
  workflows: [implement(parent, async () => ok(0)), implement(watcher, async () => ok([]))],
});

const rootBytes = (context: CodecContext): Uint8Array => new TextEncoder().encode(context.root.toText());

/** The codec of the worker script, for the client of the test. */
const codec: ValueCodec = {
  encode(data, context) {
    const root = rootBytes(context);
    const out = new Uint8Array(1 + root.length + data.length);

    out[0] = root.length;
    out.set(root, 1);
    out.set(data, 1 + root.length);

    return out;
  },
  decode(data, context) {
    const root = rootBytes(context);
    const length = data[0] ?? 0;
    const kept = data.subarray(1, 1 + length);

    return kept.length === root.length && kept.every((byte, at) => byte === root[at]) ? data.slice(1 + length) : undefined;
  },
};

/** The id of the task run that the first step of `run` made. */
async function runOfFirstStep(client: Perennial, run: AnyDurableRunRef): Promise<TaskRunId> {
  const steps = assertOk(await client.steps(run, { pageSize: 1 }));
  const first = steps.items[0];

  assert.ok(first !== undefined && first.state === "ENDED" && first.run.kind === "RUN", JSON.stringify(first));

  // SAFETY: the first step of the parent is a task step, so its run is a task run.
  return first.run.runId as TaskRunId;
}

describe("a durable function that reads a value of a step of another workflow run through a value codec", () => {
  test("the wait on the value, the wait on the end and the read decode it for the root of its own tree", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-codec-root-"));

    try {
      await withTempDatabase("codec_root", async (databaseUrl) => {
        const script = path.join(directory, "worker.ts");

        writeFileSync(script, WORKER_SOURCE, "utf8");

        const worker = spawnWorker([script], databaseUrl);
        const client = assertOk(Perennial.create(CLIENT_DEFINITIONS, { database: { url: databaseUrl }, valueCodec: codec }));

        try {
          await untilLive(client, worker.stderr);

          const started = assertOk(await client.start(parent, null));

          assert.equal(assertOk(await client.wait(started.run, { maxWait: RUN_BOUND })), 8, worker.stderr());

          const step = await runOfFirstStep(client, started.run);

          assert.equal(assertOk(await client.published(publishes.ref(step), STAGE)), 7);

          const watching = assertOk(await client.start(watcher, { run: step.toText() }));

          assert.deepEqual(assertOk(await client.wait(watching.run, { maxWait: RUN_BOUND })), ["SEEN 7", "COMPLETED 8", "PUBLISHED 7"]);
        } finally {
          await client.close();

          if (worker.child.exitCode === null && worker.child.signalCode === null) {
            worker.child.kill("SIGKILL");
            await endedWithin(worker.ended);
          }
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, TEST_TIMEOUT_MS);
});
