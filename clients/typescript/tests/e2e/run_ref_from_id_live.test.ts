// End to end on a live TypeScript worker (real processes, real Postgres): a signal by a run ref made from an id alone
// (`DurableRunRef.ofId`, the ref of `app.workflowRun`) reaches a durable function that waits for it.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import { DurableRunRef, Duration, Horsies } from "../../horsies/src/index.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";
import { RESUME_SIGNAL, SIGNAL_BY_ID_WORKFLOW, SIGNAL_WAIT_DEFINITIONS, STARTING_WORKFLOW, WAITING_WORKFLOW } from "../support/signal_wait_definitions.ts";

const TIMEOUT_MS = 120_000;

function workerScript(): string {
  const childHostUrl = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
  const definitionsUrl = pathToFileURL(path.join(TS_ROOT, "tests/support/signal_wait_definitions.ts")).href;

  return [
    `import { Duration, Horsies } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(childHostUrl)};`,
    `import { SIGNAL_WAIT_DEFINITIONS as definitions } from ${JSON.stringify(definitionsUrl)};`,
    `const childMode = checkChildMode();`,
    `if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {`,
    `  process.exit(await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions }));`,
    `}`,
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`,
    `  worker: { name: "signal-worker", sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) }, workflows: { wakeUpCrashLimit: 3 }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(10) },`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

async function withSignalWorker(label: string, body: (client: Horsies) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-refid-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker_script.ts");

      writeFileSync(scriptPath, workerScript(), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl);
      const created = Horsies.create(SIGNAL_WAIT_DEFINITIONS, { database: { url: databaseUrl } });

      assert.ok(created.kind === "OK");

      try {
        await untilLive(created.value, worker.stderr);
        await body(created.value);
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended).catch(() => undefined);
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("a signal by a run ref made from an id, on a live worker", () => {
  test("DurableRunRef.ofId and the ref of app.workflowRun each signal a waiting durable function", async () => {
    await withSignalWorker("refid_signal", async (client) => {
      const first = await client.start(WAITING_WORKFLOW, { label: "one" });
      const second = await client.start(WAITING_WORKFLOW, { label: "two" });

      assert.ok(first.kind === "STARTED" && second.kind === "STARTED");

      const byOfId = await client.signal(DurableRunRef.ofId(first.run.id), RESUME_SIGNAL, { note: "ofId" });

      assert.equal(byOfId.kind, "SIGNALED", JSON.stringify(byOfId));

      const found = await client.workflowRun(second.run.id);

      assert.ok(found.kind === "FOUND");
      assert.equal(found.value.workflowName, WAITING_WORKFLOW.name);
      assert.equal(found.value.workflowVersion, WAITING_WORKFLOW.version);

      const byFound = await client.signal(found.value as never, RESUME_SIGNAL, { note: "found" });

      assert.equal(byFound.kind, "SIGNALED", JSON.stringify(byFound));

      const endOne = await client.wait(first.run, { maxWait: Duration.seconds(25) });
      const endTwo = await client.wait(second.run, { maxWait: Duration.seconds(25) });

      const ended = [endOne, endTwo].map((end) => end as unknown as { readonly kind: string; readonly value?: unknown });

      assert.deepEqual(ended.map((end) => end.kind), ["COMPLETED", "COMPLETED"], JSON.stringify(ended));
      assert.deepEqual(ended.map((end) => end.value), [{ note: "one:ofId" }, { note: "two:found" }]);
    });
  }, TIMEOUT_MS);

  test("a durable body that starts a workflow listed in the definitions and served by the worker completes, and the child is a run of that workflow", async () => {
    await withSignalWorker("refid_ctx_start", async (client) => {
      const parent = await client.start(STARTING_WORKFLOW, { label: "child" });

      assert.ok(parent.kind === "STARTED");

      const end = (await client.wait(parent.run, { maxWait: Duration.seconds(25) })) as unknown as { readonly kind: string; readonly value?: { readonly started: string } };

      assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
      assert.match(end.value?.started ?? "", /^wr_/u);
    });
  }, TIMEOUT_MS);

  test("a durable body signals an id-only ref (not_known retention) to a run in another retention class", async () => {
    await withSignalWorker("refid_ctx_not_known", async (client) => {
      const target = await client.start(WAITING_WORKFLOW, { label: "other-class" });

      assert.ok(target.kind === "STARTED");

      const sender = await client.start(SIGNAL_BY_ID_WORKFLOW, {
        targetRunId: target.run.id.toText(),
        note: "ctx_of_id",
      });

      assert.ok(sender.kind === "STARTED");

      const senderEnd = (await client.wait(sender.run, { maxWait: Duration.seconds(25) })) as unknown as {
        readonly kind: string;
        readonly value?: { readonly outcome: string };
      };

      const targetEnd = (await client.wait(target.run, { maxWait: Duration.seconds(25) })) as unknown as {
        readonly kind: string;
        readonly value?: { readonly note: string };
      };

      assert.equal(senderEnd.kind, "COMPLETED", JSON.stringify(senderEnd));
      assert.equal(senderEnd.value?.outcome, "SIGNALED", JSON.stringify(senderEnd));
      assert.equal(targetEnd.kind, "COMPLETED", JSON.stringify(targetEnd));
      assert.deepEqual(targetEnd.value, { note: "other-class:ctx_of_id" });
    });
  }, TIMEOUT_MS);
});
