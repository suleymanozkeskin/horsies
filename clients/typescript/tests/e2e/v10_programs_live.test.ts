// The frozen v10 standard programs against a LIVE worker: each program's own `buildApp()` (its `Horsies.create` with
// its `WORKER` settings) runs in a child process and serves; the test sends and waits through a client app of its
// own. The outside-service stand-ins and the `horsies` resolution come from `tests/support/v10_programs_preload.ts`,
// which the worker script imports first. Nothing under `api/v10/` is edited.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { pathToFileURL } from "node:url";

import {
  Duration,
  Horsies,
  Once,
  TaskRunId,
  type TaskDefinition,
  type WorkerId,
  type WorkflowDefinition,
  type SignalDefinition,
} from "../../horsies/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const PROGRAMS_ROOT = [
  path.resolve(import.meta.dirname, "../../../../../../roadmap/durable-execution/redesign/api/v10/programs/typescript"),
  path.resolve(import.meta.dirname, "../../../../roadmap/durable-execution/redesign/api/v10/programs/typescript"),
].find((candidate) => existsSync(candidate));

assert.ok(PROGRAMS_ROOT !== undefined, "could not locate frozen api/v10/programs/typescript");

const PRELOAD_URL = pathToFileURL(path.resolve(import.meta.dirname, "../support/v10_programs_preload.ts")).href;
const CHILD_HOST_URL = pathToFileURL(path.resolve(import.meta.dirname, "../../horsies/src/v9/child_host.ts")).href;
const WAIT = Duration.seconds(20);

interface LiveWorker {
  readonly stderr: () => string;
  readonly exited: () => boolean;
  readonly exitCode: () => Promise<number | null>;
  readonly kill: () => void;
}

/** Starts the program of `mainPath` as a live worker: `buildApp()` then `serve()`; a child launch serves the child host. */
function spawnProgramWorker(mainPath: string, dbUrl: string, scratch: string): LiveWorker {
  const script = path.join(scratch, "worker.ts");

  writeFileSync(
    script,
    `import ${JSON.stringify(PRELOAD_URL)};
const { serveChildProcess } = await import(${JSON.stringify(CHILD_HOST_URL)});
const program = await import(${JSON.stringify(pathToFileURL(mainPath).href)});
const rawArgs = process.argv.slice(2);
if (rawArgs.length === 2 && /^\\d+$/.test(rawArgs[0] ?? "") && /^\\d+$/.test(rawArgs[1] ?? "")) {
  const code = await serveChildProcess({
    socketFd: Number.parseInt(rawArgs[0], 10),
    workerPid: Number.parseInt(rawArgs[1], 10),
    definitions: program.DEFINITIONS,
  });
  process.exit(code);
}
const app = program.buildApp();
const stopped = await app.serve();
await app.close();
process.stdout.write("STOPPED:" + JSON.stringify({ ok: stopped.ok }) + "\\n");
process.exit(stopped.ok ? 0 : 3);
`,
    "utf8",
  );

  const child = spawn(process.execPath, [script], {
    env: { ...process.env, DATABASE_URL: dbUrl },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stderr = "";
  let exited = false;
  let code: number | null = null;
  const done = new Promise<number | null>((resolve) => {
    child.once("exit", (exit) => {
      exited = true;
      code = exit;
      resolve(exit);
    });
  });

  child.stderr?.on("data", (chunk: Buffer) => {
    stderr += chunk.toString("utf8");
  });
  child.stdout?.on("data", () => undefined);

  return {
    stderr: () => stderr,
    exited: () => exited,
    exitCode: async () => (exited ? code : await done),
    kill: () => {
      if (!exited) {
        child.kill("SIGKILL");
      }
    },
  };
}

async function liveWorkerId(client: Horsies, worker: LiveWorker): Promise<WorkerId> {
  let lastHealth = "";
  const deadline = Date.now() + 30_000;

  while (Date.now() < deadline) {
    if (worker.exited()) {
      throw new Error(`the worker exited before it was LIVE: ${worker.stderr()}`);
    }

    const health = await client.ops.health();

    lastHealth = JSON.stringify(health);

    if (health.kind === "FOUND") {
      const live = health.value.workers.find((candidate) => candidate.state === "LIVE");

      if (live !== undefined) {
        return live.id;
      }
    }

    await new Promise((resolve) => setTimeout(resolve, 150));
  }

  throw new Error(`no LIVE worker in 30 s: ${worker.stderr()} health=${lastHealth}`);
}

/** Runs `body` with a live worker of the program and a client app on the same database; drains the worker after. */
async function withLiveProgram(
  label: string,
  mainPath: string,
  definitionsOf: (mainMod: { readonly DEFINITIONS: never }) => never,
  body: (client: Horsies) => Promise<void>,
): Promise<void> {
  await withTempDatabase(label, async (dbUrl) => {
    const scratch = mkdtempSync(path.join(os.tmpdir(), "horsies-v10-live-"));
    const mainMod = (await import(pathToFileURL(mainPath).href)) as { readonly DEFINITIONS: never };
    const created = Horsies.create(definitionsOf(mainMod), { database: { url: dbUrl } });

    assert.equal(created.ok, true, `Horsies.create failed: ${JSON.stringify(created)}`);

    if (!created.ok) {
      return;
    }

    const client = created.value;
    const worker = spawnProgramWorker(mainPath, dbUrl, scratch);

    try {
      const workerId = await liveWorkerId(client, worker);

      await body(client);

      const drained = await client.ops.drainWorker(workerId, { reason: "v10 program live test finished" });

      assert.equal(drained.kind, "APPLIED", `expected APPLIED, got ${drained.kind}`);
      assert.equal(await worker.exitCode(), 0, `worker exit; stderr=${worker.stderr()}`);
    } finally {
      worker.kill();
      await client.close();
      rmSync(scratch, { recursive: true, force: true });
    }
  });
}

/**
 * Repeats a call while its outcome says `LATER` (nothing written; the same call later can work): the id range of a
 * retention class is opened by the worker a moment after the worker is LIVE.
 */
async function whileLater<T extends { readonly kind: string }>(call: () => Promise<T>): Promise<T> {
  const deadline = Date.now() + 20_000;

  for (;;) {
    const outcome = await call();
    const reason = (outcome as { readonly reason?: { readonly retry?: string } }).reason;

    if (reason?.retry !== "LATER" || Date.now() > deadline) {
      return outcome;
    }

    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

const identity = (mainMod: { readonly DEFINITIONS: never }): never => mainMod.DEFINITIONS;

describe("frozen v10 standard programs against a live worker", () => {
  it("quick_start: send_welcome_email runs on the live worker", async () => {
    const mainPath = path.join(PROGRAMS_ROOT, "quick_start/main.ts");
    const tasksMod = (await import(path.join(PROGRAMS_ROOT, "quick_start/tasks.ts"))) as {
      readonly sendWelcomeEmail: TaskDefinition<
        { readonly userName: string; readonly emailAddress: string },
        { readonly messageId: string },
        never
      >;
    };

    await withLiveProgram("v10_live_quick", mainPath, identity, async (client) => {
      const sent = await whileLater(() => client.send(tasksMod.sendWelcomeEmail, { userName: "bob", emailAddress: "bob@example.com" }));

      assert.equal(sent.kind, "SENT", `expected SENT, got ${JSON.stringify(sent)}`);

      const waited = await client.wait(sent.run, { maxWait: WAIT });

      assert.equal(waited.kind, "COMPLETED", `expected COMPLETED: ${JSON.stringify(waited)}`);
      assert.equal(waited.value.messageId, "msg-bob");
    });
  });

  it("keyed_send: a keyed send runs once on the live worker; the same key again names the same run", async () => {
    const mainPath = path.join(PROGRAMS_ROOT, "keyed_send/main.ts");
    const tasksMod = (await import(path.join(PROGRAMS_ROOT, "keyed_send/tasks.ts"))) as {
      readonly generateReport: TaskDefinition<
        { readonly reportId: string; readonly format: "PDF" | "CSV" },
        { readonly downloadUrl: string },
        { readonly kind: "SOURCE_UNAVAILABLE"; readonly code: string }
      >;
    };

    await withLiveProgram("v10_live_keyed", mainPath, identity, async (client) => {
      const key = Once("report-live-1", { keep: Duration.days(1) });
      const input = { reportId: "live-1", format: "PDF" as const };
      const first = await whileLater(() => client.sendKeyed(tasksMod.generateReport, input, { key }));

      assert.equal(first.kind, "SENT", `expected SENT, got ${first.kind}`);

      const waited = await client.wait(first.run, { maxWait: WAIT });

      assert.equal(waited.kind, "COMPLETED", `expected COMPLETED: ${JSON.stringify(waited)}`);
      assert.equal(waited.value.downloadUrl, "https://reports.test/live-1.pdf");

      const again = await client.sendKeyed(tasksMod.generateReport, input, { key });

      assert.equal(again.kind, "SENT");
      assert.equal(again.alreadySent, true);
      assert.equal(again.run.id.toText(), first.run.id.toText());
    });
  });

  it("graph_fanout: a graph run of two good files and one corrupt file completes on the live worker", async () => {
    const mainPath = path.join(PROGRAMS_ROOT, "graph_fanout/main.ts");
    const workflowMod = (await import(path.join(PROGRAMS_ROOT, "graph_fanout/workflow.ts"))) as {
      readonly processBatch: WorkflowDefinition<{ readonly fileNames: readonly string[] }, unknown, never>;
    };

    await withLiveProgram("v10_live_graph", mainPath, identity, async (client) => {
      const started = await whileLater(() => client.start(workflowMod.processBatch, { fileNames: ["a.txt", "corrupt.bin", "c.txt"] }));

      assert.equal(started.kind, "STARTED", `expected STARTED, got ${JSON.stringify(started)}`);

      const waited = await client.wait(started.run, { maxWait: WAIT });

      assert.equal(waited.kind, "COMPLETED", `expected COMPLETED: ${JSON.stringify(waited)}`);
      assert.deepEqual(waited.value, { goodFiles: 2, corruptFiles: 1, unfinishedFiles: 0, totalBytes: 1000 });
    });
  });

  it("durable_order: the live worker takes the order to the payment wait, takes the signal and replies (ported waitFirst form)", async () => {
    const root = mkdtempSync(path.join(os.tmpdir(), "horsies-v10-live-ported-"));
    const dir = path.join(root, "programs", "durable_order");

    try {
      cpSync(path.join(PROGRAMS_ROOT, "durable_order"), dir, { recursive: true });

      let text = readFileSync(path.join(dir, "workflow.ts"), "utf8");

      text = text
        .split("paymentEvent.payload.paymentId")
        .join("paymentEvent.value.payload.paymentId")
        .split("ctx.reply(paymentEvent,")
        .join("ctx.reply(paymentEvent.value,");
      writeFileSync(path.join(dir, "workflow.ts"), text);

      const workflowMod = (await import(path.join(dir, "workflow.ts"))) as {
        readonly processOrder: WorkflowDefinition<unknown, unknown, never>;
      };
      const sharedMod = (await import(path.join(dir, "shared.ts"))) as {
        readonly paymentConfirmed: SignalDefinition<
          "payment_confirmed",
          { readonly paymentId: string },
          { readonly orderId: string; readonly recordedAt: Date }
        >;
      };

      await withLiveProgram("v10_live_order", path.join(dir, "main.ts"), identity, async (client) => {
        const started = await whileLater(() =>
          client.start(workflowMod.processOrder as WorkflowDefinition<never, unknown, never>, {
            orderId: "ord-live",
            customerId: "cus-1",
            items: [{ sku: "SKU-1", quantity: 1 }],
            totalCents: 1_000,
            shippingAddress: "1 Main St",
          } as never),
        );

        assert.equal(started.kind, "STARTED", `expected STARTED, got ${JSON.stringify(started)}`);

        // The signal is buffered or delivered, whichever of the worker and the signal comes first.
        const signaled = await client.signal(started.run, sharedMod.paymentConfirmed, { paymentId: "pay-live" }, {
          dedupKey: "payment-ord-live-pay-live",
        });

        assert.equal(signaled.kind, "SIGNALED", `expected SIGNALED, got ${signaled.kind}`);

        const reply = await client.waitReply(signaled.sent, { maxWait: WAIT });

        assert.equal(reply.kind, "REPLIED", `expected REPLIED: ${JSON.stringify(reply)}`);
        assert.equal(reply.value.orderId, "ord-live");
      });
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  it("attempt.app: a task body on the live worker sends a run through the attempt's own wire", async () => {
    const root = mkdtempSync(path.join(os.tmpdir(), "horsies-v10-live-attempt-app-"));
    const dir = path.join(root, "programs", "attempt_app");

    try {
      mkdirSync(dir, { recursive: true });
      writeFileSync(
        path.join(dir, "main.ts"),
        `import { Definitions, defineTask, Duration, Horsies, h, implement, ok } from "horsies";
export const inner = defineTask({
  name: "attempt_app_inner",
  input: h.object({ n: h.int() }),
  output: h.object({ doubled: h.int() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
});
export const outer = defineTask({
  name: "attempt_app_outer",
  input: h.object({ n: h.int() }),
  output: h.object({ innerRun: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
});
export const DEFINITIONS = Definitions({
  tasks: [
    implement(inner, async (_attempt, input) => ok({ doubled: input.n * 2 })),
    implement(outer, async (attempt, input) => {
      const sent = await attempt.app.send(inner, { n: input.n });
      if (sent.kind !== "SENT") {
        return sent;
      }
      return ok({ innerRun: sent.run.id.toText() });
    }),
  ],
});
export function buildApp() {
  const created = Horsies.create(DEFINITIONS, {
    database: { url: process.env.DATABASE_URL ?? "" },
    worker: { name: "attempt-app-worker", sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) } },
  });
  if (!created.ok) {
    throw new Error(JSON.stringify(created.error));
  }
  return created.value;
}
`,
      );

      const programMod = (await import(path.join(dir, "main.ts"))) as {
        readonly inner: TaskDefinition<{ readonly n: number }, { readonly doubled: number }, never>;
        readonly outer: TaskDefinition<{ readonly n: number }, { readonly innerRun: string }, never>;
      };

      await withLiveProgram("v10_live_attempt_app", path.join(dir, "main.ts"), identity, async (client) => {
        const sent = await whileLater(() => client.send(programMod.outer, { n: 21 }));

        assert.equal(sent.kind, "SENT", `expected SENT, got ${JSON.stringify(sent)}`);

        const waited = await client.wait(sent.run, { maxWait: WAIT });

        assert.equal(waited.kind, "COMPLETED", `expected COMPLETED: ${JSON.stringify(waited)}`);

        const innerId = TaskRunId.parse(waited.value.innerRun);

        assert.equal(innerId.ok, true);

        if (!innerId.ok) {
          return;
        }

        const innerEnd = await client.wait(programMod.inner.ref(innerId.value), { maxWait: WAIT });

        assert.equal(innerEnd.kind, "COMPLETED", `expected COMPLETED: ${JSON.stringify(innerEnd)}`);
        assert.deepEqual(innerEnd.kind === "COMPLETED" ? innerEnd.value : undefined, { doubled: 42 });
      });
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
