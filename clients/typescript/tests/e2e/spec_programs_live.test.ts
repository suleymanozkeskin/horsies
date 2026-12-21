// The frozen v10 standard programs against a LIVE worker: each program's own `buildApp()` (its `Horsies.create` with
// its `WORKER` settings) runs in a child process and serves; the test sends and waits through a client app of its
// own. The outside-service stand-ins and the `horsies` resolution come from `tests/support/spec_programs_preload.ts`,
// which the worker script imports first. Nothing under `spec/` is edited.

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
  DurableRunRef,
  Once,
  RunFilter,
  TaskRunId,
  type TaskDefinition,
  type WorkerId,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type QuarantineId,
  type RunSummary,
  type SignalDefinition,
} from "../../horsies/src/index.ts";
import { quarantineOf, requireQuarantine } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;

const PROGRAMS_ROOT = path.resolve(import.meta.dirname, "../../../../spec/programs/typescript");

assert.ok(existsSync(PROGRAMS_ROOT), `could not locate spec/programs/typescript at ${PROGRAMS_ROOT}`);

const PRELOAD_URL = pathToFileURL(path.resolve(import.meta.dirname, "../support/spec_programs_preload.ts")).href;
const CHILD_HOST_URL = pathToFileURL(path.resolve(import.meta.dirname, "../../horsies/src/engine/child_host.ts")).href;

/** Loads a module of a frozen program; `T` is the shape of the exports that the test reads. */
async function loadModule<T>(file: string): Promise<T> {
  const loaded: unknown = await import(file);

  // SAFETY: the test names the export shape of the program module that it loads; a wrong name fails at its first use.
  return loaded as T;
}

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
const childFlagAt = process.argv.indexOf("--horsies-child");
const rawArgs = childFlagAt === -1 ? [] : process.argv.slice(childFlagAt + 1);
if (rawArgs.length === 2 && /^\\d+$/.test(rawArgs[0] ?? "") && /^\\d+$/.test(rawArgs[1] ?? "")) {
  const code = await serveChildProcess({
    socketFd: Number.parseInt(rawArgs[0], 10),
    workerPid: Number.parseInt(rawArgs[1], 10),
    definitions: program.DEFINITIONS,
  });
  process.exit(code);
}
let app;
if (typeof program.buildApp === "function") {
  app = program.buildApp();
} else {
  const built = program.createWorkerApp(process.env.DATABASE_URL ?? "");
  if (built.kind !== "OK") {
    process.stderr.write(JSON.stringify(built.error) + "\\n");
    process.exit(2);
  }
  app = built.value;
}
const stopped = await app.serve();
await app.close();
process.stdout.write("STOPPED:" + JSON.stringify({ ok: stopped.kind === "OK" }) + "\\n");
process.exit(stopped.kind === "OK" ? 0 : 3);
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
    const mainMod = await loadModule<{ readonly DEFINITIONS: never }>(pathToFileURL(mainPath).href);
    const created = Horsies.create(definitionsOf(mainMod), { database: { url: dbUrl } });

    assert.equal(created.kind, "OK", `Horsies.create failed: ${JSON.stringify(created)}`);

    if (created.kind !== "OK") {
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
    // SAFETY: an outcome that has a `reason` holds the closed reason shape; one that has none reads as `undefined`.
    const reason = (outcome as { readonly reason?: { readonly retry?: string } }).reason;

    if (reason?.retry !== "LATER" || Date.now() > deadline) {
      return outcome;
    }

    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

type OperatorRun = ReturnType<typeof DurableRunRef.ofId>;

const identity = (mainMod: { readonly DEFINITIONS: never }): never => mainMod.DEFINITIONS;

describe("frozen v10 standard programs against a live worker", () => {
  it("quick_start: send_welcome_email runs on the live worker", { timeout: TEST_TIMEOUT_MS }, async () => {
    const mainPath = path.join(PROGRAMS_ROOT, "quick_start/main.ts");

    const tasksMod = await loadModule<{
      readonly sendWelcomeEmail: TaskDefinition<
        { readonly userName: string; readonly emailAddress: string },
        { readonly messageId: string },
        never
      >;
    }>(path.join(PROGRAMS_ROOT, "quick_start/tasks.ts"));

    await withLiveProgram("v10_live_quick", mainPath, identity, async (client) => {
      const sent = await whileLater(() => client.send(tasksMod.sendWelcomeEmail, { userName: "bob", emailAddress: "bob@example.com" }));

      assert.equal(sent.kind, "SENT", `expected SENT, got ${JSON.stringify(sent)}`);

      const waited = await client.wait(sent.run, { maxWait: WAIT });

      assert.equal(waited.kind, "COMPLETED", `expected COMPLETED: ${JSON.stringify(waited)}`);
      assert.equal(waited.value.messageId, "msg-bob");
    });
  });

  it("keyed_send: a keyed send runs once on the live worker; the same key again names the same run", { timeout: TEST_TIMEOUT_MS }, async () => {
    const mainPath = path.join(PROGRAMS_ROOT, "keyed_send/main.ts");

    const tasksMod = await loadModule<{
      readonly generateReport: TaskDefinition<
        { readonly reportId: string; readonly format: "PDF" | "CSV" },
        { readonly downloadUrl: string },
        { readonly kind: "SOURCE_UNAVAILABLE"; readonly code: string }
      >;
    }>(path.join(PROGRAMS_ROOT, "keyed_send/tasks.ts"));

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

  it("graph_fanout: a graph run of two good files and one corrupt file completes on the live worker", { timeout: TEST_TIMEOUT_MS }, async () => {
    const mainPath = path.join(PROGRAMS_ROOT, "graph_fanout/main.ts");

    const workflowMod = await loadModule<{
      readonly processBatch: GraphDefinition<{ readonly fileNames: readonly string[] }, unknown>;
    }>(path.join(PROGRAMS_ROOT, "graph_fanout/workflow.ts"));

    await withLiveProgram("v10_live_graph", mainPath, identity, async (client) => {
      const started = await whileLater(() => client.start(workflowMod.processBatch, { fileNames: ["a.txt", "corrupt.bin", "c.txt"] }));

      assert.equal(started.kind, "STARTED", `expected STARTED, got ${JSON.stringify(started)}`);

      const waited = await client.wait(started.run, { maxWait: WAIT });

      assert.equal(waited.kind, "COMPLETED", `expected COMPLETED: ${JSON.stringify(waited)}`);
      assert.deepEqual(waited.value, { goodFiles: 2, corruptFiles: 1, unfinishedFiles: 0, totalBytes: 1000 });
    });
  });

  it("durable_order: the live worker takes the order to the payment wait, takes the signal and replies (ported waitFirst form)", { timeout: TEST_TIMEOUT_MS }, async () => {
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

      const workflowMod = await loadModule<{
        readonly processOrder: DurableFunctionDefinition<
          {
            readonly orderId: string;
            readonly customerId: string;
            readonly items: readonly { readonly sku: string; readonly quantity: number }[];
            readonly totalCents: number;
            readonly shippingAddress: string;
          },
          unknown,
          never
        >;
      }>(path.join(dir, "workflow.ts"));

      const sharedMod = await loadModule<{
        readonly paymentConfirmed: SignalDefinition<
          "payment_confirmed",
          { readonly paymentId: string },
          { readonly orderId: string; readonly recordedAt: Date }
        >;
      }>(path.join(dir, "shared.ts"));

      await withLiveProgram("v10_live_order", path.join(dir, "main.ts"), identity, async (client) => {
        const started = await whileLater(() =>
          client.start(workflowMod.processOrder, {
            orderId: "ord-live",
            customerId: "cus-1",
            items: [{ sku: "SKU-1", quantity: 1 }],
            totalCents: 1_000,
            shippingAddress: "1 Main St",
          }),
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

  it("attempt.app: a task body on the live worker sends a run through the attempt's own wire", { timeout: TEST_TIMEOUT_MS }, async () => {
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
  if (created.kind !== "OK") {
    throw new Error(JSON.stringify(created.error));
  }
  return created.value;
}
`,
      );

      const programMod = await loadModule<{
        readonly inner: TaskDefinition<{ readonly n: number }, { readonly doubled: number }, never>;
        readonly outer: TaskDefinition<{ readonly n: number }, { readonly innerRun: string }, never>;
      }>(path.join(dir, "main.ts"));

      await withLiveProgram("v10_live_attempt_app", path.join(dir, "main.ts"), identity, async (client) => {
        const sent = await whileLater(() => client.send(programMod.outer, { n: 21 }));

        assert.equal(sent.kind, "SENT", `expected SENT, got ${JSON.stringify(sent)}`);

        const waited = await client.wait(sent.run, { maxWait: WAIT });

        assert.equal(waited.kind, "COMPLETED", `expected COMPLETED: ${JSON.stringify(waited)}`);

        const innerId = TaskRunId.parse(waited.value.innerRun);

        assert.equal(innerId.kind, "OK");

        if (innerId.kind !== "OK") {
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

  it("acme-billing: invoice_lifecycle takes a finance approval with a reply and cancels in its charge-notice sleep", { timeout: TEST_TIMEOUT_MS }, async () => {
    const sharedMod = await loadModule<{
      readonly FinanceApproval: SignalDefinition<
        "finance_approval",
        { readonly approved: boolean; readonly reviewer: string; readonly note: string },
        { readonly accepted: boolean; readonly recordedBy: string }
      >;
    }>(path.join(PROGRAMS_ROOT, "acme-billing/src/shared.ts"));

    const workflowMod = await loadModule<{
      readonly invoiceLifecycle: DurableFunctionDefinition<
        {
          readonly invoiceId: string;
          readonly tenantId: string;
          readonly customerId: string;
          readonly customerEmail: string;
          readonly amountCents: number;
        },
        { readonly invoiceId: string; readonly chargeId: string },
        never
      >;
    }>(path.join(PROGRAMS_ROOT, "acme-billing/src/workflows/invoice-lifecycle.ts"));

    await withLiveProgram(
      "v10_live_acme_invoice",
      path.join(PROGRAMS_ROOT, "acme-billing/src/app.ts"),
      identity,
      async (client) => {
        const started = await whileLater(() =>
          client.start(workflowMod.invoiceLifecycle, {
            invoiceId: "live-inv-500",
            tenantId: "acme",
            customerId: "cus_live",
            customerEmail: "buyer@acme.test",
            amountCents: 150_000,
          }),
        );

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        const signaled = await client.signal(
          started.run,
          sharedMod.FinanceApproval,
          { approved: true, reviewer: "carol", note: "live ok" },
          { matchKey: "live-inv-500" },
        );

        assert.equal(signaled.kind, "SIGNALED", JSON.stringify(signaled));

        if (signaled.kind !== "SIGNALED") {
          return;
        }

        const reply = await client.waitReply(signaled.sent, { maxWait: WAIT });

        assert.equal(reply.kind, "REPLIED", JSON.stringify(reply));
        assert.equal(reply.kind === "REPLIED" && reply.value.accepted, true, JSON.stringify(reply));

        const still = await client.wait(started.run, { maxWait: Duration.seconds(3) });

        assert.equal(still.kind, "STILL_OPEN", JSON.stringify(still));

        const cancelled = await client.cancel(started.run, {
          runningSteps: "STOP_RUNNING_STEPS",
          reason: "end live charge-notice sleep",
        });

        assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
      },
    );
  });

  it("acme-billing: nightly_reconcile verifies every account and summarizes on a live worker", { timeout: TEST_TIMEOUT_MS }, async () => {
    const workflowMod = await loadModule<{
      readonly nightlyReconcile: GraphDefinition<
        { readonly tenantId: string; readonly accountIds: readonly string[] },
        {
          readonly tenantId: string;
          readonly checked: number;
          readonly failed: number;
          readonly totalDiscrepancyCents: number;
        }
      >;
    }>(path.join(PROGRAMS_ROOT, "acme-billing/src/workflows/nightly-reconcile.ts"));

    await withLiveProgram(
      "v10_live_acme_reconcile",
      path.join(PROGRAMS_ROOT, "acme-billing/src/app.ts"),
      identity,
      async (client) => {
        const started = await whileLater(() =>
          client.start(workflowMod.nightlyReconcile, {
            tenantId: "acme",
            accountIds: ["acc-1", "acc-diff", "acc-3"],
          }),
        );

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        const waited = await client.wait(started.run, { maxWait: WAIT });

        assert.equal(waited.kind, "COMPLETED", JSON.stringify(waited));
        assert.deepEqual(waited.kind === "COMPLETED" ? waited.value : undefined, {
          tenantId: "acme",
          checked: 3,
          failed: 0,
          totalDiscrepancyCents: 250,
        });
      },
    );
  });

  it("operator_repair: the program's unblockRun and moveRunToVersion repair quarantined runs of a live worker", { timeout: TEST_TIMEOUT_MS }, async () => {
    const root = mkdtempSync(path.join(os.tmpdir(), "horsies-v10-live-repair-"));
    const dir = path.join(root, "programs", "repairable");
    const flag = path.join(root, "v1-fails");

    try {
      mkdirSync(dir, { recursive: true });
      writeFileSync(flag, "x");
      writeFileSync(
        path.join(dir, "main.ts"),
        `import { existsSync } from "node:fs";
import { Definitions, defineDurableFunction, Duration, Horsies, h, implement, ok, Queue, Retention } from "horsies";

const queue = Queue("repair_workflows", { priority: 1 });
const input = h.object({ tag: h.string() });
const output = h.object({ handledBy: h.string() });
const declare = (version: number) =>
  defineDurableFunction({ name: "repairable_workflow", version, input, output, execution: "SHARED_ASYNC", deadline: Duration.hours(1), queue, retention: Retention.days(7) });
export const repairableV1 = declare(1);
export const repairableV2 = declare(2);
export const DEFINITIONS = Definitions({
  workflows: [
    implement(repairableV1, async (_ctx, value) => {
      if (existsSync(${JSON.stringify(flag)})) {
        throw new Error("simulated v1 defect for " + value.tag);
      }
      return ok({ handledBy: "v1:" + value.tag });
    }),
    implement(repairableV2, async (_ctx, value) => ok({ handledBy: "v2:" + value.tag })),
  ],
});
export function buildApp() {
  const created = Horsies.create(DEFINITIONS, {
    database: { url: process.env.DATABASE_URL ?? "" },
    worker: { name: "repair-worker", sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) }, workflows: { wakeUpCrashLimit: 3 } },
  });
  if (created.kind !== "OK") {
    throw new Error(JSON.stringify(created.error));
  }
  return created.value;
}
`,
      );

      const mod = await loadModule<{
        readonly repairableV1: DurableFunctionDefinition<{ readonly tag: string }, { readonly handledBy: string }, never>;
      }>(path.join(dir, "main.ts"));

      const repairMod = await loadModule<{
        readonly unblockRun: (app: Horsies, ref: OperatorRun, quarantine: QuarantineId, reason: string) => Promise<string>;
        readonly moveRunToVersion: (app: Horsies, ref: OperatorRun, version: number, reason: string) => Promise<string>;
      }>(path.join(PROGRAMS_ROOT, "operator_repair/repair.ts"));

      const domainMod = await loadModule<{
        readonly TARGET_WORKFLOW_VERSION: number;
        readonly UNBLOCK_OPERATOR_REASON: string;
        readonly MOVE_VERSION_OPERATOR_REASON: string;
      }>(path.join(PROGRAMS_ROOT, "operator_repair/domain.ts"));

      await withLiveProgram("v10_live_repair", path.join(dir, "main.ts"), identity, async (client) => {
        const unblockStarted = await whileLater(() => client.start(mod.repairableV1, { tag: "unblock-case" }));
        const moveStarted = await whileLater(() => client.start(mod.repairableV1, { tag: "move-case" }));

        assert.equal(unblockStarted.kind, "STARTED", JSON.stringify(unblockStarted));
        assert.equal(moveStarted.kind, "STARTED", JSON.stringify(moveStarted));

        const deadline = Date.now() + 30_000;
        let summaries: readonly RunSummary[] = [];

        while (Date.now() < deadline) {
          const dbTime = await client.ops.databaseTime();

          assert.equal(dbTime.kind, "FOUND");

          const page = await client.ops.listRuns(RunFilter.quarantined({ workflow: "repairable_workflow", before: dbTime.value }), {
            pageSize: 20,
          });

          if (page.kind === "FOUND" && page.value.items.length >= 2) {
            summaries = page.value.items;
            break;
          }

          await new Promise((resolve) => setTimeout(resolve, 300));
        }

        const unblockSummary = summaries.find((item) => item.run.toText() === unblockStarted.run.id.toText());
        const moveSummary = summaries.find((item) => item.run.toText() === moveStarted.run.id.toText());

        assert.ok(quarantineOf(unblockSummary) !== undefined && quarantineOf(moveSummary) !== undefined, "both runs are quarantined");

        rmSync(flag);

        const unblockMsg = await repairMod.unblockRun(
          client,
          DurableRunRef.ofId(unblockStarted.run.id),
          requireQuarantine(unblockSummary).id,
          domainMod.UNBLOCK_OPERATOR_REASON,
        );

        assert.match(unblockMsg, /^unblocked at /);

        const moveRef = DurableRunRef.ofId(moveStarted.run.id);
        const moveMsg = await repairMod.moveRunToVersion(client, moveRef, domainMod.TARGET_WORKFLOW_VERSION, domainMod.MOVE_VERSION_OPERATOR_REASON);

        assert.equal(moveMsg, `moved to version ${domainMod.TARGET_WORKFLOW_VERSION}`);
        assert.match(
          await repairMod.unblockRun(client, moveRef, requireQuarantine(moveSummary).id, domainMod.UNBLOCK_OPERATOR_REASON),
          /^unblocked at /,
        );

        const unblocked = await client.wait(unblockStarted.run, { maxWait: WAIT });
        const moved = await client.wait(moveStarted.run, { maxWait: WAIT });

        assert.equal(unblocked.kind === "COMPLETED" ? unblocked.value.handledBy : unblocked.kind, "v1:unblock-case");
        assert.equal(moved.kind === "COMPLETED" ? moved.value.handledBy : moved.kind, "v2:move-case");
      });
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
