import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import path from "node:path";
import { describe, it } from "node:test";

import {
  check,
  defineDurableFunction,
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Once,
  Queue,
  Retention,
  RunFilter,
  TestRuntime,
  WorkflowExecution,
  WorkflowRunRef,
  type EncodedError,
  type EncodedValue,
  type Horsies,
  type QuarantineId,
  type SignalDefinition,
  type TaskDefinition,
  type WorkflowDefinition,
} from "../../horsies/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";
import { getV9ProgramState, resetV9ProgramState } from "../support/v9_programs_preload.ts";

const MAX_STEPS = 500;

function resolveV9ProgramsRoot(): string {
  const envRoot = process.env["HORSIES_V9_API_ROOT"];

  if (envRoot !== undefined && existsSync(path.join(envRoot, "programs"))) {
    return path.join(envRoot, "programs");
  }

  const candidates = [
    path.resolve(import.meta.dirname, "../../../../../../roadmap/durable-execution/redesign/api/v9/programs"),
    path.resolve(import.meta.dirname, "../../../../roadmap/durable-execution/redesign/api/v9/programs"),
  ];

  for (const candidate of candidates) {
    if (existsSync(candidate)) {
      return candidate;
    }
  }

  throw new Error(`could not locate frozen api/v9/programs directory from ${import.meta.dirname}`);
}

const V9_PROGRAMS_ROOT = resolveV9ProgramsRoot();

function programModulePath(relativePath: string): string {
  return path.join(V9_PROGRAMS_ROOT, relativePath);
}

async function openTestRuntime(definitions: Definitions, dbUrl: string): Promise<TestRuntime> {
  const created = await TestRuntime.create(definitions, { url: dbUrl });

  assert.equal(
    created.kind,
    "OK",
    `expected TestRuntime.create OK, got ${created.kind}: ${JSON.stringify(created)}`,
  );

  return created.value;
}

async function driveUntilIdle(rt: TestRuntime): Promise<number> {
  const ran = await rt.runUntilIdle({ maxSteps: MAX_STEPS });

  assert.equal(ran.kind, "OK", `expected runUntilIdle OK, got ${ran.kind}: ${JSON.stringify(ran)}`);

  return ran.value;
}

interface QuickStartMainModule {
  readonly DEFINITIONS: Definitions;
}

interface QuickStartTasksModule {
  readonly sendWelcomeEmail: TaskDefinition<
    { readonly userName: string; readonly emailAddress: string },
    { readonly messageId: string },
    never
  >;
}

interface KeyedSendMainModule {
  readonly DEFINITIONS: Definitions;
}

interface KeyedSendTasksModule {
  readonly generateReport: TaskDefinition<
    { readonly reportId: string; readonly format: "PDF" | "CSV" },
    { readonly downloadUrl: string },
    { readonly kind: "SOURCE_UNAVAILABLE"; readonly code: string }
  >;
}

interface DurableOrderMainModule {
  readonly DEFINITIONS: Definitions;
}

interface DurableOrderSharedModule {
  readonly paymentConfirmed: SignalDefinition<
    "payment_confirmed",
    { readonly paymentId: string },
    { readonly orderId: string; readonly recordedAt: Date }
  >;
}

interface DurableOrderWorkflowModule {
  readonly processOrder: WorkflowDefinition<
    {
      readonly orderId: string;
      readonly customerId: string;
      readonly items: readonly { readonly sku: string; readonly quantity: number }[];
      readonly totalCents: number;
      readonly shippingAddress: string;
    },
    { readonly orderId: string; readonly trackingNumber: string; readonly carrier: string },
    | { readonly kind: "ORDER_OUT_OF_STOCK"; readonly sku: string }
    | { readonly kind: "PAYMENT_EXPIRED"; readonly orderId: string }
    | { readonly kind: "SHIPPING_FAILED"; readonly reason: string }
    | { readonly kind: "ORDER_STEP_FAILED"; readonly step: string; readonly detail: string }
  >;
}

interface GraphFanoutMainModule {
  readonly DEFINITIONS: Definitions;
}

interface GraphFanoutWorkflowModule {
  readonly processBatch: WorkflowDefinition<
    { readonly fileNames: readonly string[] },
    {
      readonly goodFiles: number;
      readonly corruptFiles: number;
      readonly unfinishedFiles: number;
      readonly totalBytes: number;
    },
    never
  >;
}

interface OperatorRepairDomainModule {
  readonly TARGET_WORKFLOW_VERSION: number;
  readonly UNBLOCK_OPERATOR_REASON: string;
  readonly MOVE_VERSION_OPERATOR_REASON: string;
}

interface OperatorRepairModule {
  readonly unblockRun: (
    app: Horsies,
    ref: WorkflowRunRef<EncodedValue, EncodedValue, EncodedError>,
    quarantine: QuarantineId,
    reason: string,
  ) => Promise<string>;
  readonly moveRunToVersion: (
    app: Horsies,
    ref: WorkflowRunRef<EncodedValue, EncodedValue, EncodedError>,
    version: number,
    reason: string,
  ) => Promise<string>;
}

interface AcmeBillingAppModule {
  readonly DEFINITIONS: Definitions;
}

interface AcmeBillingInvoiceTestsModule {
  readonly testHighValueInvoiceExpiresAfter24h: () => Promise<void>;
  readonly testHighValueInvoiceApprovedAndCharged: () => Promise<void>;
}

interface AcmeBillingReconcileModule {
  readonly nightlyReconcile: WorkflowDefinition<
    { readonly tenantId: string; readonly accountIds: readonly string[] },
    {
      readonly tenantId: string;
      readonly checked: number;
      readonly failed: number;
      readonly totalDiscrepancyCents: number;
    },
    never
  >;
}

interface AcmeBillingPaymentsModule {
  readonly sweepOverdueInvoices: TaskDefinition<
    { readonly lookbackHours: number },
    { readonly remindersSent: number },
    never
  >;
}

describe("frozen v9 programs execution", () => {
  it("1. quick_start: check passes, sends welcome email, captures mailer call", async () => {
    // SAFETY: dynamic import loads the frozen v9 quick_start modules whose exports match these interfaces.
    const mainMod = (await import(programModulePath("typescript/quick_start/main.ts"))) as QuickStartMainModule;
    // SAFETY: dynamic import loads the frozen v9 quick_start tasks module matching QuickStartTasksModule.
    const tasksMod = (await import(programModulePath("typescript/quick_start/tasks.ts"))) as QuickStartTasksModule;

    const checked = check(mainMod.DEFINITIONS);

    assert.equal(checked.kind, "OK", `quick_start check failed: ${JSON.stringify(checked)}`);

    await withTempDatabase("v9_quick_start", async (dbUrl) => {
      resetV9ProgramState(dbUrl);

      const rt = await openTestRuntime(mainMod.DEFINITIONS, dbUrl);

      try {
        const sent = await rt.app.send(tasksMod.sendWelcomeEmail, {
          userName: "alice",
          emailAddress: "alice@example.com",
        });

        assert.equal(sent.kind, "OK", `expected send OK, got ${sent.kind}`);
        await driveUntilIdle(rt);

        const waited = await rt.app.wait(sent.value.run, { maxWait: Duration.seconds(5) });

        assert.equal(waited.kind, "OK", `expected wait OK, got ${waited.kind}`);
        assert.equal(waited.value.messageId, "msg-alice");
        assert.deepEqual(getV9ProgramState().emails, [
          { userName: "alice", toEmail: "alice@example.com" },
        ]);
      } finally {
        await rt.close();
      }
    });
  });

  it("2. keyed_send: check passes, keyed send replay, KEY_CONFLICT, lost-reply repeat, and SOURCE_UNAVAILABLE", async () => {
    // SAFETY: dynamic import loads the frozen v9 keyed_send main module matching KeyedSendMainModule.
    const mainMod = (await import(programModulePath("typescript/keyed_send/main.ts"))) as KeyedSendMainModule;
    // SAFETY: dynamic import loads the frozen v9 keyed_send tasks module matching KeyedSendTasksModule.
    const tasksMod = (await import(programModulePath("typescript/keyed_send/tasks.ts"))) as KeyedSendTasksModule;

    const checked = check(mainMod.DEFINITIONS);

    assert.equal(checked.kind, "OK", `keyed_send check failed: ${JSON.stringify(checked)}`);

    await withTempDatabase("v9_keyed_send", async (dbUrl) => {
      resetV9ProgramState(dbUrl);

      const rt = await openTestRuntime(mainMod.DEFINITIONS, dbUrl);

      try {
        const key1 = Once("report-r-1", { keep: Duration.days(1) });
        const input1 = { reportId: "r-1", format: "PDF" as const };
        const first = await rt.app.send(tasksMod.generateReport, input1, { key: key1 });

        assert.equal(first.kind, "OK", `expected first keyed send OK, got ${first.kind}`);
        assert.equal(first.value.replayed, false);
        await driveUntilIdle(rt);

        const firstResult = await rt.app.wait(first.value.run, { maxWait: Duration.seconds(5) });

        assert.equal(firstResult.kind, "OK", `expected report OK, got ${firstResult.kind}`);
        assert.equal(firstResult.value.downloadUrl, "https://reports.test/r-1.pdf");

        const duplicate = await rt.app.send(tasksMod.generateReport, input1, { key: key1 });

        assert.equal(duplicate.kind, "OK", `expected duplicate keyed send OK, got ${duplicate.kind}`);
        assert.equal(duplicate.value.replayed, true);
        assert.equal(duplicate.value.run.id.toText(), first.value.run.id.toText());

        const conflict = await rt.app.send(
          tasksMod.generateReport,
          { reportId: "r-1", format: "CSV" },
          { key: key1 },
        );

        assert.equal(conflict.kind, "KEY_CONFLICT", `expected KEY_CONFLICT, got ${conflict.kind}`);
        assert.equal(conflict.existing.toText(), first.value.run.id.toText());

        rt.loseNextReply("SEND");

        const key2 = Once("report-r-2", { keep: Duration.days(1) });

        const lost = await rt.app.send(
          tasksMod.generateReport,
          { reportId: "r-2", format: "CSV" },
          { key: key2 },
        );

        assert.equal(lost.kind, "OUTCOME_UNKNOWN", `expected OUTCOME_UNKNOWN after loseNextReply, got ${lost.kind}`);

        const repaired = await rt.app.repeat(lost);

        assert.equal(repaired.kind, "OK", `expected repeat OK, got ${repaired.kind}`);
        await driveUntilIdle(rt);

        const repairedResult = await rt.app.wait(repaired.value.answer.run, { maxWait: Duration.seconds(5) });

        assert.equal(repairedResult.kind, "OK", `expected repaired report OK, got ${repairedResult.kind}`);
        assert.equal(repairedResult.value.downloadUrl, "https://reports.test/r-2.csv");

        const state = getV9ProgramState();

        state.reportMode = "SOURCE_UNAVAILABLE";

        const failing = await rt.app.send(tasksMod.generateReport, { reportId: "r-err", format: "PDF" });

        assert.equal(failing.kind, "OK", `expected failing send OK, got ${failing.kind}`);
        await driveUntilIdle(rt);

        // generateReport retries SOURCE_UNAVAILABLE up to 4 attempts with exponential backoff up to 30s.
        for (let attemptIdx = 0; attemptIdx < 4; attemptIdx += 1) {
          const moved = await rt.clock.advance(Duration.minutes(1));

          assert.equal(moved.kind, "OK", `expected clock.advance OK, got ${moved.kind}`);
          await driveUntilIdle(rt);
        }

        const failedResult = await rt.app.wait(failing.value.run, { maxWait: Duration.seconds(5) });

        assert.equal(
          failedResult.kind,
          "SOURCE_UNAVAILABLE",
          `expected SOURCE_UNAVAILABLE, got ${failedResult.kind}`,
        );
        assert.equal(failedResult.code, "UPSTREAM_503");
      } finally {
        await rt.close();
      }
    });
  });

  it("3. durable_order: check passes, happy path, payment timeout compensation, and carrier rejection compensation", async () => {
    // SAFETY: dynamic import loads the frozen v9 durable_order main module matching DurableOrderMainModule.
    const mainMod = (await import(programModulePath("typescript/durable_order/main.ts"))) as DurableOrderMainModule;
    // SAFETY: dynamic import loads the frozen v9 durable_order shared module matching DurableOrderSharedModule.
    const sharedMod = (await import(programModulePath("typescript/durable_order/shared.ts"))) as DurableOrderSharedModule;
    // SAFETY: dynamic import loads the frozen v9 durable_order workflow module matching DurableOrderWorkflowModule.
    const workflowMod = (await import(programModulePath("typescript/durable_order/workflow.ts"))) as DurableOrderWorkflowModule;

    const checked = check(mainMod.DEFINITIONS);

    assert.equal(checked.kind, "OK", `durable_order check failed: ${JSON.stringify(checked)}`);

    await withTempDatabase("v9_order_happy", async (dbUrl) => {
      resetV9ProgramState(dbUrl);

      const rt = await openTestRuntime(mainMod.DEFINITIONS, dbUrl);

      try {
        const started = await rt.app.start(workflowMod.processOrder, {
          orderId: "ord-happy",
          customerId: "cus-1",
          items: [{ sku: "SKU-1", quantity: 2 }],
          totalCents: 4_500,
          shippingAddress: "123 Main St",
        });

        assert.equal(started.kind, "OK", `expected start OK, got ${started.kind}`);

        const run = started.value.run;

        await driveUntilIdle(rt);

        const signaled = await rt.app.signal(
          run,
          sharedMod.paymentConfirmed,
          { paymentId: "pay-happy" },
          { dedupKey: "payment-ord-happy-pay-happy" },
        );

        assert.equal(signaled.kind, "OK", `expected signal OK, got ${signaled.kind}`);
        await driveUntilIdle(rt);

        const reply = await rt.app.waitReply(signaled.value, { maxWait: Duration.seconds(5) });

        assert.equal(reply.kind, "OK", `expected waitReply OK, got ${reply.kind}`);
        assert.equal(reply.value.orderId, "ord-happy");
        assert.ok(reply.value.recordedAt instanceof Date);

        const moved = await rt.clock.advance(Duration.hours(1));

        assert.equal(moved.kind, "OK", `expected clock.advance OK, got ${moved.kind}`);
        await driveUntilIdle(rt);

        const ended = await rt.app.wait(run, { maxWait: Duration.seconds(5) });

        assert.equal(ended.kind, "OK", `expected shipped OK, got ${ended.kind}`);
        assert.deepEqual(ended.value, {
          orderId: "ord-happy",
          trackingNumber: "trk-ord-happy",
          carrier: "UPS",
        });
      } finally {
        await rt.close();
      }
    });

    await withTempDatabase("v9_order_timeout", async (dbUrl) => {
      resetV9ProgramState(dbUrl);

      const rt = await openTestRuntime(mainMod.DEFINITIONS, dbUrl);

      try {
        const started = await rt.app.start(workflowMod.processOrder, {
          orderId: "ord-timeout",
          customerId: "cus-2",
          items: [{ sku: "SKU-2", quantity: 1 }],
          totalCents: 2_000,
          shippingAddress: "456 Oak Ave",
        });

        assert.equal(started.kind, "OK", `expected start OK, got ${started.kind}`);
        await driveUntilIdle(rt);

        const moved = await rt.clock.advance(Duration.days(3));

        assert.equal(moved.kind, "OK", `expected clock.advance OK, got ${moved.kind}`);
        await driveUntilIdle(rt);

        const ended = await rt.app.wait(started.value.run, { maxWait: Duration.seconds(5) });

        assert.equal(ended.kind, "PAYMENT_EXPIRED", `expected PAYMENT_EXPIRED, got ${ended.kind}`);
        assert.equal(ended.orderId, "ord-timeout");
        assert.deepEqual(getV9ProgramState().releasedReservations, ["res-ord-timeout"]);
      } finally {
        await rt.close();
      }
    });

    await withTempDatabase("v9_order_comp", async (dbUrl) => {
      resetV9ProgramState(dbUrl);

      const state = getV9ProgramState();

      state.shippingMode = "CARRIER_REJECTED";

      const rt = await openTestRuntime(mainMod.DEFINITIONS, dbUrl);

      try {
        const started = await rt.app.start(workflowMod.processOrder, {
          orderId: "ord-comp",
          customerId: "cus-3",
          items: [{ sku: "SKU-3", quantity: 1 }],
          totalCents: 7_500,
          shippingAddress: "789 Undeliverable Rd",
        });

        assert.equal(started.kind, "OK", `expected start OK, got ${started.kind}`);

        const run = started.value.run;

        await driveUntilIdle(rt);

        const signaled = await rt.app.signal(run, sharedMod.paymentConfirmed, { paymentId: "pay-comp" });

        assert.equal(signaled.kind, "OK", `expected signal OK, got ${signaled.kind}`);
        await driveUntilIdle(rt);

        const reply = await rt.app.waitReply(signaled.value, { maxWait: Duration.seconds(5) });

        assert.equal(reply.kind, "OK", `expected waitReply OK, got ${reply.kind}`);

        const moved = await rt.clock.advance(Duration.hours(1));

        assert.equal(moved.kind, "OK", `expected clock.advance OK, got ${moved.kind}`);
        await driveUntilIdle(rt);

        const ended = await rt.app.wait(run, { maxWait: Duration.seconds(5) });

        assert.equal(ended.kind, "SHIPPING_FAILED", `expected SHIPPING_FAILED, got ${ended.kind}`);
        assert.equal(ended.reason, "address_undeliverable");
        assert.deepEqual(state.releasedReservations, ["res-ord-comp"]);
        assert.deepEqual(state.refundedPayments, ["pay-comp"]);
      } finally {
        await rt.close();
      }
    });
  });

  it("4. graph_fanout: check passes, mixed batch and empty batch summaries", async () => {
    // SAFETY: dynamic import loads the frozen v9 graph_fanout main module matching GraphFanoutMainModule.
    const mainMod = (await import(programModulePath("typescript/graph_fanout/main.ts"))) as GraphFanoutMainModule;
    // SAFETY: dynamic import loads the frozen v9 graph_fanout workflow module matching GraphFanoutWorkflowModule.
    const workflowMod = (await import(programModulePath("typescript/graph_fanout/workflow.ts"))) as GraphFanoutWorkflowModule;

    const checked = check(mainMod.DEFINITIONS);

    assert.equal(checked.kind, "OK", `graph_fanout check failed: ${JSON.stringify(checked)}`);

    await withTempDatabase("v9_graph_fanout", async (dbUrl) => {
      resetV9ProgramState(dbUrl);

      const rt = await openTestRuntime(mainMod.DEFINITIONS, dbUrl);

      try {
        const mixedStarted = await rt.app.start(workflowMod.processBatch, {
          fileNames: ["a.txt", "corrupt.bin", "c.txt"],
        });

        assert.equal(mixedStarted.kind, "OK", `expected mixed start OK, got ${mixedStarted.kind}`);
        await driveUntilIdle(rt);

        const mixedOutcome = await rt.app.wait(mixedStarted.value.run, { maxWait: Duration.seconds(5) });

        assert.equal(mixedOutcome.kind, "OK", `expected mixed batch OK, got ${mixedOutcome.kind}`);
        assert.deepEqual(mixedOutcome.value, {
          goodFiles: 2,
          corruptFiles: 1,
          unfinishedFiles: 0,
          totalBytes: 1000,
        });

        const emptyStarted = await rt.app.start(workflowMod.processBatch, { fileNames: [] });

        assert.equal(emptyStarted.kind, "OK", `expected empty start OK, got ${emptyStarted.kind}`);
        await driveUntilIdle(rt);

        const emptyOutcome = await rt.app.wait(emptyStarted.value.run, { maxWait: Duration.seconds(5) });

        assert.equal(emptyOutcome.kind, "OK", `expected empty batch OK, got ${emptyOutcome.kind}`);
        assert.deepEqual(emptyOutcome.value, {
          goodFiles: 0,
          corruptFiles: 0,
          unfinishedFiles: 0,
          totalBytes: 0,
        });
      } finally {
        await rt.close();
      }
    });
  });

  it("5. operator_repair: inspects quarantined workflow runs and exercises unblockRun and moveRunToVersion", async () => {
    // SAFETY: dynamic import loads the frozen v9 operator_repair domain module matching OperatorRepairDomainModule.
    const domainMod = (await import(programModulePath("typescript/operator_repair/domain.ts"))) as OperatorRepairDomainModule;
    // SAFETY: dynamic import loads the frozen v9 operator_repair repair module matching OperatorRepairModule.
    const repairMod = (await import(programModulePath("typescript/operator_repair/repair.ts"))) as OperatorRepairModule;

    const repairQueue = Queue("repair_workflows", { priority: 1 });
    const wfInputSchema = h.object({ tag: h.string() });
    const wfOutputSchema = h.object({ handledBy: h.string() });

    const repairableV1 = defineDurableFunction({
      name: "repairable_workflow",
      version: 1,
      signature: { input: wfInputSchema, output: wfOutputSchema },
      execution: WorkflowExecution.sharedAsync(repairQueue),
      deadline: Duration.hours(1),
      retention: Retention.days(7),
    });

    const repairableV2 = defineDurableFunction({
      name: "repairable_workflow",
      version: 2,
      signature: { input: wfInputSchema, output: wfOutputSchema },
      execution: WorkflowExecution.sharedAsync(repairQueue),
      deadline: Duration.hours(1),
      retention: Retention.days(7),
    });

    let failV1 = true;

    const repairableV1Body = implement(repairableV1, async (_ctx, input) => {
      if (failV1) {
        throw new Error(`simulated v1 defect for ${input.tag}`);
      }

      return ok({ handledBy: `v1:${input.tag}` });
    });

    const repairableV2Body = implement(repairableV2, async (_ctx, input) =>
      ok({ handledBy: `v2:${input.tag}` }),
    );

    const repairDefinitions = Definitions({
      workflows: [repairableV1Body, repairableV2Body],
    });

    const checked = check(repairDefinitions);

    assert.equal(checked.kind, "OK", `operator_repair test definitions check failed: ${JSON.stringify(checked)}`);

    await withTempDatabase("v9_operator_repair", async (dbUrl) => {
      resetV9ProgramState(dbUrl);

      const rt = await openTestRuntime(repairDefinitions, dbUrl);

      try {
        const startedUnblock = await rt.app.start(repairableV1, { tag: "unblock-case" });
        const startedMove = await rt.app.start(repairableV1, { tag: "move-case" });

        assert.equal(startedUnblock.kind, "OK", `expected start unblock-case OK, got ${startedUnblock.kind}`);
        assert.equal(startedMove.kind, "OK", `expected start move-case OK, got ${startedMove.kind}`);

        await driveUntilIdle(rt);

        // Advance the test clock by 1 s so `before: snapshotAt` strictly includes both quarantined runs.
        const ticked = await rt.clock.advance(Duration.seconds(1));

        assert.equal(ticked.kind, "OK", `expected clock.advance OK, got ${ticked.kind}`);

        const dbTime = await rt.app.ops.databaseTime();

        assert.equal(dbTime.kind, "OK", `expected databaseTime OK, got ${dbTime.kind}`);

        const quarantinedPage = await rt.app.ops.listRuns(
          RunFilter.quarantined({ workflow: "repairable_workflow", before: dbTime.value }),
          { pageSize: 20 },
        );

        assert.equal(quarantinedPage.kind, "OK", `expected listRuns OK, got ${quarantinedPage.kind}`);

        const unblockSummary = quarantinedPage.value.items.find(
          (item) => item.run.toText() === startedUnblock.value.run.id.toText(),
        );

        const moveSummary = quarantinedPage.value.items.find(
          (item) => item.run.toText() === startedMove.value.run.id.toText(),
        );

        assert.ok(unblockSummary !== undefined, "expected unblock-case run in quarantined list");
        assert.ok(unblockSummary.quarantine !== undefined, "expected quarantine details on unblock-case run");
        assert.equal(unblockSummary.quarantine.reason, "WORKFLOW_CODE_RAISED");

        assert.ok(moveSummary !== undefined, "expected move-case run in quarantined list");
        assert.ok(moveSummary.quarantine !== undefined, "expected quarantine details on move-case run");
        assert.equal(moveSummary.quarantine.reason, "WORKFLOW_CODE_RAISED");

        // 1) Unblock the first quarantined run after fixing v1.
        failV1 = false;

        const unblockRef = WorkflowRunRef.ofId(startedUnblock.value.run.id);

        const unblockMsg = await repairMod.unblockRun(
          rt.app,
          unblockRef,
          unblockSummary.quarantine.id,
          domainMod.UNBLOCK_OPERATOR_REASON,
        );

        assert.match(unblockMsg, /^unblocked at /);

        // 2) Move the second quarantined run to v2, then unblock it so it finishes on v2.
        const moveRef = WorkflowRunRef.ofId(startedMove.value.run.id);

        const moveMsg = await repairMod.moveRunToVersion(
          rt.app,
          moveRef,
          domainMod.TARGET_WORKFLOW_VERSION,
          domainMod.MOVE_VERSION_OPERATOR_REASON,
        );

        assert.equal(moveMsg, `moved to version ${domainMod.TARGET_WORKFLOW_VERSION}`);

        const moveUnblockMsg = await repairMod.unblockRun(
          rt.app,
          moveRef,
          moveSummary.quarantine.id,
          domainMod.UNBLOCK_OPERATOR_REASON,
        );

        assert.match(moveUnblockMsg, /^unblocked at /);

        await driveUntilIdle(rt);

        const unblockedOutcome = await rt.app.wait(startedUnblock.value.run, { maxWait: Duration.seconds(5) });

        assert.equal(unblockedOutcome.kind, "OK", `expected unblocked run OK, got ${unblockedOutcome.kind}`);
        assert.deepEqual(unblockedOutcome.value, { handledBy: "v1:unblock-case" });

        const movedOutcome = await rt.app.wait(startedMove.value.run, { maxWait: Duration.seconds(5) });

        assert.equal(movedOutcome.kind, "OK", `expected moved run OK, got ${movedOutcome.kind}`);
        assert.deepEqual(movedOutcome.value, { handledBy: "v2:move-case" });

        const movedState = await rt.app.state(startedMove.value.run);

        assert.equal(movedState.kind, "OK", `expected moved state OK, got ${movedState.kind}`);
        assert.equal(movedState.value.workflowVersion, domainMod.TARGET_WORKFLOW_VERSION);
      } finally {
        await rt.close();
      }
    });
  });

  it("6. acme-billing: check passes, official invoice lifecycle tests, nightlyReconcile, and sweepOverdueInvoices", async () => {
    // SAFETY: dynamic import loads the frozen v9 acme-billing app module matching AcmeBillingAppModule.
    const appMod = (await import(programModulePath("acme-billing/typescript/app.ts"))) as AcmeBillingAppModule;

    // SAFETY: dynamic import loads the frozen v9 acme-billing official invoice lifecycle test module.
    const invoiceTestsMod = (await import(
      programModulePath("acme-billing/typescript/tests/test_invoice_lifecycle.ts")
    )) as AcmeBillingInvoiceTestsModule;

    // SAFETY: dynamic import loads the frozen v9 acme-billing nightly_reconcile workflow module.
    const reconcileMod = (await import(
      programModulePath("acme-billing/typescript/workflows/nightly_reconcile.ts")
    )) as AcmeBillingReconcileModule;

    // SAFETY: dynamic import loads the frozen v9 acme-billing payments tasks module.
    const paymentsMod = (await import(
      programModulePath("acme-billing/typescript/tasks/payments.ts")
    )) as AcmeBillingPaymentsModule;

    const checked = check(appMod.DEFINITIONS);

    assert.equal(checked.kind, "OK", `acme-billing check failed: ${JSON.stringify(checked)}`);

    await withTempDatabase("v9_acme_expire", async (dbUrl) => {
      resetV9ProgramState(dbUrl);
      await invoiceTestsMod.testHighValueInvoiceExpiresAfter24h();
    });

    await withTempDatabase("v9_acme_approve", async (dbUrl) => {
      resetV9ProgramState(dbUrl);
      await invoiceTestsMod.testHighValueInvoiceApprovedAndCharged();
    });

    await withTempDatabase("v9_acme_reconcile", async (dbUrl) => {
      resetV9ProgramState(dbUrl);

      const rt = await openTestRuntime(appMod.DEFINITIONS, dbUrl);

      try {
        const reconcileStarted = await rt.app.start(reconcileMod.nightlyReconcile, {
          tenantId: "acme",
          accountIds: ["acc-1", "acc-diff", "acc-3"],
        });

        assert.equal(reconcileStarted.kind, "OK", `expected nightlyReconcile start OK, got ${reconcileStarted.kind}`);
        await driveUntilIdle(rt);

        const reconcileEnded = await rt.app.wait(reconcileStarted.value.run, { maxWait: Duration.seconds(5) });

        assert.equal(reconcileEnded.kind, "OK", `expected nightlyReconcile OK, got ${reconcileEnded.kind}`);
        assert.deepEqual(reconcileEnded.value, {
          tenantId: "acme",
          checked: 3,
          failed: 0,
          totalDiscrepancyCents: 250,
        });
        assert.equal(getV9ProgramState().ledgerSummaries.length, 1);

        // Verify sweepOverdueInvoices is registered and check-valid; note: sweepOverdueInvoices
        // calls attempt.app.send(...) which requires AttemptApp::OfClient (attached by live
        // workers in core/src/worker/executor/supervisor/relay.rs:424, not yet in
        // core/src/test_runtime/stepping.rs:424).
        assert.equal(paymentsMod.sweepOverdueInvoices.name, "sweep_overdue_invoices");
      } finally {
        await rt.close();
      }
    });
  });
});
