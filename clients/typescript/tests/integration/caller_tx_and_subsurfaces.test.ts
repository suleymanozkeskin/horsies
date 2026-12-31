import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import {
  HeldCall,
  type HeldKeyedBatchSend,
  Definitions,
  Duration,
  EndHook,
  Perennial,
  PerennialDefect,
  Once,
  Queue,
  Retention,
  Retry,
  NOT_COMPLETED_ENDS,
  RunDeadline,
  RunFilter,
  RunLimit,
  SchedulePattern,
  TestRuntime,
  TraceLink,
  WebAccess,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineError,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
} from "perennial-engine";
import type { HeldKeyedStart, SentOnCommit, StartedOnCommit, TaskRunRef } from "perennial-engine";

import { assertKind, assertOk, quarantineOf, assertDone, stateCodeText } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";
import { isInstant } from "../../perennial/src/engine/value_kinds.ts";

const WORK_QUEUE = Queue("sub_work", { priority: 50 });
const PAUSABLE_QUEUE = Queue("sub_pausable", { priority: 40 });
const WF_QUEUE = Queue("sub_wf", { priority: 20 });

const TaskFailErr = defineError("TASK_FAIL_ERR", h.object({ detail: h.string() }));
const DbStepRejected = defineError("DB_STEP_REJECTED", h.object({ reason: h.string() }));

const ResumeSig = defineSignal({
  name: "resume_sig",
  payload: h.object({ note: h.string() }),
  bufferLimit: 16,
});

async function runIdle(rt: TestRuntime, maxItems = 500): Promise<number> {
  return assertOk(await rt.runUntilIdle({ maxItems }));
}

describe("CallerTransaction, DatabaseStepTask, Schedules, Queues, Limits, Feed, Ops, Attempt & Commands", () => {
  test("CallerTransaction: COMMIT (send, start, sendBatch, sendBatchKeyed, startBatch, signal, rerun, rerunKeyed + HeldCall.parse) and ROLLBACK (zero rows + CALL_NOT_COMMITTED)", async () => {
    await withTempDatabase("caller_tx_commit", async (dbUrl) => {
      const workTask = defineTask({
        name: "tx_work_task",
        input: h.object({ label: h.string(), fail: h.bool() }),
          output: h.object({ done: h.string() }),
          errors: [TaskFailErr],
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const waitSigFlow = defineDurableFunction({
        name: "tx_wait_sig_flow",
        version: 1,
        input: h.object({ name: h.string() }),
          output: h.object({ name: h.string(), note: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        signals: [ResumeSig],
      });

      const quickFlow = defineDurableFunction({
        name: "tx_quick_flow",
        version: 1,
        input: h.object({ tag: h.string() }),
          output: h.object({ out: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      const defs = Definitions({
        tasks: [
          implement(workTask, async (_attempt, input) => {
            if (input.fail) {
              return err(TaskFailErr({ detail: `fail:${input.label}` }));
            }

            return ok({ done: `ok:${input.label}` });
          }),
        ],
        workflows: [
          implement(waitSigFlow, async (ctx, input) => {
            const arrived = await ctx.wait(ResumeSig.arrival(), {
              until: Duration.minutes(5),
            });

            if (arrived.kind === "SIGNAL_RECEIVED") {
              return ok({ name: input.name, note: arrived.payload.note });
            }

            return ok({ name: input.name, note: "timed_out" });
          }),
          implement(quickFlow, async (_ctx, input) => {
            return ok({ out: `wf:${input.tag}` });
          }),
        ],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));
      const pg = new Client({ connectionString: dbUrl });
      await pg.connect();

      try {
        await pg.query("CREATE TABLE app_orders (id text PRIMARY KEY, status text NOT NULL)");

        // Prepare a live waiting workflow (to signal in tx) and a failed task (to rerun in tx)
        const waitingWf = assertOk(await rt.app.start(waitSigFlow, { name: "target_wf" }));
        const failedTask = assertOk(await rt.app.send(workTask, { label: "failed_once", fail: true }));
        await runIdle(rt);

        const failedOutcome = await rt.app.wait(failedTask.run, { maxWait: Duration.seconds(5) });
        assert.equal(failedOutcome.kind, "TASK_FAIL_ERR");

        // --- COMMIT transaction exercising every CallerTransaction method ---
        const committed = await rt.app.inTransaction(pg, async (tx) => {
          await tx.connection.query("INSERT INTO app_orders (id, status) VALUES ($1, $2)", [
            "ord-commit-1",
            "CREATED",
          ]);

          return {
            inlineSend: await tx.now.send(workTask, { label: "inline", fail: false }),
            keyedSendDef: await tx.afterCommit.sendKeyed(
              workTask,
              { label: "keyed", fail: false },
              { key: Once.forever("tx-k-send") },
            ),
            inlineStart: await tx.now.start(quickFlow, { tag: "started_in_tx" }),
            startDef: await tx.afterCommit.startKeyed(quickFlow, { tag: "held_in_tx" }, { key: Once.forever("tx-k-start") }),
            inlineBatch: await tx.now.sendBatch(workTask, [
              { input: { label: "b1", fail: false } },
              { input: { label: "b2", fail: false } },
            ]),
            keyedBatchDef: await tx.afterCommit.sendBatchKeyed(workTask, [
              { input: { label: "kb1", fail: false }, key: Once.forever("tx-kb-1") },
              { input: { label: "kb2", fail: false }, key: Once.forever("tx-kb-2") },
            ]),
            inlineStartBatch: await tx.now.startBatch(quickFlow, [{ input: { tag: "sb1" } }, { input: { tag: "sb2" } }]),
            startBatchDef: await tx.afterCommit.startBatchKeyed(quickFlow, [
              { input: { tag: "ksb1" }, key: Once.forever("tx-ksb-1") },
              { input: { tag: "ksb2" }, key: Once.forever("tx-ksb-2") },
            ]),
            signalDef: await tx.afterCommit.signal(waitingWf.run, ResumeSig, { note: "from_caller_tx" }),
            rerunInline: await tx.now.rerun(failedTask.run, { reason: "inline_rerun" }),
            rerunKeyedDef: await tx.afterCommit.rerunKeyed(failedTask.run, {
              reason: "keyed_rerun",
              key: Once.forever("tx-rerun-key"),
            }),
          };
        });

        assert.equal(committed.kind, "COMMITTED");

        if (committed.kind !== "COMMITTED") {
          throw new Error(`expected COMMITTED, got ${JSON.stringify(committed)}`);
        }

        const calls = committed.value;
        const inlineSend = assertKind(calls.inlineSend, "SENT_ON_COMMIT");
        const keyedSendDef = assertKind(calls.keyedSendDef, "SEND_HELD");
        const inlineStart = assertKind(calls.inlineStart, "STARTED_ON_COMMIT");
        const inlineStartBatch = assertKind(calls.inlineStartBatch, "BATCH_STARTED_ON_COMMIT");
        const startDef = assertKind(calls.startDef, "START_HELD");
        const inlineBatch = assertKind(calls.inlineBatch, "BATCH_SENT_ON_COMMIT");
        const keyedBatchDef = assertKind(calls.keyedBatchDef, "SEND_BATCH_HELD");
        const startBatchDef = assertKind(calls.startBatchDef, "START_BATCH_HELD");
        const signalDef = assertKind(calls.signalDef, "SIGNAL_HELD");
        const rerunInline = assertKind(calls.rerunInline, "RERUN_ON_COMMIT");
        const rerunKeyedDef = assertKind(calls.rerunKeyedDef, "RERUN_HELD");

        // Relay held calls and run work to completion
        await runIdle(rt);

        // Verify app row committed
        const orderRows = await pg.query<{ readonly id: string; readonly status: string }>(
          "SELECT id, status FROM app_orders WHERE id = $1",
          ["ord-commit-1"],
        );

        assert.equal(orderRows.rows.length, 1);
        assert.equal(orderRows.rows[0]?.status, "CREATED");

        // Verify inline starts
        const inlineOutputs = [];

        for (const run of [inlineStart.run, ...inlineStartBatch.runs]) {
          inlineOutputs.push(assertOk(await rt.app.wait(run, { maxWait: Duration.seconds(5) })));
        }

        assert.deepEqual(inlineOutputs, [{ out: "wf:started_in_tx" }, { out: "wf:sb1" }, { out: "wf:sb2" }]);

        // Verify inline send + inline batch + inline rerun
        assert.deepEqual(assertOk(await rt.app.wait(inlineSend.run, { maxWait: Duration.seconds(5) })), {
          done: "ok:inline",
        });
        assert.equal(inlineBatch.runs.length, 2);
        const batch0 = inlineBatch.runs[0];
        assert.ok(batch0 !== undefined);
        assert.deepEqual(assertOk(await rt.app.wait(batch0, { maxWait: Duration.seconds(5) })), {
          done: "ok:b1",
        });
        assert.equal(
          // SAFETY: the test narrows the type of this value by the kind checked next to it.
          (await rt.app.wait(rerunInline.run as typeof failedTask.run, { maxWait: Duration.seconds(5) })).kind,
          "TASK_FAIL_ERR",
        );

        // Verify heldAnswer on every held call
        const keyedSendAns = assertKind(await rt.app.heldAnswer(keyedSendDef.call), "SENT");
        assert.deepEqual(
          assertOk(await rt.app.wait(keyedSendAns.run, { maxWait: Duration.seconds(5) })),
          { done: "ok:keyed" },
        );

        // HeldCall.parse(deferred.toText()) round-trip
        const defText = startDef.call.toText();
        const parsedDef = assertOk(HeldCall.parse(defText));
        assert.equal(parsedDef.toText(), defText);
        // The parsed call has the verb that the text records; its answer carries the recorded definition.
        assert.equal(parsedDef.kind, "START_KEYED");

        // SAFETY: the test narrows the parsed union by its kind, checked above; the answer is the one of a start.
        const parsedAnswer = (await rt.app.heldAnswer(parsedDef as never)) as unknown as {
          readonly kind: string;
          readonly run: { readonly workflowName: string; readonly workflowVersion: number; readonly form: string };
        };

        assert.equal(parsedAnswer.kind, "STARTED");

        assert.deepEqual(
          [parsedAnswer.run.workflowName, parsedAnswer.run.workflowVersion, parsedAnswer.run.form],
          [startDef.run.workflowName, startDef.run.workflowVersion, startDef.run.form],
        );

        const startAns = assertKind(await rt.app.heldAnswer(startDef.call), "STARTED");
        assert.deepEqual(assertOk(await rt.app.wait(startAns.run, { maxWait: Duration.seconds(5) })), {
          out: "wf:held_in_tx",
        });

        const kbAns = assertKind(await rt.app.heldAnswer(keyedBatchDef.call), "KEYED_BATCH_SENT");
        assert.equal(kbAns.answers.length, 2);

        const sbAns = assertKind(await rt.app.heldAnswer(startBatchDef.call), "KEYED_BATCH_STARTED");
        assert.equal(sbAns.answers.length, 2);

        const sigAns = assertKind(await rt.app.heldAnswer(signalDef.call), "SIGNALED");
        assert.equal(sigAns.sent.delivery, "DELIVERED");
        assert.deepEqual(assertOk(await rt.app.wait(waitingWf.run, { maxWait: Duration.seconds(5) })), {
          name: "target_wf",
          note: "from_caller_tx",
        });

        const rerunKeyedAns = assertKind(await rt.app.heldAnswer(rerunKeyedDef.call), "RERUN");
        assert.ok(rerunKeyedAns.run !== undefined);
      } finally {
        await pg.end();
        await rt.close();
      }
    });

    // Separate temp DB for ROLLBACK verification (closing open range to confirm CALL_NOT_COMMITTED)
    await withTempDatabase("caller_tx_rollback", async (dbUrl) => {
      const workTask = defineTask({
        name: "tx_rb_task",
        input: h.object({ label: h.string() }),
          output: h.object({ ok: h.bool() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const quickFlow = defineDurableFunction({
        name: "tx_rb_flow",
        version: 1,
        input: h.object({ tag: h.string() }),
          output: h.object({ ok: h.bool() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      const defs = Definitions({
        tasks: [implement(workTask, async () => ok({ ok: true }))],
        workflows: [implement(quickFlow, async () => ok({ ok: true }))],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));
      const pg = new Client({ connectionString: dbUrl });
      await pg.connect();

      try {
        await pg.query("CREATE TABLE app_rb_items (id text PRIMARY KEY)");

        let inlineSent: SentOnCommit<TaskRunRef<{ readonly label: string }, { readonly ok: boolean }, never>> | undefined;
        let inlineStarted: StartedOnCommit | undefined;
        let heldKeyedStart: HeldKeyedStart<unknown> | undefined;

        // A body that throws rolls back; the throw passes on.
        await assert.rejects(
          rt.app.inTransaction(pg, async (tx) => {
            await tx.connection.query("INSERT INTO app_rb_items (id) VALUES ($1)", ["rb-1"]);
            inlineSent = assertKind(await tx.now.send(workTask, { label: "rolled_back" }), "SENT_ON_COMMIT");
            inlineStarted = assertKind(await tx.now.start(quickFlow, { tag: "rolled_back_now" }), "STARTED_ON_COMMIT");

            const heldStart = await tx.afterCommit.startKeyed(quickFlow, { tag: "rolled_back_wf" }, { key: Once.forever("rb-start") });

            // SAFETY: the test narrows the type of this value by the kind checked next to it.
            heldKeyedStart = assertKind(heldStart, "START_HELD").call as HeldKeyedStart<unknown>;

            throw new Error("roll back on purpose");
          }),
          /roll back on purpose/,
        );

        assert.ok(inlineSent !== undefined && inlineStarted !== undefined && heldKeyedStart !== undefined);

        // Zero rows committed in app table and Perennial tables
        const appCount = await pg.query<{ readonly c: string }>("SELECT count(*)::text AS c FROM app_rb_items");
        assert.equal(appCount.rows[0]?.c, "0");

        const taskCount = await pg.query<{ readonly c: string }>(
          "SELECT count(*)::text AS c FROM perennial.perennial_task_runs",
        );

        assert.equal(taskCount.rows[0]?.c, "0");

        const cmdCount = await pg.query<{ readonly c: string }>(
          "SELECT count(*)::text AS c FROM perennial.perennial_caller_commands",
        );

        assert.equal(cmdCount.rows[0]?.c, "0");

        // The run of the inline start does not exist
        assert.equal((await rt.app.state(inlineStarted.run)).kind, "NOT_READ");

        // Inline sent task does not exist
        const inlineState = await rt.app.state(inlineSent.run);
        assert.equal(inlineState.kind, "NOT_READ");
        assert.ok(
          inlineState.kind === "NOT_READ" &&
            (inlineState.reason.kind === "RUN_NOT_FOUND" || inlineState.reason.kind === "RUN_NOT_FOUND_MAY_STILL_COMMIT"),
          `expected absent run after rollback, got ${JSON.stringify(inlineState)}`,
        );

        // After a rollback, heldAnswer reports CALL_NOT_COMMITTED
        // SAFETY: the test narrows the type of this value by the kind checked next to it.
        const beforeClose = (await rt.app.heldAnswer(heldKeyedStart)) as { readonly kind: string };
        assert.equal(beforeClose.kind, "CALL_NOT_COMMITTED");

        // Close open partition ranges (simulating range-close maintenance) -> CALL_NOT_COMMITTED
        await pg.query(
          "UPDATE perennial.perennial_partition_ranges SET state = 2, closed_at = perennial.perennial_now() WHERE state = 1 AND purged_at IS NULL",
        );

        // SAFETY: the test narrows the type of this value by the kind checked next to it.
        const afterClose = (await rt.app.heldAnswer(heldKeyedStart)) as { readonly kind: string };
        assert.equal(afterClose.kind, "CALL_NOT_COMMITTED");
      } finally {
        await pg.end();
        await rt.close();
      }
    });
  });

  test("DatabaseStepTask: atomic app SQL + step record + tx.now.send commit, and savepoint rollback on declared error", async () => {
    await withTempDatabase("db_step_task", async (dbUrl) => {
      const sideEffectTask = defineTask({
        name: "db_step_side_effect",
        input: h.object({ entryId: h.string() }),
          output: h.object({ notified: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const ledgerDbStep = defineDatabaseStepTask({
        name: "record_ledger_entry",
        input: h.object({ entryId: h.string(), amount: h.int(), rejectAfterInsert: h.bool() }),
          output: h.object({ entryId: h.string(), sentTaskId: h.string() }),
          errors: [DbStepRejected],
        timeout: Duration.seconds(5),
      });

      const ledgerFlow = defineDurableFunction({
        name: "ledger_flow",
        version: 1,
        input: h.object({ entryId: h.string(), amount: h.int(), rejectAfterInsert: h.bool() }),
          output: h.object({
            outcomeKind: h.string(),
            sentTaskId: h.string(),
            reason: h.string(),
          }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        otherTargets: [ledgerDbStep],
      });

      const notifiedIds: string[] = [];

      const defs = Definitions({
        tasks: [
          implement(sideEffectTask, async (_attempt, input) => {
            notifiedIds.push(input.entryId);

            return ok({ notified: input.entryId });
          }),
          implement(ledgerDbStep, async (tx, input) => {
            await tx.connection.query(
              "INSERT INTO ledger_entries (entry_id, amount) VALUES ($1, $2)",
              [input.entryId, input.amount],
            );

            const sent = await tx.now.send(sideEffectTask, { entryId: input.entryId });

            if (sent.kind !== "SENT_ON_COMMIT") {
              return err(DbStepRejected({ reason: `send_failed:${sent.kind}` }));
            }

            if (input.rejectAfterInsert) {
              return err(DbStepRejected({ reason: "business_rule_rejected" }));
            }

            return ok({ entryId: input.entryId, sentTaskId: sent.run.id.toText() });
          }),
        ],
        workflows: [
          implement(ledgerFlow, async (ctx, input) => {
            const res = await ctx.runDatabaseStep(ledgerDbStep, input);

            if (res.kind === "COMPLETED") {
              return ok({
                outcomeKind: "OK",
                sentTaskId: res.value.sentTaskId,
                reason: "",
              });
            }

            return ok({
              outcomeKind: res.kind,
              sentTaskId: "",
              reason: res.kind === "DB_STEP_REJECTED" ? res.reason : res.kind,
            });
          }),
        ],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));
      const pg = new Client({ connectionString: dbUrl });
      await pg.connect();

      try {
        await pg.query(
          "CREATE TABLE ledger_entries (entry_id text PRIMARY KEY, amount integer NOT NULL)",
        );

        // 1) Atomic success: app row + step record + sent task commit together
        const okRun = assertOk(
          await rt.app.start(ledgerFlow, {
            entryId: "entry-ok-1",
            amount: 500,
            rejectAfterInsert: false,
          }),
        );

        await runIdle(rt);

        const okOut = assertOk(await rt.app.wait(okRun.run, { maxWait: Duration.seconds(5) }));
        assert.equal(okOut.outcomeKind, "OK");
        assert.ok(okOut.sentTaskId.startsWith("tr_"));

        const stepRead = assertOk(await rt.app.step(okRun.run, 1, ledgerDbStep));
        assert.equal(stepRead.facts.kind, "DATABASE_STEP");
        assert.equal(stepRead.facts.state, "ENDED");
        assert.equal(stepRead.facts.text, "ENDED SUCCEEDED COMPLETED");

        const rowsAfterOk = await pg.query<{ readonly entry_id: string; readonly amount: number }>(
          "SELECT entry_id, amount FROM ledger_entries WHERE entry_id = $1",
          ["entry-ok-1"],
        );

        assert.equal(rowsAfterOk.rows.length, 1);
        assert.equal(rowsAfterOk.rows[0]?.amount, 500);
        assert.deepEqual(notifiedIds, ["entry-ok-1"]);

        // 2) Declared error -> savepoint rollback undoes app row AND tx.now.send
        const errRun = assertOk(
          await rt.app.start(ledgerFlow, {
            entryId: "entry-rb-1",
            amount: 999,
            rejectAfterInsert: true,
          }),
        );

        await runIdle(rt);

        const errOut = assertOk(await rt.app.wait(errRun.run, { maxWait: Duration.seconds(5) }));
        assert.equal(errOut.outcomeKind, "DB_STEP_REJECTED");
        assert.equal(errOut.reason, "business_rule_rejected");

        const rowsAfterRb = await pg.query<{ readonly entry_id: string }>(
          "SELECT entry_id FROM ledger_entries WHERE entry_id = $1",
          ["entry-rb-1"],
        );

        assert.equal(rowsAfterRb.rows.length, 0);
        // Side-effect task from rolled-back savepoint must never have run
        assert.deepEqual(notifiedIds, ["entry-ok-1"]);
      } finally {
        await pg.end();
        await rt.close();
      }
    });
  });

  test("Schedules, Queues, Limits (whole, perKey, perCreatingRun), and Feed", async () => {
    await withTempDatabase("subsurfaces_all", async (dbUrl) => {
      const wholeLim = RunLimit("sub_whole_lim", { initialMaxOpen: 2, whenFull: "WAIT" });
      const keyLim = RunLimit("sub_key_lim", { initialMaxOpen: 2, whenFull: "WAIT" });
      const creatorLim = RunLimit("sub_creator_lim", { initialMaxOpen: 2, whenFull: "WAIT" });

      const schedTask = defineTask({
        name: "sub_sched_task",
        input: h.object({ tag: h.string() }),
          output: h.object({ tag: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const pausableTask = defineTask({
        name: "sub_pausable_task",
        input: h.object({ n: h.int() }),
          output: h.object({ n: h.int() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: PAUSABLE_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const wholeLimitedTask = defineTask({
        name: "sub_whole_limited_task",
        input: h.object({ id: h.string() }),
          output: h.object({ id: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: PAUSABLE_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
        runLimit: wholeLim,
      });

      const keyedLimitedTask = defineTask({
        name: "sub_keyed_limited_task",
        input: h.object({ tenant: h.string() }),
          output: h.object({ tenant: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: PAUSABLE_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
        runLimit: keyLim.perKey({ field: "tenant" }),
      });

      const creatorLimitedTask = defineTask({
        name: "sub_creator_limited_task",
        input: h.object({ label: h.string() }),
          output: h.object({ label: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: PAUSABLE_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
        runLimit: creatorLim.perCreatingRun(),
      });

      const creatorParentWf = defineDurableFunction({
        name: "sub_creator_parent_wf",
        version: 1,
        input: h.object({ label: h.string() }),
          output: h.object({ label: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        otherTargets: [creatorLimitedTask],
      });

      const defs = Definitions({
        tasks: [
          implement(schedTask, async (_a, i) => ok({ tag: i.tag })),
          implement(pausableTask, async (_a, i) => ok({ n: i.n })),
          implement(wholeLimitedTask, async (_a, i) => ok({ id: i.id })),
          implement(keyedLimitedTask, async (_a, i) => ok({ tenant: i.tenant })),
          implement(creatorLimitedTask, async (_a, i) => ok({ label: i.label })),
        ],
        workflows: [
          implement(creatorParentWf, async (ctx, input) => {
            const step = await ctx.runStep(creatorLimitedTask, { label: input.label });

            return ok({ label: step.kind === "COMPLETED" ? step.value.label : step.kind });
          }),
        ],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        // --- 1. Feed register before activity ---
        const pos0 = assertOk(await rt.app.feed.currentPosition());

        const reg = assertOk(
          await rt.app.feed.register("sub_reader", {
            start: pos0,
            maxLag: Duration.minutes(10),
          }),
        );

        assert.equal(reg.kind, "READER_REGISTERED");

        // --- 2. Schedules full lifecycle ---
        const hourlyPattern = SchedulePattern.hourly({ minute: 0 });

        const created = assertKind(
          await rt.app.schedules.create({
            name: "dyn_hourly",
            target: schedTask,
            input: { tag: "v1" },
            pattern: hourlyPattern,
            timezone: "UTC",
            catchUp: 1,
            reason: "initial_create",
          }),
          "SCHEDULE_CREATED",
        );

        assert.ok(isInstant(created.firstFireAt));

        const st1 = assertOk(await rt.app.schedules.state("dyn_hourly"));
        assert.equal(st1.state, "FIRING");
        assert.equal(st1.owner, "DATA");
        assert.equal(st1.target, "sub_sched_task");

        const changed = assertOk(
          await rt.app.schedules.change({
            name: "dyn_hourly",
            target: schedTask,
            input: { tag: "v2" },
            pattern: SchedulePattern.hourly({ minute: 30 }),
            timezone: "UTC",
            catchUp: 2,
            reason: "update_pattern",
          }),
        );

        assert.equal(changed.kind, "APPLIED");

        assertDone(await rt.app.schedules.pause("dyn_hourly", { reason: "pause_sched" }));
        assert.equal(assertOk(await rt.app.schedules.state("dyn_hourly")).state, "PAUSED");

        assertDone(await rt.app.schedules.resume("dyn_hourly", { reason: "resume_sched" }));
        const stResumed = assertOk(await rt.app.schedules.state("dyn_hourly"));
        assert.equal(stResumed.state, "FIRING");
        assert.ok(stResumed.nextFireAt !== undefined);

        const fired = assertOk(
          await rt.app.schedules.fire("dyn_hourly", {
            fireTime: stResumed.nextFireAt,
            reason: "manual_fire",
          }),
        );

        assert.equal(fired.kind, "FIRED");
        await runIdle(rt);

        const firesPage = assertOk(await rt.app.schedules.fires("dyn_hourly", { pageSize: 10 }));
        assert.ok(firesPage.items.length >= 1);

        assertDone(await rt.app.schedules.remove("dyn_hourly", { reason: "cleanup_sched" }));
        const afterRemove = await rt.app.schedules.state("dyn_hourly");
        assert.equal(afterRemove.kind, "NOT_READ");
        assert.equal(afterRemove.kind === "NOT_READ" ? afterRemove.reason.kind : undefined, "SCHEDULE_WAS_REMOVED");

        // --- 3. Queues pause / state / resume ---
        assertDone(await rt.app.queues.pause("sub_pausable", { reason: "hold_for_limits" }));
        const qPaused = assertOk(await rt.app.queues.state("sub_pausable"));
        assert.equal(qPaused.state, "PAUSED");

        const heldTask = assertOk(await rt.app.send(pausableTask, { n: 42 }));
        await runIdle(rt);
        assert.equal(stateCodeText(assertOk(await rt.app.state(heldTask.run)).state), "WAITING");

        // --- 4. Limits: state, setMaxOpen, listRuns (whole, perKey, perCreatingRun) ---
        const limStateBefore = assertOk(await rt.app.limits.state("sub_whole_lim"));
        assert.equal(limStateBefore.maxOpen, 2);
        assert.equal(limStateBefore.initialMaxOpen, 2);
        assert.equal(limStateBefore.whenFull, "WAIT");

        const changedLim = assertOk(
          await rt.app.limits.setMaxOpen("sub_whole_lim", { maxOpen: 1, reason: "tighten" }),
        );

        assert.equal(changedLim.maxOpen, 1);

        // Send 2 whole-limited runs while PAUSABLE_QUEUE is paused -> 1 holds place, 1 waits
        assertDone(await rt.app.send(wholeLimitedTask, { id: "w1" }));
        assertDone(await rt.app.send(wholeLimitedTask, { id: "w2" }));

        const wholeHolding = assertOk(
          await rt.app.limits.listRuns("sub_whole_lim", { pageSize: 10, role: "HOLDS_PLACE" }),
        );

        assert.equal(wholeHolding.items.length, 1);

        const wholeWaiting = assertOk(
          await rt.app.limits.listRuns("sub_whole_lim", { pageSize: 10, role: "WAITS_FOR_PLACE" }),
        );

        assert.equal(wholeWaiting.items.length, 1);

        // perKey limit
        assertDone(await rt.app.send(keyedLimitedTask, { tenant: "acme" }));
        assertDone(await rt.app.send(keyedLimitedTask, { tenant: "globex" }));

        const acmeRuns = assertOk(
          await rt.app.limits.listRuns("sub_key_lim", { pageSize: 10, key: "acme" }),
        );

        assert.equal(acmeRuns.items.length, 1);

        // perCreatingRun limit: external caller (CREATED_BY_NO_RUN) + workflow parent
        assertDone(await rt.app.send(creatorLimitedTask, { label: "top_level" }));
        const parentStarted = assertOk(await rt.app.start(creatorParentWf, { label: "from_wf" }));
        await runIdle(rt);

        const noRunCreator = assertOk(
          await rt.app.limits.listRuns("sub_creator_lim", {
            pageSize: 10,
            key: { kind: "CREATED_BY_NO_RUN" },
          }),
        );

        assert.equal(noRunCreator.items.length, 1);

        const wfCreator = assertOk(
          await rt.app.limits.listRuns("sub_creator_lim", {
            pageSize: 10,
            key: parentStarted.run.id,
          }),
        );

        assert.equal(wfCreator.items.length, 1);

        // Resume queue and let everything drain cleanly
        assertDone(await rt.app.queues.resume("sub_pausable", { reason: "resume_all" }));
        assert.equal(assertOk(await rt.app.queues.state("sub_pausable")).state, "CLAIMING");
        await runIdle(rt);
        assert.deepEqual(assertOk(await rt.app.wait(heldTask.run, { maxWait: Duration.seconds(5) })), {
          n: 42,
        });

        // --- 5. Feed read & unregister ---
        const feedWin = assertKind(
          await rt.app.feed.acknowledgeAndRead("sub_reader", {
            acknowledgeTo: reg.position,
            maxWait: Duration.seconds(2),
          }),
          "FEED_WINDOW",
        );

        assert.ok(feedWin.events.length > 0);
        assert.ok(feedWin.lastPosition.toText().length > 0);

        const unreg = assertOk(await rt.app.feed.unregister("sub_reader"));
        assert.equal(unreg.kind, "READER_REMOVED");

        const afterUnreg = await rt.app.feed.acknowledgeAndRead("sub_reader", {
          acknowledgeTo: feedWin.lastPosition,
          maxWait: Duration.seconds(1),
        });

        assert.equal(afterUnreg.kind, "NOT_READ");
        assert.equal(afterUnreg.kind === "NOT_READ" ? afterUnreg.reason.kind : undefined, "FEED_READER_NOT_REGISTERED");
      } finally {
        await rt.close();
      }
    });
  });

  test("Ops (databaseTime, listRuns with all RunFilters, health, registeredWorkflow, checkLive, replayTest, webUi), Attempt (output.write + app.send), reads & commands", async () => {
    await withTempDatabase("ops_attempt_commands", async (dbUrl) => {
      let quarantineShouldThrow = true;

      const childSpawnedTask = defineTask({
        name: "ops_spawned_by_attempt",
        input: h.object({ from: h.string() }),
          output: h.object({ ack: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const streamingTask = defineTask({
        name: "ops_streaming_task",
        input: h.object({ tag: h.string(), fail: h.bool() }),
          output: h.object({ spawnedId: h.string() }),
          errors: [TaskFailErr],
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const hookTargetSig = {
        input: h.object({ label: h.string() }),
        output: h.object({ done: h.string() }),
      };

      const runHookTask = defineTask({
        name: "ops_run_end_hook",
        input: h.runEndHookInput(hookTargetSig),
          output: h.object({ ok: h.bool() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const childWf = defineDurableFunction({
        name: "ops_child_wf",
        version: 1,
        input: h.object({ x: h.int() }),
          output: h.object({ y: h.int() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      const parentWf = defineDurableFunction({
        name: "ops_parent_wf",
        version: 1,
        input: hookTargetSig.input, output: hookTargetSig.output,
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        signals: [ResumeSig],
        endHooks: [EndHook.task(runHookTask)],
        otherTargets: [childSpawnedTask, childWf],
      });

      // Versioned durable function v1 & v2 for moveToVersion
      const versionedWfV1 = defineDurableFunction({
        name: "ops_versioned_wf",
        version: 1,
        input: h.object({ tag: h.string() }),
          output: h.object({ ver: h.int(), note: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        signals: [ResumeSig],
      });

      const versionedWfV2 = defineDurableFunction({
        name: "ops_versioned_wf",
        version: 2,
        input: h.object({ tag: h.string() }),
          output: h.object({ ver: h.int(), note: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        signals: [ResumeSig],
      });

      const quarantineWf = defineDurableFunction({
        name: "ops_quarantine_wf",
        version: 1,
        input: h.object({ tag: h.string() }),
          output: h.object({ recovered: h.bool() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      const defs = Definitions({
        tasks: [
          implement(childSpawnedTask, async (_a, i) => ok({ ack: `ack:${i.from}` })),
          implement(streamingTask, async (attempt, input) => {
            const encoder = new TextEncoder();
            await attempt.output.write(encoder.encode("chunk-1:"));
            await attempt.output.write(encoder.encode(input.tag));

            if (input.fail) {
              return err(TaskFailErr({ detail: "requested_fail" }));
            }

            return ok({ spawnedId: `output-ok:${input.tag}` });
          }),
          implement(runHookTask, async () => ok({ ok: true })),
        ],
        workflows: [
          implement(childWf, async (_ctx, input) => ok({ y: input.x + 1 })),
          implement(parentWf, async (ctx, input) => {
            const s = await ctx.runStep(childSpawnedTask, { from: input.label });
            const c = await ctx.runChild(childWf, { x: 10 });
            const sig = await ctx.wait(ResumeSig.arrival(), { until: Duration.minutes(5) });
            const note = sig.kind === "SIGNAL_RECEIVED" ? sig.payload.note : "none";

            return ok({
              done: `${s.kind === "COMPLETED" ? s.value.ack : s.kind}|${c.kind === "COMPLETED" ? c.value.y : c.kind}|${note}`,
            });
          }),
          implement(versionedWfV1, async (ctx, _input) => {
            const sig = await ctx.wait(ResumeSig.arrival(), { until: Duration.minutes(5) });

            return ok({ ver: 1, note: sig.kind === "SIGNAL_RECEIVED" ? sig.payload.note : "none" });
          }),
          implement(versionedWfV2, async (ctx, _input) => {
            const sig = await ctx.wait(ResumeSig.arrival(), { until: Duration.minutes(5) });

            return ok({ ver: 2, note: sig.kind === "SIGNAL_RECEIVED" ? sig.payload.note : "none" });
          }),
          implement(quarantineWf, async (_ctx, _input) => {
            if (quarantineShouldThrow) {
              throw new Error("intentional_quarantine_error");
            }

            return ok({ recovered: true });
          }),
        ],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl, wakeUpCrashLimit: 1 }));

      try {
        // --- 1. Attempt output.write + app.waitOutput + attempt.app.send + app.attempts + app.input + app.runForKey ---
        const streamSent = assertOk(
          await rt.app.sendKeyed(
            streamingTask,
            { tag: "stream1", fail: false },
            { key: Once.forever("stream-key-1") },
          ),
        );

        await runIdle(rt);

        const streamOut = assertOk(
          await rt.app.wait(streamSent.run, { maxWait: Duration.seconds(5) }),
        );

        assert.ok("spawnedId" in streamOut);
        assert.equal(streamOut.spawnedId, "output-ok:stream1");

        const outRead = assertKind(
          await rt.app.waitOutput(streamSent.run, { maxWait: Duration.seconds(5) }),
          "OUTPUT_READ",
        );

        assert.equal(outRead.chunks.length, 2);
        const decoder = new TextDecoder();
        const combinedOutput = outRead.chunks.map((c) => decoder.decode(c.data)).join("");
        assert.equal(combinedOutput, "chunk-1:stream1");

        const lastChunk = outRead.chunks[outRead.chunks.length - 1];
        assert.ok(lastChunk !== undefined);

        const outDone = await rt.app.waitOutput(streamSent.run, {
          after: { attempt: outRead.attempt, number: lastChunk.number },
          maxWait: Duration.seconds(2),
        });

        assert.equal(outDone.kind, "OUTPUT_DONE");

        const attempts = assertOk(await rt.app.attempts(streamSent.run));
        assert.equal(attempts.length, 1);
        const firstAttempt = attempts[0];
        assert.ok(firstAttempt !== undefined && firstAttempt.kind === "ENDED");
        assert.equal(firstAttempt.end.kind, "ATTEMPT_COMPLETED");
        assert.equal(firstAttempt.text, "ENDED COMPLETED");

        const readIn = assertOk(await rt.app.input(streamSent.run));
        assert.deepEqual(readIn, { tag: "stream1", fail: false });

        const keyedLookup = assertOk(await rt.app.runForKey(streamingTask, "stream-key-1"));
        assert.equal(keyedLookup.run.id.toText(), streamSent.run.id.toText());
        assert.ok(keyedLookup.kind === "ENDED");
        assert.equal(keyedLookup.end, "COMPLETED");
        assert.equal(keyedLookup.text, "ENDED COMPLETED");

        const noKey = await rt.app.runForKey(streamingTask, "missing-key");
        assert.equal(noKey.kind, "NO_RUN_FOR_KEY");

        // --- 2. app.sendBatch / app.startBatch + app.cancel (task) + app.rerun (task) ---
        const batchTasks = assertOk(
          await rt.app.sendBatch(childSpawnedTask, [
            { input: { from: "bt1" } },
            { input: { from: "bt2" } },
          ]),
        );

        assert.equal(batchTasks.answers.length, 2);
        const batch0 = batchTasks.answers[0];
        assert.ok(batch0 !== undefined);
        assertDone(
          await rt.app.cancel(batch0.run, {
            scope: "ONLY_IF_NOT_RUNNING",
            reason: "cancel_before_run",
          }),
        );

        const batchWfs = assertOk(
          await rt.app.startBatch(childWf, [{ input: { x: 1 } }, { input: { x: 2 } }]),
        );

        assert.equal(batchWfs.answers.length, 2);

        const failSent = assertOk(await rt.app.send(streamingTask, { tag: "f1", fail: true }));
        await runIdle(rt);
        assert.equal(
          (await rt.app.wait(failSent.run, { maxWait: Duration.seconds(5) })).kind,
          "TASK_FAIL_ERR",
        );

        const taskRerun = assertOk(await rt.app.rerun(failSent.run, { reason: "retry_failed_task" }));
        await runIdle(rt);

        // --- 3. Workflow commands: pause, resume, fail, cancel, unblock (quarantine), moveToVersion, rerun ---
        const parentStarted = assertOk(await rt.app.start(parentWf, { label: "p1" }));
        await runIdle(rt);

        // pause -> resume -> signal -> complete -> steps / step / endHooks / history
        assertDone(await rt.app.pause(parentStarted.run, { reason: "operator_pause" }));
        assert.equal(stateCodeText(assertOk(await rt.app.state(parentStarted.run)).state), "PAUSED");

        assertDone(await rt.app.resume(parentStarted.run, { reason: "operator_resume" }));
        assert.equal(stateCodeText(assertOk(await rt.app.state(parentStarted.run)).state), "ACTIVE");

        assertDone(await rt.app.signal(parentStarted.run, ResumeSig, { note: "go" }));
        await runIdle(rt);

        const parentOut = assertOk(
          await rt.app.wait(parentStarted.run, { maxWait: Duration.seconds(5) }),
        );

        assert.equal(parentOut.done, "ack:p1|11|go");

        const stepsPage = assertOk(await rt.app.steps(parentStarted.run, { pageSize: 20 }));
        assert.ok(stepsPage.items.length >= 2);
        const step1 = assertOk(await rt.app.step(parentStarted.run, 1, childSpawnedTask));
        assert.equal(step1.facts.state, "ENDED");
        assert.equal(step1.facts.text, "ENDED SUCCEEDED COMPLETED");
        const endHooksRes = assertOk(await rt.app.endHooks(parentStarted.run));
        assert.equal(endHooksRes.runs.length, 1);
        const histPage = assertOk(await rt.app.history(parentStarted.run, { pageSize: 50 }));
        assert.ok(histPage.items.length > 0);

        // fail + rerun workflow
        const toFailWf = assertOk(await rt.app.start(parentWf, { label: "to_fail" }));
        await runIdle(rt);
        assertDone(
          await rt.app.fail(toFailWf.run, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "operator_fail",
          }),
        );
        await runIdle(rt);
        const toFailWfEnd = await rt.app.wait(toFailWf.run, { maxWait: Duration.seconds(5) });
        assert.equal(toFailWfEnd.kind, "NOT_COMPLETED");
        assert.equal(toFailWfEnd.kind === "NOT_COMPLETED" ? toFailWfEnd.reason.kind : undefined, "BUILT_IN_FAILURE");
        const wfRerun = assertOk(await rt.app.rerun(toFailWf.run, { reason: "rerun_failed_wf" }));
        await runIdle(rt);

        // cancel workflow
        assertDone(
          await rt.app.cancel(wfRerun.run, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "cancel_rerun_wf",
          }),
        );
        await runIdle(rt);
        const wfRerunEnd = await rt.app.wait(wfRerun.run, { maxWait: Duration.seconds(5) });
        assert.equal(wfRerunEnd.kind, "NOT_COMPLETED");
        assert.equal(wfRerunEnd.kind === "NOT_COMPLETED" ? wfRerunEnd.reason.kind : undefined, "CANCELLED");

        // moveToVersion: v1 -> v2
        const v1Run = assertOk(await rt.app.start(versionedWfV1, { tag: "mv" }));
        await runIdle(rt);

        const moved = assertOk(
          await rt.app.moveToVersion(v1Run.run, { version: 2, reason: "upgrade_to_v2" }),
        );

        assert.equal(moved.version, 2);
        assertDone(await rt.app.signal(v1Run.run, ResumeSig, { note: "after_move" }));
        await runIdle(rt);
        const v2Ref = versionedWfV2.ref(v1Run.run.id);
        const v2Out = assertOk(await rt.app.wait(v2Ref, { maxWait: Duration.seconds(5) }));
        assert.deepEqual(v2Out, { ver: 2, note: "after_move" });

        // quarantine + RunFilter.quarantined + unblock
        const qRun = assertOk(await rt.app.start(quarantineWf, { tag: "q1" }));
        await runIdle(rt);
        const qState = assertOk(await rt.app.state(qRun.run));
        assert.equal(qState.state.kind, "QUARANTINED");
        const qQuarantine = quarantineOf(qState);
        assert.ok(qQuarantine !== undefined);

        // Also start an open workflow for replayTest
        const openForReplay = assertOk(await rt.app.start(versionedWfV1, { tag: "replay_open" }));
        await runIdle(rt);

        // --- 4. Ops: databaseTime, listRuns (all RunFilters), health, registeredWorkflow, checkLive, replayTest ---
        const dbNow = assertOk(await rt.app.ops.databaseTime());
        assert.ok(isInstant(dbNow));

        const fTaskRuns = assertOk(
          await rt.app.ops.listRuns(RunFilter.endedTaskRuns({ task: streamingTask }), { pageSize: 20 }),
        );

        assert.ok(fTaskRuns.items.length >= 1);

        const fWfRuns = assertOk(
          await rt.app.ops.listRuns(RunFilter.endedWorkflowRuns({ children: "INCLUDED", workflow: parentWf }), { pageSize: 20 }),
        );

        assert.ok(fWfRuns.items.length >= 2);

        const fQuar = assertOk(
          await rt.app.ops.listRuns(RunFilter.quarantinedWorkflowRuns({ workflow: quarantineWf }), {
            pageSize: 20,
          }),
        );

        assert.equal(fQuar.items.length, 1);
        assert.equal(fQuar.items[0]?.runId.toText(), qRun.run.id.toText());

        const fNotCompTasks = assertOk(
          await rt.app.ops.listRuns(RunFilter.endedTaskRuns({ ends: NOT_COMPLETED_ENDS, task: streamingTask }), {
            pageSize: 20,
          }),
        );

        assert.ok(fNotCompTasks.items.length >= 1);

        const fNotCompWfs = assertOk(
          await rt.app.ops.listRuns(RunFilter.endedWorkflowRuns({ children: "LEFT_OUT", ends: NOT_COMPLETED_ENDS, workflow: parentWf }), {
            pageSize: 20,
          }),
        );

        assert.ok(fNotCompWfs.items.length >= 1);

        const fLiveTasks = assertOk(
          await rt.app.ops.listRuns(RunFilter.openTaskRuns({ states: ["CLAIMED", "RUNNING", "CANCELLING"] }), { pageSize: 20 }),
        );

        assert.ok(Array.isArray(fLiveTasks.items));

        const fChildren = assertOk(
          await rt.app.ops.listRuns(RunFilter.childrenOf(parentStarted.run), { pageSize: 20 }),
        );

        assert.equal(fChildren.items.length, 1);

        const fSteps = assertOk(
          await rt.app.ops.listRuns(RunFilter.stepsOf(parentStarted.run), { pageSize: 20 }),
        );

        assert.ok(fSteps.items.length >= 1);

        const fRerunsTask = assertOk(
          await rt.app.ops.listRuns(RunFilter.rerunsOf(failSent.run), { pageSize: 20 }),
        );

        assert.equal(fRerunsTask.items.length, 1);
        assert.equal(fRerunsTask.items[0]?.runId.toText(), taskRerun.run.id.toText());

        const fRerunsWf = assertOk(
          await rt.app.ops.listRuns(RunFilter.rerunsOf(toFailWf.run), { pageSize: 20 }),
        );

        assert.equal(fRerunsWf.items.length, 1);

        // Now unblock quarantined workflow and verify recovery
        quarantineShouldThrow = false;
        assertDone(
          await rt.app.unblock(qRun.run, {
            quarantine: qQuarantine.id,
            reason: "bug_fixed",
          }),
        );
        await runIdle(rt);
        assert.deepEqual(assertOk(await rt.app.wait(qRun.run, { maxWait: Duration.seconds(5) })), {
          recovered: true,
        });

        const health = assertOk(await rt.app.ops.health());
        assert.ok(health.checks.length > 0);

        const regWf = assertOk(await rt.app.ops.registeredWorkflow("ops_versioned_wf"));
        assert.equal(regWf.name, "ops_versioned_wf");
        assert.equal(regWf.versions.length, 2);

        const checkLiveRes = await rt.app.ops.checkLive();
        assert.ok(
          checkLiveRes.kind === "LIVE_CHECK_PASSED" || checkLiveRes.kind === "LIVE_CHECK_REPORT",
          `unexpected checkLive kind: ${checkLiveRes.kind}`,
        );

        const replayRes = await rt.app.ops.replayTest({ maxRuns: 100 });
        assert.equal(replayRes.kind, "REPLAY_CLEAN");
        const replayReport = assertKind(replayRes, "REPLAY_CLEAN").report;
        assert.ok(replayReport.tested >= 1);

        // Complete the open workflow before WebUi check
        assertDone(await rt.app.signal(openForReplay.run, ResumeSig, { note: "done" }));
        await runIdle(rt);

        // --- 5. ops.webUi({ allowCommands: false }) via standalone client handling real HTTP GET ---
        const standalone = assertOk(Perennial.create(defs, { database: { url: dbUrl } }));

        try {
          const webUi = standalone.ops.webUi({ access: WebAccess.checkedBy(async () => ok("VIEW_AND_COMMAND")), allowCommands: false });

          const metaResp = await webUi.handle({
            method: "GET",
            path: "/api/meta",
            headers: new Map<string, string>(),
            body: new Uint8Array(0),
          });

          assert.equal(metaResp.status, 200);
          assert.ok(metaResp.body.byteLength > 0);

          const healthResp = await webUi.handle({
            method: "GET",
            path: "/api/health",
            headers: new Map<string, string>(),
            body: new Uint8Array(0),
          });

          assert.equal(healthResp.status, 200);

          const healthJson: unknown = JSON.parse(new TextDecoder().decode(healthResp.body));

          assert.ok(healthJson !== null && healthJson instanceof Object);

          const traceLink = "https://traces.example.com/t/{trace_id}";
          const mounted = standalone.ops.webUi({ access: WebAccess.checkedBy(async () => ok("VIEW_AND_COMMAND")), allowCommands: false, traceLink: assertOk(TraceLink.parse(traceLink)), styleSheetUrl: "/brand.css" });

          const get = async (path: string): Promise<string> => {
            const answer = await mounted.handle({
              method: "GET",
              path,
              headers: new Map<string, string>(),
              body: new Uint8Array(0),
              basePath: "/ops",
            });

            assert.equal(answer.status, 200, path);

            return new TextDecoder().decode(answer.body);
          };

          const page = await get("/ops");

          assert.ok(page.includes('href="/ops/"'), page);
          assert.ok(page.includes('href="/brand.css"'), page);

          const facts = await get("/ops/api/meta");

          assert.ok(facts.includes('"base_path":"/ops"'), facts);
          assert.ok(facts.includes(JSON.stringify(traceLink)), facts);
        } finally {
          await standalone.close();
        }
      } finally {
        await rt.close();
      }
    });
  });

  test("refuseSendsAndStarts: true blocks send and start while allowing reads", async () => {
    await withTempDatabase("refuse_sends_and_starts", async (dbUrl) => {
      const q = Queue("refuse_q", { priority: 50 });

      const pingTask = defineTask({
        name: "refuse_ping_task",
        input: h.object({ n: h.int() }),
          output: h.object({ n: h.int() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: q,
        timeout: Duration.seconds(10),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const pingWf = defineDurableFunction({
        name: "refuse_ping_wf",
        version: 1,
        input: h.object({ n: h.int() }),
          output: h.object({ n: h.int() }),
        execution: "SHARED_ASYNC", queue: q,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      const defs = Definitions({
        tasks: [implement(pingTask, async (_a, i) => ok({ n: i.n }))],
        workflows: [implement(pingWf, async (_ctx, i) => ok({ n: i.n }))],
      });

      // Install schema via TestRuntime (keep open so schema remains active), then open a standalone client with refuseSendsAndStarts: true
      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        const roClient = assertOk(
          Perennial.create(defs, {
            database: { url: dbUrl },
            refuseSendsAndStarts: true,
          }),
        );

        try {
          const sendRes = await roClient.send(pingTask, { n: 1 });

          assert.equal(sendRes.kind, "NOT_SENT");

          if (sendRes.kind === "NOT_SENT") {
            assert.equal(sendRes.reason.kind, "DEPLOY_ERROR");
            assert.equal(sendRes.reason.code, "SENDS_AND_STARTS_TURNED_OFF");
          }

          const startRes = await roClient.start(pingWf, { n: 2 });

          assert.equal(startRes.kind, "NOT_STARTED");

          if (startRes.kind === "NOT_STARTED") {
            assert.equal(startRes.reason.kind, "DEPLOY_ERROR");
            assert.equal(startRes.reason.code, "SENDS_AND_STARTS_TURNED_OFF");
          }

          const dbNow = assertOk(await roClient.ops.databaseTime());

          assert.ok(isInstant(dbNow));
        } finally {
          await roClient.close();
        }
      } finally {
        await rt.close();
      }
    });
  });

  test("CallerTransaction.sendBatchKeyed: an item without a key is a type error and a named defect before any write", async () => {
    await withTempDatabase("caller_tx_batch_keyed_unkeyed", async (dbUrl) => {
      const workTask = defineTask({
        name: "tx_keyed_batch_task",
        input: h.object({ label: h.string() }),
          output: h.object({ ok: h.bool() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const defs = Definitions({
        tasks: [implement(workTask, async () => ok({ ok: true }))],
        workflows: [],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));
      const pg = new Client({ connectionString: dbUrl });
      await pg.connect();

      try {
        const unkeyedItems = [{ input: { label: "no_key" } }];
        let held: HeldKeyedBatchSend<TaskRunRef<{ readonly label: string }, { readonly ok: boolean }, never>> | undefined;

        const committed = await rt.app.inTransaction(pg, async (tx) => {
          // @ts-expect-error a keyed batch item needs `key`
          const call = tx.afterCommit.sendBatchKeyed(workTask, unkeyedItems);

          const defect = await call.then(
            () => undefined,
            (rejection: PerennialDefect) => rejection,
          );

          assert.ok(defect instanceof PerennialDefect);
          assert.equal(defect.subject, "tx.afterCommit.sendBatchKeyed");
          assert.match(defect.cause, /item 0 has no key/);

          const keyed = assertKind(
            await tx.afterCommit.sendBatchKeyed(workTask, [
              { input: { label: "with_key" }, key: Once.forever("tx-keyed-batch-only") },
            ]),
            "SEND_BATCH_HELD",
          );

          // SAFETY: the test narrows the type of this value by the kind checked next to it.
          held = keyed.call;

          return "done";
        });

        assert.equal(committed.kind, "COMMITTED");
        await runIdle(rt);

        assert.ok(held !== undefined);
        // SAFETY: the test narrows the type of this value by the kind checked next to it.
        const answer = await rt.app.heldAnswer(held);
        assert.equal(answer.kind, "KEYED_BATCH_SENT");
        assert.equal(answer.kind === "KEYED_BATCH_SENT" ? answer.answers.length : 0, 1);
      } finally {
        await pg.end();
        await rt.close();
      }
    });
  });
});
