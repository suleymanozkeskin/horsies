// Scenario SIG-04: quote negotiation. Replies to signals across a kill, with no reply, for a signal nobody takes,
// a full buffer and an oversized payload.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";

import {
  STORED_VALUE_LIMIT_BYTES,
  Quote,
  offerFor,
  program,
} from "./programs/quotes.ts";

const CRASH = "k1";
const TWO = "k22";
const UNASKED = "k333";
const FULL = "k4444";

async function startWorkflow(
  app: H.Perennial,
  workflow: H.DurableFunctionDefinition<any, any, any>,
  input: unknown,
): Promise<any> {
  const started = await harness.whenRangeOpen(() =>
    (app.start as any).call(app, workflow, input) as Promise<any>
  );

  // guarantee: R14p
  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  return started.run;
}

async function waitStarts(url: string, body: string, key: string, count: number, what: string): Promise<void> {
  await harness.waitUntil(
    async () => {
      const starts = await ledger.bodyStarts(url, body);

      return starts.filter((start) => start.key === key).length >= count ? true : undefined;
    },
    { bound: harness.RECOVERY_BOUND, what },
  );
}

async function waitReply(app: H.Perennial, sent: H.SignalAwaitingReply<any>, bound: H.Duration): Promise<any> {
  return await harness.waitUntil(
    async () => {
      const outcome = await app.waitReply(sent, { maxWait: H.Duration.seconds(1) });

      return outcome.kind === "STILL_OPEN" ? undefined : outcome;
    },
    { bound, what: "a reply or the end of the reply" },
  );
}

describe("SIG-04 replies across a crash with no reply for a signal nobody takes and refusals", () => {
  for (const mode of MODES) {
    test(`sig_04_replies_across_a_crash_with_no_reply_for_a_signal_nobody_takes_and_refusals [${mode}]`, async () => {
      await harness.withScenario("sig04_quotes", async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `quotes:${mode}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await harness.liveWorkerId(app, first.pid);

          // 1. A seller whose price step is held when the worker is killed; the reply comes from the new worker.
          const crashSeller = await startWorkflow(app, prog.seller, { item: CRASH, plan: "normal" });
          const crashSignal = await app.signal(crashSeller, Quote, { item: CRASH });

          // guarantee: P8-5
          assert.equal(crashSignal.kind, "SIGNALED", JSON.stringify(crashSignal));

          if (crashSignal.kind !== "SIGNALED") {
            return;
          }

          await waitStarts(url, "price", CRASH, 1, "the price step standing at its gate");
          await first.killTree();
          const second = workers.start(locator, { name: "w2" });

          await harness.liveWorkerId(app, second.pid);
          await waitStarts(url, "price", CRASH, 2, "the retried price step standing at its gate");
          await ledger.openGate(url, `price:${CRASH}`);
          const replied = await waitReply(app, crashSignal.sent, harness.RECOVERY_BOUND);

          // guarantee: T03p
          assert.deepEqual(replied, { kind: "REPLIED", value: offerFor(CRASH) }, JSON.stringify(replied));

          // 2. A seller that replies to its first Quote and takes a second one without a reply.
          await ledger.openGate(url, `price:${TWO}`);
          const two = await startWorkflow(app, prog.seller, { item: TWO, plan: "normal" });
          const one = await app.signal(two, Quote, { item: TWO });

          // guarantee: P8-6
          assert.equal(one.kind, "SIGNALED", JSON.stringify(one));

          if (one.kind !== "SIGNALED") {
            return;
          }

          assert.deepEqual(await waitReply(app, one.sent, harness.STEP_BOUND), { kind: "REPLIED", value: offerFor(TWO) });
          const twoMore = await app.signal(two, Quote, { item: TWO });

          assert.equal(twoMore.kind, "SIGNALED", JSON.stringify(twoMore));

          if (twoMore.kind !== "SIGNALED") {
            return;
          }

          const noReply = await waitReply(app, twoMore.sent, harness.STEP_BOUND);

          assert.equal(noReply.kind, "REPLY_NOT_COMING", JSON.stringify(noReply));
          assert.equal(noReply.cause, "CONSUMED_WITH_NO_REPLY", JSON.stringify(noReply));

          // 3. A seller that ends before it waits: the Quote that it never takes.
          const unasked = await startWorkflow(app, prog.seller, { item: UNASKED, plan: "ends_unasked" });

          await helpers.waitBodyKeys(url, "hold", new Set([UNASKED]));
          const pending = await app.signal(unasked, Quote, { item: UNASKED });

          assert.equal(pending.kind, "SIGNALED", JSON.stringify(pending));

          if (pending.kind !== "SIGNALED") {
            return;
          }

          await ledger.openGate(url, `hold:${UNASKED}`);
          const never = await waitReply(app, pending.sent, harness.STEP_BOUND);

          assert.equal(never.kind, "REPLY_NOT_COMING", JSON.stringify(never));
          assert.equal(never.cause, "SIGNAL_NOT_CONSUMED", JSON.stringify(never));

          // 4. A seller that does not wait yet: the buffer of two is full at the third Quote; an oversized payload is
          // refused before any write.
          const full = await startWorkflow(app, prog.seller, { item: FULL, plan: "held" });

          await helpers.waitBodyKeys(url, "hold", new Set([FULL]));

          for (let index = 0; index < 2; index += 1) {
            const accepted = await app.signal(full, Quote, { item: FULL });

            assert.equal(accepted.kind, "SIGNALED", JSON.stringify(accepted));
          }

          const refused = await app.signal(full, Quote, { item: FULL }, { dedupKey: "q3" });

          assert.equal(refused.kind, "NOT_SIGNALED", JSON.stringify(refused));

          if (refused.kind === "NOT_SIGNALED") {
            assert.equal(refused.reason.kind, "SIGNAL_BUFFER_FULL", JSON.stringify(refused));
          }

          const refusedAgain = await app.signal(full, Quote, { item: FULL }, { dedupKey: "q3" });

          // guarantee: R14p
          assert.equal(
            helpers.signalAnswer(refusedAgain),
            "SIGNAL_BUFFER_FULL",
            `a refused signal left its dedup key: ${JSON.stringify(refusedAgain)}`,
          );

          const oversized = await app.signal(
            full,
            Quote,
            { item: "x".repeat(2 * STORED_VALUE_LIMIT_BYTES) },
            { dedupKey: "big" },
          );

          assert.equal(oversized.kind, "NOT_SIGNALED", JSON.stringify(oversized));

          if (oversized.kind === "NOT_SIGNALED") {
            const reason = oversized.reason as { readonly kind?: string; readonly code?: string };

            assert.equal(reason.kind, "DEPLOY_ERROR", JSON.stringify(oversized));
            assert.equal(reason.code, "VALUE_OVER_REGISTERED_LIMIT", JSON.stringify(oversized));
          }

          const events = await invariants.history(app, full);

          assert.equal(invariants.eventsOf(events, "SIGNAL_ACCEPTED_EVENT").length, 2, "a refused signal was written");

          const cancelled = await (app.cancel as unknown as (
            target: invariants.AnyWorkflowRunRef,
            options: { readonly runningSteps: H.RunningSteps; readonly reason: string },
          ) => Promise<{ readonly kind: string }>).call(app, full, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "done",
          });

          assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
          const fullEnd = await helpers.waitForEnd(app, full, { bound: harness.STEP_BOUND });
          const fullValue = fullEnd as { readonly kind: string; readonly reason?: { readonly kind: string; readonly code?: string } };

          assert.equal(fullValue.kind, "NOT_COMPLETED", JSON.stringify(fullEnd));
          assert.equal(fullValue.reason?.kind, "CANCELLED", JSON.stringify(fullEnd));
          assert.equal(fullValue.reason?.code, "CANCELLED_BY_OPERATOR", JSON.stringify(fullEnd));
          await ledger.openGate(url, `hold:${FULL}`);

          // The crash seller takes a second Quote and ends with no reply to it; every seller that ran to its end
          // completed.
          const secondQuote = await app.signal(crashSeller, Quote, { item: CRASH });

          assert.equal(secondQuote.kind, "SIGNALED", JSON.stringify(secondQuote));

          if (secondQuote.kind !== "SIGNALED") {
            return;
          }

          const secondReply = await waitReply(app, secondQuote.sent, harness.STEP_BOUND);

          assert.equal(secondReply.kind, "REPLY_NOT_COMING", JSON.stringify(secondReply));
          const completedEnds: [invariants.AnyWorkflowRunRef, unknown][] = [[full, fullEnd]];

          for (const [run, item] of [[crashSeller, CRASH], [two, TWO], [unasked, UNASKED]] as const) {
            const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

            assert.deepEqual(end, { kind: "COMPLETED", value: { item } });
            completedEnds.push([run, end]);
            const state = await app.state(run);

            assert.equal(state.kind, "FOUND", JSON.stringify(state));

            if (state.kind === "FOUND") {
              assert.ok(
                state.value.state.kind === "ENDED" && state.value.state.end === "COMPLETED",
                JSON.stringify(state.value.state),
              );
            }

            await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
            await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
          }

          await invariants.checkWorkflowNotCompleted(
            app,
            full,
            "CANCELLED",
            "CANCELLED",
            "CANCELLED_BY_OPERATOR",
          );
          await helpers.checkFreshAppReads(prog.definitions, url, completedEnds);

          // signals_once for every seller; the unconsumed Quotes of full and unasked stay in their buffers at the end.
          const consumed = invariants.SignalResolution.CONSUMED;
          const left = invariants.SignalResolution.NOT_CONSUMED_AT_END;

          await invariants.checkSignalsOnce(app, crashSeller, [
            [crashSignal.sent.delivery, consumed],
            [secondQuote.sent.delivery, consumed],
          ]);
          await invariants.checkSignalsOnce(app, two, [
            [one.sent.delivery, consumed],
            [twoMore.sent.delivery, consumed],
          ]);
          await invariants.checkSignalsOnce(app, unasked, [["BUFFERED", left]]);
          await invariants.checkSignalsOnce(app, full, [
            ["BUFFERED", left],
            ["BUFFERED", left],
          ]);

          // The held and priced task runs each have one ended attempt: the held and used ones completed; full's hold
          // attempt was cancelled with its run.
          for (const [run, step, definition] of [[two, 2, prog.price], [unasked, 1, prog.hold]] as const) {
            const taskRun = await helpers.childRun(app, run, step, definition, { what: `step ${String(step)}` });
            const taskAttempts = await invariants.attempts(app, taskRun as invariants.AnyTaskRunRef);

            assert.equal(taskAttempts.length, 1, JSON.stringify(taskAttempts));
            const only = taskAttempts[0];

            assert.ok(only !== undefined && only.kind === "ENDED", JSON.stringify(taskAttempts));

            if (only !== undefined && only.kind === "ENDED") {
              assert.equal(only.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(only));
            }
          }

          const fullHold = await helpers.childRun(app, full, 1, prog.hold, { what: "full hold step" });
          const fullHoldAttempts = await invariants.attempts(app, fullHold as invariants.AnyTaskRunRef);

          assert.equal(fullHoldAttempts.length, 1, JSON.stringify(fullHoldAttempts));
          const onlyHoldAttempt = fullHoldAttempts[0];

          assert.ok(onlyHoldAttempt !== undefined && onlyHoldAttempt.kind === "ENDED", JSON.stringify(fullHoldAttempts));

          if (onlyHoldAttempt === undefined || onlyHoldAttempt.kind !== "ENDED") {
            throw new Error(`full hold attempt is not ended: ${JSON.stringify(onlyHoldAttempt)}`);
          }

          assert.notEqual(onlyHoldAttempt.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(onlyHoldAttempt));

          // crash_traceable: the price attempt that the kill ended was lost with the killed worker and retried once.
          const priceRun = await helpers.childRun(app, crashSeller, 2, prog.price, { what: "price step" });

          assert.equal(
            invariants.checkLostThenRetried(await invariants.attempts(app, priceRun as invariants.AnyTaskRunRef), {
              worker: killedWorker,
              subject: "price",
            }),
            1,
          );
          await invariants.checkTokensGrow(url, "price");
          await invariants.checkLostWakeUps(app, crashSeller, killedWorker, { requireLoss: false });
          await invariants.checkEffectsOnce(url, {
            price: new Set([CRASH, TWO]),
            hold: new Set([UNASKED]),
          });
          await invariants.checkBodyStarts(url, {
            [invariants.pairKey("price", CRASH)]: 2,
            [invariants.pairKey("price", TWO)]: 1,
            [invariants.pairKey("hold", UNASKED)]: 1,
            [invariants.pairKey("hold", FULL)]: 1,
          });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 360_000);
  }

  test("sig_04_bug_a_buyer_signals_its_seller_and_waits_for_the_reply_through_recorded_calls", async () => {
    await harness.withScenario("sig04_buyer", async ({ url, workers }) => {
      const prog = program("shared_async");

      workers.start("quotes:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        await ledger.openGate(url, "price:b1");
        const buyer = await startWorkflow(app, prog.buyer, { label: "b1" });
        const end = await helpers.waitForEnd(app, buyer, { bound: harness.STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: offerFor("b1") }, JSON.stringify(end));
      });
    });
  });

  test("sig_04_a_durable_body_starts_a_seller_with_a_signal_and_waits_for_the_reply", async () => {
    await harness.withScenario("sig04_buyer_or_start", async ({ url, workers }) => {
      const prog = program("shared_async");

      workers.start("quotes:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        await ledger.openGate(url, "price:or1");
        const buyer = await startWorkflow(app, prog.buyerOrStart, { label: "or1" });
        const end = await helpers.waitForEnd(app, buyer, { bound: harness.STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: offerFor("or1") }, JSON.stringify(end));
      });
    });
  });

  test("sig_04_bug_the_history_of_a_run_that_ends_with_an_untaken_reply_signal_is_readable", async () => {
    await harness.withScenario("sig04_history", async ({ url, workers }) => {
      const prog = program("shared_async");

      workers.start("quotes:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const run = await startWorkflow(app, prog.seller, { item: UNASKED, plan: "ends_unasked" });

        await helpers.waitBodyKeys(url, "hold", new Set([UNASKED]));
        const sent = await app.signal(run, Quote, { item: UNASKED });

        assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
        await ledger.openGate(url, `hold:${UNASKED}`);
        await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });
        const events = await invariants.history(app, run);

        assert.equal(invariants.eventsOf(events, "SIGNAL_NOT_CONSUMED_AT_END_EVENT").length, 1);
      });
    });
  });
});
