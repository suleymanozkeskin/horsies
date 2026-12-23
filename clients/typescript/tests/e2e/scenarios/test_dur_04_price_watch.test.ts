// Scenario DUR-04 (durable): recorded values, published values and change waits survive a crash; an oversized
// published value quarantines.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { MODES } from "./programs/common.ts";
import {
  BULK,
  PERSIST_GATE,
  QUOTE,
  QUOTE_COUNT,
  STORED_VALUE_LIMIT_BYTES,
  WATCH,
  argsKey,
  bandKey,
  program,
  quoteGate,
  type PeerOut,
  type PersistIn,
  type Watch,
} from "./programs/price_watch.ts";

const SKU = "s1";
const OVERSIZE_SKU = "big";

function pidsOf(worker: harness.WorkerProcess): Set<number> {
  return new Set([worker.pid, ...worker.descendants()]);
}

function kindsOfSteps(steps: readonly H.StepFacts[]): Record<string, number> {
  const counted: Record<string, number> = {};

  for (const step of steps) {
    counted[step.kind] = (counted[step.kind] ?? 0) + 1;
  }

  return counted;
}

function endedStepRun(
  found: unknown,
  subject: string,
): H.TaskRunId | H.WorkflowRunId {
  const read = found as {
    readonly kind: string;
    readonly value?: { readonly facts?: H.StepFacts };
  };

  assert.equal(read.kind, "FOUND", `${subject}: ${JSON.stringify(found)}`);
  const facts = read.value?.facts;

  assert.ok(facts !== undefined && facts.state === "ENDED", `${subject}: ${JSON.stringify(facts)}`);
  // guarantee: P8-5
  assert.equal(facts.run.kind, "RUN", `${subject}: ${JSON.stringify(facts.run)}`);

  if (facts.run.kind !== "RUN") {
    throw new Error(`${subject}: step has no run`);
  }

  return facts.run.run;
}

describe("DUR-04 recorded time ids values and change waits survive a crash and an oversized publish quarantines", () => {
  for (const mode of MODES) {
    test(`dur_04_recorded_time_ids_values_and_change_waits_survive_a_crash_and_an_oversized_publish_quarantines [${mode}]`, async () => {
      await harness.withScenario("dur04_price_watch", async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `price_watch:${mode}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await harness.liveWorkerId(app, first.pid);

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.priceWatch, { sku: SKU, oversize: false })
          );

          // guarantee: R17p
          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const run = started.run;

          // The feed publishes quote 1 at once; quotes 2 and 3 follow their gates, one change wait each.
          const waitsEnded = async (count: number): Promise<boolean | undefined> => {
            const steps = await invariants.steps(app, run);

            const ended = steps.filter(
              (step) => step.kind === "WAIT_FOR_FIRST" && step.state === "ENDED",
            ).length;

            return ended >= count ? true : undefined;
          };

          await harness.waitUntil(() => waitsEnded(1), {
            bound: harness.STEP_BOUND,
            what: "the wait for quote 1 ended",
          });

          const progress = await app.waitPublished(run, WATCH, { maxWait: H.Duration.microseconds(0) });

          assert.ok(progress.kind === "SEEN" && progress.value === 1, JSON.stringify(progress));

          for (let number = 2; number <= QUOTE_COUNT; number += 1) {
            // The wait is open before its quote comes: a later wake-up ends it, and replays the body from its first line.
            await helpers.waitForOpenStep(app, run, "WAIT_FOR_FIRST", { what: `the wait for quote ${String(number)} open` });
            await ledger.openGate(url, quoteGate(number));

            try {
              await harness.waitUntil(() => waitsEnded(number), {
                bound: harness.STEP_BOUND,
                what: `the wait for quote ${String(number)} ended`,
              });
            } catch (error) {
              throw new Error(
                `${error instanceof Error ? error.message : String(error)}: ${await helpers.describeRun(app, run)}; ledger ${JSON.stringify(await ledger.bodyStarts(url))}`,
                { cause: error },
              );
            }
          }

          // The peer's state and end waits end after its 2 s sleep; persist then stands at its gate.
          const persistStands = async (): Promise<boolean | undefined> =>
            (await ledger.bodyStarts(url, "persist")).length > 0 ? true : undefined;

          await harness.waitUntil(persistStands, {
            bound: H.Duration.milliseconds(harness.durationMs(harness.STEP_BOUND) + 10_000),
            what: "persist standing at its gate",
          });

          const firstTry = await ledger.bodyStarts(url, "persist");
          const firstPids = pidsOf(first);

          // guarantee: T03p
          assert.equal(firstTry.length, 1, JSON.stringify(firstTry));
          // guarantee: D30p
          assert.ok(firstTry[0] !== undefined && firstPids.has(firstTry[0].pid), JSON.stringify(firstTry));

          // The wake-ups that ended the waits for quotes 2 and 3 replayed the record and the publish of the first
          // wake-up. The body stands in persist, before its second publish.
          const endedWakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");

          assert.ok(endedWakeUps.length >= QUOTE_COUNT - 1, JSON.stringify(endedWakeUps));
          const bandCalls = await ledger.bodyStarts(url, "band");

          // guarantee: D29p
          assert.equal(bandCalls.length, 1, `a replay called the recorded function: ${JSON.stringify(bandCalls)}`);

          const afterReplays = await app.waitPublished(run, WATCH, {
            after: progress.token,
            maxWait: H.Duration.microseconds(0),
          });

          // guarantee: D28p
          assert.equal(afterReplays.kind, "NO_NEW_VALUE_YET", `a replay published again: ${JSON.stringify(afterReplays)}`);
          await first.killTree();
          const second = workers.start(locator, { name: "w2" });

          await harness.liveWorkerId(app, second.pid);
          await ledger.openGate(url, PERSIST_GATE);
          const end = await helpers.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND });

          assert.equal((end as { readonly kind: string }).kind, "COMPLETED", `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`);

          if ((end as { readonly kind: string }).kind !== "COMPLETED") {
            return;
          }

          const watch = (end as { readonly value: Watch }).value;

          // The specification: the sku, the band of the one call of the recorded function, the quotes in order, the
          // peer's output; t0 and the id are recorded values that no replay changes, so both tries of persist received
          // exactly these.
          assert.equal(watch.sku, SKU, JSON.stringify(watch));
          // guarantee: D29p
          assert.equal(bandKey(SKU, watch.band), bandCalls[0]?.key, JSON.stringify(watch));
          assert.deepEqual(watch.quotes, Array.from({ length: QUOTE_COUNT }, (_, n) => n + 1), JSON.stringify(watch));
          assert.deepEqual(watch.peer, { sku: SKU } satisfies PeerOut, JSON.stringify(watch));
          const received: PersistIn = { sku: SKU, t0: watch.t0, ref: watch.ref, band: watch.band };
          const state = await app.state(run);

          assert.equal(state.kind, "FOUND", JSON.stringify(state));

          if (state.kind !== "FOUND") {
            return;
          }

          const endAt = mix.endEventTime(await invariants.history(app, run));
          const t0Date = watch.t0.toDate();

          assert.ok(state.value.startedAt.getTime() <= t0Date.getTime(), `${state.value.startedAt.toISOString()} > ${t0Date.toISOString()}`);
          assert.ok(t0Date.getTime() <= endAt.getTime(), `${t0Date.toISOString()} > ${endAt.toISOString()}`);

          // outcome_everywhere.
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
          await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);

          // effects_once, bodies_bounded: persist started twice (one try lost), each try with the same recorded values;
          // the recorded function ran once, over the replay in the process of the new worker too.
          await invariants.checkEffectsOnce(url, {
            persist: new Set([SKU]),
            quotes: new Set(Array.from({ length: QUOTE_COUNT }, (_, n) => `${SKU}-${String(n + 1)}`)),
          });

          const expectedStarts: Record<string, number> = {
            [invariants.pairKey("band", bandKey(SKU, watch.band))]: 1,
            [invariants.pairKey("persist", SKU)]: 2,
            [invariants.pairKey("persist_args", argsKey(received))]: 2,
          };

          for (let number = 1; number <= QUOTE_COUNT; number += 1) {
            expectedStarts[invariants.pairKey("quotes", `${SKU}-${String(number)}`)] = 1;
          }

          await invariants.checkBodyStarts(url, expectedStarts);

          // history_matches_effects: the steps in program order and the published values.
          const steps = await invariants.steps(app, run);
          const kinds = kindsOfSteps(steps);

          assert.deepEqual(kinds, {
            RECORDED_VALUE: 3,
            PUBLISHED_VALUE: 2,
            SEND: 1,
            WAIT_FOR_FIRST: QUOTE_COUNT + 2,
            START: 1,
            INLINE_TASK: 2,
          }, JSON.stringify(kinds));
          const publishedSteps = steps.filter((step) => step.kind === "PUBLISHED_VALUE");

          assert.deepEqual(
            publishedSteps.map((step) => [step.number, step.kind]),
            [[4, "PUBLISHED_VALUE"], [14, "PUBLISHED_VALUE"]],
            JSON.stringify(publishedSteps),
          );

          for (const step of publishedSteps) {
            assert.equal(step.state, "ENDED", JSON.stringify(step));

            if (step.state === "ENDED") {
              assert.equal(step.end, "COMPLETED", JSON.stringify(step));
              assert.equal(step.run.kind, "NO_RUN", JSON.stringify(step));
            }
          }

          const published = await app.published(run, WATCH);

          assert.deepEqual(published, { kind: "PUBLISHED", value: 2 }, JSON.stringify(published));

          const lastProgress = await app.waitPublished(run, WATCH, {
            after: progress.token,
            maxWait: H.Duration.microseconds(0),
          });

          // guarantee: D28p
          assert.ok(
            lastProgress.kind === "SEEN" && lastProgress.value === 2 && lastProgress.skipped === 0,
            `the second publish of the body is not the next one after the first: ${JSON.stringify(lastProgress)}`,
          );

          const inlineNumbers = steps.filter((step) => step.kind === "INLINE_TASK").map((step) => step.number);

          assert.equal(inlineNumbers.length, 2, JSON.stringify(inlineNumbers));
          const lostStep = await app.step(run, inlineNumbers[0] ?? 0, prog.persist);

          assert.equal(lostStep.kind, "FOUND", JSON.stringify(lostStep));

          if (lostStep.kind === "FOUND") {
            const lost = lostStep.value.outcome as {
              readonly kind?: string;
              readonly reason?: { readonly kind?: string; readonly code?: string };
            };

            assert.equal(lost.kind, "NOT_COMPLETED", JSON.stringify(lost));
            assert.equal(lost.reason?.kind, "SYSTEM_FAILURE", JSON.stringify(lost));
            assert.equal(lost.reason?.code, "ATTEMPT_LOST_WITH_WORKER", JSON.stringify(lost));
          }

          const doneStep = await app.step(run, inlineNumbers[1] ?? 0, prog.persist);

          assert.equal(doneStep.kind, "FOUND", JSON.stringify(doneStep));

          if (doneStep.kind === "FOUND") {
            assert.equal(doneStep.value.outcome?.kind, "COMPLETED", JSON.stringify(doneStep.value.outcome));
          }

          const feedSteps = steps.filter((step) => step.kind === "SEND");

          assert.equal(feedSteps.length, 1, JSON.stringify(feedSteps));
          const feedNumber = feedSteps[0]?.number;

          assert.ok(feedNumber !== undefined, "no send step");
          const sendStep = await app.step(run, feedNumber, prog.quoteFeed);

          assert.equal(sendStep.kind, "FOUND", JSON.stringify(sendStep));
          const feedRunId = endedStepRun(sendStep, "quote_feed step");
          const feed = prog.quoteFeed.ref(feedRunId as H.TaskRunId);
          const feedEnd = await app.wait(feed, { maxWait: H.Duration.microseconds(0) });

          assert.deepEqual(feedEnd, { kind: "COMPLETED", value: { sku: SKU } }, JSON.stringify(feedEnd));
          const feedState = await app.state(feed);

          assert.equal(feedState.kind, "FOUND", JSON.stringify(feedState));

          if (feedState.kind === "FOUND") {
            assert.ok(
              feedState.value.state.kind === "ENDED" && feedState.value.state.end === "COMPLETED",
              JSON.stringify(feedState),
            );
          }

          const feedPublished = await app.published(feed, QUOTE);

          assert.deepEqual(feedPublished, { kind: "PUBLISHED", value: QUOTE_COUNT }, JSON.stringify(feedPublished));
          await invariants.checkOrigin(app, feed, {
            kind: "SENT_BY_RUN",
            run: run.id,
            step: feedNumber,
          });
          const feedAttempts = await invariants.attempts(app, feed);

          assert.equal(feedAttempts.length, 1, JSON.stringify(feedAttempts));
          const feedAttempt = feedAttempts[0];

          assert.ok(feedAttempt !== undefined && feedAttempt.kind === "ENDED", JSON.stringify(feedAttempts));

          if (feedAttempt !== undefined && feedAttempt.kind === "ENDED") {
            assert.equal(feedAttempt.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(feedAttempt));
          }

          const peers = await app.ops.listRuns(H.RunFilter.workflowRuns({ workflow: prog.peer }), {
            pageSize: invariants.PAGE_SIZE,
          });

          assert.equal(peers.kind, "FOUND", JSON.stringify(peers));
          assert.equal(peers.kind === "FOUND" ? peers.value.items.length : -1, 1, JSON.stringify(peers));
          const peerItem = peers.kind === "FOUND" ? peers.value.items[0] : undefined;

          assert.ok(peerItem !== undefined, "no peer run");
          const peer = prog.peer.ref(peerItem.run as H.WorkflowRunId);
          const peerEnd = await app.wait(peer, { maxWait: H.Duration.microseconds(0) });

          assert.deepEqual(peerEnd, { kind: "COMPLETED", value: { sku: SKU } }, JSON.stringify(peerEnd));
          await invariants.checkWorkflowEnd(app, peer, "COMPLETED", peerEnd);
          await invariants.checkOrigin(app, peer, { kind: "SENT_BY_RUN", run: run.id, step: 9 });

          // crash_traceable: the lost try names the killed worker; no wake-up end names another worker as lost.
          const lostRunId = endedStepRun(lostStep, "lost persist step");
          const lostRef = prog.persist.ref(lostRunId as never);
          const lostAttempts = await invariants.attempts(app, lostRef);

          assert.equal(lostAttempts.length, 1, JSON.stringify(lostAttempts));
          const lostAttempt = lostAttempts[0];

          assert.ok(lostAttempt !== undefined && lostAttempt.kind === "ENDED", JSON.stringify(lostAttempts));

          if (lostAttempt !== undefined && lostAttempt.kind === "ENDED") {
            assert.equal(lostAttempt.end.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(lostAttempt));

            if (lostAttempt.end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
              assert.equal(lostAttempt.end.code, "ATTEMPT_LOST_WITH_WORKER", JSON.stringify(lostAttempt));
              assert.equal(lostAttempt.end.endedBy, "RECOVERY", JSON.stringify(lostAttempt));
            }

            assert.ok(invariants.isSameId(lostAttempt.worker, killedWorker), JSON.stringify(lostAttempt));
          }

          const doneRunId = endedStepRun(doneStep, "done persist step");
          const doneRef = prog.persist.ref(doneRunId as never);
          const doneAttempts = await invariants.attempts(app, doneRef);

          assert.equal(doneAttempts.length, 1, JSON.stringify(doneAttempts));
          const doneAttempt = doneAttempts[0];

          assert.ok(doneAttempt !== undefined && doneAttempt.kind === "ENDED", JSON.stringify(doneAttempts));

          if (doneAttempt !== undefined && doneAttempt.kind === "ENDED") {
            assert.equal(doneAttempt.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(doneAttempt));
          }

          const lostWakeUps = await invariants.checkLostWakeUps(app, run, killedWorker);

          assert.ok(
            lostWakeUps >= 1,
            `the kill of the worker running the inline step lost ${String(lostWakeUps)} wake-ups`,
          );

          // No quarantine: the replay after the crash read the recorded values and the recorded waits.
          const causes = await invariants.stateCauses(app, run);

          assert.ok(!causes.some((cause) => cause.includes("QUARANTINE")), JSON.stringify(causes));
          await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });

          // The oversize run: the published value is over the stored-value limit, so the run is quarantined.
          const big = await harness.whenRangeOpen(() =>
            app.start(prog.priceWatch, { sku: OVERSIZE_SKU, oversize: true })
          );

          assert.equal(big.kind, "STARTED", JSON.stringify(big));

          if (big.kind !== "STARTED") {
            return;
          }

          const status = await harness.waitUntil(
            async () => {
              const read = await app.state(big.run);

              assert.equal(read.kind, "FOUND", JSON.stringify(read));

              if (read.kind !== "FOUND") {
                return undefined;
              }

              const held = read.value.state;

              return held.kind === "QUARANTINED" ? held : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the oversize run quarantined" },
          );

          assert.deepEqual(await app.published(big.run, BULK), { kind: "NOT_PUBLISHED_YET" }, "the oversize value was published");
          assert.deepEqual(await app.published(big.run, WATCH), { kind: "PUBLISHED", value: 1 });
          assert.equal(status.quarantine.reason, "WORKFLOW_CODE_RAISED", JSON.stringify(status));
          const detail = status.quarantine.detail;

          assert.ok(
            detail.includes("VALUE_TOO_LARGE") && detail.includes(`limit of ${String(STORED_VALUE_LIMIT_BYTES)} bytes`),
            detail,
          );

          const cancelled = await (app.cancel as unknown as (
            target: invariants.AnyWorkflowRunRef,
            options: { readonly runningSteps: H.RunningSteps; readonly reason: string },
          ) => Promise<{ readonly kind: string }>).call(app, big.run, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "scenario end",
          });

          assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
          const bigEnd = await helpers.waitForEnd(app, big.run, { bound: harness.STEP_BOUND });

          const bigValue = bigEnd as {
            readonly kind: string;
            readonly reason?: { readonly kind: string; readonly code?: string };
          };

          assert.equal(bigValue.kind, "NOT_COMPLETED", JSON.stringify(bigEnd));
          assert.equal(bigValue.reason?.kind, "CANCELLED", JSON.stringify(bigEnd));
          assert.equal(bigValue.reason?.code, "CANCELLED_BY_OPERATOR", JSON.stringify(bigEnd));
          await invariants.checkWorkflowEnd(app, big.run, "CANCELLED", bigEnd);
          await invariants.checkOrigin(app, big.run, { kind: "SENT_BY_CALLER" });
          await helpers.checkFreshAppReads(prog.definitions, url, [
            [run, end],
            [feed, feedEnd],
            [peer, peerEnd],
            [big.run, bigEnd],
          ]);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }
});
