// Scenario DUR-01 (durable): order fulfilment on live workers, a worker killed while one order sleeps and another ships.
// A durable body here returns the NOT_COMPLETED outcome of a step: the run ends FAILED with FAILED_OUTCOME_RETURNED
// (regression test of the returned failed outcome: test_ts_bug_returned_failed_outcome.test.ts).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersI from "./helpers_i.ts";
import { readRows, runUuid, waitForStepAtRest, withRunLockHeld } from "./helpers_run_lock.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import { microsOf } from "./time.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import * as qc from "./programs/queue_claims.ts";
import { MODES } from "./programs/common.ts";
import { gateName } from "./programs/gated.ts";
import {
  COOL_OFF,
  PAID_ORDER_WINDOW_SECONDS,
  PAYMENT_WINDOW_SECONDS,
  PaymentConfirmed,
  program,
  shipGate,
  type OrderInput,
} from "./programs/orders.ts";
import * as win from "./programs/signal_window.ts";

const ORDERS: Record<string, OrderInput> = {
  A: { orderId: "A", inventoryBusyOnce: true, carrierRejects: false, paymentWindowSeconds: PAID_ORDER_WINDOW_SECONDS },
  B: { orderId: "B", inventoryBusyOnce: false, carrierRejects: true, paymentWindowSeconds: PAID_ORDER_WINDOW_SECONDS },
  C: { orderId: "C", inventoryBusyOnce: false, carrierRejects: false, paymentWindowSeconds: PAYMENT_WINDOW_SECONDS },
  D: { orderId: "D", inventoryBusyOnce: false, carrierRejects: false, paymentWindowSeconds: PAID_ORDER_WINDOW_SECONDS },
};
/** A ships after one InventoryBusy; B is rejected by the carrier; C never gets a payment; D's ship attempt is lost. */

const EXPECTED_EFFECTS: Record<string, ReadonlySet<string>> = {
  reserve: new Set(["A", "B", "C", "D"]),
  release: new Set(["B", "C", "D"]),
  refund: new Set(["B", "D"]),
  ship: new Set(["A"]),
};

const EXPECTED_BODY_STARTS: Record<string, number> = Object.fromEntries(
  ([["reserve", "A", 2], ["reserve", "B", 1], ["reserve", "C", 1], ["reserve", "D", 1],
    ["ship", "A", 1], ["ship", "B", 1], ["ship", "D", 1],
    ["release", "B", 1], ["release", "C", 1], ["release", "D", 1],
    ["refund", "B", 1], ["refund", "D", 1]] as const).map(([body, key, count]) => [
      invariants.pairKey(body, key), count,
    ]),
);

type AnyAck = { readonly recordedAt: H.Instant };

async function signalPayment(app: H.Perennial, run: invariants.AnyDurableRunRef, orderId: string): Promise<H.SignalAwaitingReply<AnyAck>> {
  await helpers.waitForOpenStep(app, run, "WAIT_FOR_FIRST", {
    what: `order ${orderId} waiting for its payment`,
  });
  const sent = await app.signal(run, PaymentConfirmed, { paymentId: `pay-${orderId}` }, { matchKey: orderId });

  // guarantee: D01p
  assert.equal(sent.kind, "SIGNALED", `signal to ${orderId}: ${JSON.stringify(sent)}`);

  if (sent.kind !== "SIGNALED") {
    throw new Error(`signal to ${orderId} failed: ${JSON.stringify(sent)}`);
  }

  return sent.sent as H.SignalAwaitingReply<AnyAck>;
}

async function readAck(app: H.Perennial, handle: H.SignalAwaitingReply<AnyAck>, orderId: string): Promise<AnyAck> {
  const replied = await app.waitReply(handle, { maxWait: harness.STEP_BOUND });

  // guarantee: D21p
  assert.equal(replied.kind, "REPLIED", `order ${orderId}: reply read ${JSON.stringify(replied)}`);

  if (replied.kind !== "REPLIED") {
    throw new Error(`order ${orderId}: reply read ${JSON.stringify(replied)}`);
  }

  return replied.value as AnyAck;
}

function lostAttemptIsRecovered(
  facts: readonly H.AttemptFacts[],
  worker: H.WorkerId,
  subject: string,
): void {
  // guarantee: D22p
  assert.equal(facts.length, 1, `${subject}: ${String(facts.length)} attempts, expected one: ${JSON.stringify(facts)}`);

  const attempt = facts[0];

  // guarantee: D05p
  assert.ok(attempt !== undefined, `${subject}: no attempt`);
  // guarantee: R14p
  assert.equal(attempt.kind, "ENDED", `${subject}: ${JSON.stringify(attempt)}`);

  if (attempt.kind !== "ENDED") {
    return;
  }

  const end = attempt.end;

  // guarantee: D24p
  assert.equal(end.kind, "ATTEMPT_ENDED_BY_ENGINE", `${subject}: ${JSON.stringify(end)}`);

  if (end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
    // guarantee: D25p
    assert.equal(end.code, "ATTEMPT_LOST_WITH_WORKER", `${subject}: ${JSON.stringify(end)}`);
    // guarantee: D36p
    assert.equal(end.endedBy, "RECOVERY", `${subject}: ${JSON.stringify(end)}`);
  }

  assert.equal(attempt.worker.toText(), worker.toText(), `${subject}: lost on ${attempt.worker.toText()}, the killed worker is ${worker.toText()}`);
}

describe("DUR-01 orders pay, cool off and ship through a kill with compensation", () => {
  for (const mode of MODES) {
    test(`dur_01_orders_pay_cool_off_and_ship_through_a_kill_with_compensation [${mode}]`, async () => {
      await harness.withScenario("dur01_orders", async ({ url, workers }) => {
        const prog = program(mode);
        const first = workers.start(`orders:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await harness.liveWorkerId(app, first.pid);
          const runs = new Map<string, invariants.AnyDurableRunRef>();

          for (const [orderId, order] of Object.entries(ORDERS)) {
            const started = await harness.whenRangeOpen(() => app.start(prog.processOrder, order));

            // guarantee: RR4
            assert.equal(started.kind, "STARTED", JSON.stringify(started));

            if (started.kind !== "STARTED") {
              return;
            }

            runs.set(orderId, started.run);
          }

          // D is paid first: its cool-off ends while A and B are paid, so the kill finds D's ship body at its gate
          // while A and B sleep.
          const handles = new Map<string, H.SignalAwaitingReply<AnyAck>>();
          const runD = runs.get("D");

          assert.ok(runD !== undefined, "missing D");
          handles.set("D", await signalPayment(app, runD, "D"));

          await harness.waitUntil(
            async () => ((await ledger.bodyStarts(url, "ship")).some((start) => start.key === "D") ? true : undefined),
            {
              bound: H.Duration.milliseconds(harness.durationMs(harness.STEP_BOUND) + harness.durationMs(COOL_OFF)),
              what: "D's ship body at its gate",
            },
          );

          for (const orderId of ["A", "B"]) {
            const run = runs.get(orderId);

            assert.ok(run !== undefined, `missing ${orderId}`);
            handles.set(orderId, await signalPayment(app, run, orderId));
          }

          await harness.waitUntil(
            async () => {
              for (const orderId of ["A", "B"]) {
                const run = runs.get(orderId);

                assert.ok(run !== undefined, `missing ${orderId}`);

                if (!await helpers.suspendedInStepOfKind(app, run, "SLEEP")) {
                  return undefined;
                }
              }

              return true;
            },
            { bound: harness.STEP_BOUND, what: "A and B asleep in their cool-off" },
          );

          const aWakeUps = invariants.eventsOf(
            await invariants.history(app, runs.get("A")!),
            "WAKE_UP_ENDED_EVENT",
          );

          const lastAWakeUp = aWakeUps[aWakeUps.length - 1];

          assert.ok(
            aWakeUps.length > 0 && lastAWakeUp !== undefined && lastAWakeUp.endedHow === "RE_ARMED",
            JSON.stringify(aWakeUps),
          );

          if (lastAWakeUp === undefined) {
            throw new Error(`no wake-up end of A: ${JSON.stringify(aWakeUps)}`);
          }

          assert.ok(lastAWakeUp.endedAt.toDate().getTime() <= Date.now(), JSON.stringify(lastAWakeUp));
          const killedPids = new Set([first.pid, ...first.descendants()]);
          const killTime = new Date();

          await first.killTree();
          const shipStartsAtKill = await ledger.bodyStarts(url, "ship");

          assert.deepEqual(
            shipStartsAtKill.map((start) => start.key),
            ["D"],
            `only the ship body of D may have started at the kill (the cool-off of A or B ended before it): ${JSON.stringify(shipStartsAtKill)}`,
          );

          const shipStart = shipStartsAtKill[0];

          assert.ok(shipStart !== undefined && killedPids.has(shipStart.pid), "D's ship body did not run on the killed worker");

          const second = workers.start(`orders:${mode}`, { name: "w2" });
          const replacementStartedAt = new Date();

          await harness.liveWorkerId(app, second.pid);

          for (const orderId of Object.keys(ORDERS)) {
            await ledger.openGate(url, shipGate(orderId)); // D's gate opens too: its attempt is gone, no body starts
          }

          const ends = new Map<string, unknown>();

          for (const [orderId, run] of runs) {
            ends.set(orderId, await helpers.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND }));
          }

          // The outcomes, from the scenario's specification.
          assert.deepEqual(ends.get("A"), { kind: "COMPLETED", value: { orderId: "A" } });
          assert.deepEqual(ends.get("B"), { kind: "SHIPPING_FAILED", orderId: "B" });
          assert.deepEqual(ends.get("C"), { kind: "PAYMENT_EXPIRED", orderId: "C" });

          const lost = ends.get("D") as {
            readonly kind: string;
            readonly reason?: { readonly kind: string; readonly code?: string; readonly detail?: string };
          };

          assert.equal(lost.kind, "NOT_COMPLETED", JSON.stringify(lost));
          assert.equal(lost.reason?.kind, "FAILED_OUTCOME_RETURNED", JSON.stringify(lost));
          assert.equal(lost.reason?.code, "FAILED_OUTCOME_RETURNED", JSON.stringify(lost));
          assert.ok(
            lost.reason?.detail !== undefined && lost.reason.detail.includes("ATTEMPT_LOST_WITH_WORKER"),
            JSON.stringify(lost.reason?.detail),
          );

          // outcome_everywhere: wait, state, history end event, the step of each run, and a fresh app.
          const expectedKinds: Record<string, H.RunEndKind> = {
            A: "COMPLETED",
            B: "FAILED",
            C: "FAILED",
            D: "FAILED",
          };

          for (const [orderId, run] of runs) {
            const kind = expectedKinds[orderId];

            assert.ok(kind !== undefined, `missing kind of ${orderId}`);
            await invariants.checkWorkflowEnd(app, run, kind, ends.get(orderId));
          }

          await helpers.checkFreshAppReads(
            prog.definitions,
            url,
            Object.keys(ORDERS).map((orderId): [invariants.AnyWorkflowRunRef, unknown] => {
              const run = runs.get(orderId);

              assert.ok(run !== undefined, `missing ${orderId}`);

              return [run, ends.get(orderId)];
            }),
          );

          // The step runs of each order, by position in the program: reserve, then ship, then the compensations.
          const taskRuns = new Map<string, invariants.AnyTaskRunRef>();
          const taskSteps = new Map<string, number[]>();

          for (const [orderId, run] of runs) {
            taskSteps.set(orderId, await helpers.stepNumbersOfKind(app, run, "TASK"));
          }

          assert.deepEqual(
            Object.keys(ORDERS).map((orderId) => taskSteps.get(orderId)?.length),
            [2, 4, 2, 4],
          ); // A: reserve, ship; B: + release, refund

          // A: reserve, ship. B: reserve, ship, release, refund. C: reserve, release. D: reserve, ship, release, refund.
          const layout: Record<string, readonly (readonly [string, unknown])[]> = {
            A: [["reserve", prog.reserveStock], ["ship", prog.shipOrder]],
            B: [["reserve", prog.reserveStock], ["ship", prog.shipOrder], ["release", prog.releaseStock], ["refund", prog.refundPayment]],
            C: [["reserve", prog.reserveStock], ["release", prog.releaseStock]],
            D: [["reserve", prog.reserveStock], ["ship", prog.shipOrder], ["release", prog.releaseStock], ["refund", prog.refundPayment]],
          };

          for (const [orderId, steps] of Object.entries(layout)) {
            const run = runs.get(orderId);
            const numbers = taskSteps.get(orderId);

            assert.ok(run !== undefined && numbers !== undefined, `missing ${orderId}`);
            assert.equal(numbers.length, steps.length, `${orderId}: ${JSON.stringify(numbers)}`);

            for (const [index, entry] of steps.entries()) {
              const body = entry[0];
              const definition = entry[1];
              const number: number | undefined = numbers[index];

              assert.ok(number !== undefined, `${orderId} step ${String(index)} has no number`);
              const made = await invariants.stepRunId(app, run, number, definition);

              assert.ok(made !== undefined, `${orderId} step ${String(number)} (${body}) made no run`);
              const ref = definition as { ref(id: never): invariants.AnyTaskRunRef };

              taskRuns.set(invariants.pairKey(body, orderId), ref.ref(made as never));
            }
          }

          // effects_once, bodies_bounded, history_matches_effects, no_overlap.
          await invariants.checkEffectsOnce(url, EXPECTED_EFFECTS);
          await invariants.checkBodyStarts(url, EXPECTED_BODY_STARTS);
          await helpers.checkAttemptsMatchLedger(app, url, taskRuns);
          const reserveAttempts: Record<string, readonly H.AttemptFacts[]> = {};
          const shipAttempts: Record<string, readonly H.AttemptFacts[]> = {};

          for (const [label, taskRun] of taskRuns) {
            const [body, orderId] = invariants.decodePairKey(label);

            if (body === "reserve") {
              reserveAttempts[orderId] = await invariants.attempts(app, taskRun);
            } else if (body === "ship") {
              shipAttempts[orderId] = await invariants.attempts(app, taskRun);
            }
          }

          await invariants.checkTokensGrow(url, "reserve", { attemptsByKey: reserveAttempts });
          await invariants.checkTokensGrow(url, "ship", { attemptsByKey: shipAttempts });

          for (const [orderId, steps] of Object.entries(layout)) {
            const run = runs.get(orderId);
            const numbers = taskSteps.get(orderId);

            assert.ok(run !== undefined && numbers !== undefined, `missing ${orderId}`);
            assert.equal(numbers.length, steps.length, `${orderId}: ${JSON.stringify(numbers)}`);

            for (const [index, entry] of steps.entries()) {
              const body = entry[0];
              const definition = entry[1];
              const number: number | undefined = numbers[index];

              assert.ok(number !== undefined, `${orderId} step ${String(index)} has no number`);
              await invariants.checkCompletedIffEffect(app, url, run, number, definition, {
                effect: body,
                key: orderId,
              });
            }
          }

          // crash_traceable: D's ship attempt; no wake-up end names another worker than the killed one.
          const shipD = taskRuns.get(invariants.pairKey("ship", "D"));

          assert.ok(shipD !== undefined, "missing ship:D");
          lostAttemptIsRecovered(await invariants.attempts(app, shipD), killedWorker, "ship D");

          const dRun = runs.get("D");
          const dShipNumber = taskSteps.get("D")?.[1];

          assert.ok(dRun !== undefined && dShipNumber !== undefined, "missing D");

          const step = await (app.step as unknown as (
            run: invariants.AnyDurableRunRef,
            step: number,
            definition: unknown,
          ) => Promise<{ readonly kind: string; readonly value?: H.StepState<unknown, unknown> }>).call(
            app,
            dRun as invariants.AnyDurableRunRef,
            dShipNumber,
            prog.shipOrder,
          );

          assert.equal(step.kind, "FOUND", JSON.stringify(step));
          const stepValue = (step as { readonly value?: H.StepState<unknown, unknown> }).value;

          assert.notEqual(stepValue, undefined, "a FOUND ship step read has no value");
          const cause = (stepValue as H.StepState<unknown, unknown>).outcome as { readonly kind: string; readonly reason?: { readonly kind: string; readonly code?: string } };

          assert.equal(cause.kind, "NOT_COMPLETED", JSON.stringify(cause));
          assert.equal(cause.reason?.kind, "BUILT_IN_FAILURE", JSON.stringify(cause));
          assert.equal(cause.reason?.code, "ATTEMPT_LOST_WITH_WORKER", JSON.stringify(cause));

          const lostWakeUps = new Map<string, number>();

          for (const [orderId, run] of runs) {
            lostWakeUps.set(orderId, await invariants.checkLostWakeUps(app, run, killedWorker, { requireLoss: false }));
          }

          assert.equal(
            lostWakeUps.get("A"),
            0,
            `A's wake-up ended RE_ARMED before the kill (no seat held), so no wake-up of A reads WORKER_LOST: ${JSON.stringify(lostWakeUps)}`,
          );

          // A: reserve attempt 1 ended by the declared error INVENTORY_BUSY, attempt 2 completed.
          const reserveA = await invariants.attempts(app, taskRuns.get(invariants.pairKey("reserve", "A"))!);

          assert.equal(reserveA.length, 2, JSON.stringify(reserveA));
          const [firstAttempt, secondAttempt] = reserveA;

          assert.ok(firstAttempt !== undefined && secondAttempt !== undefined, "missing reserve:A attempts");
          assert.equal(firstAttempt.kind, "ENDED", JSON.stringify(firstAttempt));

          if (firstAttempt.kind === "ENDED") {
            assert.equal(firstAttempt.end.kind, "ATTEMPT_FAILED", JSON.stringify(firstAttempt.end));

            if (firstAttempt.end.kind === "ATTEMPT_FAILED") {
              assert.equal(firstAttempt.end.error.code, "INVENTORY_BUSY", JSON.stringify(firstAttempt.end));
            }
          }

          assert.equal(secondAttempt.kind, "ENDED", JSON.stringify(secondAttempt));

          if (secondAttempt.kind === "ENDED") {
            assert.equal(secondAttempt.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(secondAttempt.end));
          }

          // A: the cool-off is one SLEEP step that ran at least COOL_OFF, and it ended after the recovery of the worker.
          const records = await helpers.stepRecordTimes(app, runs.get("A")!, "SLEEP");
          const startedAt = records.filter(([, state]) => state === "STARTED").map(([at]) => at);
          const succeededAt = records.filter(([, state]) => state === "SUCCEEDED").map(([at]) => at);

          assert.equal(startedAt.length, 1, JSON.stringify(records));
          assert.equal(succeededAt.length, 1, JSON.stringify(records));
          assert.ok(
            (succeededAt[0] ?? 0) - (startedAt[0] ?? 0) >= harness.durationMs(COOL_OFF) * 1000,
            `A slept ${String(succeededAt[0])} - ${String(startedAt[0])}, the cool-off is ${String(harness.durationMs(COOL_OFF))} ms`,
          );
          assert.ok((succeededAt[0] ?? 0) >= microsOf(killTime), JSON.stringify([succeededAt[0], killTime]));
          assert.ok(
            (succeededAt[0] ?? 0) >= microsOf(replacementStartedAt),
            JSON.stringify([succeededAt[0], replacementStartedAt]),
          );
          assert.equal(await helpers.openStepOfKind(app, runs.get("A")!, "SLEEP"), false);

          // signals_once, and the reply of each paid order (the ack carries a time between the signal and the end).
          for (const orderId of ["A", "B", "D"]) {
            const run = runs.get(orderId);

            assert.ok(run !== undefined, `missing ${orderId}`);
            await invariants.checkSignalsOnce(app, run, [["DELIVERED", invariants.SignalResolution.CONSUMED]]);
            const handle = handles.get(orderId);

            assert.ok(handle !== undefined, `missing handle of ${orderId}`);
            const ack = await readAck(app, handle, orderId);
            const events = await invariants.history(app, run);
            const acceptedAt = events.find((entry) => entry.event.kind === "SIGNAL_ACCEPTED_EVENT")?.at;
            const endedAt = events.find((entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT")?.at;

            assert.ok(acceptedAt !== undefined && endedAt !== undefined, "missing signal events");
            const ackTime = ack.recordedAt.toDate().getTime();

            assert.ok(
              acceptedAt.toDate().getTime() <= ackTime && ackTime <= endedAt.toDate().getTime(),
              `${orderId}: accepted ${acceptedAt.toDate().toISOString()}, ack ${ack.recordedAt.toDate().toISOString()}, ended ${endedAt.toDate().toISOString()}`,
            );
            assert.equal(invariants.eventsOf(events, "SIGNAL_CONSUMED_EVENT").length, 1, JSON.stringify(events));
            assert.deepEqual(invariants.eventsOf(events, "SIGNAL_NOT_CONSUMED_AT_END_EVENT"), [], JSON.stringify(events));
          }

          await invariants.checkSignalsOnce(app, runs.get("C")!, []);

          // lineage and no_stuck_run.
          for (const run of runs.values()) {
            await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
          }

          for (const [label, taskRun] of taskRuns) {
            const [body, orderId] = invariants.decodePairKey(label);
            const state = await app.state(taskRun);

            assert.equal(state.kind, "FOUND", JSON.stringify(state));

            const numbers = taskSteps.get(orderId);

            assert.ok(numbers !== undefined, `missing steps of ${orderId}`);
            const index = (layout[orderId] ?? []).findIndex((entry) => entry[0] === body);
            const number = numbers[index];

            assert.ok(number !== undefined, `missing step ${body} of ${orderId}`);
            const parentRun = runs.get(orderId);

            assert.ok(parentRun !== undefined, `missing run of ${orderId}`);
            await invariants.checkOrigin(app, taskRun, { kind: "SENT_BY_RUN", runId: parentRun.id, step: number });
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }

  test("dur_01_a_queued_step_that_a_killed_worker_claimed_and_never_began_waits_again_and_runs_once", async () => {
    await harness.withScenario("dur01_claimed_step", async ({ url, workers }) => {
      const prog = qc.program();
      const holder = workers.start("queue_claim_prefetch_long_lease:shared_async", { name: "holder" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const holderId = await helpersH.liveWorkerId(app, holder.pid);

        await mix.sendTask(app, prog.hold, { key: "h" });
        await mix.waitBodyStarts(url, "hold", "h", 1);
        const run = await helpersH.startWorkflow(app, prog.runQuick, { key: "q" });
        const step = await mix.taskStepRun(app, run, 1, prog.quick);
        const claimedStatus = await helpers.taskStatusWithin(app, step, "CLAIMED", { bound: harness.STEP_BOUND });

        assert.ok(claimedStatus.kind === "OPEN" && claimedStatus.code === "CLAIMED", JSON.stringify(claimedStatus));
        const claimed = await invariants.attempts(app, step);

        assert.ok(
          claimed.length === 1 && claimed[0]?.kind === "OPEN" && claimed[0].beganAt === undefined,
          JSON.stringify(claimed),
        );

        // The peer recovers the work of the killed worker and takes none of it, so the step keeps the state that the
        // recovery gives it.
        const peer = workers.start("queue_claim_peer:shared_async", { name: "peer" });

        await helpersH.liveWorkerId(app, peer.pid);
        await holder.killParent();
        const status = await helpers.taskStatusWithin(app, step, "WAITING", { bound: harness.STEP_BOUND });

        // guarantee: D05p
        assert.ok(status.kind === "OPEN" && status.code === "WAITING", JSON.stringify(status));
        assert.equal((await helpersI.workerFacts(app, holderId)).state, "DECLARED_DEAD");
        // guarantee: D05p
        assert.deepEqual(
          await invariants.attempts(app, step),
          [],
          "the claim of the killed worker is read as an attempt of the step",
        );

        const last = workers.start("queue_claim_one_seat:shared_async", { name: "last" });
        const lastId = await helpersH.liveWorkerId(app, last.pid);

        await ledger.openGate(url, qc.holdGate("h"));
        const end = await helpers.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { key: "q" } }, JSON.stringify(end));
        await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
        const attempts = await invariants.attempts(app, step);

        assert.equal(attempts.length, 1, JSON.stringify(attempts));
        const attempt = helpersH.must(attempts[0], "the step has no attempt");

        // guarantee: D05p
        assert.equal(attempt.number, 1, JSON.stringify(attempt));
        assert.ok(attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED", JSON.stringify(attempt));
        assert.ok(invariants.isSameId(attempt.worker, lastId), JSON.stringify(attempt));
        const starts = await ledger.bodyStarts(url, "quick");

        assert.deepEqual(starts.map((start) => [start.key, start.attempt]), [["q", 1]], JSON.stringify(starts));
      });
    });
  }, 240_000);

  test("dur_01_an_err_return_stops_the_open_steps_before_the_run_fails", async () => {
    await harness.withScenario("dur01_err_stops_open", async ({ url, workers }) => {
      const prog = program("shared_async");
      const worker = workers.start("orders:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        const started = await harness.whenRangeOpen(() =>
          app.start(prog.errAfterStart, { orderId: "E1" })
        );

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;

        await harness.waitUntil(
          async () =>
            (await ledger.bodyStarts(url)).some((s) => s.body === "open_step" && s.key === "E1")
              ? true
              : undefined,
          { bound: harness.STEP_BOUND, what: "open_step standing at its gate" },
        );
        const signaled = await app.signal(run, PaymentConfirmed, { paymentId: "pay-E1" }, { matchKey: "E1" });

        assert.equal(signaled.kind, "SIGNALED", JSON.stringify(signaled));
        const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

        // guarantee: D36p
        assert.deepEqual(end, { kind: "SHIPPING_FAILED", orderId: "E1" }, JSON.stringify(end));
        const stepId = await invariants.stepRunId(app, run, 1, prog.openStep);

        assert.ok(stepId !== undefined, "no open_step run id");

        if (stepId === undefined) {
          return;
        }

        const stepRef = prog.openStep.ref(stepId as H.TaskRunId);
        const stepEnd = await helpers.waitForEnd(app, stepRef, { bound: harness.STEP_BOUND });

        // guarantee: D36p
        assert.ok(
          stepEnd.kind === "NOT_COMPLETED"
            && typeof stepEnd.reason === "object"
            && stepEnd.reason !== null
            && "kind" in stepEnd.reason
            && stepEnd.reason.kind === "CANCELLED"
            && "code" in stepEnd.reason
            && stepEnd.reason.code === "CANCELLED_BY_WORKFLOW_ENDING",
          JSON.stringify(stepEnd),
        );
        const effects = (await ledger.effects(url)).map((e) => `${e.effect}:${e.key}`);

        assert.ok(!effects.includes("open_step:E1"), JSON.stringify(effects));
        assert.ok(effects.includes("open_step_stop:E1:WORKFLOW_RUN_ENDING"), JSON.stringify(effects));
        const runEvents = await invariants.history(app, run);
        const endedEntry = runEvents.find((entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT");

        assert.ok(endedEntry !== undefined, "no WorkflowRunEndedEvent");
        const stepAttempts = await invariants.attempts(app, stepRef);

        assert.ok(stepAttempts.length === 1 && stepAttempts[0]?.kind === "ENDED", JSON.stringify(stepAttempts));

        if (endedEntry !== undefined && stepAttempts[0]?.kind === "ENDED") {
          // guarantee: D36p
          assert.ok(
            stepAttempts[0].end.endedAt.toDate().getTime() <= endedEntry.at.toDate().getTime(),
            `${stepAttempts[0].end.endedAt.toDate().toISOString()} > ${endedEntry.at.toDate().toISOString()}`,
          );
        }

        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);
});

/** The time of the wait of the tie. The test takes the lock of the run before it passes, and reads that it did. Measured
 * in the Python client with three test files at a time: the test has the lock 2.8 s before it. */
const TIE_TIMEOUT_MS = 3_000;

/** The positions in the history of `run` of the end of its first wait of `kind` and of its one consumed signal. */
async function endOfWaitAndConsumedSignal(
  app: H.Perennial,
  run: invariants.AnyDurableRunRef,
  kind: H.StepKind,
): Promise<readonly [number, number]> {
  const events = (await invariants.history(app, run)).map((entry) => entry.event);

  const ended = events.findIndex(
    (event) => event.kind === "STEP_RECORDED_EVENT" && event.stepKind === kind && event.state === "SUCCEEDED",
  );

  const consumed = events.flatMap((event, index) => (event.kind === "SIGNAL_CONSUMED_EVENT" ? [index] : []));
  const only = consumed[0];

  assert.ok(ended >= 0 && consumed.length === 1 && only !== undefined, JSON.stringify({ ended, consumed }));

  return [ended, only ?? -1];
}

describe("DUR-01 a member end wins over a signal in the same window", () => {
  test("dur_01_a_member_end_wins_over_a_signal_in_the_same_window", async () => {
    // The end of the last member of a wait stands at the lock of the run, and then a signal; both pass before the next
    // wake-up, which finds them together. The member end wins the wait, and the signal stays in the buffer: the next
    // wait takes it.
    await harness.withScenario("dur01_window", async ({ url, workers }) => {
      const prog = win.program();

      const windows = [
        { label: "child", waiting: prog.childVsSignal, kind: "WAIT_FOR_FIRST" },
        { label: "step", waiting: prog.stepVsSignal, kind: "WAIT_FOR_FIRST" },
        { label: "all", waiting: prog.allVsSignal, kind: "WAIT_FOR_ALL" },
      ] as const;

      const worker = workers.start("signal_window:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        for (const { label, waiting, kind } of windows) {
          const run = await helpersH.startWorkflow(app, waiting, { label });

          // The begin of the member needs the lock too: it has passed when the body stands at its gate.
          await helpers.waitBodyKeys(url, win.STAGE, new Set([label]));
          await waitForStepAtRest(app, run, kind, `${label}: the open wait`);

          const signalling = await withRunLockHeld(url, run, async (lock) => {
            await ledger.openGate(url, gateName(win.STAGE, label));
            await lock.waitForWaiters(1, `${label}: the end of the member`);

            return await lock.queue(() => app.signal(run, win.Nudge, { value: label }), `${label}: the signal behind it`);
          });

          const sent = await signalling.answer;

          // guarantee: R14p
          // guarantee: D24p
          assert.equal(helpers.signalAnswer(sent), "BUFFERED", `${label}: ${JSON.stringify(sent)}`);
          const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

          // guarantee: R14p
          // guarantee: D24p
          assert.deepEqual(
            end,
            { kind: "COMPLETED", value: { winner: "MEMBER", secondNudge: label } },
            `${label}: ${JSON.stringify(end)}`,
          );
          const [ended, consumed] = await endOfWaitAndConsumedSignal(app, run, kind);

          // guarantee: D24p
          assert.ok(ended < consumed, `${label}: the signal was consumed at ${String(consumed)}, the wait ended at ${String(ended)}`);
          await invariants.checkSignalsOnce(app, run, [["BUFFERED", invariants.SignalResolution.CONSUMED]]);
        }

        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);
});

describe("DUR-01 a timer wins a tie with a signal", () => {
  test("dur_01_a_timer_wins_a_tie_with_a_signal", async () => {
    // The time of a wait passes, and its wake-up stands at the lock of the run; two signals stand behind it. The signals
    // pass before the wake-up answers the wait. The timer wins the wait and the first signal stays in the buffer; the
    // buffer of one is full, so the second signal is refused.
    await harness.withScenario("dur01_tie", async ({ url, workers }) => {
      const prog = win.program();
      const worker = workers.start("signal_window:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);
        const run = await helpersH.startWorkflow(app, prog.timerVsSignal, { label: "tie", timeoutMs: TIE_TIMEOUT_MS });

        await waitForStepAtRest(app, run, "WAIT_FOR_FIRST", "the open wait with a time");

        const rows = await readRows(
          url,
          "SELECT (EXTRACT(EPOCH FROM due_at) * 1000)::double precision AS due_ms "
            + "FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1::uuid AND kind = 13",
          [runUuid(run)],
        );

        const due = Number(helpersH.must(rows[0], "no wait step")["due_ms"]);

        const queued = await withRunLockHeld(url, run, async (lock) => {
          assert.ok((await helpersG.databaseTime(app)).toDate().getTime() < due, "the test held the lock after the time of the wait");
          await lock.waitForWaiters(1, "the wake-up at the time of the wait");
          assert.ok((await helpersG.databaseTime(app)).toDate().getTime() >= Math.floor(due), "a wake-up stood at the lock before the time of the wait");
          const first = await lock.queue(() => app.signal(run, win.Nudge, { value: "first" }), "the first signal behind it");
          const second = await lock.queue(() => app.signal(run, win.Nudge, { value: "second" }), "the second signal behind it");

          return { first, second };
        });

        const buffered = await queued.first.answer;

        // guarantee: D24p
        assert.equal(helpers.signalAnswer(buffered), "BUFFERED", JSON.stringify(buffered));
        const refused = await queued.second.answer;

        // guarantee: D24p
        assert.equal(
          helpers.signalAnswer(refused),
          "SIGNAL_BUFFER_FULL",
          `the full buffer took a second signal: ${JSON.stringify(refused)}`,
        );
        const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

        // guarantee: D24p
        assert.deepEqual(end, { kind: "COMPLETED", value: { winner: "TIMER" } }, JSON.stringify(end));
        await invariants.checkSignalsOnce(app, run, [["BUFFERED", invariants.SignalResolution.NOT_CONSUMED_AT_END]]);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);
});
