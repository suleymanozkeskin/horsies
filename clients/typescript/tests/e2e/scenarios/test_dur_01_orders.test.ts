// Scenario DUR-01 (durable): order fulfilment on live workers, a worker killed while one order sleeps and another ships.
// A durable body here returns the NOT_COMPLETED outcome of a step: the run ends FAILED with FAILED_OUTCOME_RETURNED
// (regression test of the returned failed outcome: test_ts_bug_returned_failed_outcome.test.ts).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import {
  COOL_OFF,
  PAID_ORDER_WINDOW_SECONDS,
  PAYMENT_WINDOW_SECONDS,
  PaymentConfirmed,
  program,
  shipGate,
  type OrderInput,
} from "./programs/orders.ts";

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

async function signalPayment(app: H.Horsies, run: invariants.AnyDurableRunRef, orderId: string): Promise<H.SignalAwaitingReply<AnyAck>> {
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

async function readAck(app: H.Horsies, handle: H.SignalAwaitingReply<AnyAck>, orderId: string): Promise<AnyAck> {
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
  assert.equal(end.kind, "ATTEMPT_ENDED_BY_HORSIES", `${subject}: ${JSON.stringify(end)}`);

  if (end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
    // guarantee: D25p
    assert.equal(end.code, "ATTEMPT_LOST_WITH_WORKER", `${subject}: ${JSON.stringify(end)}`);
    // guarantee: D36p
    assert.equal(end.endedBy, "RECOVERY", `${subject}: ${JSON.stringify(end)}`);
  }

  // guarantee: P8-2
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
            aWakeUps.length > 0 && lastAWakeUp !== undefined && lastAWakeUp.endedHow === "SUSPENDED",
            JSON.stringify(aWakeUps),
          );

          if (lastAWakeUp === undefined) {
            throw new Error(`no wake-up end of A: ${JSON.stringify(aWakeUps)}`);
          }

          assert.ok(lastAWakeUp.endedAt.getTime() <= Date.now(), JSON.stringify(lastAWakeUp));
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
          assert.equal(cause.reason?.kind, "SYSTEM_FAILURE", JSON.stringify(cause));
          assert.equal(cause.reason?.code, "ATTEMPT_LOST_WITH_WORKER", JSON.stringify(cause));

          const lostWakeUps = new Map<string, number>();

          for (const [orderId, run] of runs) {
            lostWakeUps.set(orderId, await invariants.checkLostWakeUps(app, run, killedWorker, { requireLoss: false }));
          }

          assert.equal(
            lostWakeUps.get("A"),
            0,
            `A's wake-up ended SUSPENDED before the kill (no seat held), so no wake-up of A reads WORKER_LOST: ${JSON.stringify(lostWakeUps)}`,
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
            (succeededAt[0]?.getTime() ?? 0) - (startedAt[0]?.getTime() ?? 0) >= harness.durationMs(COOL_OFF),
            `A slept ${String(succeededAt[0]?.getTime())} - ${String(startedAt[0]?.getTime())}, the cool-off is ${String(harness.durationMs(COOL_OFF))}`,
          );
          assert.ok((succeededAt[0]?.getTime() ?? 0) >= killTime.getTime(), JSON.stringify([succeededAt[0], killTime]));
          assert.ok(
            (succeededAt[0]?.getTime() ?? 0) >= replacementStartedAt.getTime(),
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
              acceptedAt.getTime() <= ackTime && ackTime <= endedAt.getTime(),
              `${orderId}: accepted ${acceptedAt.toISOString()}, ack ${ack.recordedAt.toDate().toISOString()}, ended ${endedAt.toISOString()}`,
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
            await invariants.checkOrigin(app, taskRun, { kind: "SENT_BY_RUN", run: parentRun.id, step: number });
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }
});
