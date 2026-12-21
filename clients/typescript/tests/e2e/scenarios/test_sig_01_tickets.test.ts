// Scenario SIG-01 (signals): customer replies to support tickets, delivered, buffered, matched by ticket,
// deduplicated, sent while no worker lives, and left unconsumed at the end.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import type * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import {
  CustomerReply,
  REPLIES_PER_TICKET,
  lastGate,
  openGate,
  program,
} from "./programs/tickets.ts";

const T1 = "T1";
const T2 = "T2";
const WAIT_STEP_FIRST = 2;
/** The number of the first wait step of a ticket: step 1 opens the ticket, then each reply is a wait step and a log
 * step (a wait is step 2, 4, 6, 8). */

// The specification of SIG-01, written out from the scenario.
const TEXTS: Record<string, readonly string[]> = {
  T1: ["t1-a", "t1-b", "t1-c", "t1-d"],
  T2: ["t2-a", "t2-b", "t2-c", "t2-d"],
};

const EXPECTED_EFFECTS: Record<string, ReadonlySet<string>> = {
  log_reply: new Set([T1, T2].flatMap((ticket) => Array.from({ length: REPLIES_PER_TICKET }, (_, i) => `${ticket}:${String(i + 1)}`))),
};

const EXPECTED_BODY_STARTS: Record<string, number> = {
  [invariants.pairKey("open", T1)]: 1,
  [invariants.pairKey("open", T2)]: 1,
  ...Object.fromEntries(
    [T1, T2].flatMap((ticket) =>
      Array.from({ length: REPLIES_PER_TICKET }, (_, i) => [invariants.pairKey("log", `${ticket}:${String(i + 1)}`), 1] as const)
    ),
  ),
};

function waitStepNumber(consumed: number): number {
  return WAIT_STEP_FIRST + 2 * consumed;
}

async function parkedInWait(app: H.Horsies, run: invariants.AnyWorkflowRunRef, consumed: number): Promise<boolean> {
  const number = waitStepNumber(consumed);
  const events = await invariants.history(app, run);

  const opened = events.findIndex(
    (entry) => entry.event.kind === "STEP_RECORDED_EVENT" && entry.event.step === number && entry.event.stepKind === "WAIT_FOR_FIRST",
  );

  if (opened < 0) {
    return false;
  }

  return events.slice(opened).some(
    (entry) => entry.event.kind === "WAKE_UP_ENDED_EVENT" && entry.event.endedHow === "SUSPENDED",
  );
}

async function waitParked(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  consumed: number,
  options: { readonly what: string },
): Promise<void> {
  await harness.waitUntil(
    async () => ((await parkedInWait(app, run, consumed)) ? true : undefined),
    { bound: harness.RECOVERY_BOUND, what: options.what },
  );
}

async function sendReply(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  text: string,
  options: { readonly matchKey: string; readonly delivery: H.SignalDelivery; readonly dedupKey?: string },
): Promise<void> {
  const sent = await app.signal(
    run,
    CustomerReply,
    { text },
    {
      matchKey: options.matchKey,
      ...(options.dedupKey === undefined ? {} : { dedupKey: options.dedupKey }),
    },
  );

  // guarantee: R14p
  assert.equal(sent.kind, "SIGNALED", `reply ${text}: ${JSON.stringify(sent)}`);

  if (sent.kind === "SIGNALED") {
    // guarantee: R15p
    assert.equal(sent.sent.delivery, options.delivery, `reply ${text}: delivery ${sent.sent.delivery}, expected ${options.delivery}`);
  }
}

async function waitForBody(url: string, body: string, key: string, options: { readonly what: string }): Promise<void> {
  await harness.waitUntil(
    async () => ((await ledger.bodyStarts(url, body)).some((start) => start.key === key) ? true : undefined),
    { bound: harness.RECOVERY_BOUND, what: options.what },
  );
}

describe("SIG-01 tickets take buffered, matched, deduplicated and offline replies in order", () => {
  for (const mode of MODES) {
    test(`sig_01_tickets_take_buffered_matched_deduplicated_and_offline_replies_in_order [${mode}]`, async () => {
      await harness.withScenario("sig01_tickets", async ({ url, workers }) => {
        const prog = program(mode);
        const first = workers.start(`tickets:${mode}`, { name: "w1" });
        const buffered: H.SignalDelivery = "BUFFERED";
        const delivered: H.SignalDelivery = "DELIVERED";

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await harness.liveWorkerId(app, first.pid);
          const runs = new Map<string, invariants.AnyDurableRunRef>();

          for (const ticketId of [T1, T2]) {
            const started = await harness.whenRangeOpen(() => app.start(prog.ticket, { ticketId }));

            // guarantee: D24p
            assert.equal(started.kind, "STARTED", JSON.stringify(started));

            if (started.kind !== "STARTED") {
              return;
            }

            runs.set(ticketId, started.run);
          }

          for (const ticketId of [T1, T2]) {
            await waitForBody(url, "open", ticketId, { what: `the ticket ${ticketId} standing at its open gate` });
          }

          const runT1 = runs.get(T1);
          const runT2 = runs.get(T2);
          const textsT1 = TEXTS[T1];
          const textsT2 = TEXTS[T2];

          // guarantee: D25p
          assert.ok(runT1 !== undefined && runT2 !== undefined && textsT1 !== undefined && textsT2 !== undefined, "missing ticket runs");

          // Replies before the first wait opens are buffered: two for T1 in order, and one that carries the match key
          // of T2 (it stays in the buffer of T1: no wait of T1 asks for that key).
          await sendReply(app, runT1, textsT1[0] ?? "", { matchKey: T1, delivery: buffered });
          await sendReply(app, runT1, textsT1[1] ?? "", { matchKey: T1, delivery: buffered });
          await sendReply(app, runT1, "for-t2", { matchKey: T2, delivery: buffered });

          for (const ticketId of [T1, T2]) {
            await ledger.openGate(url, openGate(ticketId));
          }

          // T1 takes its two buffered replies and waits for the third; T2 waits for its first.
          await waitParked(app, runT1, 2, { what: "T1 waiting for its third reply" });
          await waitParked(app, runT2, 0, { what: "T2 waiting for its first reply" });
          await sendReply(app, runT2, textsT2[0] ?? "", { matchKey: T2, delivery: delivered });
          await sendReply(app, runT1, textsT1[2] ?? "", { matchKey: T1, delivery: delivered, dedupKey: "dup-c" });
          await sendReply(app, runT1, textsT1[2] ?? "", { matchKey: T1, delivery: "DUPLICATE", dedupKey: "dup-c" });

          // Both tickets wait with no seat (T1 for its fourth reply, T2 for its second): kill the worker tree, and
          // send one reply to each ticket while no worker lives.
          await waitParked(app, runT1, 3, { what: "T1 waiting for its fourth reply" });
          await waitParked(app, runT2, 1, { what: "T2 waiting for its second reply" });
          const killedChildren = new Set(first.descendants());

          await first.killTree();
          // guarantee: D26p
          assert.equal(first.alive(), false, "the killed worker process is still alive");
          // guarantee: D01p
          assert.deepEqual(await first.leakedChildren(), [], `children of the killed worker still run: ${JSON.stringify([...killedChildren].sort((a, b) => a - b))}`);
          await sendReply(app, runT1, textsT1[3] ?? "", { matchKey: T1, delivery: delivered });
          await sendReply(app, runT2, textsT2[1] ?? "", { matchKey: T2, delivery: delivered });
          const second = workers.start(`tickets:${mode}`, { name: "w2" });

          await harness.liveWorkerId(app, second.pid);

          // After the recovery T2 takes the reply that waited, then its third and fourth; its fourth log stands at a
          // gate, so two more replies are accepted into the buffer of a ticket that has not ended.
          await waitParked(app, runT2, 2, { what: "T2 waiting for its third reply after the recovery" });
          await sendReply(app, runT2, textsT2[2] ?? "", { matchKey: T2, delivery: delivered });
          await waitParked(app, runT2, 3, { what: "T2 waiting for its fourth reply" });
          await sendReply(app, runT2, textsT2[3] ?? "", { matchKey: T2, delivery: delivered });
          await waitForBody(url, "log", `${T2}:${String(REPLIES_PER_TICKET)}`, { what: "the fourth log of T2 at its gate" });
          await sendReply(app, runT2, "extra-1", { matchKey: T2, delivery: buffered });
          await sendReply(app, runT2, "extra-2", { matchKey: T2, delivery: buffered });

          for (const ticketId of [T1, T2]) {
            await ledger.openGate(url, lastGate(ticketId));
          }

          const ends = new Map<string, unknown>();

          for (const [ticketId, run] of runs) {
            ends.set(ticketId, await helpers.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND }));
          }

          for (const ticketId of [T1, T2]) {
            const run = runs.get(ticketId);

            const expected = {
              kind: "COMPLETED",
              value: { ticketId, texts: TEXTS[ticketId] ?? [] },
            };

            assert.ok(run !== undefined, `missing run of ${ticketId}`);
            assert.deepEqual(ends.get(ticketId), expected, `${ticketId}: ${JSON.stringify(ends.get(ticketId))}`);
            await invariants.checkWorkflowEnd(app, run, "COMPLETED", ends.get(ticketId));
          }

          await helpers.checkFreshAppReads(
            prog.definitions,
            url,
            [...runs.entries()].map(([ticketId, run]): [invariants.AnyWorkflowRunRef, unknown] => [run, ends.get(ticketId)]),
          );

          // signals_once: the accepted signals of each ticket in order; the duplicate wrote no event; the reply with
          // the key of the other ticket and the two extra replies end unconsumed.
          const consumed = invariants.SignalResolution.CONSUMED;
          const left = invariants.SignalResolution.NOT_CONSUMED_AT_END;

          await invariants.checkSignalsOnce(app, runT1, [
            [buffered, consumed],
            [buffered, consumed],
            [buffered, left],
            [delivered, consumed],
            [delivered, consumed],
          ]);
          await invariants.checkSignalsOnce(app, runT2, [
            [delivered, consumed],
            [delivered, consumed],
            [delivered, consumed],
            [delivered, consumed],
            [buffered, left],
            [buffered, left],
          ]);

          for (const [ticketId, left] of [[T1, 1], [T2, 2]] as const) {
            const run = runs.get(ticketId);

            assert.ok(run !== undefined, `missing run of ${ticketId}`);
            const events = await invariants.history(app, run);
            const consumedEvents = invariants.eventsOf(events, "SIGNAL_CONSUMED_EVENT");
            const leftEvents = invariants.eventsOf(events, "SIGNAL_NOT_CONSUMED_AT_END_EVENT");

            assert.equal(consumedEvents.length, REPLIES_PER_TICKET, ticketId);
            assert.equal(leftEvents.length, left, ticketId);

            const acceptedNames = new Set(
              invariants.eventsOf(events, "SIGNAL_ACCEPTED_EVENT").map((event) => event.signal),
            );

            assert.deepEqual(acceptedNames, new Set(["sig01_customer_reply"]), ticketId);
            assert.deepEqual(new Set(consumedEvents.map((event) => event.signal)), acceptedNames, ticketId);
            assert.deepEqual(new Set(leftEvents.map((event) => event.signal)), acceptedNames, ticketId);
          }

          // effects_once, bodies_bounded, history_matches_effects, no_overlap.
          await invariants.checkEffectsOnce(url, EXPECTED_EFFECTS);
          await invariants.checkBodyStarts(url, EXPECTED_BODY_STARTS);
          const taskRuns = new Map<string, invariants.AnyTaskRunRef>();

          for (const [ticketId, run] of runs) {
            const entries: [number, unknown, string, string][] = [
              [1, prog.openTicket, "open", ticketId],
              ...Array.from(
                { length: REPLIES_PER_TICKET },
                (_, index): [number, unknown, string, string] => {
                  const number = index + 1;

                  return [1 + 2 * number, prog.logReply, "log", `${ticketId}:${String(number)}`];
                },
              ),
            ];

            for (const [number, definition, body, key] of entries) {
              const made = await invariants.stepRunId(app, run, number, definition);

              assert.ok(made !== undefined, `${ticketId} step ${String(number)} (${body}) made no run`);
              const ref = definition as { ref(id: never): invariants.AnyTaskRunRef };

              taskRuns.set(invariants.pairKey(body, key), ref.ref(made as never));
            }
          }

          const logRuns = new Map(
            [...taskRuns.entries()].filter(([label]) => invariants.decodePairKey(label)[0] === "log"),
          );

          await helpers.checkAttemptsMatchLedger(app, url, logRuns, new Map([["log", "log_reply"]]));
          await invariants.checkTokensGrow(url, "log");

          // crash_traceable: both tickets waited with no seat at the kill, so no wake-up and no attempt was lost.
          for (const run of runs.values()) {
            await invariants.checkLostWakeUps(app, run, killedWorker, { requireLoss: false });

            for (const event of invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT")) {
              assert.notEqual(event.endedHow, "WORKER_LOST", `a ticket held a seat at the kill: ${JSON.stringify(event)}`);
            }
          }

          for (const [label, run] of taskRuns) {
            const attempts = await invariants.attempts(app, run);
            const expectedStarts = EXPECTED_BODY_STARTS[label];

            assert.ok(expectedStarts !== undefined, `no expected starts of ${label}`);
            assert.equal(attempts.length, expectedStarts, `${label}: ${JSON.stringify(attempts)}`);

            for (const attempt of attempts) {
              assert.equal(attempt.kind, "ENDED", JSON.stringify(attempt));

              if (attempt.kind === "ENDED") {
                assert.equal(attempt.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(attempt));
              }
            }
          }

          await invariants.checkOrigin(app, runT1, { kind: "SENT_BY_CALLER" });
          await invariants.checkOrigin(app, runT2, { kind: "SENT_BY_CALLER" });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 360_000);
  }
});
