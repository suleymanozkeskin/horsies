// Product bugs that scenarios CTL-05 and HOK-01 found, each as the smallest reproduction.
//
// Every test is a faithful reproduction. Where the bug is present in the TypeScript client or the shared core, the test
// stays as test.failing with the cause named; where the client or core has fixed it, the test stays a passing test.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersL from "./helpers_l.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as claims from "./programs/claims_desk.ts";
import * as notifications from "./programs/notifications.ts";
import { Release } from "./programs/notifications.ts";

describe("product bugs of CTL-05 and HOK-01", () => {
  test("ctl_05_bug_history_of_a_run_that_ended_with_an_unconsumed_signal", async () => {
    // Python strict xfail (raises PerennialDefect): app.history of a durable run that ended with an unconsumed buffered
    // signal raises PerennialDefect (conversion: HistoryReadContract). Suspected: the decode of the
    // UnconsumedSignalAtEnd event (core/store/src/feed/decode.rs, signal_name_of) or the history read that builds it
    // (core/operations/src/operations/reads, read_contract_broken).
    await harness.withScenario("bug_ctl05_unconsumed", async ({ url, workers }) => {
      const prog = claims.program("isolated");

      workers.start("claims_desk:isolated", { name: "w1" });
      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const run = await helpersL.driveClaimThree(app, prog, url, true);

        await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });
        const events = await invariants.history(app, run);

        // guarantee: R34p
        assert.ok(
          invariants.eventsOf(events, "SIGNAL_NOT_CONSUMED_AT_END_EVENT").length > 0,
          "the unconsumed Evidence is reported at the end",
        );
      });
    });
  }, 240_000);

  test("ctl_05_bug_a_stopped_stubborn_shared_async_body_stalls_the_wake_ups_of_other_runs", async () => {
    // Python strict xfail (AssertionError): a task body on a shared async seat that never looks at its stop request,
    // when stopped by a cancel, makes the worker close its shared async child ("a task needed a second cancel"); the
    // child stays DRAINING past max_drain_time while that body still runs, and every wake-up of that child stalls: the
    // due sleep of one run and the deadline of another never fire, and a third run stays ENDING. The strict assertion
    // waits for the three claims to end and finds StillOpen. A second variant of the same path ends the worker with the
    // panic "a second wake-up of workflow run ... was dispatched by this worker"
    // (core/worker/src/worker/from_manifest/child_exits.rs:168). Suspected: the drain of a shared child that holds a stopped
    // task, and the re-dispatch of the wake-ups that the closed child held.
    await harness.withScenario("bug_ctl05_stubborn", async ({ url, workers }) => {
      const prog = claims.program("shared_async", { cooperative: false });

      workers.start("claims_desk_stubborn:shared_async", { name: "w1" });
      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);

        const [c1, c2, c3] = await Promise.all([
          helpersL.driveClaimOne(app, prog, url),
          helpersL.driveClaimTwo(app, prog, url),
          helpersL.driveClaimThree(app, prog, url),
        ]);

        const [endC1, endC2, endC3] = await Promise.all([
          helpers.waitForEnd(app, c1, { bound: harness.STEP_BOUND }),
          helpers.waitForEnd(app, c2, { bound: harness.STEP_BOUND }),
          helpers.waitForEnd(app, c3, { bound: harness.STEP_BOUND }),
        ]);

        // guarantee: R36p
        assert.equal(
          (endC1 as { readonly kind: string }).kind,
          "COMPLETED",
          `the resumed claim did not end: ${JSON.stringify(endC1)}`,
        );
        // guarantee: R37p
        assert.equal(
          (endC2 as { readonly kind: string }).kind,
          "NOT_COMPLETED",
          `the expired claim did not end: ${JSON.stringify(endC2)}`,
        );
        // guarantee: G20
        assert.equal(
          (endC3 as { readonly kind: string }).kind,
          "NOT_COMPLETED",
          `the cancelled claim did not end: ${JSON.stringify(endC3)}`,
        );
      });
    });
  }, 300_000);

  test("hok_01_bug_the_refused_end_hook_event_names_its_position_in_the_list", async () => {
    // Python strict xfail (AssertionError): EndHookNotStartedEvent.hook of a refused run end hook is 3 where the run
    // has two run end hooks and the refused one is the second (the event says the 1-based position of the hook in its
    // list; the core unit test expects 2 for the second). Suspected: the index that
    // core/store/src/workflow_engine/hooks/start.rs writes for a durable run, or the list that the client sends for a
    // definition with `endHooks` (all three clients share the core).
    await harness.withScenario("bug_hok01_position", async ({ url, workers }) => {
      const prog = notifications.program("shared_async");

      workers.start("notifications:shared_async", { name: "w1" });
      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const first = await harness.whenRangeOpen(() => app.start(prog.orderFlow, { orderId: "o1", holdPack: false }));

        // guarantee: R18p
        assert.equal(first.kind, "STARTED", JSON.stringify(first));

        if (first.kind !== "STARTED") {
          throw new Error(JSON.stringify(first));
        }

        await helpersL.waitWaitOpen(app, first.run, "o1: the Release wait open");
        const released = await app.signal(first.run, Release, { reason: "paid" }, { matchKey: "o1" });

        // guarantee: R19p
        assert.equal(released.kind, "SIGNALED", JSON.stringify(released));
        await invariants.waitWorkflow(app, first.run, harness.STEP_BOUND);

        await helpersH.waitUntil(
          async () => {
            const starts = await ledger.bodyStarts(url, "slow_hook");

            return starts.length > 0 ? true : undefined;
          },
          { bound: harness.STEP_BOUND, what: "o1: slow_hook holds the one place" },
        );

        const second = await harness.whenRangeOpen(() => app.start(prog.orderFlow, { orderId: "o2", holdPack: false }));

        // guarantee: R24p
        assert.equal(second.kind, "STARTED", JSON.stringify(second));

        if (second.kind !== "STARTED") {
          throw new Error(JSON.stringify(second));
        }

        await helpersL.waitWaitOpen(app, second.run, "o2: the Release wait open");

        const cancelled = await app.cancel(second.run, {
          runningSteps: "STOP_RUNNING_STEPS",
          reason: "cancel",
        });

        // guarantee: R27p
        assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
        await invariants.waitWorkflow(app, second.run, harness.STEP_BOUND);

        try {
          const refused = invariants.eventsOf(
            await invariants.history(app, second.run),
            "END_HOOK_NOT_STARTED_EVENT",
          );

          // guarantee: R28p
          assert.deepEqual(
            refused.map((event) => [event.step, event.hook, event.code]),
            [[undefined, 2, "RUN_LIMIT_FULL"]],
            JSON.stringify(refused),
          );
        } finally {
          await ledger.openGate(url, notifications.HOOK_GATE);
        }
      });
    });
  }, 240_000);
});
