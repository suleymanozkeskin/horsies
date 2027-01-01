// A durable body that catches a refusal which the client itself made: an unknown option, a length with a part below one
// microsecond, an argument of another type. The core never got the call, so only the ledger of the body can end the
// wake-up. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { defineDurableFunction, definePublishedValue, Definitions, defineSignal, defineTask, Duration, h, ignore, implement, ok, TestRuntime, type WorkflowContext, RunDeadline } from "../../perennial/src/index.ts";
import { assertDone, assertOk, requireQuarantine } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;
const FRACTION = Duration.microseconds(0.5);
const work = defineTask({ name: "refused_calls_work", input: h.int(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10) });
const go = defineSignal({ name: "refused_calls_go", payload: h.string(), bufferLimit: 1 });
const child = defineDurableFunction({ name: "refused_calls_child", version: 1, execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), input: h.int(), output: h.none() });

const stage = definePublishedValue({ name: "refused_calls_stage", value: h.string() });
const other = defineDurableFunction({ name: "refused_calls_other", version: 1, execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), input: h.none(), output: h.none() });

/** An argument that the type of the call refuses, as a program with no type check gives it. */
function untyped(argument: unknown): never {
  // SAFETY: the test gives the call an argument that its type does not take.
  return argument as never;
}

/** Asks for a patch that is none. The check of the definitions reads `ctx.patchApplies(..)` in a body, and refuses a patch
 * that is not declared; it does not see this form. */
function asksForNoPatch(ctx: WorkflowContext): Promise<unknown> {
  // SAFETY: the context has the method, and the argument is one that its type refuses.
  return (ctx as unknown as Readonly<Record<string, (patch: unknown) => Promise<unknown>>>)["patchApplies"]?.(undefined) ?? Promise.resolve();
}

/** Each refused call, with the text that the detail of the quarantine holds: the call and the cause. */
const CALLS: Readonly<Record<string, { readonly call: (ctx: WorkflowContext) => Promise<unknown>; readonly detail: RegExp }>> = {
  "runStep, unknown option": { call: (ctx) => ctx.runStep(work, 1, untyped({ prio: 1 })), detail: /ctx\.runStep.*OPTION_KEY_UNKNOWN.*prio/u },
  "startSteps, unknown key of an item": { call: (ctx) => ctx.startSteps(work, [untyped({ input: 1, prio: 1 })]), detail: /ctx\.startSteps.*OPTION_KEY_UNKNOWN.*prio/u },
  "runChild, unknown option": { call: (ctx) => ctx.runChild(child, 1, untyped({ prio: 1 })), detail: /ctx\.runChild.*OPTION_KEY_UNKNOWN.*prio/u },
  "runChild, fraction of a microsecond": { call: (ctx) => ctx.runChild(child, 1, { deadline: FRACTION }), detail: /ctx\.runChild.*DURATION_NOT_WHOLE_MICROSECONDS.*deadline/u },
  "startChild, fraction of a microsecond": { call: (ctx) => ctx.startChild(child, 1, { whenParentEnds: "CANCEL", deadline: FRACTION }), detail: /ctx\.startChild.*DURATION_NOT_WHOLE_MICROSECONDS.*deadline/u },
  "sleep, fraction of a microsecond": { call: (ctx) => ctx.sleep(FRACTION), detail: /ctx\.sleep.*DURATION_NOT_WHOLE_MICROSECONDS.*until/u },
  "sleep, a number": { call: (ctx) => ctx.sleep(untyped(5)), detail: /ctx\.sleep/u },
  "sleep, invalid date": { call: (ctx) => ctx.sleep(new Date(Number.NaN)), detail: /ctx\.sleep: `until` is an invalid Date/u },
  "wait, unknown option": { call: (ctx) => ctx.wait(go.arrival(), untyped({ until: Duration.minutes(1), max: 1 })), detail: /ctx\.wait.*OPTION_KEY_UNKNOWN.*max/u },
  "wait, invalid date": { call: (ctx) => ctx.wait(go.arrival(), { until: new Date(Number.NaN) }), detail: /ctx\.wait.*invalid Date/u },
  "waitFirst, one member": { call: (ctx) => ctx.waitFirst(untyped({ only: go.arrival() }), { until: Duration.minutes(1) }), detail: /ctx\.waitFirst takes|ctx\.waitFirst.*waitFirst takes/u },
  "waitFirstList, empty list": { call: (ctx) => ctx.waitFirstList([], { until: Duration.minutes(1) }), detail: /ctx\.waitFirstList.*the list is empty/u },
  "waitAll, fraction of a microsecond": { call: (ctx) => ctx.waitAll(untyped([]), { until: FRACTION }), detail: /ctx\.waitAll.*DURATION_NOT_WHOLE_MICROSECONDS.*until/u },
  "waitAllList, a number as a member": { call: (ctx) => ctx.waitAllList([untyped(5)]), detail: /ctx\.waitAllList: /u },
  "stopSteps, no list": { call: (ctx) => ctx.stopSteps(untyped(5)), detail: /ctx\.stopSteps: /u },
  "publish, no published value": { call: (ctx) => ctx.publish(untyped(5), "a"), detail: /ctx\.publish: /u },
  "publish, a value of another type": { call: (ctx) => ctx.publish(stage, untyped(5)), detail: /ctx\.publish: the value of/u },
  "reply, no signal": { call: (ctx) => ctx.reply(untyped(5), untyped("a")), detail: /ctx\.reply: /u },
  "patchApplies, no patch": { call: asksForNoPatch, detail: /ctx\.patchApplies: /u },
  "state, no run": { call: (ctx) => ctx.state(untyped(undefined)), detail: /ctx\.state: /u },
  "published, no run": { call: (ctx) => ctx.published(untyped(undefined), stage), detail: /ctx\.published: /u },
  "send, no task": { call: (ctx) => ctx.send(untyped(undefined), untyped(1)), detail: /ctx\.send: /u },
  "sendKeyed, no task": { call: (ctx) => ctx.sendKeyed(untyped(undefined), untyped(1), untyped({})), detail: /ctx\.sendKeyed: /u },
  "start, no workflow": { call: (ctx) => ctx.start(untyped(undefined), untyped(1)), detail: /ctx\.start: /u },
  "startKeyed, no workflow": { call: (ctx) => ctx.startKeyed(untyped(undefined), untyped(1), untyped({})), detail: /ctx\.startKeyed: /u },
  "signal, no signal": { call: (ctx) => ctx.signal(untyped(undefined), untyped(undefined), untyped("a")), detail: /ctx\.signal: /u },
  "cancel, no options": { call: (ctx) => ctx.cancel(untyped(undefined), untyped(undefined)), detail: /ctx\.cancel: /u },
  "pause, no run": { call: (ctx) => ctx.pause(untyped(undefined), { reason: "test" }), detail: /ctx\.pause: /u },
  "resume, no run": { call: (ctx) => ctx.resume(untyped(undefined), { reason: "test" }), detail: /ctx\.resume: /u },
  "fail, no run": { call: (ctx) => ctx.fail(untyped(undefined), { reason: "test", runningSteps: "LET_RUNNING_STEPS_FINISH" }), detail: /ctx\.fail: /u },
  "unblock, no quarantine": { call: (ctx) => ctx.unblock(untyped(undefined), untyped({ reason: "test" })), detail: /ctx\.unblock: /u },
  "requestEnd, no window": { call: (ctx) => ctx.requestEnd(untyped(undefined), untyped({ reason: "test" })), detail: /ctx\.requestEnd: /u },
  "moveToVersion, no run": { call: (ctx) => ctx.moveToVersion(untyped(undefined), { reason: "test", version: 2 }), detail: /ctx\.moveToVersion: /u },
  "newSegment, another workflow": { call: async (ctx) => ctx.newSegment(other, null), detail: /ctx\.newSegment: newSegment names the workflow/u },
};

const hides = defineDurableFunction({
  name: "refused_calls_hides",
  version: 1,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  input: h.string(),
  output: h.string(),
  otherTargets: [work, child],
  signals: [go],
});

/** Whether each call of `callsAgain` threw the error of its first refused call. */
const LATER_CALLS: boolean[] = [];

const callsAgain = defineDurableFunction({
  name: "refused_calls_again",
  version: 1,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  input: h.none(),
  output: h.none(),
  // The body gives `ctx` to `asksForNoPatch`, where the check cannot see its calls.
  otherTargets: [work],
});

const catchesItsOwnError = defineDurableFunction({
  name: "refused_calls_own_error",
  version: 1,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  input: h.none(),
  output: h.string(),
});

/** Whether the code of `signalsNoRun` is corrected. */
const SIGNALS_NO_RUN = { isCorrected: false };

const signalsNoRun = defineDurableFunction({
  name: "refused_calls_signal",
  version: 1,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  input: h.none(),
  output: h.none(),
  // The body gives `ctx` to `signalNoRun`, where the check cannot see its call.
  otherTargets: [work],
});

/** Sends a signal to a run that is none. */
function signalNoRun(ctx: WorkflowContext): Promise<unknown> {
  return ctx.signal(untyped(undefined), go, "a");
}

const DEFINITIONS = Definitions({
  tasks: [implement(work, async () => ok(null))],
  workflows: [
    implement(child, async () => ok(null)),
    implement(hides, async (ctx, name) => {
      try {
        await CALLS[name]?.call(ctx);
      } catch {
        // The body hides the refusal and goes on.
      }

      return ok("done");
    }),
    implement(callsAgain, async (ctx) => {
      const calls = [() => ctx.sleep(FRACTION), () => asksForNoPatch(ctx), () => ctx.sleep(Duration.minutes(1)), () => ctx.newId()];
      let first: unknown;

      for (const call of calls) {
        try {
          await call();
        } catch (thrown) {
          first ??= thrown;
          LATER_CALLS.push(thrown === first);
        }
      }

      return ok(null);
    }),
    implement(signalsNoRun, async (ctx) => {
      if (!SIGNALS_NO_RUN.isCorrected) {
        await signalNoRun(ctx);
      }

      return ok(null);
    }),
    implement(catchesItsOwnError, async (ctx) => {
      try {
        ignore(
          await ctx.record(h.int(), () => {
            throw new Error("no price");
          }),
        );
      } catch {
        return ok("the body goes on");
      }

      return ok("recorded");
    }),
  ],
});

describe("a durable body that catches a refusal of the client", () => {
  test("is quarantined, with the call and the cause in the detail", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("refused_calls", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

      try {
        for (const [name, { detail }] of Object.entries(CALLS)) {
          const started = assertOk(await rt.app.start(hides, name));

          assertDone(await rt.runUntilIdle({ maxItems: 100 }));

          const state = assertOk(await rt.app.state(started.run));

          assert.notEqual(state.state.kind, "ENDED", `${name}: the run ended, and the refused call is hidden`);

          const quarantine = requireQuarantine(state);

          assert.equal(quarantine.reason, "WORKFLOW_CODE_RAISED", name);
          assert.match(quarantine.detail, detail, name);
        }
      } finally {
        await rt.close();
      }
    });
  });

  test("gets the first refusal again from each later call", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("refused_calls_again", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

      try {
        LATER_CALLS.length = 0;
        const started = assertOk(await rt.app.start(callsAgain, null));

        assertDone(await rt.runUntilIdle({ maxItems: 100 }));
        assert.deepEqual(LATER_CALLS, [true, true, true, true]);
        assert.match(requireQuarantine(assertOk(await rt.app.state(started.run))).detail, /ctx\.sleep: /u);
      } finally {
        await rt.close();
      }
    });
  });

  test("leaves no step of a refused signal, so the corrected code goes on after an unblock", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("refused_calls_signal", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

      try {
        SIGNALS_NO_RUN.isCorrected = false;
        const started = assertOk(await rt.app.start(signalsNoRun, null));

        assertDone(await rt.runUntilIdle({ maxItems: 100 }));

        const quarantine = requireQuarantine(assertOk(await rt.app.state(started.run)));

        assert.equal(quarantine.reason, "WORKFLOW_CODE_RAISED");
        SIGNALS_NO_RUN.isCorrected = true;
        assertDone(await rt.app.unblock(started.run, { quarantine: quarantine.id, reason: "the code is corrected" }));
        assertDone(await rt.runUntilIdle({ maxItems: 100 }));

        const state = assertOk(await rt.app.state(started.run));

        assert.equal(state.state.kind, "ENDED", JSON.stringify(state));
      } finally {
        await rt.close();
      }
    });
  });

  test("is quarantined when its own function in ctx.record throws", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("refused_calls_record", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

      try {
        const started = assertOk(await rt.app.start(catchesItsOwnError, null));

        assertDone(await rt.runUntilIdle({ maxItems: 100 }));

        const quarantine = requireQuarantine(assertOk(await rt.app.state(started.run)));

        assert.equal(quarantine.reason, "WORKFLOW_CODE_RAISED");
        assert.match(quarantine.detail, /no price/u);
      } finally {
        await rt.close();
      }
    });
  });
});
