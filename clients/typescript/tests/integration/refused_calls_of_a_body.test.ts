// A durable body that catches a refusal which the client itself made: an unknown option, a length with a part below one
// microsecond, an argument of another type. The core never got the call, so only the ledger of the body can end the
// wake-up. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, test } from "node:test";

import { defineDurableFunction, Definitions, defineSignal, defineTask, Duration, h, implement, ok, TestRuntime, type WorkflowContext, RunDeadline } from "../../perennial/src/index.ts";
import { assertDone, assertOk, requireQuarantine } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;
const FRACTION = Duration.microseconds(0.5);
const work = defineTask({ name: "refused_calls_work", input: h.int(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10) });
const go = defineSignal({ name: "refused_calls_go", payload: h.string(), bufferLimit: 1 });
const child = defineDurableFunction({ name: "refused_calls_child", version: 1, execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), input: h.int(), output: h.none() });

/** An argument that the type of the call refuses, as a program with no type check gives it. */
function untyped(argument: unknown): never {
  // SAFETY: the test gives the call an argument that its type does not take.
  return argument as never;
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

  test("every defect of the context class goes through the helper that records it", () => {
    const source = readFileSync(new URL("../../perennial/src/engine/context.ts", import.meta.url), "utf8");
    const start = source.indexOf("class DurableWorkflowContext implements");
    const body = source.slice(start, source.indexOf("\n}\n", start));

    assert.ok(start > 0 && body.includes("#refused(subject: string"), "the test did not find the context class");
    assert.deepEqual(body.match(/throw new \w+/gu) ?? [], []);
    assert.deepEqual(body.match(/(?<!#)\brequireKnownOptions\(/gu) ?? [], []);
  });
});
