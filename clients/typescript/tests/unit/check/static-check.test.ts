// The static check: a refusal of a registration area, the workflow check cases and the nesting check, a missing
// implementation, an implementation of a contract that is not in the list, a refused exception code, the first phase
// that refuses, the scopes of each area, and a passing app.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { HorsiesErrorCode } from "../../../horsies/src/_catalog/error_codes.ts";
import { createHorsies, type Horsies } from "../../../horsies/src/app.ts";
import { refusal } from "../../../horsies/src/app/refusal.ts";
import type { RefusalArea } from "../../../horsies/src/app/refusals.ts";
import type { CheckOutcome, CheckPhaseName, CheckReport } from "../../../horsies/src/check/report.ts";
import { areaScopes, type CheckScope, staticCheck } from "../../../horsies/src/check/static-check.ts";
import { h } from "../../../horsies/src/wire/public.ts";
import type { AnyGraphWorkflowBuilder } from "../../../horsies/src/workflow/define.ts";
import { defineGraphWorkflowBuilder, type NodeRef } from "../../../horsies/src/workflow/public.ts";
import {
  catalogRefusal,
  DATABASE_URL,
  FAKE_CRASH_RULE_LINE,
  fakeChecks,
  fakeEnvironment,
  fakeHorizonText,
} from "../app/support.ts";
import { defineTask } from "../../../horsies/src/contract/public.ts";
import { charge, contextOf, implementedApp, ping, testApp, unlisted } from "../worker/support.ts";
import { OutageTolerance } from "../../../horsies/src/config/outage-tolerance.ts";

class RateLimited extends Error {}

/** The app's key horizon of the test apps: 1 day, in microseconds. */
const APP_HORIZON_MICROS = 86_400_000_000;

function report(outcome: CheckOutcome): CheckReport {
  if (outcome.kind === "passed") {
    assert.fail("the check passed");
  }

  return outcome.report;
}

/** A workflow with params whose one check case throws in its build: `HRS-029` at check, nothing at create. */
const throwingCase = defineGraphWorkflowBuilder(
  { name: "throwing", outputType: h.int(), parameters: { n: h.int() }, checkCases: [{ n: 1 }] },
  () => {
    throw new RangeError("no build");
  },
);

/** A workflow that includes itself with the same params and no wait between: `HRS-037` at check, nothing at create. */
const selfNesting: object = defineGraphWorkflowBuilder(
  { name: "loop", outputType: h.int(), parameters: {} },
  (w) => {
    // SAFETY: the workflow nests itself; its contract is complete when the build runs.
    const again = w.graphWorkflow(selfNesting as never, {}, { nodeId: "again" });

    // SAFETY: the child's declared output is `h.int()`; the self reference leaves its type unknown here.
    return { output: again as NodeRef<number, string, "again"> };
  },
);

/** The app of `ping` and `charge` with the two workflows, built with the fakes; a failed create fails the test. */
function workflowApp(): Horsies {
  const created = createHorsies(
    {
      database: { databaseUrl: DATABASE_URL },
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
      tasks: [ping, charge],
      // SAFETY: `selfNesting` is the workflow contract of `defineGraphWorkflowBuilder`, typed `object` for its self reference.
      graphWorkflowBuilders: [throwingCase, selfNesting as AnyGraphWorkflowBuilder],
    },
    fakeEnvironment(),
  );

  if (!created.ok) {
    assert.fail(`the workflow app was refused: ${created.error.refusals.map((refused) => refused.code).join(", ")}`);
  }

  return created.value;
}

/** A builder from a user's factory function: one per region, named by the region, with a node id of its own. */
function dailyPing(region: string) {
  return defineGraphWorkflowBuilder(
    { name: `daily_ping_${region}`, outputType: h.int(), parameters: { n: h.int() }, checkCases: [{ n: 1 }] },
    (g, { n }) => ({ output: g.task(ping, { n }, { nodeId: `ping_${region}` }) }),
  );
}

/** The app of `ping` and `charge` with the builders of `dailyPing` for two regions; a failed create fails the test. */
function factoryApp(): Horsies {
  const created = createHorsies(
    {
      database: { databaseUrl: DATABASE_URL },
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
      tasks: [ping, charge],
      graphWorkflowBuilders: [dailyPing("eu"), dailyPing("us")],
    },
    fakeEnvironment(),
  );

  if (!created.ok) {
    assert.fail(`the factory app was refused: ${created.error.refusals.map((refused) => refused.code).join(", ")}`);
  }

  return created.value;
}

/** The scope and the report name of each check: `check`, the worker start, the scheduler start. */
const EACH_CHECK: readonly (readonly [CheckScope, CheckPhaseName])[] = [
  ["withSchedules", "check"],
  ["withoutSchedules", "worker-startup"],
  ["withSchedules", "scheduler-startup"],
];

/**
 * Records one refusal in the list of `area` of a fully implemented app, then checks it in each scope: the check
 * refuses with that refusal where the area counts (`counted`), and passes where it does not.
 */
function assertAreaRefusal(area: RefusalArea, counted: readonly CheckScope[]): void {
  const path = `${area} entry`;

  for (const [scope, phase] of EACH_CHECK) {
    const app = implementedApp();
    const context = contextOf(app);

    context.refusals.record(area, refusal(HorsiesErrorCode.TASK_NOT_REGISTERED, path, "the area refuses", []));

    const outcome = staticCheck(context, fakeChecks(), scope, phase);

    if (counted.includes(scope)) {
      assert.deepEqual(
        report(outcome).refusals.map((refused) => [refused.code, refused.path]),
        [["HRS-300", path]],
        `${area} in ${scope}`,
      );
    } else {
      assert.equal(outcome.kind, "passed", `${area} in ${scope}`);
    }
  }
}

describe("the static check", () => {
  test("a passing app: the listed tasks and the declared codes by task name", () => {
    assert.deepEqual(staticCheck(contextOf(implementedApp()), fakeChecks(), "withSchedules", "check"), {
      kind: "passed",
      passed: {
        taskCount: 2,
        declaredErrorCodes: new Map([["charge", ["CARD_DECLINED", "BANK_DOWN"]]]),
        crashRules: new Map([["charge", FAKE_CRASH_RULE_LINE], ["ping", FAKE_CRASH_RULE_LINE]]),
        keyHorizons: {
          app: fakeHorizonText(APP_HORIZON_MICROS, "app"),
          tasks: new Map([
            ["charge", fakeHorizonText(APP_HORIZON_MICROS, "app")],
            ["ping", fakeHorizonText(APP_HORIZON_MICROS, "app")],
          ]),
        },
      },
    });
  });

  test("the key horizons: the app's, and each task's in name order with its declared horizon", () => {
    const receipt = defineTask({
      name: "receipt",
      input: {},
      output: h.null(),
      idempotencyKeyHorizon: Temporal.Duration.from({ hours: 36 }),
    });

    const created = createHorsies(
      {
        database: { databaseUrl: DATABASE_URL },
        databaseOutageTolerance: OutageTolerance.none(),
        idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
        tasks: [ping, receipt],
      },
      fakeEnvironment(),
    );

    if (!created.ok) {
      assert.fail("the app is refused");
    }

    created.value.implement(ping, ({ n }, { ok }) => ok(n));
    created.value.implement(receipt, (_input, { ok }) => ok(null));

    const outcome = staticCheck(contextOf(created.value), fakeChecks(), "withSchedules", "check");

    assert.deepEqual(outcome.kind === "passed" ? outcome.passed.keyHorizons : outcome.report, {
      app: fakeHorizonText(APP_HORIZON_MICROS, "app"),
      tasks: new Map([
        ["ping", fakeHorizonText(APP_HORIZON_MICROS, "app")],
        ["receipt", fakeHorizonText(36 * 3_600_000_000, "task")],
      ]),
    });
  });

  test("an implementation of a contract that is not in the list is refused (a registration refusal)", () => {
    const app = implementedApp();

    app.implement(unlisted, (_input, { ok }) => ok(null));

    const refused = report(staticCheck(contextOf(app), fakeChecks(), "withoutSchedules", "worker-startup"));

    assert.equal(refused.phase, "worker-startup");
    assert.deepEqual(
      refused.refusals.map((refusal) => [refusal.code, refusal.path]),
      [["HRS-300", "implement unlisted"]],
    );
  });

  test("a listed contract with no implementation is refused with its place in the list", () => {
    const app = testApp();

    app.implement(ping, ({ n }, { ok }) => ok(n));

    const refused = report(staticCheck(contextOf(app), fakeChecks(), "withoutSchedules", "worker-startup"));

    assert.deepEqual(
      refused.refusals.map((refusal) => [refusal.code, refusal.path]),
      [["HRS-300", "tasks[1] charge"]],
    );
  });

  test("an exception code that the core's code rules refuse is refused", () => {
    const app = testApp();

    app.implement(ping, ({ n }, { ok }) => ok(n), { exceptionMapper: [[RateLimited, "rate limited"]] });
    app.implement(charge, async (_input, { ok }) => ok(null));

    const checks = fakeChecks({ codes: [catalogRefusal("HRS-112", "'rate limited' is invalid")] });
    const refused = report(staticCheck(contextOf(app), checks, "withSchedules", "check"));

    assert.deepEqual(
      refused.refusals.map((refusal) => [refusal.code, refusal.path]),
      [["HRS-112", "implement ping"]],
    );
  });

  test("the check stops at the first phase that refuses", () => {
    const app = testApp();

    app.implement(unlisted, (_input, { ok }) => ok(null));

    const refused = report(staticCheck(contextOf(app), fakeChecks(), "withSchedules", "check"));

    assert.deepEqual(
      refused.refusals.map((refusal) => refusal.path),
      ["implement unlisted"],
    );
  });

  test("each check runs the check cases and the nesting check of the listed workflows, in list order", () => {
    for (const [scope, phase] of EACH_CHECK) {
      const app = workflowApp();

      app.implement(ping, ({ n }, { ok }) => ok(n));
      app.implement(charge, async (_input, { ok }) => ok(null));

      const refused = report(staticCheck(contextOf(app), fakeChecks(), scope, phase));

      assert.equal(refused.phase, phase);
      assert.deepEqual(
        refused.refusals.map((refusal) => [refusal.code, refusal.path]),
        [
          ["HRS-029", "graph workflow builder throwing checkCases[0]"],
          ["HRS-037", "graph workflow builder loop > again > again"],
        ],
      );
    }
  });

  test("builders from a user's factory function, with computed names, pass create and each check", () => {
    for (const [scope, phase] of EACH_CHECK) {
      const app = factoryApp();

      app.implement(ping, ({ n }, { ok }) => ok(n));
      app.implement(charge, async (_input, { ok }) => ok(null));

      assert.equal(staticCheck(contextOf(app), fakeChecks(), scope, phase).kind, "passed", `${scope} ${phase}`);
    }
  });

  test("the workflows phase comes after the registrations and before the implementations", () => {
    const registered = workflowApp();

    registered.implement(unlisted, (_input, { ok }) => ok(null));

    const first = report(staticCheck(contextOf(registered), fakeChecks(), "withSchedules", "check"));
    const second = report(staticCheck(contextOf(workflowApp()), fakeChecks(), "withoutSchedules", "worker-startup"));

    // The registration refusal stops the check before the workflows; the workflow refusals stop it before the
    // implementation rule, which would refuse `tasks[0] ping` and `tasks[1] charge`.
    assert.deepEqual(
      first.refusals.map((refusal) => refusal.path),
      ["implement unlisted"],
    );
    assert.deepEqual(
      second.refusals.map((refusal) => refusal.path),
      ["graph workflow builder throwing checkCases[0]", "graph workflow builder loop > again > again"],
    );
  });

  test("the refusals of the contracts area count in both scopes", () => {
    assert.deepEqual(areaScopes("contracts"), ["withSchedules", "withoutSchedules"]);
  });

  test("a refusal in the contracts list is refused in both scopes", () => {
    assertAreaRefusal("contracts", ["withSchedules", "withoutSchedules"]);
  });

  test("a refusal in the schedules list is refused with the schedules and passes without them", () => {
    assertAreaRefusal("schedules", ["withSchedules"]);
  });

  test("a refusal in the events list is refused in both scopes", () => {
    assertAreaRefusal("events", ["withSchedules", "withoutSchedules"]);
  });
});
