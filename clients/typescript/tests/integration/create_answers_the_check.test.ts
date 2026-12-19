// `TestRuntime.create` on the test database answers a program that the check refuses with the refusal of `check`: the
// same codes, never a defect. A workflow name listed under two forms made the core raise a defect while it converted
// the answer of create (`CORE_PANIC`).
// Needs the addon and the test database: set HORSIES_NATIVE_ADDON_PATH and HORSIES_TEST_DATABASE_URL.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AllOf,
  check,
  defineDurableFunction,
  defineGraph,
  defineTask,
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Retention,
  TestRuntime,
} from "../../horsies/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const STEP = defineTask({
  name: "ccc_two_forms_step",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(5),
});

const AS_DURABLE = defineDurableFunction({
  name: "ccc_two_forms",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
});

const AS_GRAPH = defineGraph({
  name: "ccc_two_forms",
  version: 2,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
});

const DEFINITIONS = Definitions({
  tasks: [implement(STEP, async (_attempt, input) => ok(input))],
  workflows: [
    implement(AS_DURABLE, async (_ctx, input) => ok(input)),
    implement(AS_GRAPH, {
      checkInputs: [1],
      build(g, input) {
        const node = g.task("n", STEP, input);

        return g.end({ output: node, completesWhen: AllOf([node]) });
      },
    }),
  ],
});

describe("create answers the refusal of the check", () => {
  test("a workflow name under two forms: the codes of check", async () => {
    const checked = check(DEFINITIONS);

    assert.equal(checked.kind, "ERR", JSON.stringify(checked));

    const expected = checked.error.problems.map((problem) => problem.code).sort();

    assert.ok(expected.includes("WORKFLOW_FORM_MISMATCH"), expected.join(", "));

    await withTempDatabase("ccc_two_forms", async (databaseUrl) => {
      const created = await TestRuntime.create(DEFINITIONS, { url: databaseUrl });

      assert.equal(created.kind, "ERR", JSON.stringify(created));
      assert.equal(created.error.kind, "INVALID_CONFIG", JSON.stringify(created.error));
      assert.deepEqual(created.error.problems.map((problem) => problem.code).sort(), expected);
    });
  });
});
