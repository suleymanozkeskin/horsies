import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { getAddon, unwrapSync } from "../../horsies/src/v9/bridge.ts";
import { Definitions, defineTask, implement, Queue } from "../../horsies/src/v9/definitions.ts";
import { ok } from "../../horsies/src/v9/results.ts";
import { h, unionSchema } from "../../horsies/src/v9/schema.ts";
import { serializeDefinitions } from "../../horsies/src/v9/serialize.ts";
import type { Schema } from "../../horsies/src/v9/types.ts";
import { Duration } from "../../horsies/src/v9/units.ts";

const defaultQueue = Queue("default", { priority: 1 });

function taskWithInput(name: string, input: Schema<unknown>) {
  const def = defineTask({
    name,
    input,
    output: h.int(),
    execution: "SHARED_ASYNC",
    cancelGrace: Duration.seconds(5),
    queue: defaultQueue,
    timeout: Duration.seconds(30),
  });

  return implement(def, async () => ok(1));
}

function checkInput(name: string, input: Schema<unknown>) {
  const defs = Definitions({ tasks: [taskWithInput(name, input)] });
  const serialized = serializeDefinitions(defs);

  return unwrapSync("checkDefinitionsStatic", () =>
    getAddon().checkDefinitionsStatic(
      serialized.bundleJson,
      [...serialized.registeredTaskNames],
      [...serialized.registeredBlockingTaskNames],
      [...serialized.registeredDbStepNames],
      [...serialized.registeredDurableKeys],
      [...serialized.registeredGraphKeys],
    ),
  );
}

describe("record union overlap", () => {
  it("refuses a union of two object schemas that accept the same fields", () => {
    const overlap = unionSchema<unknown>([
      h.object({ path: h.string() }),
      h.object({ path: h.string() }),
    ]);

    const result = checkInput("union_overlap", overlap);

    assert.equal(result.ok, false);

    const problem = result.problems?.find((item) => item.code === "RECORD_UNION_MEMBERS_OVERLAP");

    assert.notEqual(problem, undefined);
    assert.equal(problem?.subject, "task union_overlap");
    assert.match(problem?.detail ?? "", /input/);
  });

  it("accepts object schemas whose required fields differ", () => {
    const disjoint = unionSchema<unknown>([
      h.object({ path: h.string() }),
      h.object({ path: h.string(), entries: h.array(h.string()) }),
    ]);

    assert.equal(checkInput("union_disjoint", disjoint).ok, true);
  });

  it("accepts object schemas told apart by a required literal enum field of different values", () => {
    const tagged = unionSchema<unknown>([
      h.object({ kind: h.enumOf(["a"]), x: h.int() }),
      h.object({ kind: h.enumOf(["b"]), x: h.int() }),
    ]);

    assert.equal(checkInput("union_tagged", tagged).ok, true);
  });
});
