// Exact-count proof tests for Tier 4 (per startup / isolate load / graph build / check / config): TS-S1, TS-S2, TS-S4.
// Each test asserts the target post-fix count so that it FAILS on the unfixed program branch today,
// reporting the exact observed waste count.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import * as wireOps from "../../horsies/src/_catalog/wire_ops.ts";
import { problemsBeforeCore } from "../../horsies/src/engine/app.ts";
import { buildGraphForCheck } from "../../horsies/src/engine/graph.ts";
import { levelsArgument } from "../../horsies/src/engine/logging.ts";
import { serializeDefinitions } from "../../horsies/src/engine/serialize.ts";
import {
  AllOf,
  Definitions,
  Duration,
  Queue,
  Retention,
  definePublishedValue,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import { spyProperty, withSpies } from "../support/efficiency_count_helpers.ts";

const QUEUE = Queue("startup_q", { priority: 1 });

const GRAPH_TASK = defineTask({
  name: "graph_task",
  input: h.object({ items: h.array(h.object({ x: h.int() })) }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  timeout: Duration.seconds(10),
  retention: Retention.days(7),
});

describe("Tier 4: startup / isolate load / graph build / config count tests", () => {
  test("TS-S1: wire_ops OPERATIONS does not duplicate thousands of refusal code entries across ~60 frozen arrays", () => {
    const maybeOps = (wireOps as Record<string, unknown>)["OPERATIONS"] as
      | Readonly<Record<string, { readonly refusals: readonly string[] }>>
      | undefined;

    if (maybeOps === undefined) {
      return;
    }

    const opEntries = Object.values(maybeOps);
    let totalRefusalSlots = 0;
    const distinctCodes = new Set<string>();
    const distinctArrays = new Set<readonly string[]>();

    for (const op of opEntries) {
      distinctArrays.add(op.refusals);
      totalRefusalSlots += op.refusals.length;

      for (const code of op.refusals) {
        distinctCodes.add(code);
      }
    }

    const duplicateEntries = totalRefusalSlots - distinctCodes.size;

    assert.equal(
      duplicateEntries,
      0,
      `TS-S1: expected 0 duplicate refusal entries in wire_ops OPERATIONS, observed ${duplicateEntries} duplicates (${totalRefusalSlots} total entries across ${distinctArrays.size} arrays for ${distinctCodes.size} distinct codes)`,
    );
  });

  test("TS-S2: buildGraphBlueprintJson walks node input once without separate rejectNestedBindings + Object.values pass", async () => {
    let getterReads = 0;
    let objectValuesCalls = 0;
    const origValues = Object.values;

    const items = Array.from({ length: 50 }, (_, i) => ({
      get x(): number {
        getterReads += 1;

        return i;
      },
    }));

    await withSpies(
      [
        spyProperty(Object, "values", ((target: object) => {
          objectValuesCalls += 1;

          return origValues(target);
        }) as typeof Object.values),
      ],
      () => {
        buildGraphForCheck(
          {
            checkInputs: [{ items }],
            build(g, input: { readonly items: ReadonlyArray<{ readonly x: number }> }) {
              const node = g.task("n1", GRAPH_TASK, input);

              return g.end({ output: node, completesWhen: AllOf([node]) });
            },
          },
          { items },
        );
      },
    );

    assert.equal(
      getterReads,
      50,
      `TS-S2: expected 1 walk (50 getter reads) over 50 graph input items, observed ${getterReads} reads`,
    );
    assert.equal(
      objectValuesCalls,
      0,
      `TS-S2: expected 0 Object.values allocations in graph input walk, observed ${objectValuesCalls}`,
    );
  });

  test("TS-S4 (TS half): serializeDefinitions, problemsBeforeCore, and levelsArgument avoid O(N^2) filter/sort loops", async () => {
    const publishedCount = 100;

    const published = Array.from({ length: publishedCount }, (_, i) =>
      definePublishedValue({ name: `pub_${i}`, value: h.int() }),
    );

    const tasks = Array.from({ length: publishedCount }, (_, i) => {
      const def = defineTask({
        name: `task_s4_${i}`,
        input: h.int(),
        output: h.int(),
        execution: "SHARED_ASYNC",
        queue: QUEUE,
        timeout: Duration.seconds(10),
        retention: Retention.days(7),
        published: [published[i]!],
      });

      return implement(def, (_attempt, n) => Promise.resolve(ok(n)));
    });

    const defs = Definitions({ tasks });

    let filterPredicateRuns = 0;
    let sortCalls = 0;
    const origFilter = Array.prototype.filter;
    const origSort = Array.prototype.sort;

    await withSpies(
      [
        spyProperty(Array.prototype, "filter", function (this: unknown[], pred: (v: unknown, i: number, a: unknown[]) => unknown, thisArg?: unknown) {
          return origFilter.call(
            this,
            (v: unknown, i: number, a: unknown[]) => {
              filterPredicateRuns += 1;

              return pred.call(thisArg, v, i, a);
            },
          );
        } as typeof Array.prototype.filter),
        spyProperty(Array.prototype, "sort", function (this: unknown[], cmp?: (a: unknown, b: unknown) => number) {
          sortCalls += 1;

          return origSort.call(this, cmp);
        }),
      ],
      () => {
        serializeDefinitions(defs);
        problemsBeforeCore(defs);
        levelsArgument({ default: "INFO", loggers: { "horsies.cli": "DEBUG", "horsies.workflow": "ERROR" } });
      },
    );

    assert.ok(
      filterPredicateRuns <= publishedCount * 2,
      `TS-S4 (filter): expected O(N) (<= ${publishedCount * 2}) filter predicate runs for ${publishedCount} tasks/published keys, observed ${filterPredicateRuns}`,
    );
    assert.ok(
      sortCalls <= 1,
      `TS-S4 (logging sort): expected <= 1 sort call in levelsArgument(), observed ${sortCalls}`,
    );
  });
});
