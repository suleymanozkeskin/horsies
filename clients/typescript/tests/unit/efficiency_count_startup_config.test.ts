// Exact count tests of the work at startup, isolate load, graph build, check and config. Each test counts the calls, copies or allocations that one path
// makes, and asserts the exact number: a count is a test, a time is not.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import * as wireOps from "../../perennial/src/_catalog/wire_ops.ts";
import { problemsBeforeCore } from "../../perennial/src/engine/app.ts";
import { buildGraphForCheck } from "../../perennial/src/engine/graph.ts";
import { levelsArgument } from "../../perennial/src/engine/logging.ts";
import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";
import {
  AllOf,
  Definitions,
  Duration,
  Queue,
  Retention,
  RunDeadline,
  defineDurableFunction,
  definePublishedValue,
  defineTask,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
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

describe("Exact counts of the work at startup, isolate load, graph build and config", () => {
  test("wire_ops carries no OPERATIONS table: no isolate parses its refusal arrays", () => {
    assert.equal(
      Object.hasOwn(wireOps, "OPERATIONS"),
      false,
      "expected the generated wire_ops module to export no OPERATIONS table (no reader uses it), observed one",
    );
  });

  test("buildGraphBlueprintJson walks node input once without separate rejectNestedBindings + Object.values pass", async () => {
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
      `expected 1 walk (50 getter reads) over 50 graph input items, observed ${getterReads} reads`,
    );
    assert.equal(
      objectValuesCalls,
      0,
      `expected 0 Object.values allocations in graph input walk, observed ${objectValuesCalls}`,
    );
  });

  test("serializeDefinitions, problemsBeforeCore, and levelsArgument avoid O(N^2) filter/sort loops", async () => {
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

    // One durable function in two versions, each with the same published values: the serializer merges the names of
    // the versions (`mergePublishedNames`). The merge with a scan of the merged list for each name runs 2 x 50 x 50
    // predicates.
    const flowPublished = published.slice(0, 50);

    const workflows = [1, 2].map((version) =>
      implement(
        defineDurableFunction({
          name: "flow_s4",
          version,
          input: h.none(),
          output: h.none(),
          execution: "SHARED_ASYNC",
          deadline: RunDeadline.NO_DEADLINE,
          published: flowPublished,
        }),
        async () => ok(null),
      ),
    );

    const defs = Definitions({ tasks, workflows });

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
        levelsArgument({ default: "INFO", loggers: { "perennial.cli": "DEBUG", "perennial.workflow": "ERROR" } });
      },
    );

    assert.ok(
      filterPredicateRuns <= publishedCount * 2,
      `filter: expected O(N) (<= ${publishedCount * 2}) filter predicate runs for ${publishedCount} tasks and 2 versions of 50 published values, observed ${filterPredicateRuns}`,
    );
    assert.ok(
      sortCalls <= 1,
      `logging sort: expected <= 1 sort call in levelsArgument(), observed ${sortCalls}`,
    );
  });
});
