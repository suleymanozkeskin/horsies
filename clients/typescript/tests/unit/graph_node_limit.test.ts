// A graph above the node limit is refused by check with GRAPH_TOO_MANY_NODES.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  AllOf,
  Definitions,
  Duration,
  Retention,
  Retry,
  check,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
  RunDeadline,
} from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";

requireDevAddon();

const GRAPH_MAX_NODES = 10_000;

const STEP_TASK = defineTask({
  name: "ts_graph_node_limit_step",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const TOO_MANY_NODES_GRAPH = defineGraph({
  name: "ts_graph_over_node_limit",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

describe("graph node limit", () => {
  it("a graph of 10001 nodes is refused by check with GRAPH_TOO_MANY_NODES", () => {
    const defs = Definitions({
      tasks: [implement(STEP_TASK, async (_a, n) => ok(n))],
      workflows: [
        implement(TOO_MANY_NODES_GRAPH, {
          checkInputs: [1],
          build: (g, input) => {
            const first = g.task("n0", STEP_TASK, input);

            for (let i = 1; i <= GRAPH_MAX_NODES; i += 1) {
              g.task(`n${i}`, STEP_TASK, i);
            }

            return g.end({ output: first, completesWhen: AllOf([first]) });
          },
        }),
      ],
    });

    const checked = check(defs);

    assert.equal(checked.kind, "ERR", JSON.stringify(checked));

    if (checked.kind === "ERR") {
      assert.ok(
        checked.error.problems.some((p) => p.code === "GRAPH_TOO_MANY_NODES"),
        JSON.stringify(checked.error.problems.slice(0, 5)),
      );
    }
  });
});
