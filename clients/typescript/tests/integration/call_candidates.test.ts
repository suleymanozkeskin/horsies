// `among`: the list of the definitions that one step call, child call or graph node can start. A pick outside the list
// quarantines the run, also when the version lists the definition. A pick from the list runs.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AllOf,
  Definitions,
  Duration,
  Queue,
  RunDeadline,
  TestRuntime,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  ignore,
  implement,
  ok,
  type WorkflowContext,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("call_candidates_q", { priority: 50 });

const task = (name: string) =>
  defineTask({ name, input: h.none(), output: h.string(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30), queue: QUEUE });

const booking = (name: string) =>
  defineDatabaseStepTask({ name, input: h.none(), output: h.string(), timeout: Duration.seconds(10) });

const child = (name: string) =>
  defineDurableFunction({
    name,
    version: 1,
    input: h.none(),
    output: h.string(),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(Duration.minutes(5)),
    queue: QUEUE,
  });

const byRoad = task("candidates_by_road");
const bySea = task("candidates_by_sea");
const byAir = task("candidates_by_air");
const bookRoad = booking("candidates_book_road");
const bookSea = booking("candidates_book_sea");
const bookAir = booking("candidates_book_air");
const roadFlow = child("candidates_road_flow");
const seaFlow = child("candidates_sea_flow");
const airFlow = child("candidates_air_flow");

/** Each call form. Its list names the definitions by sea and by road. With `inTheList` the code picks the one by road, and
 * else the one by air, which the version lists for another call. */
const CALLS: Readonly<Record<string, (ctx: WorkflowContext, inTheList: boolean) => Promise<void>>> = {
  runStep: async (ctx, inTheList) => {
    ignore(await ctx.runStep(inTheList ? byRoad : byAir, null, { among: [bySea, byRoad] }));
  },
  startStep: async (ctx, inTheList) => {
    await ctx.startStep(inTheList ? byRoad : byAir, null, { among: [bySea, byRoad] });
  },
  startSteps: async (ctx, inTheList) => {
    await ctx.startSteps(inTheList ? byRoad : byAir, [{ input: null }, { input: null }], { among: [bySea, byRoad] });
  },
  runInlineStep: async (ctx, inTheList) => {
    ignore(await ctx.runInlineStep(inTheList ? byRoad : byAir, null, { among: [bySea, byRoad] }));
  },
  runDatabaseStep: async (ctx, inTheList) => {
    ignore(await ctx.runDatabaseStep(inTheList ? bookRoad : bookAir, null, { among: [bookSea, bookRoad] }));
  },
  runChild: async (ctx, inTheList) => {
    ignore(await ctx.runChild(inTheList ? roadFlow : airFlow, null, { among: [seaFlow, roadFlow] }));
  },
  startChild: async (ctx, inTheList) => {
    await ctx.startChild(inTheList ? roadFlow : airFlow, null, { whenParentEnds: "CANCEL", among: [seaFlow, roadFlow] });
  },
};

const flow = defineDurableFunction({
  name: "candidates_flow",
  version: 1,
  input: h.object({ form: h.string(), inTheList: h.bool() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
  otherTargets: [byRoad, bySea, byAir, bookRoad, bookSea, bookAir, roadFlow, seaFlow, airFlow],
});

const graph = defineGraph({
  name: "candidates_graph",
  version: 1,
  input: h.bool(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  queue: QUEUE,
  otherTargets: [byAir, airFlow],
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(byRoad, async () => ok("road")),
    implement(bySea, async () => ok("sea")),
    implement(byAir, async () => ok("air")),
    implement(bookRoad, async () => ok("road")),
    implement(bookSea, async () => ok("sea")),
    implement(bookAir, async () => ok("air")),
  ],
  workflows: [
    implement(roadFlow, async () => ok("road")),
    implement(seaFlow, async () => ok("sea")),
    implement(airFlow, async () => ok("air")),
    implement(flow, async (ctx, { form, inTheList }) => {
      const call = CALLS[form];

      assert.ok(call !== undefined, form);
      await call(ctx, inTheList);

      return ok("ended");
    }),
    implement(graph, {
      checkInputs: [true],
      build(g, inTheList) {
        const first = g.task("task", inTheList ? byRoad : byAir, null, { among: [bySea, byRoad] });
        const second = g.child("child", inTheList ? roadFlow : airFlow, null, { among: [seaFlow, roadFlow] });

        return g.end({ output: first, completesWhen: AllOf([first, second]) });
      },
    }),
  ],
});

/** How the run of each form and of the graph ended: `ended`, or the reason and the detail of its quarantine. */
async function endsOf(inTheList: boolean): Promise<ReadonlyMap<string, string>> {
  return withTempDatabase("call_candidates", async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));
    const ends = new Map<string, string>();

    try {
      for (const form of [...Object.keys(CALLS), "graph"]) {
        const { run } = assertKind(
          form === "graph" ? await rt.app.start(graph, inTheList) : await rt.app.start(flow, { form, inTheList }),
          "STARTED",
        );

        assertOk(await rt.runUntilIdle({ maxItems: 200 }));

        const { state } = assertKind(await rt.app.state(run), "FOUND").value;

        ends.set(
          form,
          state.kind === "QUARANTINED" ? `${state.quarantine.reason}: ${state.quarantine.detail}` : state.kind.toLowerCase(),
        );
      }
    } finally {
      await rt.close();
    }

    return ends;
  });
}

describe("among of a step or child call", () => {
  test("quarantines the run when the code picks a definition outside the list", async () => {
    for (const [form, end] of await endsOf(false)) {
      const expected =
        form === "graph"
          ? /^GRAPH_BUILD_REFUSED: the graph build has 2 problem\(s\); NODE_DEFINITION_NOT_IN_CANDIDATES: /
          : /^STEP_NOT_IN_DEFINITIONS: .*is not in the call's among list/;

      assert.match(end, expected, form);
    }
  });

  test("lets a pick from the list run", async () => {
    for (const [form, end] of await endsOf(true)) {
      assert.equal(end, "ended", form);
    }
  });
});
