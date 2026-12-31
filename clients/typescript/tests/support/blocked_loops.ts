// The definitions of the live tests of a wake-up whose code blocks the event loop of its shared child process. Each
// workflow blocks the loop once, in another kind of code of its wake-up: the first time that this code runs.

import { appendFileSync, existsSync, writeFileSync } from "node:fs";

import {
  AllOf,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineGraph,
  Definitions,
  defineTask,
  Duration,
  h,
  ignore,
  implement,
  ok,
  Retention,
  Retry,
  RunDeadline,
} from "../../perennial/src/index.ts";

/** The worker ends the process long before. */
const LONGEST_BLOCK_MS = 30_000;

/** The neighbour runs until the worker ends its process. */
const NEIGHBOUR_MS = 40_000;

/** The file that tells whether the code of a workflow blocked the loop before. */
const MARKER = h.object({ marker: h.string() });

/** The input of a graph builder in the checks of an app: the builder blocks nothing there. */
const NO_MARKER = { marker: "" } as const;

const KEPT = { retention: Retention.days(1) } as const;
const STEP = { input: MARKER, output: h.none(), timeout: Duration.seconds(20), retry: Retry.none() } as const;
const WORKFLOW = { ...KEPT, version: 1, input: MARKER, output: h.none(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)) } as const;

/** A run on the seat beside the wake-up. It writes a line to its file when it starts. */
export const NEIGHBOUR = defineTask({ ...KEPT, name: "beside_a_blocked_loop", input: h.string(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retry: Retry.none() });

const INLINE_STEP = defineTask({ ...STEP, ...KEPT, name: "blocks_as_an_inline_step", execution: "SHARED_ASYNC" });
const DATABASE_STEP = defineDatabaseStepTask({ ...STEP, name: "blocks_as_a_database_step" });
const NODE = defineTask({ ...STEP, ...KEPT, name: "node_of_the_blocking_graph", execution: "SHARED_ASYNC" });

const BLOCKS_IN_ITS_BODY = defineDurableFunction({ ...WORKFLOW, name: "blocks_in_its_durable_body" });
const BLOCKS_IN_AN_INLINE_STEP = defineDurableFunction({ ...WORKFLOW, name: "blocks_in_an_inline_step", otherTargets: [INLINE_STEP] });
const BLOCKS_IN_A_DATABASE_STEP = defineDurableFunction({ ...WORKFLOW, name: "blocks_in_a_database_step", otherTargets: [DATABASE_STEP] });
const BLOCKS_IN_ITS_BUILDER = defineGraph({ ...WORKFLOW, name: "blocks_in_its_graph_builder" });

export const DURABLE_FUNCTIONS = [BLOCKS_IN_ITS_BODY, BLOCKS_IN_AN_INLINE_STEP, BLOCKS_IN_A_DATABASE_STEP] as const;
export const GRAPH = BLOCKS_IN_ITS_BUILDER;

/** Gives the event loop no turn, the first time that it is called for `marker`. */
function blocksTheLoopOnce(marker: string): void {
  if (marker === NO_MARKER.marker || existsSync(marker)) {
    return;
  }

  writeFileSync(marker, "");
  Atomics.wait(new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT)), 0, 0, LONGEST_BLOCK_MS);
}

export const DEFINITIONS = Definitions({
  tasks: [
    implement(NEIGHBOUR, async (_attempt, file) => {
      appendFileSync(file, "the neighbour starts\n");
      await new Promise((resolve) => {
        setTimeout(resolve, NEIGHBOUR_MS);
      });

      return ok(null);
    }),
    implement(INLINE_STEP, async (_attempt, { marker }) => {
      blocksTheLoopOnce(marker);

      return ok(null);
    }),
    implement(DATABASE_STEP, async (_tx, { marker }) => {
      blocksTheLoopOnce(marker);

      return ok(null);
    }),
    implement(NODE, async () => ok(null)),
  ],
  workflows: [
    implement(BLOCKS_IN_ITS_BODY, async (_ctx, { marker }) => {
      blocksTheLoopOnce(marker);

      return ok(null);
    }),
    implement(BLOCKS_IN_AN_INLINE_STEP, async (ctx, input) => {
      ignore(await ctx.runInlineStep(INLINE_STEP, input));

      return ok(null);
    }),
    implement(BLOCKS_IN_A_DATABASE_STEP, async (ctx, input) => {
      ignore(await ctx.runDatabaseStep(DATABASE_STEP, input));

      return ok(null);
    }),
    implement(BLOCKS_IN_ITS_BUILDER, {
      checkInputs: [NO_MARKER],
      build: (g, { marker }) => {
        blocksTheLoopOnce(marker);

        const node = g.task("node", NODE, NO_MARKER);

        return g.end({ output: node, completesWhen: AllOf([node]) });
      },
    }),
  ],
});
