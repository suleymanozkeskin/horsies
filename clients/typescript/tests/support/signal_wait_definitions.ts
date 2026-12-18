// The definitions of the live tests of runs signaled by a ref from an id: one durable function that waits for one
// signal. The worker script and the test client both import them, so both sides list the same definitions.

import { defineDurableFunction, defineSignal, Definitions, Duration, h, implement, ok, Retention } from "../../horsies/src/index.ts";

export const RESUME_SIGNAL = defineSignal({ name: "live_resume", payload: h.object({ note: h.string() }), bufferLimit: 4 });

export const WAITING_WORKFLOW = defineDurableFunction({
  name: "live_waiting_workflow",
  version: 2,
  input: h.object({ label: h.string() }),
  output: h.object({ note: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
  signals: [RESUME_SIGNAL],
});

export const SIGNAL_WAIT_DEFINITIONS = Definitions({
  workflows: [
    implement(WAITING_WORKFLOW, async (ctx, input) => {
      const arrived = await ctx.waitFirst([RESUME_SIGNAL.arrival()], { until: Duration.minutes(5) });

      return ok({ note: arrived.kind === "FIRST" ? `${input.label}:${arrived.value.payload.note}` : "timed_out" });
    }),
  ],
});
