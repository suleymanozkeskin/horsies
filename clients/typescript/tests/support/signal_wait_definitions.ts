// The definitions of the live tests of runs signaled by a ref from an id: one durable function that waits for one
// signal. The worker script and the test client both import them, so both sides list the same definitions.

import {
  defineDurableFunction,
  defineSignal,
  Definitions,
  DurableRunRef,
  Duration,
  h,
  implement,
  ok,
  Retention,
  RunDeadline,
  WorkflowRunId,
} from "../../perennial/src/index.ts";

export const RESUME_SIGNAL = defineSignal({ name: "live_resume", payload: h.object({ note: h.string() }), bufferLimit: 4 });

export const WAITING_WORKFLOW = defineDurableFunction({
  name: "live_waiting_workflow",
  version: 2,
  input: h.object({ label: h.string() }),
  output: h.object({ note: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
  signals: [RESUME_SIGNAL],
});

export const STARTING_WORKFLOW = defineDurableFunction({
  name: "live_starting_workflow",
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.object({ started: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

export const SIGNAL_BY_ID_WORKFLOW = defineDurableFunction({
  name: "live_signal_by_id_workflow",
  version: 1,
  input: h.object({ targetRunId: h.string(), note: h.string() }),
  output: h.object({ outcome: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
  otherTargets: [WAITING_WORKFLOW],
});

export const SIGNAL_WAIT_DEFINITIONS = Definitions({
  workflows: [
    implement(STARTING_WORKFLOW, async (ctx, input) => {
      const started = await ctx.start(WAITING_WORKFLOW, { label: input.label });

      return ok({ started: started.kind === "STARTED" ? started.run.id.toText() : started.kind });
    }),
    implement(SIGNAL_BY_ID_WORKFLOW, async (ctx, input) => {
      const parsed = WorkflowRunId.parse(input.targetRunId);

      if (parsed.kind !== "OK") {
        return ok({ outcome: "BAD_ID" });
      }

      const signaled = await ctx.signal(DurableRunRef.ofId(parsed.value), RESUME_SIGNAL, { note: input.note });

      return ok({ outcome: signaled.kind });
    }),
    implement(WAITING_WORKFLOW, async (ctx, input) => {
      const arrived = await ctx.wait(RESUME_SIGNAL.arrival(), { until: Duration.minutes(5) });

      return ok({ note: arrived.kind === "SIGNAL_RECEIVED" ? `${input.label}:${arrived.payload.note}` : "timed_out" });
    }),
  ],
});
