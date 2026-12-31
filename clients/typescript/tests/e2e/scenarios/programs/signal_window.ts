// A member end or a timer, and a signal, that one wake-up of a durable function finds together.
//
// - `childVsSignal` starts the child function `child` (one gated step) and waits for the first of the child and a
//   `Nudge`; when the child wins, it waits for a `Nudge` again, so it reads a signal that the first wait left in the
//   buffer.
// - `stepVsSignal` does the same with the gated step `step` in place of the child.
// - `allVsSignal` starts the gated step `step` and waits for all of its steps, or early for a `Nudge`; then it goes on as
//   `stepVsSignal`.
// - `timerVsSignal` waits for a `Nudge` until its input time. The buffer of `Nudge` holds one signal.

import {
  Duration,
  defineDurableFunction,
  defineSignal,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
  type WorkflowContext,
} from "../../../../perennial/src/index.ts";

import {
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  scenarioDefinitions,
  type Mode,
  type WorkerProfileOptions,
} from "./common.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

/** The until bound of the first wait: far above the scenario, so only the member or the signal ends it. */
export const WAIT_WINDOW = Duration.minutes(5);

/** The until bound of the second wait. The signal is in the buffer before it opens, so it ends at once; only a signal
 * that the first wait lost lets it reach the bound. */
export const BUFFERED_NUDGE_WINDOW = Duration.seconds(5);
export const STAGE = "win_step";

export const Nudge = defineSignal({
  name: "win_nudge",
  payload: h.object({ value: h.string() }),
  bufferLimit: 1,
});

export interface TimerIn {
  readonly label: string;
  readonly timeoutMs: number;
}

/** What ended the first wait, and the text of the signal that each wait took. */
export interface WindowOut {
  readonly winner: string;
  readonly firstNudge: string | undefined;
  readonly secondNudge: string | undefined;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly step: TaskDefinition<Label, Done, never>;
  readonly child: DurableFunctionDefinition<Label, Done, never>;
  readonly childVsSignal: DurableFunctionDefinition<Label, WindowOut, never>;
  readonly stepVsSignal: DurableFunctionDefinition<Label, WindowOut, never>;
  readonly allVsSignal: DurableFunctionDefinition<Label, WindowOut, never>;
  readonly timerVsSignal: DurableFunctionDefinition<TimerIn, WindowOut, never>;
}

const MODE: Mode = "shared_async";
const TIMED_OUT: WindowOut = { winner: "TIMER", firstNudge: undefined, secondNudge: undefined };
let built: Program | undefined;

function endedBySignal(text: string): WindowOut {
  return { winner: "SIGNAL", firstNudge: text, secondNudge: undefined };
}

/** The answer after a member end won the first wait: a second wait takes the signal that the first one left in the
 * buffer. */
async function endedByMember(ctx: WorkflowContext): Promise<WindowOut> {
  const left = await ctx.wait(Nudge.arrival(), { until: BUFFERED_NUDGE_WINDOW });

  return {
    winner: "MEMBER",
    firstNudge: undefined,
    secondNudge: left.kind === "SIGNAL_RECEIVED" ? left.payload.value : undefined,
  };
}

export function program(): Program {
  if (built !== undefined) {
    return built;
  }

  const execution = executionOf(MODE);
  const step = gatedTask("win_step", STAGE, MODE);
  const label = h.object({ label: h.string() });

  const windowOut = h.object({
    winner: h.string(),
    firstNudge: h.optional(h.string()),
    secondNudge: h.optional(h.string()),
  });

  const child = defineDurableFunction({
    name: "win_child",
    version: 1,
    input: label,
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const childVsSignal = defineDurableFunction({
    name: "win_child_vs_signal",
    version: 1,
    input: label,
    output: windowOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Nudge],
  });

  const stepVsSignal = defineDurableFunction({
    name: "win_step_vs_signal",
    version: 1,
    input: label,
    output: windowOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Nudge],
  });

  const allVsSignal = defineDurableFunction({
    name: "win_all_vs_signal",
    version: 1,
    input: label,
    output: windowOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Nudge],
  });

  const timerVsSignal = defineDurableFunction({
    name: "win_timer_vs_signal",
    version: 1,
    input: h.object({ label: h.string(), timeoutMs: h.int() }),
    output: windowOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Nudge],
  });

  const childBody = implement(child, async (ctx, value) => {
    const done = await ctx.runStep(step.definition, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    return done;
  });

  const childVsSignalBody = implement(childVsSignal, async (ctx, value) => {
    const pending = await ctx.startChild(child, value, { whenParentEnds: "CANCEL" });
    const ended = await ctx.waitFirst({ child: pending, nudge: Nudge.arrival() }, { until: WAIT_WINDOW });

    if (ended.kind === "TIME_REACHED") {
      return ok(TIMED_OUT);
    }

    switch (ended.member) {
      case "child":
        return ok(await endedByMember(ctx));
      case "nudge":
        return ok(endedBySignal(ended.answer.payload.value));
    }
  });

  const stepVsSignalBody = implement(stepVsSignal, async (ctx, value) => {
    const pending = await ctx.startStep(step.definition, value);
    const ended = await ctx.waitFirst({ step: pending, nudge: Nudge.arrival() }, { until: WAIT_WINDOW });

    if (ended.kind === "TIME_REACHED") {
      return ok(TIMED_OUT);
    }

    switch (ended.member) {
      case "step":
        return ok(await endedByMember(ctx));
      case "nudge":
        return ok(endedBySignal(ended.answer.payload.value));
    }
  });

  const allVsSignalBody = implement(allVsSignal, async (ctx, value) => {
    const pending = await ctx.startStep(step.definition, value);
    const ended = await ctx.waitAll([pending], { until: WAIT_WINDOW, onSignal: [Nudge.arrival()] });

    if (!("kind" in ended)) {
      return ok(await endedByMember(ctx));
    }

    switch (ended.kind) {
      case "SIGNAL_RECEIVED":
        return ok(endedBySignal(ended.payload.value));
      case "TIME_REACHED":
        return ok(TIMED_OUT);
    }
  });

  const timerVsSignalBody = implement(timerVsSignal, async (ctx, value) => {
    const ended = await ctx.wait(Nudge.arrival(), { until: Duration.milliseconds(value.timeoutMs) });

    return ok(ended.kind === "SIGNAL_RECEIVED" ? endedBySignal(ended.payload.value) : TIMED_OUT);
  });

  built = {
    definitions: scenarioDefinitions({
      tasks: [step.body],
      workflows: [childBody, childVsSignalBody, stepVsSignalBody, allVsSignalBody, timerVsSignalBody],
    }),
    step: step.definition,
    child,
    childVsSignal,
    stepVsSignal,
    allVsSignal,
    timerVsSignal,
  };

  return built;
}

export const PROFILE: WorkerProfileOptions = { isolated: 1, sharedSeats: 6 };
export const WORKER_NAME = "win";
