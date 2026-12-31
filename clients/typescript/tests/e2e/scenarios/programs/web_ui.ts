// Scenario OBS-04: a small graph and durable program read through the web UI JSON routes.
//
// Graph `obs04_graph(label)` waits for the signal `obs04_go` at node `approval` (until 30 s), sleeps 1 s at node `nap`,
// runs the child durable function `obs04_child` at node `child`, and runs the task `obs04_step` at node `finish`.
// `obs04_child` runs one step of the same task. `obs04_bad` raises at once and quarantines with `WORKFLOW_CODE_RAISED`.

import {
  AllOf,
  Duration,
  Retry,
  RunDeadline,
  RunLimit,
  defineDurableFunction,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type TaskDefinition,
  type Worker,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  factsOf,
  mixedWorker,
  scenarioDefinitions,
} from "./common.ts";

export const APPROVAL_WINDOW = Duration.seconds(30);
export const NAP = Duration.seconds(1);
export const SIGNAL_NAME = "obs04_go";
export const LIMIT_NAME = "obs04_limit";
export const HELD_GATE = "obs04_held";

/** An inline step needs a timeout below the wake-up time limit (60 s by default). */
const HELD_STEP_TIMEOUT = Duration.seconds(45);

/** Far above the scenario: the sleeper is read while it sleeps, and cancelled at the end. */
export const SLEEPER_SLEEP = Duration.minutes(10);
export const BAD_LIMIT = RunLimit(LIMIT_NAME, { initialMaxOpen: 1, whenFull: "WAIT" });

export const Go = defineSignal({
  name: SIGNAL_NAME,
  payload: h.object({ label: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export interface WorkIn {
  readonly label: string;
}

export interface WorkOut {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly graph: GraphDefinition<WorkIn, WorkOut>;
  readonly waitBad: GraphDefinition<WorkIn, WorkOut>;
  readonly child: DurableFunctionDefinition<WorkIn, WorkOut, never>;
  readonly bad: DurableFunctionDefinition<WorkIn, WorkOut, never>;
  readonly segment: DurableFunctionDefinition<WorkIn, WorkOut, never>;
  /** 3 recorded steps of a segment limit of 5: below the warning level of 4/5. */
  readonly segmentBelow: DurableFunctionDefinition<WorkIn, WorkOut, never>;
  /** 4 recorded steps of a segment limit of 5: at the warning level of 4/5. */
  readonly segmentAt: DurableFunctionDefinition<WorkIn, WorkOut, never>;
  /** Its inline step stands at the gate `HELD_GATE`, so its wake-up keeps its seat. */
  readonly held: DurableFunctionDefinition<WorkIn, WorkOut, never>;
  readonly sleeper: DurableFunctionDefinition<WorkIn, WorkOut, never>;
  readonly step: TaskDefinition<WorkIn, WorkOut, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "SHARED_ASYNC";
  const workIn = h.object({ label: h.string() });
  const workOut = h.object({ label: h.string() });

  const step = defineTask({
    name: "obs04_step",
    input: workIn,
    output: workOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const child = defineDurableFunction({
    name: "obs04_child",
    version: 1,
    input: workIn,
    output: workOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const bad = defineDurableFunction({
    name: "obs04_bad",
    version: 1,
    input: workIn,
    output: workOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    runLimit: BAD_LIMIT,
  });

  const segment = defineDurableFunction({
    name: "obs04_segment",
    version: 1,
    input: workIn,
    output: workOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    maxStepsPerSegment: 4,
  });

  const countedSteps = (name: string, steps: number) => {
    const definition = defineDurableFunction({
      name,
      version: 1,
      input: workIn,
      output: workOut,
      execution,
      deadline: RunDeadline.after(WORKFLOW_DEADLINE),
      retention: RETENTION,
      maxStepsPerSegment: 5,
    });

    const body = implement(definition, async (ctx, value) => {
      for (let index = 0; index < steps; index += 1) {
        await ctx.now();
      }

      return ok({ label: value.label });
    });

    return { definition, body };
  };

  const segmentBelow = countedSteps("obs04_segment_below", 3);
  const segmentAt = countedSteps("obs04_segment_at", 4);

  const heldStep = defineTask({
    name: "obs04_held_step",
    input: workIn,
    output: workOut,
    execution,
    timeout: HELD_STEP_TIMEOUT,
    retention: RETENTION,
  });

  const heldStepBody = implement(heldStep, async (attempt: Attempt, value) => {
    await ledger.recordStart("obs04_held", value.label, factsOf(attempt));
    const closed = await ledger.waitGate(HELD_GATE);

    if (closed !== undefined) {
      throw new Error(`obs04_held ${value.label}: the gate ${closed.gate} was never opened`);
    }

    return ok({ label: value.label });
  });

  const held = defineDurableFunction({
    name: "obs04_held",
    version: 1,
    input: workIn,
    output: workOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const heldBody = implement(held, async (ctx, value) => {
    const done = await ctx.runInlineStep(heldStep, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`obs04_held: step ended ${JSON.stringify(done)}`);
  });

  const sleeper = defineDurableFunction({
    name: "obs04_sleeper",
    version: 1,
    input: workIn,
    output: workOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const sleeperBody = implement(sleeper, async (ctx, value) => {
    await ctx.sleep(SLEEPER_SLEEP);

    return ok({ label: value.label });
  });

  const graph = defineGraph({
    name: "obs04_graph",
    version: 1,
    input: workIn,
    output: workOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Go],
  });

  const waitBad = defineGraph({
    name: "obs04_wait_bad",
    version: 1,
    input: workIn,
    output: workOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const stepBody = implement(step, async (attempt: Attempt, value) => {
    void attempt;

    return ok({ label: value.label });
  });

  const childBody = implement(child, async (ctx, value) => {
    const done = await ctx.runStep(step, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`obs04_child: step ended ${JSON.stringify(done)}`);
  });

  const badBody = implement(bad, async (_ctx, value) => {
    throw new Error(`obs04 failure for ${value.label}`);
  });

  const segmentBody = implement(segment, async (ctx, value) => {
    for (let index = 0; index < 4; index += 1) {
      await ctx.now();
    }

    return ok({ label: value.label });
  });

  const graphBody = implement(graph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const approval = g.signalWait("approval", Go, {
        until: APPROVAL_WINDOW,
        matchKey: value.label,
      });

      const nap = g.sleep("nap", NAP, { waitsFor: AllOf([approval]) });
      const childNode = g.child("child", child, { label: value.label }, { waitsFor: AllOf([nap]) });
      const finish = g.task("finish", step, { label: value.label }, { waitsFor: AllOf([childNode]) });

      return g.end({ output: finish, completesWhen: AllOf([finish]) });
    },
  });

  const waitBadBody = implement(waitBad, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const badNode = g.child("bad", bad, { label: value.label });
      const finish = g.task("finish", step, { label: value.label }, { waitsFor: AllOf([badNode]) });

      return g.end({ output: finish, completesWhen: AllOf([finish]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [stepBody, heldStepBody],
    workflows: [
      graphBody,
      waitBadBody,
      childBody,
      badBody,
      segmentBody,
      segmentBelow.body,
      segmentAt.body,
      heldBody,
      sleeperBody,
    ],
  });

  cached = {
    definitions,
    graph,
    waitBad,
    child,
    bad,
    segment,
    segmentBelow: segmentBelow.definition,
    segmentAt: segmentAt.definition,
    held,
    sleeper,
    step,
  };

  return cached;
}

export function workerName(): string {
  return "obs04-worker";
}

export function worker(): Worker {
  return mixedWorker("obs04-worker", { isolated: 1, sharedSeats: 4 });
}

export function oneSeatWorker(): Worker {
  return mixedWorker("obs04-one-seat", { isolated: 1, sharedSeats: 1 });
}
