// Scenario SCH-02: schedule operations.
//
// Code schedules: `tick` (the task `tick`, every 1 s) and `nightly` (the graph `nightly_graph`, every 2 s, catch-up 2).
// The data schedule `audit` (the durable function `audit`) is made, changed and removed at run time. Every body applies
// one effect keyed by the fire time of the schedule that made its run (`root_origin`), so a fire time that made two runs
// shows as a repeated effect.

import {
  AllOf,
  Duration,
  Retry,
  RunDeadline,
  Schedule,
  ScheduleSet,
  SchedulePattern,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type Origin,
  type TaskDefinition,
  type TaskImplementation,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const TICK_EVERY = Duration.seconds(1);
export const NIGHTLY_EVERY = Duration.seconds(2);
export const NIGHTLY_CATCH_UP = 2;
export const TICK_CATCH_UP = 3;
export const AUDIT_FIRST_EVERY = Duration.seconds(1);
export const AUDIT_CHANGED_EVERY = Duration.seconds(3600);
export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 8;

const LabelSchema = h.object({ label: h.string() });
const DoneSchema = h.object({ label: h.string() });

export interface Label {
  readonly label: string;
}

export interface Done {
  readonly label: string;
}

/** The effect key of a run made by a schedule: its fire time. */
export function fireKey(origin: Origin): string {
  if (origin.kind === "SCHEDULED_FIRE") {
    return origin.fireTime.toDate().toISOString();
  }

  throw new Error(`a scheduled run with the origin ${JSON.stringify(origin)}`);
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly tick: TaskDefinition<Label, Done, never>;
  readonly rollNode: TaskDefinition<Label, Done, never>;
  readonly auditStep: TaskDefinition<Label, Done, never>;
  readonly nightlyGraph: GraphDefinition<Label, Done>;
  readonly audit: DurableFunctionDefinition<Label, Done, never>;
}

function bodyOf(effect: string, name: string): {
  readonly definition: TaskDefinition<Label, Done, never>;
  readonly body: TaskImplementation;
} {
  const definition = defineTask({
    name,
    input: LabelSchema,
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const body = implement(definition, async (attempt: Attempt, value) => {
    const key = fireKey(attempt.rootOrigin);
    const facts = factsOf(attempt);

    await ledger.recordStart(effect, key, facts);
    await ledger.applyEffect(effect, key, facts);

    return ok({ label: value.label });
  });

  return { definition, body };
}

export function program(mode: Mode): Program {
  if (mode !== "shared_async") {
    throw new Error(`SCH-02 runs on shared_async, got ${mode}`);
  }

  const tick = bodyOf("tick", "sch02_tick");
  const rollNode = bodyOf("nightly", "sch02_roll");
  const auditStep = bodyOf("audit", "sch02_audit_step");

  const nightlyGraph = defineGraph({
    name: "sch02_nightly_graph",
    version: 1,
    input: LabelSchema,
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const audit = defineDurableFunction({
    name: "sch02_audit",
    version: 1,
    input: LabelSchema,
    output: DoneSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const nightlyGraphBody = implement(nightlyGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const roll = g.task("roll", rollNode.definition, { label: value.label });

      return g.end({ output: roll, completesWhen: AllOf([roll]) });
    },
  });

  const auditBody = implement(audit, async (ctx, value) => {
    const step = await ctx.runStep(auditStep.definition, { label: value.label });

    if (step.kind === "COMPLETED") {
      return ok(step.value);
    }

    if (step.kind === "NOT_COMPLETED") {
      return step;
    }

    throw new Error(`audit: step ended ${JSON.stringify(step)}`);
  });

  const schedules = [
    Schedule({
      name: "tick",
      target: tick.definition,
      input: { label: "tick" },
      pattern: SchedulePattern.interval(TICK_EVERY),
      timezone: "UTC",
      catchUp: TICK_CATCH_UP,
    }),
    Schedule({
      name: "nightly",
      target: nightlyGraph,
      input: { label: "nightly" },
      pattern: SchedulePattern.interval(NIGHTLY_EVERY),
      timezone: "UTC",
      catchUp: NIGHTLY_CATCH_UP,
    }),
  ];

  const definitions = scenarioDefinitions({
    tasks: [tick.body, rollNode.body, auditStep.body],
    workflows: [nightlyGraphBody, auditBody],
    schedules: ScheduleSet({ name: "test", schedules }),
  });

  return {
    mode,
    definitions,
    tick: tick.definition,
    rollNode: rollNode.definition,
    auditStep: auditStep.definition,
    nightlyGraph,
    audit,
  };
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(_mode: Mode): string {
  return "sch02-shared-async";
}
