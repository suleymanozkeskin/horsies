// Scenario LIM-02: warehouse dock slots.
//
// Three run limits, each `WAIT`:
// - `lim02_dock` (2 open runs; the live bound is changed to 3) names the task `unload` and the durable `dock_session`.
// - `lim02_door` (1 open run per key, key = the field `door`) names the durable `door_session`.
// - `lim02_cool` (1 open run, `place_reuse_delay` 2 s) names the task `cool_down`.
//
// `unload` stands at the gate `dock:<ref>` before its effect. `dock_session` runs the unlimited step `log_session`; a
// session with `raises=true` raises at once and is quarantined while it holds its place. `door_session` runs the
// unlimited step `door_hold`, which stands at the gate `door:<door>:<n>`. `dock_parent` (a durable) and `dock_graph`
// (a graph) each run one `dock_session` as a child.

import {
  AllOf,
  Duration,
  PlaceReuseDelay,
  RunDeadline,
  RunLimit,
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
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const DOCK_NAME = "lim02_dock";
export const DOCK_INITIAL_MAX_OPEN = 2;
export const DOCK_RAISED_MAX_OPEN = 3;
export const DOOR_NAME = "lim02_door";
export const COOL_NAME = "lim02_cool";
export const COOL_REUSE_DELAY = Duration.seconds(2);
export const DOCK_GATE = "dock";
export const ISOLATED_PROCESSES = 8;

/** Isolated seats: five gated unloads, their sessions and the wake-ups at once. */
export const SEATS_PER_SHARED_PROCESS = 12;

export const DOCK = RunLimit(DOCK_NAME, {
  initialMaxOpen: DOCK_INITIAL_MAX_OPEN,
  whenFull: "WAIT",
});

export const DOOR = RunLimit(DOOR_NAME, { initialMaxOpen: 1, whenFull: "WAIT" });

export const COOL = RunLimit(COOL_NAME, {
  initialMaxOpen: 1,
  whenFull: "WAIT",
  placeReuseDelay: PlaceReuseDelay.fromTake(COOL_REUSE_DELAY),
});

/** The gate that the unload `ref` waits at: one gate per unload, so the harness frees one place at a time. */
export function dockGate(ref: string): string {
  return `${DOCK_GATE}:${ref}`;
}

export function doorGate(door: string, number: number): string {
  return `door:${door}:${String(number)}`;
}

export interface UnloadIn {
  readonly ref: string;
}

export interface Unloaded {
  readonly ref: string;
}

export interface SessionIn {
  readonly ref: string;
  readonly raises: boolean;
}

export interface SessionOut {
  readonly ref: string;
}

export interface LogIn {
  readonly ref: string;
}

export interface Logged {
  readonly ref: string;
}

export interface DoorIn {
  readonly door: string;
  readonly number: number;
}

export interface DoorOut {
  readonly door: string;
  readonly number: number;
}

export interface HoldIn {
  readonly door: string;
  readonly number: number;
}

export interface CoolIn {
  readonly ref: string;
}

export interface Cooled {
  readonly ref: string;
}

export interface ParentIn {
  readonly ref: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly unload: TaskDefinition<UnloadIn, Unloaded, never>;
  readonly logSession: TaskDefinition<LogIn, Logged, never>;
  readonly doorHold: TaskDefinition<HoldIn, DoorOut, never>;
  readonly coolDown: TaskDefinition<CoolIn, Cooled, never>;
  readonly dockSession: DurableFunctionDefinition<SessionIn, SessionOut, never>;
  readonly doorSession: DurableFunctionDefinition<DoorIn, DoorOut, never>;
  readonly dockParent: DurableFunctionDefinition<ParentIn, SessionOut, never>;
  readonly dockGraph: GraphDefinition<ParentIn, SessionOut>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const unload = defineTask({
    name: "lim02_unload",
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    runLimit: DOCK,
    retention: RETENTION,
  });

  const lim02_log_session = defineTask({
    name: "lim02_log_session",
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const lim02_door_hold = defineTask({
    name: "lim02_door_hold",
    input: h.object({ door: h.string(), number: h.int() }),
    output: h.object({ door: h.string(), number: h.int() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retention: RETENTION,
  });

  const coolDown = defineTask({
    name: "lim02_cool_down",
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    runLimit: COOL,
    retention: RETENTION,
  });

  const lim02_dock_session = defineDurableFunction({
    name: "lim02_dock_session",
    version: 1,
    input: h.object({ ref: h.string(), raises: h.bool() }),
    output: h.object({ ref: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    runLimit: DOCK,
    retention: RETENTION,
  });

  const doorSession = defineDurableFunction({
    name: "lim02_door_session",
    version: 1,
    input: h.object({ door: h.string(), number: h.int() }),
    output: h.object({ door: h.string(), number: h.int() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    runLimit: DOOR.perKey({ field: "door" }),
    retention: RETENTION,
  });

  const dockParent = defineDurableFunction({
    name: "lim02_dock_parent",
    version: 1,
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    otherTargets: [lim02_dock_session],
    retention: RETENTION,
  });

  const dockGraph = defineGraph({
    name: "lim02_dock_graph",
    version: 1,
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    otherTargets: [lim02_dock_session],
    retention: RETENTION,
  });

  const unloadBody = implement(unload, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("unload", value.ref, facts);
    const closed = await ledger.waitGate(dockGate(value.ref));

    if (closed !== undefined) {
      throw new Error(`unload ${value.ref}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("unload", value.ref, facts);

    return ok({ ref: value.ref });
  });

  const logSessionBody = implement(lim02_log_session, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("session", value.ref, facts);
    await ledger.applyEffect("session", value.ref, facts);

    return ok({ ref: value.ref });
  });

  const doorHoldBody = implement(lim02_door_hold, async (attempt, value) => {
    const key = `${value.door}:${String(value.number)}`;
    const facts = factsOf(attempt);

    await ledger.recordStart("door", key, facts);
    const closed = await ledger.waitGate(doorGate(value.door, value.number));

    if (closed !== undefined) {
      throw new Error(`door ${key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("door", key, facts);

    return ok({ door: value.door, number: value.number });
  });

  const coolDownBody = implement(coolDown, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("cool", value.ref, facts);
    await ledger.applyEffect("cool", value.ref, facts);

    return ok({ ref: value.ref });
  });

  const dockSessionBody = implement(lim02_dock_session, async (ctx, value) => {
    if (value.raises) {
      throw new Error(`session ${value.ref} raised`);
    }

    const step = await ctx.runStep(lim02_log_session, { ref: value.ref });

    if (step.kind === "COMPLETED") {
      return ok({ ref: value.ref });
    }

    if (step.kind === "NOT_COMPLETED") {
      return step;
    }

    throw new Error(`dock_session: step ended ${JSON.stringify(step)}`);
  });

  const doorSessionBody = implement(doorSession, async (ctx, value) => {
    const step = await ctx.runStep(lim02_door_hold, { door: value.door, number: value.number });

    if (step.kind === "COMPLETED") {
      return ok(step.value);
    }

    if (step.kind === "NOT_COMPLETED") {
      return step;
    }

    throw new Error(`door_session: step ended ${JSON.stringify(step)}`);
  });

  const dockParentBody = implement(dockParent, async (ctx, value) => {
    const child = await ctx.runChild(lim02_dock_session, { ref: value.ref, raises: false });

    if (child.kind === "COMPLETED") {
      return ok(child.value);
    }

    if (child.kind === "NOT_COMPLETED") {
      return child;
    }

    throw new Error(`dock_parent: child ended ${JSON.stringify(child)}`);
  });

  const dockGraphBody = implement(dockGraph, {
    checkInputs: [{ ref: "check" }],
    build(g, value) {
      const session = g.child("session", lim02_dock_session, { ref: value.ref, raises: false });

      return g.end({ output: session, completesWhen: AllOf([session]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [unloadBody, logSessionBody, doorHoldBody, coolDownBody],
    workflows: [dockSessionBody, doorSessionBody, dockParentBody, dockGraphBody],
  });

  const result: Program = {
    mode,
    definitions,
    unload,
    logSession: lim02_log_session,
    doorHold: lim02_door_hold,
    coolDown,
    dockSession: lim02_dock_session,
    doorSession,
    dockParent,
    dockGraph,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `lim02-${mode}`;
}
