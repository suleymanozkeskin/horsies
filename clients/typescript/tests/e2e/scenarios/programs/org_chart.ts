// Scenario CMP-07: an org-chart walk that reaches the depth limit, and a chain of end hooks that reaches it.

import {
  Definitions,
  Duration,
  EndHook,
  Retry,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type ExecutionKind,
  type Schema,
  type Signature,
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowImplementation,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
} from "./common.ts";

export const TREE_DEPTH_LIMIT = 32;

/** `WORKFLOW_TREE_DEPTH_MAXIMUM` of the core: the deepest run of a tree has depth 32 (the root has depth 0), and a
 * run at depth 32 cannot start a child or a hook run. */
export const LAST_LEVEL = 40;

/** The level at which `walk` stops recursing: above the tree limit, so a walk from level 0 never reaches it. */
export const CHAIN_DEFINITIONS = TREE_DEPTH_LIMIT + 2;

/** `chain_0` to `chain_33`: the runs at depth 0 to 32 run, and `chain_33` is the hook that the depth limit refuses. */
export const SHALLOW_START_LEVEL = 30;

/** The start level of the control walk: it descends from level 30 to `LAST_LEVEL`, ten levels, within the limit. */
export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 12;

export interface Walk {
  readonly label: string;
  readonly level: number;
}

export interface Depth {
  readonly level: number;
  readonly deepest: number;
}

export interface Level {
  readonly level: number;
}

export interface Done {
  readonly level: number;
}

export interface Stamp {
  readonly key: string;
}

export interface Stamped {
  readonly key: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly walk: DurableFunctionDefinition<Walk, Depth, never>;
  readonly chains: readonly DurableFunctionDefinition<unknown, Done, never>[];
  readonly visit: TaskDefinition<Stamp, Stamped, never>;
  readonly stamp: TaskDefinition<Stamp, Stamped, never>;
}

function stampTask(
  name: string,
  effect: string,
  execution: ExecutionKind,
): { readonly definition: TaskDefinition<Stamp, Stamped, never>; readonly body: TaskImplementation } {
  const definition = defineTask({
    name,
    input: h.object({ key: h.string() }),
    output: h.object({ key: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const body = implement(definition, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart(effect, value.key, facts);
    await ledger.applyEffect(effect, value.key, facts);

    return ok({ key: value.key });
  });

  return { definition, body };
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const visit = stampTask("cmp07_visit", "visit", execution);
  const stamp = stampTask("cmp07_stamp", "stamp", execution);

  const cmp07_walk = defineDurableFunction({
    name: "cmp07_walk",
    version: 1,
    input: h.object({ label: h.string(), level: h.int() }),
    output: h.object({ level: h.int(), deepest: h.int() }),
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
  });

  const walkBody = implement(cmp07_walk, async (ctx, value) => {
    const visited = await ctx.runStep(visit.definition, { key: `${value.label}:${String(value.level)}` });

    if (visited.kind === "NOT_COMPLETED") {
      return visited;
    }

    if (visited.kind !== "COMPLETED") {
      throw new Error(`walk ${value.label}: visit ended ${JSON.stringify(visited)}`);
    }

    if (value.level >= LAST_LEVEL) {
      return ok({ level: value.level, deepest: value.level });
    }

    const below = await ctx.runChild(cmp07_walk, { label: value.label, level: value.level + 1 });

    if (below.kind === "COMPLETED") {
      return ok({ level: value.level, deepest: below.value.deepest });
    }

    if (below.kind === "NOT_COMPLETED") {
      return below;
    }

    throw new Error(`walk ${value.label}: child ended ${JSON.stringify(below)}`);
  });

  const doneSchema = h.object({ level: h.int() });
  const levelSchema = h.object({ level: h.int() });

  const signatures: Signature<unknown, Done, never>[] = [
    { input: levelSchema, output: doneSchema },
  ];

  for (let level = 1; level < CHAIN_DEFINITIONS; level += 1) {
    const previous = signatures[level - 1];

    if (previous === undefined) {
      throw new Error(`missing chain input signature for level ${String(level - 1)}`);
    }

    const input = h.runEndHookInput(previous) as unknown as Schema<unknown>;

    signatures.push({ input, output: doneSchema });
  }

  const chains: DurableFunctionDefinition<unknown, Done, never>[] = new Array<
    DurableFunctionDefinition<unknown, Done, never>
  >(CHAIN_DEFINITIONS);

  const chainBodies: WorkflowImplementation[] = new Array<WorkflowImplementation>(CHAIN_DEFINITIONS);

  for (let level = CHAIN_DEFINITIONS - 1; level >= 0; level -= 1) {
    const signature = signatures[level];

    if (signature === undefined) {
      throw new Error(`missing chain signature for level ${String(level)}`);
    }

    const hookTarget = level + 1 < CHAIN_DEFINITIONS ? chains[level + 1] : undefined;

    const definition = defineDurableFunction({
      name: `cmp07_chain_${String(level)}`,
      version: 1,
      input: signature.input,
      output: doneSchema,
      execution,
      deadline: WORKFLOW_DEADLINE,
      retention: RETENTION,
      ...(hookTarget === undefined ? {} : { endHooks: [EndHook.workflow(hookTarget)] }),
    });

    const body = implement(definition, async (ctx) => {
      const stamped = await ctx.runStep(stamp.definition, { key: String(level) });

      if (stamped.kind === "COMPLETED") {
        return ok({ level });
      }

      if (stamped.kind === "NOT_COMPLETED") {
        return stamped;
      }

      throw new Error(`chain_${String(level)}: stamp ended ${JSON.stringify(stamped)}`);
    });

    chains[level] = definition;
    chainBodies[level] = body;
  }

  const definitions = Definitions({
    tasks: [visit.body, stamp.body],
    workflows: [walkBody, ...chainBodies],
  });

  const result: Program = {
    mode,
    definitions,
    walk: cmp07_walk,
    chains,
    visit: visit.definition,
    stamp: stamp.definition,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `cmp07-${mode}`;
}
