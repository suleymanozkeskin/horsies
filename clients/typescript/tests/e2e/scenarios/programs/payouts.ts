// Scenarios CTL-02 and CTL-03: batch payouts, a durable function with every kind of child.

import {
  AllOf,
  Retry,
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
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

export const ISOLATED_PROCESSES = 10;
export const SEATS_PER_SHARED_PROCESS = 10;
export const ROLES = ["cancel", "keep", "waited"] as const;
export const CHILD_STEP_NUMBER: Record<string, number> = { cancel: 1, keep: 2, waited: 3 };

export type ChildForm = "durable" | "graph";

export interface PlanIn {
  readonly label: string;
  readonly childForm: ChildForm;
}

export interface Paid {
  readonly label: string;
}

export function childLabel(parent: string, role: string): string {
  return `${parent}:${role}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly batch: DurableFunctionDefinition<PlanIn, Paid, never>;
  readonly childDurable: DurableFunctionDefinition<Label, Done, never>;
  readonly childGraph: GraphDefinition<Label, Done>;
  readonly payout: TaskDefinition<Label, Done, never>;
  readonly close: TaskDefinition<Label, Done, never>;
  childDefinition(form: ChildForm): unknown;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const payout = gatedTask("ctl02_payout", "payout", mode);

  const close = defineTask({
    name: "ctl02_close",
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const childGraph = defineGraph({
    name: "ctl02_child_graph",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const childDurable = defineDurableFunction({
    name: "ctl02_child_durable",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const batch = defineDurableFunction({
    name: "ctl02_batch",
    version: 1,
    input: h.object({ label: h.string(), childForm: h.enumOf(["durable", "graph"]) }),
    output: h.object({ label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const closeBody = implement(close, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("close", value.label, facts);
    await ledger.applyEffect("close", value.label, facts);

    return ok({ stage: "close", label: value.label });
  });

  const childGraphBody = implement(childGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const paid = g.task("payout", payout.definition, value);
      const closed = g.task("close", close, value, { waitsFor: AllOf([paid]) });

      return g.end({ output: closed, completesWhen: AllOf([closed]) });
    },
  });

  const childDurableBody = implement(childDurable, async (ctx, value) => {
    const paid = await ctx.runStep(payout.definition, value);

    if (paid.kind === "NOT_COMPLETED") {
      return paid;
    }

    if (paid.kind !== "COMPLETED") {
      throw new Error(`child_durable: payout ended ${JSON.stringify(paid)}`);
    }

    const closed = await ctx.runStep(close, value);

    if (closed.kind === "COMPLETED") {
      return ok(closed.value);
    }

    if (closed.kind === "NOT_COMPLETED") {
      return closed;
    }

    throw new Error(`child_durable: close ended ${JSON.stringify(closed)}`);
  });

  const batchBody = implement(batch, async (ctx, value) => {
    const cancelInput: Label = { label: childLabel(value.label, "cancel") };
    const keepInput: Label = { label: childLabel(value.label, "keep") };
    const waitedInput: Label = { label: childLabel(value.label, "waited") };

    if (value.childForm === "durable") {
      const startedCancel = await ctx.startChild(childDurable, cancelInput, { whenParentEnds: "CANCEL" });
      const startedKeep = await ctx.startChild(childDurable, keepInput, { whenParentEnds: "KEEP_RUNNING" });
      const waited = await ctx.runChild(childDurable, waitedInput);

      if (waited.kind === "NOT_COMPLETED") {
        return waited;
      }

      if (waited.kind !== "COMPLETED") {
        throw new Error(`batch: waited durable child ended ${JSON.stringify(waited)}`);
      }

      for (const outcome of await ctx.waitAll([startedCancel, startedKeep])) {
        if (outcome.kind === "NOT_COMPLETED") {
          return outcome;
        }

        if (outcome.kind !== "COMPLETED") {
          throw new Error(`batch: durable child ended ${JSON.stringify(outcome)}`);
        }
      }

      return ok({ label: value.label });
    }

    const startedCancel = await ctx.startChild(childGraph, cancelInput, { whenParentEnds: "CANCEL" });
    const startedKeep = await ctx.startChild(childGraph, keepInput, { whenParentEnds: "KEEP_RUNNING" });
    const waited = await ctx.runChild(childGraph, waitedInput);

    if (waited.kind === "NOT_COMPLETED") {
      return waited;
    }

    if (waited.kind !== "COMPLETED") {
      throw new Error(`batch: waited graph child ended ${JSON.stringify(waited)}`);
    }

    for (const outcome of await ctx.waitAll([startedCancel, startedKeep])) {
      if (outcome.kind === "NOT_COMPLETED") {
        return outcome;
      }

      if (outcome.kind !== "COMPLETED") {
        throw new Error(`batch: graph child ended ${JSON.stringify(outcome)}`);
      }
    }

    return ok({ label: value.label });
  });

  const definitions = scenarioDefinitions({
    tasks: [payout.body, closeBody],
    workflows: [batchBody, childDurableBody, childGraphBody],
  });

  const result: Program = {
    mode,
    definitions,
    batch,
    childDurable,
    childGraph,
    payout: payout.definition,
    close,
    childDefinition(form) {
      return form === "durable" ? childDurable : childGraph;
    },
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `ctl02-${mode}`;
}
