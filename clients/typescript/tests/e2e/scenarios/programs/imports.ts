// Scenario SIG-05: graceful shutdown of import jobs, end requests to durable parents with every kind of open child.

import {
  AllOf,
  Duration,
  EndRequest,
  Retry,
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

export const ACCEPT_WINDOW = Duration.minutes(5);
export const ROLES = ["cancel", "keep", "waited"] as const;
export const CHILD_STEP_NUMBER: Record<string, number> = { cancel: 1, keep: 2, waited: 3 };

export type ChildForm = "durable" | "graph";

export interface ImportIn {
  readonly label: string;
  readonly childForm: ChildForm;
  readonly accepting: boolean;
}

export interface Imported {
  readonly label: string;
}

export const Nudge = defineSignal({
  name: "sig05_nudge",
  payload: h.object({ note: h.string() }),
  bufferLimit: 4,
});

export interface ChildSignalOut {
  readonly note: string;
}

export function childLabel(job: string, role: string): string {
  return `${job}:${role}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly importJob: DurableFunctionDefinition<ImportIn, Imported, never>;
  readonly childDurable: DurableFunctionDefinition<Label, Done, never>;
  readonly childGraph: GraphDefinition<Label, Done>;
  readonly childStep: TaskDefinition<Label, Done, never>;
  readonly flush: TaskDefinition<Label, Done, never>;
  readonly signalChild: DurableFunctionDefinition<Label, ChildSignalOut, never>;
  readonly signalParent: DurableFunctionDefinition<Label, ChildSignalOut, never>;
  childDefinition(form: ChildForm): unknown;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const childStep = gatedTask("sig05_child_step", "child", mode);

  const flush = defineTask({
    name: "sig05_flush",
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const childGraph = defineGraph({
    name: "sig05_child_graph",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const childDurable = defineDurableFunction({
    name: "sig05_child_durable",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const importJob = defineDurableFunction({
    name: "sig05_import_job",
    version: 1,
    input: h.object({ label: h.string(), childForm: h.enumOf(["durable", "graph"]), accepting: h.bool() }),
    output: h.object({ label: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const flushBody = implement(flush, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("flush", value.label, facts);
    await ledger.applyEffect("flush", value.label, facts);

    return ok({ stage: "flush", label: value.label });
  });

  const childGraphBody = implement(childGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const step = g.task("child", childStep.definition, value);

      return g.end({ output: step, completesWhen: AllOf([step]) });
    },
  });

  const childDurableBody = implement(childDurable, async (ctx, value) => {
    const child = await ctx.runStep(childStep.definition, value);

    if (child.kind === "COMPLETED") {
      return ok(child.value);
    }

    if (child.kind === "NOT_COMPLETED") {
      return child;
    }

    throw new Error(`child_durable: step ended ${JSON.stringify(child)}`);
  });

  const importJobBody = implement(importJob, async (ctx, value) => {
    const cancelInput: Label = { label: childLabel(value.label, "cancel") };
    const keepInput: Label = { label: childLabel(value.label, "keep") };
    const waitedInput: Label = { label: childLabel(value.label, "waited") };

    switch (value.childForm) {
      case "durable": {
        await ctx.startChild(childDurable, cancelInput, { whenParentEnds: "CANCEL" });
        await ctx.startChild(childDurable, keepInput, { whenParentEnds: "KEEP_RUNNING" });

        if (value.accepting) {
          const waited = await ctx.startChild(childDurable, waitedInput, { whenParentEnds: "CANCEL" });
          const answer = await ctx.waitFirst({ endRequest: EndRequest.arrival(), child: waited }, { until: ACCEPT_WINDOW });

          if (answer.kind === "TIME_REACHED") {
            throw new Error(`${value.label}: neither an end request nor the child came`);
          }

          if (answer.member === "endRequest") {
            const requested = answer.answer;
            const flushed = await ctx.runStep(flush, { label: value.label });

            if (flushed.kind === "COMPLETED") {
              return requested.endRunCancelled();
            }

            if (flushed.kind === "NOT_COMPLETED") {
              return flushed;
            }

            throw new Error(`import_job: flush ended ${JSON.stringify(flushed)}`);
          }

          if (answer.answer.kind === "COMPLETED") {
            return ok({ label: value.label });
          }

          if (answer.answer.kind === "NOT_COMPLETED") {
            return answer.answer;
          }

          throw new Error(`import_job: child ended ${JSON.stringify(answer.answer)}`);
        }

        const waited = await ctx.runChild(childDurable, waitedInput);

        if (waited.kind === "COMPLETED") {
          return ok({ label: value.label });
        }

        if (waited.kind === "NOT_COMPLETED") {
          return waited;
        }

        throw new Error(`import_job: child ended ${JSON.stringify(waited)}`);
      }

      case "graph": {
        await ctx.startChild(childGraph, cancelInput, { whenParentEnds: "CANCEL" });
        await ctx.startChild(childGraph, keepInput, { whenParentEnds: "KEEP_RUNNING" });
        const waited = await ctx.runChild(childGraph, waitedInput);

        if (waited.kind === "COMPLETED") {
          return ok({ label: value.label });
        }

        if (waited.kind === "NOT_COMPLETED") {
          return waited;
        }

        throw new Error(`import_job: graph child ended ${JSON.stringify(waited)}`);
      }
    }
  });

  const signalChild = defineDurableFunction({
    name: "sig05_signal_child",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ note: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Nudge],
  });

  const signalParent = defineDurableFunction({
    name: "sig05_signal_parent",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ note: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Nudge],
  });

  const signalChildBody = implement(signalChild, async (ctx, value) => {
    const first = await ctx.wait(Nudge.arrival(), { until: ACCEPT_WINDOW });

    if (first.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: no signal came to the child`);
    }

    if (first.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`${value.label}: signal child wait gave ${JSON.stringify(first)}`);
    }

    return ok({ note: first.payload.note });
  });

  const signalParentBody = implement(signalParent, async (ctx, value) => {
    const pending = await ctx.startChild(signalChild, value, { whenParentEnds: "CANCEL" });
    const first = await ctx.wait(Nudge.arrival(), { until: ACCEPT_WINDOW });

    if (first.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: no signal came to the parent`);
    }

    if (first.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`${value.label}: signal parent wait gave ${JSON.stringify(first)}`);
    }

    const signaled = await ctx.signal(pending.run, Nudge, { note: `forwarded:${first.payload.note}` });

    if (signaled.kind === "NOT_SIGNALED") {
      return signaled;
    }

    if (signaled.kind !== "SIGNALED") {
      throw new Error(`${value.label}: signal child gave ${JSON.stringify(signaled)}`);
    }

    const [childOutcome] = await ctx.waitAll([pending]);

    if (childOutcome.kind === "COMPLETED") {
      return ok(childOutcome.value);
    }

    if (childOutcome.kind === "NOT_COMPLETED") {
      return childOutcome;
    }

    throw new Error(`${value.label}: child ended ${JSON.stringify(childOutcome)}`);
  });

  const definitions = scenarioDefinitions({
    tasks: [childStep.body, flushBody],
    workflows: [importJobBody, childDurableBody, childGraphBody, signalChildBody, signalParentBody],
  });

  const result: Program = {
    mode,
    definitions,
    importJob,
    childDurable,
    childGraph,
    childStep: childStep.definition,
    flush,
    signalChild,
    signalParent,
    childDefinition(form) {
      return form === "durable" ? childDurable : childGraph;
    },
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: 10, sharedSeats: 10 };
}

export function workerName(mode: Mode): string {
  return `sig05-${mode}`;
}
