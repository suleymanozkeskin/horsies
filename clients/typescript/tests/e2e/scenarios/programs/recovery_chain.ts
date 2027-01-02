// Scenario FLT-01: the recovery chain.

import {
  AllOf,
  Cap,
  Duration,
  Queue,
  Retry,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type GraphDefinition,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowImplementation,
} from "../../../../perennial/src/index.ts";
import type { NodeOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { gatedTask, type Done as GatedDone, type Label as GatedLabel } from "./gated.ts";

export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const ISOLATED_PROCESSES = 4;
export const SEATS_PER_SHARED_PROCESS = 6;
export const RECOVERY_QUEUE_NAME = "flt01_recovery";
export const RECOVERY_QUEUE = Queue(RECOVERY_QUEUE_NAME, { priority: 5, cap: Cap.atMost(1) });
export const SLOW_STAGE = "slow";

export function slowGate(label: string): string {
  return `${SLOW_STAGE}:${label}`;
}

export interface ChainIn {
  readonly chainId: string;
}

export interface StepOut {
  readonly chainId: string;
  readonly name: string;
}

export interface StepIn {
  readonly chainId: string;
  readonly after: StepOut;
}

export interface AfterIn {
  readonly chainId: string;
  readonly c: NodeOutcome<GatedDone, never>;
  readonly d: NodeOutcome<GatedDone, never>;
}

export interface AfterOut {
  readonly chainId: string;
  readonly cCode: string;
  readonly dCode: string;
}

export interface FinalIn {
  readonly chainId: string;
  readonly after: AfterOut;
}

export interface Finished {
  readonly chainId: string;
  readonly seen: AfterOut;
}

export function outcomeCode(outcome: unknown): string {
  const value = outcome as { readonly kind?: string; readonly reason?: { readonly kind?: string; readonly code?: string } };

  if (value.kind === "NOT_COMPLETED" && value.reason?.kind === "BUILT_IN_FAILURE") {
    return String(value.reason.code);
  }

  return value.kind ?? "UNKNOWN";
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly recoveryChain: GraphDefinition<ChainIn, Finished>;
  readonly first: TaskDefinition<ChainIn, StepOut, never>;
  readonly second: TaskDefinition<StepIn, StepOut, never>;
  readonly slow: TaskDefinition<GatedLabel, GatedDone, never>;
  readonly after: TaskDefinition<AfterIn, AfterOut, never>;
  readonly finish: TaskDefinition<FinalIn, Finished, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const slow = gatedTask("flt01_slow", SLOW_STAGE, mode, { cooperative: false });

  const first = defineTask({
    name: "flt01_first",
    input: h.object({ chainId: h.string() }),
    output: h.object({ chainId: h.string(), name: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const firstBody = implement(first, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("A", value.chainId, facts);
    await ledger.applyEffect("A", value.chainId, facts);

    return ok({ chainId: value.chainId, name: "A" });
  });

  const second = defineTask({
    name: "flt01_second",
    input: h.object({
      chainId: h.string(),
      after: h.object({ chainId: h.string(), name: h.string() }),
    }),
    output: h.object({ chainId: h.string(), name: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const secondBody = implement(second, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("B", value.chainId, facts);
    await ledger.applyEffect("B", value.chainId, facts);

    return ok({ chainId: value.chainId, name: "B" });
  });

  const after = defineTask({
    name: "flt01_after",
    input: h.object({
      chainId: h.string(),
      c: h.nodeOutcome(slow.definition),
      d: h.nodeOutcome(slow.definition),
    }),
    output: h.object({ chainId: h.string(), cCode: h.string(), dCode: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: RECOVERY_QUEUE,
  });

  const afterBody = implement(after, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("E", value.chainId, facts);
    await ledger.applyEffect("E", value.chainId, facts);

    return ok({
      chainId: value.chainId,
      cCode: outcomeCode(value.c),
      dCode: outcomeCode(value.d),
    });
  });

  const finish = defineTask({
    name: "flt01_finish",
    input: h.object({
      chainId: h.string(),
      after: h.object({ chainId: h.string(), cCode: h.string(), dCode: h.string() }),
    }),
    output: h.object({
      chainId: h.string(),
      seen: h.object({ chainId: h.string(), cCode: h.string(), dCode: h.string() }),
    }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: RECOVERY_QUEUE,
  });

  const finishBody = implement(finish, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("F", value.chainId, facts);
    await ledger.applyEffect("F", value.chainId, facts);

    return ok({ chainId: value.chainId, seen: value.after });
  });

  const recoveryChain = defineGraph({
    name: "flt01_recovery_chain",
    version: 1,
    input: h.object({ chainId: h.string() }),
    output: h.object({
      chainId: h.string(),
      seen: h.object({ chainId: h.string(), cCode: h.string(), dCode: h.string() }),
    }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const recoveryChainBody = implement(recoveryChain, {
    checkInputs: [{ chainId: "check" }],
    build(g, value) {
      const a = g.task("A", first, { chainId: value.chainId });

      const b = g.task(
        "B",
        second,
        { chainId: value.chainId, after: a.value() },
        { waitsFor: AllOf([a]) },
      );

      const c = g.task("C", slow.definition, { label: "C" }, { waitsFor: AllOf([b]) });
      const d = g.task("D", slow.definition, { label: "D" }, { waitsFor: AllOf([b]) });

      const e = g.task(
        "E",
        after,
        { chainId: value.chainId, c: c.outcome(), d: d.outcome() },
        { waitsFor: AllOf([c.ended(), d.ended()]) },
      );

      const f = g.task(
        "F",
        finish,
        { chainId: value.chainId, after: e.value() },
        { waitsFor: AllOf([e]) },
      );

      return g.end({ output: f, completesWhen: AllOf([f, c.ended(), d.ended()]) });
    },
  });

  const taskBodies: TaskImplementation[] = [
    firstBody,
    secondBody,
    slow.body,
    afterBody,
    finishBody,
  ];

  const workflowBodies: WorkflowImplementation[] = [recoveryChainBody];

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    recoveryChain,
    first,
    second,
    slow: slow.definition,
    after,
    finish,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `flt01-${mode}`;
}
