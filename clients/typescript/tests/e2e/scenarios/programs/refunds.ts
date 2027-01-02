// Scenario CTL-07: the refund desk, reruns of a task, a graph and a durable function.
//
// - Task `refund_task(Label)` declines (declared error `RefundDeclined`) until it has started `FAILING_STARTS` times for
//   its label (the ledger counts the starts), then refunds.
// - Graph `refund_batch(Label)` has the node `pay` (the task `refund_node`), which declines on its first two starts for
//   the label and pays on later starts.
// - Durable `refund_flow(Label)` runs the step `flow_step` (it stands at the gate `flow:<label>`; a stop request ends it).
// Every body records `attempt.origin` and `attempt.rootOrigin` (as text) in the ledger effect `origin`.

import {
  AllOf,
  Retry,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineTask,
  err,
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
import { originText } from "./digest.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

export const FAILING_STARTS = 2;
/** The task declines on its first two starts: the source and the rerun fail, the rerun of the rerun refunds. */

export const RefundDeclined = defineError("REFUND_DECLINED", h.object({ label: h.string() }));

export interface Refunded {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly refundTask: TaskDefinition<Label, Refunded, ReturnType<typeof RefundDeclined>>;
  readonly refundNode: TaskDefinition<Label, Refunded, ReturnType<typeof RefundDeclined>>;
  readonly flowStep: TaskDefinition<Label, Done, never>;
  readonly refundBatch: GraphDefinition<Label, Refunded>;
  readonly refundFlow: DurableFunctionDefinition<Label, Done, never>;
}

const labelSchema = h.object({ label: h.string() });
const refundedSchema = h.object({ label: h.string() });
const doneSchema = h.object({ stage: h.string(), label: h.string() });

function ledgerDatabaseUrl(): string {
  const url = process.env[ledger.DATABASE_URL_VARIABLE];

  if (url === undefined || url.length === 0) {
    throw new Error(`refunds: ${ledger.DATABASE_URL_VARIABLE} is not set in this process`);
  }

  return url;
}

async function startsBefore(body: string, label: string): Promise<number> {
  const starts = await ledger.bodyStarts(ledgerDatabaseUrl(), body);

  return starts.filter((start) => start.key === label).length;
}

function origins(attempt: Attempt): string {
  return `${originText(attempt.origin)}|${originText(attempt.rootOrigin)}`;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = executionOf("shared_async");

  const refundTask = defineTask({
    name: "ctl07_refund_task",
    input: labelSchema,
    output: refundedSchema,
    errors: [RefundDeclined],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const refundTaskBody = implement(refundTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const before = await startsBefore("refund", value.label);

    await ledger.recordStart("refund", value.label, facts);
    await ledger.applyEffect("origin", `${value.label}:${String(before)}:${origins(attempt)}`, facts);

    if (before < FAILING_STARTS) {
      return err(RefundDeclined({ label: value.label }));
    }

    await ledger.applyEffect("refund", value.label, facts);

    return ok({ label: value.label });
  });

  const refundNode = defineTask({
    name: "ctl07_refund_node",
    input: labelSchema,
    output: refundedSchema,
    errors: [RefundDeclined],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const refundNodeBody = implement(refundNode, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const before = await startsBefore("pay", value.label);

    await ledger.recordStart("pay", value.label, facts);
    await ledger.applyEffect("origin", `${value.label}:${String(before)}:${origins(attempt)}`, facts);

    if (before < FAILING_STARTS) {
      return err(RefundDeclined({ label: value.label }));
    }

    await ledger.applyEffect("refund", value.label, facts);

    return ok({ label: value.label });
  });

  const flowStep = gatedTask("ctl07_flow_step", "flow", "shared_async");

  const refundBatch = defineGraph({
    name: "ctl07_refund_batch",
    version: 1,
    input: labelSchema,
    output: refundedSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const refundBatchBody = implement(refundBatch, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const pay = g.task("pay", refundNode, value);

      return g.end({ output: pay, completesWhen: AllOf([pay]) });
    },
  });

  const refundFlow = defineDurableFunction({
    name: "ctl07_refund_flow",
    version: 1,
    input: labelSchema,
    output: doneSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const refundFlowBody = implement(refundFlow, async (ctx, value) => {
    const done = await ctx.runStep(flowStep.definition, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`refund_flow: flow step ended ${JSON.stringify(done)}`);
  });

  const result: Program = {
    definitions: scenarioDefinitions({
      tasks: [refundTaskBody, refundNodeBody, flowStep.body],
      workflows: [refundBatchBody, refundFlowBody],
    }),
    refundTask,
    refundNode,
    flowStep: flowStep.definition,
    refundBatch,
    refundFlow,
  };

  cached = result;

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: 2, sharedSeats: 8 };
}

export function workerName(_mode: Mode): string {
  return "ctl07";
}
