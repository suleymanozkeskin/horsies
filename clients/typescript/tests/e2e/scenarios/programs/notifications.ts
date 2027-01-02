// Scenario HOK-01: order lifecycle notifications through end hooks.
//
// Graph `shipment` (nodes `label` and `dispatch`) has a run end hook task `notify_graph_end` (its first attempt raises;
// retry on UNHANDLED_EXCEPTION) and a node end hook task `notify_label` on `label` (it records its input and raises: a
// hook failure). Durable function `order_flow` runs the step `charge` with a step end hook task `notify_charge`, waits
// for a `Release` signal, and has two run end hooks: the durable function `audit_trail` and the task `slow_hook`.
// `slow_hook` holds the one place of a RunLimit(1, REFUSE) and stands at the gate `hook` (retry on loss codes), so the
// end hook of a second order is refused.
//
// `order_flow` also starts the step `pack` (step end hook `notify_pack`); its body stands at a gate until a stop
// request when `holdPack` is set. Graph `late_graph` has one node with a first-attempt deadline on the queue
// `hok01_late`, and graph `boom_graph` has one node whose body raises; each node has a node end hook.
//
// Every hook body records the facts of its input in the ledger: the subject run, the subject's input and the end
// (its kind, and the type of its outcome), so the scenario can compare them with the run it started.

import {
  AllOf,
  Duration,
  FirstAttempt,
  EndHook,
  Queue,
  Retry,
  RunDeadline,
  RunLimit,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type RunEndHookInput,
  type StepEndHookInput,
  type TaskDefinition,
  type WorkflowRunId,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const HOOK_GATE = "hook";
export const PACK_GATE = "hok01_pack_gate";
export const LATE_QUEUE = Queue("hok01_late", { priority: 50 });
export const RELEASE_WINDOW = Duration.minutes(5);

/** The bound of the Release wait: far above the scenario's run time, so only a signal or a cancel ends the wait. */
export const ISOLATED_PROCESSES = 4;
export const SEATS_PER_SHARED_PROCESS = 8;
export const HOOK_LIMIT_NAME = "hok01_hook_place";

export interface ShipIn {
  readonly orderId: string;
  readonly labelFails: boolean;
}

export interface Labelled {
  readonly orderId: string;
}

export interface Dispatched {
  readonly orderId: string;
}

export interface OrderIn {
  readonly orderId: string;
  /** The body of `pack` stands at its gate until the run asks it to stop. */
  readonly holdPack: boolean;
}

export interface ChargeIn {
  readonly orderId: string;
}

export interface Charged {
  readonly orderId: string;
}

export interface Receipt {
  readonly orderId: string;
}

export interface AuditIn {
  readonly orderId: string;
  readonly endKind: string;
  readonly outcomeTag: string;
  readonly cause: string;
}

export interface Audited {
  readonly orderId: string;
}

export interface HookDone {
  readonly hook: string;
}

export const LabelRefused = defineError("LABEL_REFUSED", h.object({ orderId: h.string() }));

export const Release = defineSignal({
  name: "release",
  payload: h.object({ reason: h.string() }),
  bufferLimit: 2,
  matchKey: "REQUIRED",
});

export function outcomeTag(outcome: unknown): string {
  /** The type of an end, as a word: what a hook input says about how its subject ended. */
  const value = outcome as {
    readonly kind?: string;
    readonly reason?: { readonly kind?: string; readonly code?: string };
  };

  if (value.kind === "COMPLETED") {
    return "completed";
  }

  if (value.kind === "NOT_COMPLETED") {
    if (
      value.reason?.kind === "END_JOIN_NOT_MET"
      || (value.reason?.kind === "BUILT_IN_FAILURE" && value.reason.code === "END_JOIN_NOT_MET")
    ) {
      return "join_not_met";
    }

    if (value.reason?.kind === "CANCELLED") {
      return "cancelled";
    }

    if (value.reason?.kind === "DEADLINE_PASSED") {
      return "deadline_passed";
    }

    if (value.reason?.kind === "BUILT_IN_FAILURE") {
      return String(value.reason.code);
    }

    return "not_completed";
  }

  if (value.kind === "LABEL_REFUSED") {
    return "label_refused";
  }

  return String(value.kind);
}

/** The cause code of a non-completed end, or `outcomeTag` for other ends. */
export function outcomeCause(outcome: unknown): string {
  const value = outcome as { readonly kind?: string; readonly reason?: { readonly code?: string } };

  return value.kind === "NOT_COMPLETED" && value.reason?.code !== undefined ? value.reason.code : outcomeTag(outcome);
}

export function hookKey(run: WorkflowRunId, orderId: string, endKind: string, tag: string): string {
  /** The ledger key of a hook's input: the subject run, its input, the end kind and the type of the end. */
  return `${run.toText()}|${orderId}|${endKind}|${tag}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly shipment: GraphDefinition<ShipIn, Dispatched>;
  readonly lateGraph: GraphDefinition<ShipIn, Labelled>;
  readonly boomGraph: GraphDefinition<ShipIn, Labelled>;
  readonly packTask: TaskDefinition<OrderIn, Charged, never>;
  readonly lateLabelTask: TaskDefinition<ShipIn, Labelled, never>;
  readonly notifyPack: TaskDefinition<StepEndHookInput<OrderIn, Charged, never>, HookDone, never>;
  readonly notifyLate: TaskDefinition<StepEndHookInput<ShipIn, Labelled, never>, HookDone, never>;
  readonly notifyBoom: TaskDefinition<StepEndHookInput<ShipIn, Labelled, never>, HookDone, never>;
  readonly orderFlow: DurableFunctionDefinition<OrderIn, Receipt, never>;
  readonly auditTrail: DurableFunctionDefinition<RunEndHookInput<OrderIn, Receipt, never>, Audited, never>;
  readonly labelTask: TaskDefinition<ShipIn, Labelled, ReturnType<typeof LabelRefused>>;
  readonly dispatchTask: TaskDefinition<ShipIn, Dispatched, never>;
  readonly chargeTask: TaskDefinition<ChargeIn, Charged, never>;
  readonly notifyGraphEnd: TaskDefinition<RunEndHookInput<ShipIn, Dispatched, never>, HookDone, never>;
  readonly notifyLabel: TaskDefinition<StepEndHookInput<ShipIn, Labelled, ReturnType<typeof LabelRefused>>, HookDone, never>;
  readonly notifyCharge: TaskDefinition<StepEndHookInput<ChargeIn, Charged, never>, HookDone, never>;
  readonly slowHook: TaskDefinition<RunEndHookInput<OrderIn, Receipt, never>, HookDone, never>;
  readonly auditStep: TaskDefinition<AuditIn, Audited, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const shipInSchema = h.object({ orderId: h.string(), labelFails: h.bool() });
  const labelledSchema = h.object({ orderId: h.string() });
  const dispatchedSchema = h.object({ orderId: h.string() });
  const orderInSchema = h.object({ orderId: h.string(), holdPack: h.bool() });
  const chargeInSchema = h.object({ orderId: h.string() });
  const chargedSchema = h.object({ orderId: h.string() });
  const receiptSchema = h.object({ orderId: h.string() });
  const hookDoneSchema = h.object({ hook: h.string() });
  const auditedSchema = h.object({ orderId: h.string() });

  const labelTask = defineTask({
    name: "hok01_label",
    input: shipInSchema,
    output: labelledSchema,
    errors: [LabelRefused],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const dispatchTask = defineTask({
    name: "hok01_dispatch",
    input: shipInSchema,
    output: dispatchedSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const chargeTask = defineTask({
    name: "hok01_charge",
    input: chargeInSchema,
    output: chargedSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const packTask = defineTask({
    name: "hok01_pack",
    input: orderInSchema,
    output: chargedSchema,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const lateLabelTask = defineTask({
    name: "hok01_late_label",
    input: shipInSchema,
    output: labelledSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    queue: LATE_QUEUE,
  });

  const boomLabelTask = defineTask({
    name: "hok01_boom_label",
    input: shipInSchema,
    output: labelledSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const stepHook = <I, O>(name: string, subject: TaskDefinition<I, O, never>) =>
    defineTask({
      name,
      input: h.stepEndHookInput(subject),
      output: hookDoneSchema,
      execution,
      timeout: BODY_TIMEOUT,
      retry: Retry.none(),
      retention: RETENTION,
    });

  const notifyPack = stepHook("hok01_notify_pack", packTask);
  const notifyLate = stepHook("hok01_notify_late", lateLabelTask);
  const notifyBoom = stepHook("hok01_notify_boom", boomLabelTask);

  const packBody = implement(packTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("pack", value.orderId, facts);

    if (value.holdPack) {
      const closed = await ledger.waitGateOrStop(
        `${PACK_GATE}:${value.orderId}`,
        () => attempt.stopRequest().kind === "STOP_REQUESTED",
      );

      if (closed !== undefined) {
        const request = attempt.stopRequest();

        if (closed.kind !== "GATE_TIMED_OUT" && request.kind === "STOP_REQUESTED") {
          return request;
        }

        throw new Error(`pack ${value.orderId}: the gate was never opened`);
      }
    }

    await ledger.applyEffect("pack", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const lateLabelBody = implement(lateLabelTask, async (attempt: Attempt, value) => {
    await ledger.recordStart("late_label", value.orderId, factsOf(attempt));

    return ok({ orderId: value.orderId });
  });

  const boomLabelBody = implement(boomLabelTask, async (attempt: Attempt, value) => {
    await ledger.recordStart("boom_label", value.orderId, factsOf(attempt));

    throw new Error("boom_label always fails");
  });

  const stepHookBody = <I extends { readonly orderId: string }, O>(
    definition: TaskDefinition<StepEndHookInput<I, O, never>, HookDone, never>,
    effect: string,
    hook: string,
  ) =>
    implement(definition, async (attempt: Attempt, value) => {
      const facts = factsOf(attempt);

      await ledger.recordStart(effect, value.input.orderId, facts);
      await ledger.applyEffect(effect, `${value.input.orderId}|${value.endKind}|${outcomeTag(value.end)}`, facts);

      return ok({ hook });
    });

  const notifyPackBody = stepHookBody(notifyPack, "pack_hook", "pack");
  const notifyLateBody = stepHookBody(notifyLate, "late_hook", "late");
  const notifyBoomBody = stepHookBody(notifyBoom, "boom_hook", "boom");

  const notifyGraphEnd = defineTask({
    name: "hok01_notify_graph_end",
    input: h.runEndHookInput({ input: shipInSchema, output: dispatchedSchema }),
    output: hookDoneSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: ["UNHANDLED_EXCEPTION"] }),
    retention: RETENTION,
  });

  const notifyLabel = defineTask({
    name: "hok01_notify_label",
    input: h.stepEndHookInput(labelTask),
    output: hookDoneSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const notifyCharge = defineTask({
    name: "hok01_notify_charge",
    input: h.stepEndHookInput(chargeTask),
    output: hookDoneSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const slowHook = defineTask({
    name: "hok01_slow_hook",
    input: h.runEndHookInput({ input: orderInSchema, output: receiptSchema }),
    output: hookDoneSchema,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [...LOSS_CODES] }),
    retention: RETENTION,
    runLimit: RunLimit(HOOK_LIMIT_NAME, { initialMaxOpen: 1, whenFull: "REFUSE" }),
  });

  const auditStep = defineTask({
    name: "hok01_audit_step",
    input: h.object({ orderId: h.string(), endKind: h.string(), outcomeTag: h.string(), cause: h.string() }),
    output: auditedSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const labelTaskBody = implement(labelTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("label", value.orderId, facts);

    if (value.labelFails) {
      return err(LabelRefused({ orderId: value.orderId }));
    }

    await ledger.applyEffect("label", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const dispatchTaskBody = implement(dispatchTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("dispatch", value.orderId, facts);
    await ledger.applyEffect("dispatch", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const chargeTaskBody = implement(chargeTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("charge", value.orderId, facts);
    await ledger.applyEffect("charge", value.orderId, facts);

    return ok({ orderId: value.orderId });
  });

  const notifyGraphEndBody = implement(notifyGraphEnd, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("graph_hook", value.input.orderId, facts);

    if (attempt.number === 1) {
      throw new Error("the first attempt of the graph end hook fails");
    }

    const key = hookKey(value.run.id, value.input.orderId, value.endKind, outcomeTag(value.end));

    await ledger.applyEffect("graph_hook", key, facts);

    return ok({ hook: "graph_end" });
  });

  const notifyLabelBody = implement(notifyLabel, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("label_hook", value.input.orderId, facts);

    const key = `${value.runId.toText()}|${String(value.step)}|${value.input.orderId}|${value.endKind}|${outcomeTag(value.end)}`;

    await ledger.applyEffect("label_hook", key, facts);
    throw new Error("the label hook always fails");
  });

  const notifyChargeBody = implement(notifyCharge, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("charge_hook", value.input.orderId, facts);

    const key = `${value.runId.toText()}|${String(value.step)}|${value.input.orderId}|${value.endKind}|${outcomeTag(value.end)}`;

    await ledger.applyEffect("charge_hook", key, facts);

    return ok({ hook: "charge" });
  });

  const slowHookBody = implement(slowHook, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("slow_hook", value.input.orderId, facts);

    const closed = await ledger.waitGate(HOOK_GATE);

    if (closed !== undefined) {
      throw new Error(`slow_hook: the gate ${closed.gate} was never opened`);
    }

    const key = hookKey(value.run.id, value.input.orderId, value.endKind, outcomeTag(value.end));

    await ledger.applyEffect("slow_hook", key, facts);

    return ok({ hook: "slow" });
  });

  const auditStepBody = implement(auditStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("audit", value.orderId, facts);
    await ledger.applyEffect("audit", `${value.orderId}:${value.endKind}:${value.outcomeTag}:${value.cause}`, facts);

    return ok({ orderId: value.orderId });
  });

  const auditTrail = defineDurableFunction({
    name: "hok01_audit_trail",
    version: 1,
    input: h.runEndHookInput({ input: orderInSchema, output: receiptSchema }),
    output: auditedSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const auditTrailBody = implement(auditTrail, async (ctx, value) => {
    const audit: AuditIn = {
      orderId: value.input.orderId,
      endKind: value.endKind,
      outcomeTag: outcomeTag(value.end),
      cause: outcomeCause(value.end),
    };

    const done = await ctx.runStep(auditStep, audit);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`audit_trail: audit step ended ${JSON.stringify(done)}`);
  });

  const orderFlow = defineDurableFunction({
    name: "hok01_order_flow",
    version: 1,
    input: orderInSchema,
    output: receiptSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Release],
    endHooks: [EndHook.workflow(auditTrail), EndHook.task(slowHook)],
    otherTargets: [chargeTask, packTask],
  });

  const orderFlowBody = implement(orderFlow, async (ctx, value) => {
    const charge: ChargeIn = { orderId: value.orderId };

    const charged = await ctx.runStep(chargeTask, charge, {
      endHooks: [EndHook.task(notifyCharge)],
    });

    if (charged.kind === "NOT_COMPLETED") {
      return charged;
    }

    if (charged.kind !== "COMPLETED") {
      throw new Error(`order_flow: charge ended ${JSON.stringify(charged)}`);
    }

    await ctx.startStep(packTask, value, { endHooks: [EndHook.task(notifyPack)] });

    const released = await ctx.wait(Release.arrival({ matchKey: value.orderId }), {
      until: RELEASE_WINDOW,
    });

    if (released.kind === "TIME_REACHED") {
      throw new Error(`${value.orderId}: no Release within the bound`);
    }

    if (released.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`${value.orderId}: unexpected Release wait ${JSON.stringify(released)}`);
    }

    return ok({ orderId: value.orderId });
  });

  const shipment = defineGraph({
    name: "hok01_shipment",
    version: 1,
    input: shipInSchema,
    output: dispatchedSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    endHooks: [EndHook.task(notifyGraphEnd)],
  });

  const shipmentBody = implement(shipment, {
    checkInputs: [
      { orderId: "check", labelFails: false },
      { orderId: "check", labelFails: true },
    ],
    build(g, value) {
      const label = g.task("label", labelTask, value, { endHooks: [EndHook.task(notifyLabel)] });
      const dispatch = g.task("dispatch", dispatchTask, value, { waitsFor: AllOf([label]) });

      return g.end({ output: dispatch, completesWhen: AllOf([dispatch]) });
    },
  });

  const lateGraph = defineGraph({
    name: "hok01_late_graph",
    version: 1,
    input: shipInSchema,
    output: labelledSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const lateGraphBody = implement(lateGraph, {
    checkInputs: [{ orderId: "check", labelFails: false }],
    build(g, value) {
      const late = g.task("late_label", lateLabelTask, value, {
        startBy: FirstAttempt(Duration.seconds(1)),
        endHooks: [EndHook.task(notifyLate)],
      });

      return g.end({ output: late, completesWhen: AllOf([late]) });
    },
  });

  const boomGraph = defineGraph({
    name: "hok01_boom_graph",
    version: 1,
    input: shipInSchema,
    output: labelledSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const boomGraphBody = implement(boomGraph, {
    checkInputs: [{ orderId: "check", labelFails: false }],
    build(g, value) {
      const boom = g.task("boom_label", boomLabelTask, value, { endHooks: [EndHook.task(notifyBoom)] });

      return g.end({ output: boom, completesWhen: AllOf([boom]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [
      labelTaskBody,
      dispatchTaskBody,
      chargeTaskBody,
      notifyGraphEndBody,
      notifyLabelBody,
      notifyChargeBody,
      slowHookBody,
      auditStepBody,
      packBody,
      lateLabelBody,
      boomLabelBody,
      notifyPackBody,
      notifyLateBody,
      notifyBoomBody,
    ],
    workflows: [shipmentBody, lateGraphBody, boomGraphBody, orderFlowBody, auditTrailBody],
  });

  const result: Program = {
    mode,
    definitions,
    shipment,
    lateGraph,
    boomGraph,
    packTask,
    lateLabelTask,
    notifyPack,
    notifyLate,
    notifyBoom,
    orderFlow,
    auditTrail,
    labelTask,
    dispatchTask,
    chargeTask,
    notifyGraphEnd,
    notifyLabel,
    notifyCharge,
    slowHook,
    auditStep,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `hok01-${mode}`;
}
