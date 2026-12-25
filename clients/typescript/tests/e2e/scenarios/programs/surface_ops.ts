// Scenario ADP-24: the feature surface.
//
// Tasks:
// - `surface_echo(Label)` answers `Done`.
// - `surface_decline(Label)` returns the declared error `Declined`.
// - `surface_pub_task(Label)` waits at the gate `surface_pub_task:<label>`, publishes the value `PUB` and answers `Done`.
// - `surface_origin_task(OriginIn)` answers its text fields as `OriginOut`.
// - `surface_commands(CommandIn)` issues `attempt.app` commands and answers `CommandReport`.
//
// Workflows:
// - `surface_graph(Label)` builds one task node with the origin and root origin that the builder reads (`g.origin()`,
//   `g.rootOrigin()`).
// - `surface_quick(Label)` answers `Done`.
// - `surface_versioned(Label)` versions 1 and 2 wait for the signal `Go` and answer `Versioned` with the code version.
// - `surface_quarantine(Label)` raises on every wake-up, so the run quarantines with `WORKFLOW_CODE_RAISED`.
// - `surface_publisher(Label)` publishes `PUB` one, waits for the signal `Go`, publishes `PUB` two and answers `Done`.
// - `surface_flow(Label)` uses the durable context calls: keyed sends, a state read of a task run, its own origins,
//   `ChangeOf.end` of a task run and of a graph run, a task cancel and a fail of a workflow run.
// - `surface_admin_flow(Label)` uses `ctx.moveToVersion` and `ctx.unblock`.

import {
  AllOf,
  ChangeOf,
  Duration,
  Once,
  Retry,
  WorkflowRunId,
  QuarantineId,
  defineDurableFunction,
  defineError,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  err,
  h,
  ignore,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type DurableRunRef,
  type GraphDefinition,
  type GraphRunRef,
  type Origin,
  type TaskDefinition,
  type TaskRunRef,
  type WorkflowResult,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  factsOf,
  mixedWorker,
  scenarioDefinitions,
  type WorkerProfileOptions,
} from "./common.ts";

export const SIGNAL_WINDOW = Duration.minutes(10);
export const END_REQUEST_WINDOW = Duration.seconds(5);
export const ISO_PROCESSES = 1;
export const SHARED_SEATS = 8;
export const PUB = definePublishedValue({ name: "surface_pub", value: h.string() });

export const Go = defineSignal({
  name: "surface_go",
  payload: h.object({ note: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export const Declined = defineError("SURFACE_DECLINED", h.object({ label: h.string() }));

export interface Label {
  readonly label: string;
}

export interface FlowInput {
  readonly label: string;
  readonly fail_run_id: string;
  readonly graph_run_id: string;
}

export interface AdminInput {
  readonly label: string;
  readonly quarantine_run_id: string;
  readonly quarantine_id: string;
  readonly move_run_id: string;
}

export interface Done {
  readonly label: string;
}

export interface Versioned {
  readonly label: string;
  readonly version: number;
}

export interface OriginIn {
  readonly label: string;
  readonly origin: string;
  readonly root_origin: string;
}

export interface OriginOut {
  readonly label: string;
  readonly origin: string;
  readonly root_origin: string;
}

export interface FlowOut {
  readonly first_send: string;
  readonly second_send: string;
  readonly conflict_send: string;
  readonly first_run_id: string;
  readonly second_run_id: string;
  readonly conflict_run_id: string;
  readonly task_state: string;
  readonly origin: string;
  readonly root_origin: string;
  readonly task_end: string;
  readonly graph_end: string;
  readonly cancel_result: string;
  readonly cancelled_end: string;
  readonly fail_result: string;
  readonly fail_run_id: string;
}

export interface AdminOut {
  readonly unblock_result: string;
  readonly cancel_after_unblock: string;
  readonly move_result: string;
  readonly move_run_id: string;
}

export interface CommandIn {
  readonly quarantine_run_id: string;
  readonly quarantine_id: string;
}

export interface CommandReport {
  readonly cancel_task: string;
  readonly cancel_workflow: string;
  readonly pause: string;
  readonly resume: string;
  readonly unblock: string;
  readonly fail: string;
  readonly request_end: string;
  readonly move_to_version: string;
  readonly moved_run_id: string;
}

export function pubGate(label: string): string {
  return `surface_pub_task:${label}`;
}

/** The text form of an origin, as the Python `repr` of the client gives it for the scenario origins. */
export function originText(origin: Origin): string {
  switch (origin.kind) {
    case "SENT_BY_CALLER":
      return "SentByCaller()";
    case "SENT_BY_RUN":
      return `SentByRun(run=${origin.runId.toText()}, step=${origin.step === undefined ? "None" : String(origin.step)})`;
    case "END_HOOK_OF":
      return `EndHookOf(run=${origin.runId.toText()}, step=${origin.step === undefined ? "None" : String(origin.step)})`;
    case "RERUN_OF":
      return `RerunOf(source=${origin.source.toText()})`;
    case "SCHEDULED_FIRE":
      return `ScheduledFire(schedule=${origin.schedule}, fire_time=${origin.fireTime.toDate().toISOString()})`;
  }
}

function respondedText(value: { readonly kind: string }): string {
  switch (value.kind) {
    case "APPLIED":
      return "Applied";
    case "ALREADY_IN_TARGET_STATE":
      return "AlreadyInTargetState";
    default:
      return value.kind;
  }
}

function notAppliedText(value: { readonly kind: string; readonly reason?: { readonly kind: string } }): string {
  if (value.kind === "NOT_APPLIED") {
    return `NotApplied:${value.reason?.kind ?? "Unknown"}`;
  }

  return respondedText(value);
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly surfaceEcho: TaskDefinition<Label, Done, never>;
  readonly surfaceDecline: TaskDefinition<Label, Done, ReturnType<typeof Declined>>;
  readonly surfacePubTask: TaskDefinition<Label, Done, never>;
  readonly surfaceOriginTask: TaskDefinition<OriginIn, OriginOut, never>;
  readonly surfaceCommands: TaskDefinition<CommandIn, CommandReport, never>;
  readonly surfaceGraph: GraphDefinition<Label, OriginOut>;
  readonly surfaceQuick: DurableFunctionDefinition<Label, Done, never>;
  readonly surfaceVersioned1: DurableFunctionDefinition<Label, Versioned, never>;
  readonly surfaceVersioned2: DurableFunctionDefinition<Label, Versioned, never>;
  readonly surfaceQuarantine: DurableFunctionDefinition<Label, Done, never>;
  readonly surfacePublisher: DurableFunctionDefinition<Label, Done, never>;
  readonly surfaceFlow: DurableFunctionDefinition<FlowInput, FlowOut, never>;
  readonly surfaceAdminFlow: DurableFunctionDefinition<AdminInput, AdminOut, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "SHARED_ASYNC" as const;
  const labelSchema = h.object({ label: h.string() });
  const doneSchema = h.object({ label: h.string() });

  const surfaceEcho = defineTask({
    name: "surface_echo",
    input: labelSchema,
    output: doneSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const echoBody = implement(surfaceEcho, async (attempt: Attempt, value: Label) => {
    const facts = factsOf(attempt);

    void facts;

    if (value.label.startsWith("batch-")) {
      const closed = await ledger.waitGate(`surface_echo:${value.label}`);

      if (closed !== undefined) {
        throw new Error(`surface_echo ${value.label}: the gate ${closed.gate} was never opened`);
      }
    }

    return ok({ label: value.label });
  });

  const surfaceDecline = defineTask({
    name: "surface_decline",
    input: labelSchema,
    output: doneSchema,
    errors: [Declined],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const declineBody = implement(surfaceDecline, async (attempt: Attempt, value: Label) => {
    const facts = factsOf(attempt);

    void facts;

    return err(Declined({ label: value.label }));
  });

  const surfacePubTask = defineTask({
    name: "surface_pub_task",
    input: labelSchema,
    output: doneSchema,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    published: [PUB],
  });

  const pubTaskBody = implement(surfacePubTask, async (attempt: Attempt, value: Label) => {
    const closed = await ledger.waitGate(pubGate(value.label));

    if (closed !== undefined) {
      throw new Error(`surface_pub_task ${value.label}: the gate ${closed.gate} was never opened`);
    }

    await attempt.publish(PUB, value.label);

    return ok({ label: value.label });
  });

  const originSchema = h.object({ label: h.string(), origin: h.string(), root_origin: h.string() });

  const surfaceOriginTask = defineTask({
    name: "surface_origin_task",
    input: originSchema,
    output: originSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const originTaskBody = implement(surfaceOriginTask, async (attempt: Attempt, value: OriginIn) => {
    const facts = factsOf(attempt);

    void facts;

    return ok({ label: value.label, origin: value.origin, root_origin: value.root_origin });
  });

  const surfaceGraph = defineGraph({
    name: "surface_graph",
    version: 1,
    input: labelSchema,
    output: originSchema,
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
  });

  const graphBody = implement(surfaceGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const node = g.task("origin", surfaceOriginTask, {
        label: value.label,
        origin: originText(g.origin()),
        root_origin: originText(g.rootOrigin()),
      });

      return g.end({ output: node, completesWhen: AllOf([node]) });
    },
  });

  const surfaceQuick = defineDurableFunction({
    name: "surface_quick",
    version: 1,
    input: labelSchema,
    output: doneSchema,
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
  });

  const quickBody = implement(surfaceQuick, async (ctx, value) => {
    void ctx;

    return ok({ label: value.label });
  });

  const versionedSchema = h.object({ label: h.string(), version: h.int() });

  const surfaceVersioned1 = defineDurableFunction({
    name: "surface_versioned",
    version: 1,
    input: labelSchema,
    output: versionedSchema,
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
    signals: [Go],
  });

  const version1Body = implement(surfaceVersioned1, async (ctx, value) => {
    const arrived = await ctx.waitFirst([Go.arrival({ matchKey: value.label })], { until: SIGNAL_WINDOW });

    if (arrived.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: no Go within the window`);
    }

    return ok({ label: value.label, version: 1 });
  });

  const surfaceVersioned2 = defineDurableFunction({
    name: "surface_versioned",
    version: 2,
    input: labelSchema,
    output: versionedSchema,
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
    signals: [Go],
  });

  const version2Body = implement(surfaceVersioned2, async (ctx, value) => {
    const arrived = await ctx.waitFirst([Go.arrival({ matchKey: value.label })], { until: SIGNAL_WINDOW });

    if (arrived.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: no Go within the window`);
    }

    return ok({ label: value.label, version: 2 });
  });

  const surfaceQuarantine = defineDurableFunction({
    name: "surface_quarantine",
    version: 1,
    input: labelSchema,
    output: doneSchema,
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
  });

  const quarantineBody = implement(surfaceQuarantine, async (ctx, value) => {
    void ctx;

    throw new Error(`surface_quarantine ${value.label}: deliberate fault`);
  });

  const surfacePublisher = defineDurableFunction({
    name: "surface_publisher",
    version: 1,
    input: labelSchema,
    output: doneSchema,
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
    signals: [Go],
    published: [PUB],
  });

  const publisherBody = implement(surfacePublisher, async (ctx, value) => {
    await ctx.publish(PUB, "one");
    const arrived = await ctx.waitFirst([Go.arrival({ matchKey: value.label })], { until: SIGNAL_WINDOW });

    if (arrived.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: no Go within the window`);
    }

    await ctx.publish(PUB, "two");

    return ok({ label: value.label });
  });

  const flowSchema = h.object({
    first_send: h.string(),
    second_send: h.string(),
    conflict_send: h.string(),
    first_run_id: h.string(),
    second_run_id: h.string(),
    conflict_run_id: h.string(),
    task_state: h.string(),
    origin: h.string(),
    root_origin: h.string(),
    task_end: h.string(),
    graph_end: h.string(),
    cancel_result: h.string(),
    cancelled_end: h.string(),
    fail_result: h.string(),
    fail_run_id: h.string(),
  });

  const surfaceFlow = defineDurableFunction({
    name: "surface_flow",
    version: 1,
    input: h.object({ label: h.string(), fail_run_id: h.string(), graph_run_id: h.string() }),
    output: flowSchema,
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
    otherTargets: [surfaceEcho, surfaceGraph, surfaceVersioned1, surfaceVersioned2],
  });

  const flowBody = implement(surfaceFlow, async (ctx, value): Promise<WorkflowResult<FlowOut>> => {
    const origin = originText(ctx.origin());
    const rootOrigin = originText(ctx.rootOrigin());
    const key = Once.forever(`surface-key-${value.label}`);
    const first = await ctx.sendKeyed(surfaceEcho, { label: `${value.label}:a` }, { key });

    if (first.kind !== "SENT") {
      throw new Error(`first keyed send answered ${JSON.stringify(first)}`);
    }

    const firstRun = first.run;
    const second = await ctx.sendKeyed(surfaceEcho, { label: `${value.label}:a` }, { key });

    if (second.kind !== "SENT") {
      throw new Error(`replayed keyed send answered ${JSON.stringify(second)}`);
    }

    const secondRun = second.run;
    const conflict = await ctx.sendKeyed(surfaceEcho, { label: `${value.label}:b` }, { key });

    if (conflict.kind !== "KEY_CONFLICT") {
      throw new Error(`conflicting keyed send answered ${JSON.stringify(conflict)}`);
    }

    const conflictRun = conflict.run;
    const state = await ctx.state(firstRun);

    if (state.kind !== "FOUND") {
      throw new Error(`ctx.state of a task run answered ${JSON.stringify(state)}`);
    }

    const taskStateText = `${state.value.taskName}:${state.value.state.text}`;
    const endedTask = await ctx.waitFirst([ChangeOf.end(firstRun)], { until: SIGNAL_WINDOW });

    if (endedTask.kind !== "FIRST" || endedTask.value.kind !== "COMPLETED") {
      throw new Error(`ChangeOf.end of a task run answered ${JSON.stringify(endedTask)}`);
    }

    const taskEndText = `Completed:${endedTask.value.value.label}`;
    const parsedGraph = WorkflowRunId.parse(value.graph_run_id);

    if (parsedGraph.kind !== "OK") {
      throw new Error(`the graph target id did not parse: ${JSON.stringify(parsedGraph)}`);
    }

    const graphRun = surfaceGraph.ref(parsedGraph.value);
    const endedGraph = await ctx.waitFirst([ChangeOf.end(graphRun)], { until: SIGNAL_WINDOW });

    if (endedGraph.kind !== "FIRST" || endedGraph.value.kind !== "COMPLETED") {
      throw new Error(`ChangeOf.end of a graph run answered ${JSON.stringify(endedGraph)}`);
    }

    const graphEndText = `Completed:${endedGraph.value.value.label}`;
    const slow = await ctx.send(surfaceEcho, { label: `${value.label}:slow` }, { delay: Duration.seconds(300) });

    if (slow.kind !== "SENT") {
      throw new Error(`ctx.send of the slow task answered ${JSON.stringify(slow)}`);
    }

    const slowRun = slow.run;
    const cancelled = await ctx.cancel(slowRun, { scope: "STOP_IF_RUNNING", reason: "surface: cancel" });

    if (cancelled.kind !== "APPLIED") {
      throw new Error(`ctx.cancel of a task answered ${JSON.stringify(cancelled)}`);
    }

    const cancelText = "Applied";
    const endedSlow = await ctx.waitFirst([ChangeOf.end(slowRun)], { until: SIGNAL_WINDOW });

    if (
      endedSlow.kind !== "FIRST"
      || endedSlow.value.kind !== "NOT_COMPLETED"
      || endedSlow.value.reason.kind !== "CANCELLED"
    ) {
      throw new Error(`ChangeOf.end of the cancelled task answered ${JSON.stringify(endedSlow)}`);
    }

    const cancelledText = `Cancelled:${endedSlow.value.reason.code}`;
    const parsedFail = WorkflowRunId.parse(value.fail_run_id);

    if (parsedFail.kind !== "OK") {
      throw new Error(`the fail target id did not parse: ${JSON.stringify(parsedFail)}`);
    }

    const failRun = surfaceVersioned1.ref(parsedFail.value);
    const failed = await ctx.fail(failRun, { runningSteps: "STOP_RUNNING_STEPS", reason: "surface: fail" });

    if (failed.kind !== "APPLIED") {
      throw new Error(`ctx.fail answered ${JSON.stringify(failed)}`);
    }

    return ok({
      first_send: `Sent:${firstRun.id.toText()}`,
      second_send: `Sent:${secondRun.id.toText()}`,
      conflict_send: `KeyConflict:${conflictRun.id.toText()}`,
      first_run_id: firstRun.id.toText(),
      second_run_id: secondRun.id.toText(),
      conflict_run_id: conflictRun.id.toText(),
      task_state: taskStateText,
      origin,
      root_origin: rootOrigin,
      task_end: taskEndText,
      graph_end: graphEndText,
      cancel_result: cancelText,
      cancelled_end: cancelledText,
      fail_result: "Applied",
      fail_run_id: failRun.id.toText(),
    });
  });

  const adminOutSchema = h.object({
    unblock_result: h.string(),
    cancel_after_unblock: h.string(),
    move_result: h.string(),
    move_run_id: h.string(),
  });

  const surfaceAdminFlow = defineDurableFunction({
    name: "surface_admin_flow",
    version: 1,
    input: h.object({
      label: h.string(),
      quarantine_run_id: h.string(),
      quarantine_id: h.string(),
      move_run_id: h.string(),
    }),
    output: adminOutSchema,
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
    otherTargets: [surfaceQuarantine, surfaceVersioned1, surfaceVersioned2],
  });

  const adminFlowBody = implement(surfaceAdminFlow, async (ctx, value): Promise<WorkflowResult<AdminOut>> => {
    const parsedRun = WorkflowRunId.parse(value.quarantine_run_id);

    if (parsedRun.kind !== "OK") {
      throw new Error(`the quarantine target id did not parse: ${JSON.stringify(parsedRun)}`);
    }

    const parsedQuarantine = QuarantineId.parse(value.quarantine_id);

    if (parsedQuarantine.kind !== "OK") {
      throw new Error(`the quarantine id did not parse: ${JSON.stringify(parsedQuarantine)}`);
    }

    const child = surfaceQuarantine.ref(parsedRun.value);

    const unblocked = await ctx.unblock(child, {
      quarantine: parsedQuarantine.value,
      reason: "surface: unblock",
    });

    if (unblocked.kind !== "APPLIED") {
      throw new Error(`ctx.unblock answered ${JSON.stringify(unblocked)}`);
    }

    const cancelledAfter = await ctx.cancel(child, {
      runningSteps: "LET_RUNNING_STEPS_FINISH",
      reason: "surface: end the child",
    });

    const cancelText = notAppliedText(cancelledAfter);
    const parsedMove = WorkflowRunId.parse(value.move_run_id);

    if (parsedMove.kind !== "OK") {
      throw new Error(`the move target id did not parse: ${JSON.stringify(parsedMove)}`);
    }

    const moveRun = surfaceVersioned1.ref(parsedMove.value);
    const moved = await ctx.moveToVersion(moveRun, { version: 2, reason: "surface: move" });

    if (moved.kind !== "VERSION_MOVE_RECORDED") {
      throw new Error(`ctx.moveToVersion answered ${JSON.stringify(moved)}`);
    }

    return ok({
      unblock_result: "Applied",
      cancel_after_unblock: cancelText,
      move_result: "VersionMoveRecorded",
      move_run_id: moveRun.id.toText(),
    });
  });

  const commandReportSchema = h.object({
    cancel_task: h.string(),
    cancel_workflow: h.string(),
    pause: h.string(),
    resume: h.string(),
    unblock: h.string(),
    fail: h.string(),
    request_end: h.string(),
    move_to_version: h.string(),
    moved_run_id: h.string(),
  });

  const surfaceCommands = defineTask({
    name: "surface_commands",
    input: h.object({ quarantine_run_id: h.string(), quarantine_id: h.string() }),
    output: commandReportSchema,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const commandsBody = implement(surfaceCommands, async (attempt: Attempt, value: CommandIn) => {
    const app = attempt.app;
    const slow = await app.send(surfaceEcho, { label: `${value.quarantine_run_id}:slow` }, { delay: Duration.seconds(300) });

    if (slow.kind !== "SENT") {
      throw new Error(`attempt.app.send answered ${JSON.stringify(slow)}`);
    }

    const slowRun = slow.run;
    const cancelTask = await app.cancel(slowRun, { scope: "STOP_IF_RUNNING", reason: "surface" });
    const cancelTaskText = notAppliedText(cancelTask);
    const cancelTarget = await app.start(surfaceVersioned1, { label: `${value.quarantine_run_id}:cancel` });

    if (cancelTarget.kind !== "STARTED") {
      throw new Error(`attempt.app.start for the cancel target answered ${JSON.stringify(cancelTarget)}`);
    }

    const cancelRun = cancelTarget.run;

    const cancelWorkflow = await app.cancel(cancelRun, {
      runningSteps: "STOP_RUNNING_STEPS",
      reason: "surface",
    });

    const cancelWorkflowText = notAppliedText(cancelWorkflow);
    const pauseTarget = await app.start(surfaceVersioned1, { label: `${value.quarantine_run_id}:pause` });

    if (pauseTarget.kind !== "STARTED") {
      throw new Error(`attempt.app.start for the pause target answered ${JSON.stringify(pauseTarget)}`);
    }

    const pauseRun = pauseTarget.run;
    const paused = await app.pause(pauseRun, { reason: "surface: pause" });
    const pauseText = notAppliedText(paused);
    const resumed = await app.resume(pauseRun, { reason: "surface: resume" });
    const resumeText = notAppliedText(resumed);

    ignore(await app.cancel(pauseRun, { runningSteps: "LET_RUNNING_STEPS_FINISH", reason: "cleanup" }));
    const failTarget = await app.start(surfaceVersioned1, { label: `${value.quarantine_run_id}:fail` });

    if (failTarget.kind !== "STARTED") {
      throw new Error(`attempt.app.start for the fail target answered ${JSON.stringify(failTarget)}`);
    }

    const failRun = failTarget.run;
    const failed = await app.fail(failRun, { runningSteps: "STOP_RUNNING_STEPS", reason: "surface: fail" });
    const failText = notAppliedText(failed);
    const endTarget = await app.start(surfaceVersioned1, { label: `${value.quarantine_run_id}:end` });

    if (endTarget.kind !== "STARTED") {
      throw new Error(`attempt.app.start for the end target answered ${JSON.stringify(endTarget)}`);
    }

    const endRun = endTarget.run;
    const requested = await app.requestEnd(endRun, { window: END_REQUEST_WINDOW, reason: "surface: end" });
    let requestEndText: string;

    switch (requested.kind) {
      case "END_REQUEST_RECORDED":
        requestEndText = "EndRequestRecorded";
        break;
      case "EARLIER_END_REQUEST_KEPT":
        requestEndText = "EarlierEndRequestKept";
        break;
      case "NOT_APPLIED":
      case "MAYBE_APPLIED":
        requestEndText = notAppliedText(requested);
        break;
    }

    ignore(await app.cancel(endRun, { runningSteps: "LET_RUNNING_STEPS_FINISH", reason: "cleanup" }));
    const parsedRun = WorkflowRunId.parse(value.quarantine_run_id);

    if (parsedRun.kind !== "OK") {
      throw new Error(`the quarantine run id did not parse: ${JSON.stringify(parsedRun)}`);
    }

    const parsedQuarantine = QuarantineId.parse(value.quarantine_id);

    if (parsedQuarantine.kind !== "OK") {
      throw new Error(`the quarantine id did not parse: ${JSON.stringify(parsedQuarantine)}`);
    }

    const quarantineRef = surfaceQuarantine.ref(parsedRun.value);

    const unblocked = await app.unblock(quarantineRef, {
      quarantine: parsedQuarantine.value,
      reason: "surface: unblock",
    });

    const unblockText = notAppliedText(unblocked);
    const moveTarget = await app.start(surfaceVersioned1, { label: `${value.quarantine_run_id}:move` });

    if (moveTarget.kind !== "STARTED") {
      throw new Error(`attempt.app.start for the move target answered ${JSON.stringify(moveTarget)}`);
    }

    const moveRun = moveTarget.run;
    const moved = await app.moveToVersion(moveRun, { version: 2, reason: "surface: move" });
    const moveText = moved.kind === "VERSION_MOVE_RECORDED" ? "VersionMoveRecorded" : notAppliedText(moved);

    return ok({
      cancel_task: cancelTaskText,
      cancel_workflow: cancelWorkflowText,
      pause: pauseText,
      resume: resumeText,
      unblock: unblockText,
      fail: failText,
      request_end: requestEndText,
      move_to_version: moveText,
      moved_run_id: moveRun.id.toText(),
    });
  });

  const definitions = scenarioDefinitions({
    tasks: [echoBody, declineBody, pubTaskBody, originTaskBody, commandsBody],
    workflows: [
      graphBody,
      quickBody,
      version1Body,
      version2Body,
      quarantineBody,
      publisherBody,
      flowBody,
      adminFlowBody,
    ],
  });

  const result: Program = {
    definitions,
    surfaceEcho,
    surfaceDecline,
    surfacePubTask,
    surfaceOriginTask,
    surfaceCommands,
    surfaceGraph,
    surfaceQuick,
    surfaceVersioned1,
    surfaceVersioned2,
    surfaceQuarantine,
    surfacePublisher,
    surfaceFlow,
    surfaceAdminFlow,
  };

  cached = result;

  return result;
}

export function workerProfile(): WorkerProfileOptions {
  return { isolated: ISO_PROCESSES, sharedSeats: SHARED_SEATS, sharedThread: SHARED_SEATS };
}

export function workerName(): string {
  return "surface-ops";
}

export function mixedSurfaceWorker(): ReturnType<typeof mixedWorker> {
  return mixedWorker(workerName(), workerProfile());
}

export type SurfaceEchoRef = TaskRunRef<Label, Done, never>;

export type SurfaceVersioned1Ref = DurableRunRef<Label, Versioned, never>;

export type SurfaceVersioned2Ref = DurableRunRef<Label, Versioned, never>;

export type SurfaceQuarantineRef = DurableRunRef<Label, Done, never>;

export type SurfaceGraphRef = GraphRunRef<Label, OriginOut>;

export type SurfacePublisherRef = DurableRunRef<Label, Done, never>;

export type SurfaceQuickRef = DurableRunRef<Label, Done, never>;
