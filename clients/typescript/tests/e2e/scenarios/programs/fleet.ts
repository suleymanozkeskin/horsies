// Scenario CTL-06: a fleet supervisor, a durable function that commands other runs through recorded calls.
//
// Durable `fleet_supervisor(Label)` starts three durable members and commands them. In order (each call is one step):
// 1 to 3 start the members; 4 pause the sweeper; 5 signal the listener `Wake`; 6 the inline step `checkpoint` (it stands
// at the gate `checkpoint:<label>`); 7 resume the sweeper; 8 request the end of the idler (window `END_WINDOW`); 9 read
// the state of the sweeper; 10 read the value that the listener published; 11 cancel the listener (STOP_RUNNING_STEPS).
// - `fleet_sweeper` sleeps, then runs the step `tidy`.
// - `fleet_listener` publishes `STATUS` `waiting`, waits for `Wake`, publishes `woken`, then runs the step `hold` (it
//   stands at the gate `hold:<label>`; a loss of its attempt is retried).
// - `fleet_idler` sleeps for far longer than the scenario.

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineError,
  definePublishedValue,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowImplementation,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  sharedExecutionOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

export const SWEEPER_SLEEP = Duration.seconds(1);
export const END_WINDOW = Duration.seconds(2);
export const IDLER_SLEEP = Duration.minutes(10);
export const WAKE_WINDOW = Duration.minutes(10);

/** The until bound of the wait of the listener: far above the scenario, so only a signal ends it. */
export const INLINE_GATED_TIMEOUT = Duration.seconds(45);

/** The timeout of the inline step: below the 60 s wake-up time limit (a configuration rule), far above its work. */
export const ISOLATED_PROCESSES = 6;
export const SEATS_PER_SHARED_PROCESS = 8;
export const STATUS = definePublishedValue({ name: "ctl06_status", value: h.string() });

export const MEMBER_STEP_NUMBERS = { sweeper: 1, listener: 2, idler: 3 } as const;

/** The step of the supervisor that started each member. */
export const CHECKPOINT_STEP = 6;
export const STATE_STEP = 9;
export const PUBLISHED_STEP = 10;

export const Wake = defineSignal({
  name: "ctl06_wake",
  payload: h.object({ note: h.string() }),
  bufferLimit: 2,
});

export interface Supervised {
  readonly label: string;
  readonly listenerStatus: string;
  readonly pauseResult: string;
  readonly signalResult: string;
  readonly resumeResult: string;
  readonly endRequestResult: string;
  readonly sweeperState: string;
  readonly cancelResult: string;
}

export const StatusMissing = defineError("LISTENER_STATUS_MISSING", h.object({ label: h.string() }));

export interface SupervisorOptions {
  readonly supervisorSignals: boolean;
  readonly inlineCheckpoint: boolean;
}

export interface Program {
  readonly mode: Mode;
  readonly options: SupervisorOptions;
  readonly definitions: DefinitionsType;
  readonly supervisor: DurableFunctionDefinition<Label, Supervised, ReturnType<typeof StatusMissing>>;
  readonly sweeper: DurableFunctionDefinition<Label, Done, never>;
  readonly listener: DurableFunctionDefinition<Label, Done, never>;
  readonly idler: DurableFunctionDefinition<Label, Done, never>;
  readonly tidy: TaskDefinition<Label, Done, never>;
  readonly hold: TaskDefinition<Label, Done, never>;
  readonly checkpoint: TaskDefinition<Label, Done, never>;
}

const labelSchema = h.object({ label: h.string() });
const doneSchema = h.object({ stage: h.string(), label: h.string() });

const supervisedSchema = h.object({
  label: h.string(),
  listenerStatus: h.string(),
  pauseResult: h.string(),
  signalResult: h.string(),
  resumeResult: h.string(),
  endRequestResult: h.string(),
  sweeperState: h.string(),
  cancelResult: h.string(),
});

const programs = new Map<string, Program>();

export function program(mode: Mode, options: SupervisorOptions): Program {
  const cacheKey = JSON.stringify([mode, options.supervisorSignals, options.inlineCheckpoint]);
  const existing = programs.get(cacheKey);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const lossRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [...LOSS_CODES] });
  const hold = gatedTask("ctl06_hold", "hold", mode, { retry: lossRetry });

  const tidy = defineTask({
    name: "ctl06_tidy",
    input: labelSchema,
    output: doneSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const tidyBody = implement(tidy, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("tidy", value.label, facts);
    await ledger.applyEffect("tidy", value.label, facts);

    return ok({ stage: "tidy", label: value.label });
  });

  let checkpoint: TaskDefinition<Label, Done, never>;
  let checkpointBody: TaskImplementation;

  if (options.inlineCheckpoint) {
    const inline = defineTask({
      name: "ctl06_checkpoint",
      input: labelSchema,
      output: doneSchema,
      execution: sharedExecutionOf(mode),
      timeout: INLINE_GATED_TIMEOUT,
      retry: lossRetry,
      retention: RETENTION,
    });

    checkpoint = inline;
    checkpointBody = implement(inline, async (attempt: Attempt, value) => {
      const facts = factsOf(attempt);

      await ledger.recordStart("checkpoint", value.label, facts);
      const closed = await ledger.waitGate(`checkpoint:${value.label}`);

      if (closed !== undefined) {
        throw new Error(`checkpoint ${value.label}: the gate ${closed.gate} was never opened`);
      }

      await ledger.applyEffect("checkpoint", value.label, facts);

      return ok({ stage: "checkpoint", label: value.label });
    });
  } else {
    const gated = gatedTask("ctl06_checkpoint", "checkpoint", mode, { retry: lossRetry });

    checkpoint = gated.definition;
    checkpointBody = gated.body;
  }

  const sweeper = defineDurableFunction({
    name: "ctl06_sweeper",
    version: 1,
    input: labelSchema,
    output: doneSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const sweeperBody = implement(sweeper, async (ctx, value) => {
    await ctx.sleep(SWEEPER_SLEEP);
    const done = await ctx.runStep(tidy, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`sweeper: tidy ended ${JSON.stringify(done)}`);
  });

  const listener = defineDurableFunction({
    name: "ctl06_listener",
    version: 1,
    input: labelSchema,
    output: doneSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Wake],
    published: [STATUS],
  });

  const listenerBody = implement(listener, async (ctx, value) => {
    await ctx.publish(STATUS, "waiting");
    const first = await ctx.wait(Wake.arrival(), { until: WAKE_WINDOW });

    if (first.kind === "TIME_REACHED") {
      throw new Error(`${value.label}: no Wake within the bound`);
    }

    if (first.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`${value.label}: unexpected Wake wait ${JSON.stringify(first)}`);
    }

    await ctx.publish(STATUS, "woken");
    const done = await ctx.runStep(hold.definition, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`listener: hold ended ${JSON.stringify(done)}`);
  });

  const idler = defineDurableFunction({
    name: "ctl06_idler",
    version: 1,
    input: labelSchema,
    output: doneSchema,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const idlerBody = implement(idler, async (ctx, value) => {
    await ctx.sleep(IDLER_SLEEP);

    return ok({ stage: "idler", label: value.label });
  });

  const supervisor = defineDurableFunction({
    name: "ctl06_supervisor",
    version: 1,
    input: labelSchema,
    output: supervisedSchema,
    errors: [StatusMissing],
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    otherTargets: [sweeper, listener, idler],
  });

  // The check scans the text of a durable body: the inline call and the queued call of the checkpoint are two
  // definitions of the supervisor, as the check of a task that one body runs inline and queued would refuse.
  let supervisorBody: WorkflowImplementation;

  if (options.inlineCheckpoint) {
    supervisorBody = implement(supervisor, async (ctx, value) => {
      const sweeping = await ctx.start(sweeper, { label: `${value.label}:sweeper` });

      if (sweeping.kind !== "STARTED") {
        return sweeping;
      }

      const sweeperRun = sweeping.run;
      const listening = await ctx.start(listener, { label: `${value.label}:listener` });

      if (listening.kind !== "STARTED") {
        return listening;
      }

      const listenerRun = listening.run;
      const idling = await ctx.start(idler, { label: `${value.label}:idler` });

      if (idling.kind !== "STARTED") {
        return idling;
      }

      const idlerRun = idling.run;
      let pauseResult: string;
      const paused = await ctx.pause(sweeperRun, { reason: "fleet: pause the sweeper" });

      switch (paused.kind) {
        case "APPLIED":
          pauseResult = "APPLIED";
          break;
        case "ALREADY_IN_TARGET_STATE":
          pauseResult = "ALREADY_IN_TARGET_STATE";
          break;
        case "NOT_APPLIED":
          return paused;
        default:
          throw new Error(`supervisor: pause ended ${JSON.stringify(paused)}`);
      }

      let signalResult: string;

      if (options.supervisorSignals) {
        const signaled = await ctx.signal(listenerRun, Wake, { note: "fleet" });

        switch (signaled.kind) {
          case "SIGNALED":
            signalResult = "SIGNALED";
            break;
          case "NOT_SIGNALED":
            return signaled;
          default:
            throw new Error(`supervisor: signal ended ${JSON.stringify(signaled)}`);
        }
      } else {
        signalResult = "ABSENT";
      }

      const checkpointed = await ctx.runInlineStep(checkpoint, value);

      switch (checkpointed.kind) {
        case "COMPLETED":
          break;
        case "NOT_COMPLETED":
          return checkpointed;
        default:
          throw new Error(`supervisor: checkpoint ended ${JSON.stringify(checkpointed)}`);
      }

      let resumeResult: string;
      const resumed = await ctx.resume(sweeperRun, { reason: "fleet: resume the sweeper" });

      switch (resumed.kind) {
        case "APPLIED":
          resumeResult = "APPLIED";
          break;
        case "ALREADY_IN_TARGET_STATE":
          resumeResult = "ALREADY_IN_TARGET_STATE";
          break;
        case "NOT_APPLIED":
          return resumed;
        default:
          throw new Error(`supervisor: resume ended ${JSON.stringify(resumed)}`);
      }

      let endRequestResult: string;
      const ended = await ctx.requestEnd(idlerRun, { window: END_WINDOW, reason: "fleet: end the idler" });

      switch (ended.kind) {
        case "END_REQUEST_RECORDED":
          endRequestResult = "END_REQUEST_RECORDED";
          break;
        case "EARLIER_END_REQUEST_KEPT":
          endRequestResult = "EARLIER_END_REQUEST_KEPT";
          break;
        case "NOT_APPLIED":
          return ended;
        default:
          throw new Error(`supervisor: request end ended ${JSON.stringify(ended)}`);
      }

      let sweeperState: string;
      const readState = await ctx.state(sweeperRun);

      switch (readState.kind) {
        case "FOUND":
          sweeperState = readState.value.state.text;
          break;
        case "NOT_READ":
          return readState;
        default:
          throw new Error(`supervisor: state read ended ${JSON.stringify(readState)}`);
      }

      let status: string;
      const published = await ctx.published(listenerRun, STATUS);

      switch (published.kind) {
        case "PUBLISHED":
          status = published.value;
          break;
        case "NOT_PUBLISHED_YET":
          return err(StatusMissing({ label: value.label }));
        case "NOT_READ":
          return published;
        default:
          throw new Error(`supervisor: published read ended ${JSON.stringify(published)}`);
      }

      let cancelResult: string;

      const cancelled = await ctx.cancel(listenerRun, {
        runningSteps: "STOP_RUNNING_STEPS",
        reason: "fleet: cancel the listener",
      });

      switch (cancelled.kind) {
        case "APPLIED":
          cancelResult = "APPLIED";
          break;
        case "ALREADY_IN_TARGET_STATE":
          cancelResult = "ALREADY_IN_TARGET_STATE";
          break;
        case "NOT_APPLIED":
          return cancelled;
        default:
          throw new Error(`supervisor: cancel ended ${JSON.stringify(cancelled)}`);
      }

      return ok({
        label: value.label,
        listenerStatus: status,
        pauseResult,
        signalResult,
        resumeResult,
        endRequestResult,
        sweeperState,
        cancelResult,
      });
    });
  } else {
    supervisorBody = implement(supervisor, async (ctx, value) => {
      const sweeping = await ctx.start(sweeper, { label: `${value.label}:sweeper` });

      if (sweeping.kind !== "STARTED") {
        return sweeping;
      }

      const sweeperRun = sweeping.run;
      const listening = await ctx.start(listener, { label: `${value.label}:listener` });

      if (listening.kind !== "STARTED") {
        return listening;
      }

      const listenerRun = listening.run;
      const idling = await ctx.start(idler, { label: `${value.label}:idler` });

      if (idling.kind !== "STARTED") {
        return idling;
      }

      const idlerRun = idling.run;
      let pauseResult: string;
      const paused = await ctx.pause(sweeperRun, { reason: "fleet: pause the sweeper" });

      switch (paused.kind) {
        case "APPLIED":
          pauseResult = "APPLIED";
          break;
        case "ALREADY_IN_TARGET_STATE":
          pauseResult = "ALREADY_IN_TARGET_STATE";
          break;
        case "NOT_APPLIED":
          return paused;
        default:
          throw new Error(`supervisor: pause ended ${JSON.stringify(paused)}`);
      }

      let signalResult: string;

      if (options.supervisorSignals) {
        const signaled = await ctx.signal(listenerRun, Wake, { note: "fleet" });

        switch (signaled.kind) {
          case "SIGNALED":
            signalResult = "SIGNALED";
            break;
          case "NOT_SIGNALED":
            return signaled;
          default:
            throw new Error(`supervisor: signal ended ${JSON.stringify(signaled)}`);
        }
      } else {
        signalResult = "ABSENT";
      }

      const checkpointed = await ctx.runStep(checkpoint, value);

      switch (checkpointed.kind) {
        case "COMPLETED":
          break;
        case "NOT_COMPLETED":
          return checkpointed;
        default:
          throw new Error(`supervisor: checkpoint ended ${JSON.stringify(checkpointed)}`);
      }

      let resumeResult: string;
      const resumed = await ctx.resume(sweeperRun, { reason: "fleet: resume the sweeper" });

      switch (resumed.kind) {
        case "APPLIED":
          resumeResult = "APPLIED";
          break;
        case "ALREADY_IN_TARGET_STATE":
          resumeResult = "ALREADY_IN_TARGET_STATE";
          break;
        case "NOT_APPLIED":
          return resumed;
        default:
          throw new Error(`supervisor: resume ended ${JSON.stringify(resumed)}`);
      }

      let endRequestResult: string;
      const ended = await ctx.requestEnd(idlerRun, { window: END_WINDOW, reason: "fleet: end the idler" });

      switch (ended.kind) {
        case "END_REQUEST_RECORDED":
          endRequestResult = "END_REQUEST_RECORDED";
          break;
        case "EARLIER_END_REQUEST_KEPT":
          endRequestResult = "EARLIER_END_REQUEST_KEPT";
          break;
        case "NOT_APPLIED":
          return ended;
        default:
          throw new Error(`supervisor: request end ended ${JSON.stringify(ended)}`);
      }

      let sweeperState: string;
      const readState = await ctx.state(sweeperRun);

      switch (readState.kind) {
        case "FOUND":
          sweeperState = readState.value.state.text;
          break;
        case "NOT_READ":
          return readState;
        default:
          throw new Error(`supervisor: state read ended ${JSON.stringify(readState)}`);
      }

      let status: string;
      const published = await ctx.published(listenerRun, STATUS);

      switch (published.kind) {
        case "PUBLISHED":
          status = published.value;
          break;
        case "NOT_PUBLISHED_YET":
          return err(StatusMissing({ label: value.label }));
        case "NOT_READ":
          return published;
        default:
          throw new Error(`supervisor: published read ended ${JSON.stringify(published)}`);
      }

      let cancelResult: string;

      const cancelled = await ctx.cancel(listenerRun, {
        runningSteps: "STOP_RUNNING_STEPS",
        reason: "fleet: cancel the listener",
      });

      switch (cancelled.kind) {
        case "APPLIED":
          cancelResult = "APPLIED";
          break;
        case "ALREADY_IN_TARGET_STATE":
          cancelResult = "ALREADY_IN_TARGET_STATE";
          break;
        case "NOT_APPLIED":
          return cancelled;
        default:
          throw new Error(`supervisor: cancel ended ${JSON.stringify(cancelled)}`);
      }

      return ok({
        label: value.label,
        listenerStatus: status,
        pauseResult,
        signalResult,
        resumeResult,
        endRequestResult,
        sweeperState,
        cancelResult,
      });
    });
  }

  const definitions = scenarioDefinitions({
    tasks: [tidyBody, hold.body, checkpointBody],
    workflows: [supervisorBody, sweeperBody, listenerBody, idlerBody],
  });

  const result: Program = {
    mode,
    options,
    definitions,
    supervisor,
    sweeper,
    listener,
    idler,
    tidy,
    hold: hold.definition,
    checkpoint,
  };

  programs.set(cacheKey, result);

  return result;
}

export function variantName(options: SupervisorOptions): string {
  const who = options.supervisorSignals ? "supervisor" : "caller";
  const kind = options.inlineCheckpoint ? "inline" : "queued";

  return `fleet_${who}_${kind}`;
}

/** The locator of one variant of the program: `<variant>:<mode>`. */
export function locatorName(mode: Mode, options: SupervisorOptions): string {
  return `${variantName(options)}:${mode}`;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `ctl06-${mode}`;
}
