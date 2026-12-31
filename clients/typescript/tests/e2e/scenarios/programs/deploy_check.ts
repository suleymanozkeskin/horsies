// Scenario OBS-02: two builds of a permit program, and the app that a deploy check loads.

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type ExecutionKind,
  RunDeadline,
  type Schema,
  type TaskDefinition,
  type TaskImplementation,
  type Worker,
  type WorkflowImplementation,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BEAT_INTERVAL,
  BODY_TIMEOUT,
  CLAIM_LEASE,
  LIVENESS_MARGIN,
  MAX_DRAIN_TIME,
  RETENTION,
  SELF_STOP_AFTER,
  SHUTDOWN_WAIT_LIMIT,
  WAKE_UP_CRASH_LIMIT,
  factsOf,
  mixedWorker,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const BUILD_VARIABLE = "PERENNIAL_E2E_OBS02_BUILD";
export const URL_VARIABLE = "PERENNIAL_E2E_OBS02_URL";
export const PERMIT_BUILD = 1;
export const NOTICE_BUILD = 2;
export const SHARED_WORKER_BUILD = 3;
export const WORKFLOW_DEADLINE = Duration.minutes(15);
export const VERDICT_WINDOW = Duration.minutes(10);

/** The until bound of the verdict wait: far above the scenario; only a missing verdict reaches it. */
export const PERMIT_WORKFLOW = "obs02_permit_review";
export const VERDICT_SIGNAL = "obs02_verdict";
export const SHARED_SEATS = 6;

export const Verdict = defineSignal({
  name: VERDICT_SIGNAL,
  payload: h.object({ officer: h.string() }),
  bufferLimit: 2,
  matchKey: "REQUIRED",
});

/** The signal as another service declares it: the same name, and no match key. */
const VerdictWithNoKey = defineSignal({
  name: VERDICT_SIGNAL,
  payload: h.object({ officer: h.string() }),
  bufferLimit: 2,
});

export interface Permit {
  readonly permitId: string;
}

export interface Stamped {
  readonly permitId: string;
}

export interface Filed {
  readonly permitId: string;
  readonly officer: string;
}

export interface FileIn {
  readonly permitId: string;
  readonly officer: string;
}

export interface Program {
  readonly build: number;
  readonly definitions: DefinitionsType;
  readonly permitReview: DurableFunctionDefinition<Permit, Filed, never> | undefined;
  readonly isolatedReport: TaskDefinition<Permit, Stamped, never> | undefined;
  readonly lookup: TaskDefinition<Permit, Stamped, never> | undefined;
  readonly filePermit: TaskDefinition<FileIn, Filed, never> | undefined;
}

function effectTask<I extends { readonly permitId: string }, O>(
  name: string,
  effect: string,
  input: Schema<I>,
  output: Schema<O>,
  execution: ExecutionKind,
  resultOf: (value: I) => O,
): { readonly definition: TaskDefinition<I, O, never>; readonly body: TaskImplementation } {
  const definition = defineTask({
    name,
    input,
    output,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const body = implement(definition, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart(effect, value.permitId, facts);
    await ledger.applyEffect(effect, value.permitId, facts);

    return ok(resultOf(value));
  });

  return { definition, body };
}

const programs = new Map<number, Program>();

export function program(build: number): Program {
  const existing = programs.get(build);

  if (existing !== undefined) {
    return existing;
  }

  if (build !== PERMIT_BUILD && build !== NOTICE_BUILD && build !== SHARED_WORKER_BUILD) {
    throw new Error(
      `OBS-02 build must be one of ${JSON.stringify([PERMIT_BUILD, NOTICE_BUILD, SHARED_WORKER_BUILD])}, got ${String(build)}`,
    );
  }

  const shared: ExecutionKind = "SHARED_ASYNC";
  const permitSchema = h.object({ permitId: h.string() });
  const stampedSchema = h.object({ permitId: h.string() });

  if (build === NOTICE_BUILD) {
    const note = effectTask(
      "obs02_note",
      "note",
      permitSchema,
      stampedSchema,
      shared,
      (value) => ({ permitId: value.permitId }),
    );

    const noticeBoard = defineDurableFunction({
      name: "obs02_notice_board",
      version: 1,
      input: permitSchema,
      output: stampedSchema,
      execution: shared,
      deadline: RunDeadline.after(WORKFLOW_DEADLINE),
      retention: RETENTION,
    });

    const obs02Note = note.definition;

    const noticeBody = implement(noticeBoard, async (ctx, value) => {
      const done = await ctx.runStep(obs02Note, value);

      if (done.kind === "COMPLETED") {
        return ok(done.value);
      }

      if (done.kind === "NOT_COMPLETED") {
        return done;
      }

      throw new Error(`notice_board: note ended ${JSON.stringify(done)}`);
    });

    const result: Program = {
      build,
      definitions: scenarioDefinitions({ tasks: [note.body], workflows: [noticeBody] }),
      permitReview: undefined,
      isolatedReport: undefined,
      lookup: undefined,
      filePermit: undefined,
    };

    programs.set(build, result);

    return result;
  }

  const lookup = effectTask(
    "obs02_lookup",
    "lookup",
    permitSchema,
    stampedSchema,
    shared,
    (value) => ({ permitId: value.permitId }),
  );

  const filePermit = effectTask(
    "obs02_file_permit",
    "file",
    h.object({ permitId: h.string(), officer: h.string() }),
    h.object({ permitId: h.string(), officer: h.string() }),
    shared,
    (value) => ({ permitId: value.permitId, officer: value.officer }),
  );

  const isolatedReport = effectTask(
    "obs02_isolated_report",
    "report",
    permitSchema,
    stampedSchema,
    "ISOLATED",
    (value) => ({ permitId: value.permitId }),
  );

  const permitReview = defineDurableFunction({
    name: PERMIT_WORKFLOW,
    version: 1,
    input: permitSchema,
    output: h.object({ permitId: h.string(), officer: h.string() }),
    execution: shared,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Verdict],
  });

  // The body scan names a step target by the name of the variable in the call (`obs02Lookup` is `obs02_lookup`). A call
  // that the scan cannot name (`lookup.definition`) is refused with WAIT_TARGETS_NOT_DECLARED unless `otherTargets`
  // declares its possible targets. These bindings name the targets.
  const obs02Lookup = lookup.definition;
  const obs02FilePermit = filePermit.definition;

  const permitBody = implement(permitReview, async (ctx, value) => {
    const looked = await ctx.runStep(obs02Lookup, value);

    if (looked.kind === "NOT_COMPLETED") {
      return looked;
    }

    if (looked.kind !== "COMPLETED") {
      throw new Error(`permit ${value.permitId}: lookup ended ${JSON.stringify(looked)}`);
    }

    const verdict = await ctx.wait(Verdict.arrival({ matchKey: value.permitId }), {
      until: VERDICT_WINDOW,
    });

    if (verdict.kind === "TIME_REACHED") {
      throw new Error(`permit ${value.permitId}: no verdict within the window`);
    }

    if (verdict.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`permit ${value.permitId}: unexpected verdict wait ${JSON.stringify(verdict)}`);
    }

    const officer = verdict.payload.officer;
    const filed = await ctx.runStep(obs02FilePermit, { permitId: value.permitId, officer });

    if (filed.kind === "COMPLETED") {
      return ok(filed.value);
    }

    if (filed.kind === "NOT_COMPLETED") {
      return filed;
    }

    throw new Error(`permit ${value.permitId}: file ended ${JSON.stringify(filed)}`);
  });

  const taskBodies: TaskImplementation[] =
    build === PERMIT_BUILD
      ? [lookup.body, filePermit.body, isolatedReport.body]
      : [lookup.body, filePermit.body];

  const workflowBodies: WorkflowImplementation[] = [permitBody];

  const result: Program = {
    build,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    permitReview,
    isolatedReport: build === PERMIT_BUILD ? isolatedReport.definition : undefined,
    lookup: lookup.definition,
    filePermit: filePermit.definition,
  };

  programs.set(build, result);

  return result;
}

/** The definitions of a service that declares the verdict signal with another match key rule: version 2 of the permit
 * workflow. */
export function otherServiceDefinitions(): DefinitionsType {
  const permitReview = defineDurableFunction({
    name: PERMIT_WORKFLOW,
    version: 2,
    input: h.object({ permitId: h.string() }),
    output: h.string(),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [VerdictWithNoKey],
  });

  const body = implement(permitReview, async (ctx, value) => {
    const verdict = await ctx.wait(VerdictWithNoKey.arrival(), { until: VERDICT_WINDOW });

    if (verdict.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`permit ${value.permitId}: ${JSON.stringify(verdict)}`);
    }

    return ok(verdict.payload.officer);
  });

  return scenarioDefinitions({ tasks: [], workflows: [body] });
}

export function sharedAsyncWorker(name: string): Worker {
  return {
    name,
    sharedAsync: {
      count: 1,
      seatsPerProcess: SHARED_SEATS,
      maxDrainTime: MAX_DRAIN_TIME,
    },
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT },
    claimLease: CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };
}

export function registrarWorker(): Worker {
  const profile: WorkerProfileOptions = { isolated: 1, sharedSeats: SHARED_SEATS };

  return mixedWorker("obs02-registrar", profile);
}
