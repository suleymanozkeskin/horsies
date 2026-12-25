// Scenario TSK-01: payment capture.
//
// Task `capture` retries by `Retry.exponential` (4 attempts, base 1 s, no jitter) on the declared error `GatewayBusy`.
// Each attempt reads its fencing token twice, writes the output chunks `attempt <n> step <k>` (k = 1, 2), reads the
// value that an earlier attempt published, publishes `PROGRESS` as `<n><<value read, or none>`, and then ends by its
// case:
// - `recovers`: `GatewayBusy` on attempts 1 and 2, completes on attempt 3;
// - `exhausts`: `GatewayBusy` on every attempt;
// - `not_listed`: the declared error `CardDeclined`, which the retry policy does not list;
// - `blocked`: the task `capture_wide` (base delay 4 s): `GatewayBusy` on every attempt, sent with
//   `Deadline.everyAttempt(3 s)`: its first retry would be scheduled after the deadline, so it is refused;
// - `outlives`: sleeps `OUTLIVES_FOR`, sent with `Deadline.firstAttempt(5 s)`: the deadline limits the start only.
// Task `hold` waits at the gate `tsk01_hold` (a run that stays open). Task `slow_hold` and task `late_capture` share the
// queue `tsk01_capped` (`Cap.atMost(1)`): `slow_hold` takes the only place for `SLOW_FOR`, so `late_capture`, sent with
// `Deadline.firstAttempt(1 s)`, cannot begin in time.

import {
  Cap,
  Duration,
  Queue,
  Retry,
  defineError,
  definePublishedValue,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type ExecutionKind,
  type TaskDefinition,
  type TaskImplementation,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const RETRY_ATTEMPTS = 4;
export const RETRY_BASE = Duration.seconds(1);
export const RETRY_MAX_DELAY = Duration.seconds(10);
export const RECOVERS_ON = 3;
export const WIDE_RETRY_BASE = Duration.seconds(4);

/** The base delay of `capture_wide`: its first retry is scheduled 4 s after attempt 1 ended. */
export const EVERY_ATTEMPT_START_BY = Duration.seconds(3);

/** Attempt 1 of `capture_wide` begins at once; its retry would be scheduled at `WIDE_RETRY_BASE` from the due time or
 * later, which is after this deadline, so the retry is refused. (A retry of `capture` that is due before a deadline is
 * claimed at the next claim poll, up to `CLAIM_POLL_INTERVAL` of 5 s later, so a deadline that blocks a later attempt of
 * `capture` would depend on that poll.) */
export const FIRST_ATTEMPT_START_BY = Duration.seconds(1);
/** `outlives`: its attempt has time to begin while the child processes of the workers still start, and its body lasts longer
 * than this deadline. */
export const OUTLIVES_START_BY = Duration.seconds(5);
export const OUTLIVES_FOR = Duration.seconds(6);
export const SLOW_FOR = Duration.seconds(3);
export const BODY_TIMEOUT_LONG = Duration.seconds(30);
export const JITTER_RETRY_BASE = Duration.seconds(2);
export const JITTER_PERCENT = 50;
export const CAPPED_ATTEMPTS = 5;
export const CAPPED_JITTER_ATTEMPTS = 6;

/** With `RETRY_BASE` 1 s the delays without a maximum would be 1, 2, 4 and 8 s: the last two are above it. */
export const CAPPED_MAX_DELAY = Duration.seconds(2);
export const HOLD_GATE = "tsk01_hold";
export const STREAM_GATE = "tsk01_stream";
export const CAPPED = Queue("tsk01_capped", { priority: 50, cap: Cap.atMost(1) });
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 4;

export const PROGRESS = definePublishedValue({ name: "tsk01_progress", value: h.string() });

const AttemptData = h.object({ attempt: h.int() });
export const GatewayBusy = defineError("TSK01_GATEWAY_BUSY", AttemptData);
export const CardDeclined = defineError("TSK01_CARD_DECLINED", AttemptData);

export type GatewayBusyError = ReturnType<typeof GatewayBusy>;

export type CardDeclinedError = ReturnType<typeof CardDeclined>;

export type CaptureError = GatewayBusyError | CardDeclinedError;

export interface CaptureIn {
  readonly ref: string;
  readonly case: string;
}

export interface Captured {
  readonly ref: string;
  readonly attempt: number;
}

export interface HoldIn {
  readonly ref: string;
}

export interface Held {
  readonly ref: string;
}

/** The published value of attempt `attempt` that read `earlier` (the text of the earlier value, or `none`). */
export function progressText(attempt: number, earlier: string): string {
  return `${String(attempt)}<${earlier}`;
}

export function chunkText(attempt: number, step: number): Uint8Array {
  return new TextEncoder().encode(`attempt ${String(attempt)} step ${String(step)}`);
}

/** The declared error that the case ends attempt `attempt` with, or null when the attempt completes. */
export function ending(value: CaptureIn, attempt: number): GatewayBusyError | CardDeclinedError | null {
  switch (value.case) {
    case "recovers":
      return attempt < RECOVERS_ON ? GatewayBusy({ attempt }) : null;
    case "exhausts":
    case "blocked":
      return GatewayBusy({ attempt });
    case "not_listed":
      return CardDeclined({ attempt });
    case "outlives":
      return null;
    default:
      throw new Error(`no such case ${JSON.stringify(value.case)}`);
  }
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly capture: TaskDefinition<CaptureIn, Captured, CaptureError>;
  readonly captureWide: TaskDefinition<CaptureIn, Captured, CaptureError>;
  readonly hold: TaskDefinition<HoldIn, Held, never>;
  readonly slowHold: TaskDefinition<HoldIn, Held, never>;
  readonly lateCapture: TaskDefinition<HoldIn, Held, never>;
  readonly captureJitter: TaskDefinition<CaptureIn, Captured, CaptureError>;
  readonly captureCapped: TaskDefinition<CaptureIn, Captured, CaptureError>;
  readonly captureCappedJitter: TaskDefinition<CaptureIn, Captured, CaptureError>;
  readonly stream: TaskDefinition<HoldIn, Held, never>;
}

function sleep(span: Duration): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, span.microseconds / 1000);
  });
}

function makeCapture(
  name: string,
  policy: Retry<typeof GatewayBusy>,
  execution: ExecutionKind,
): { readonly definition: TaskDefinition<CaptureIn, Captured, CaptureError>; readonly body: TaskImplementation } {
  const definition = defineTask({
    name,
    input: h.object({ ref: h.string(), case: h.string() }),
    output: h.object({ ref: h.string(), attempt: h.int() }),
    errors: [GatewayBusy, CardDeclined],
    execution,
    timeout: BODY_TIMEOUT_LONG,
    retry: policy,
    published: [PROGRESS],
    retention: RETENTION,
  });

  const body = implement(definition, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const first = attempt.fencingToken;
    const second = attempt.fencingToken;

    if (first !== second) {
      throw new Error(`two reads of the fencing token in one attempt: ${String(first)}, ${String(second)}`);
    }

    await ledger.recordStart("capture", value.ref, facts);

    for (const step of [1, 2]) {
      await attempt.output.write(chunkText(attempt.number, step));
    }

    const earlier = await attempt.readPublished(PROGRESS);
    const earlierText = earlier.kind === "PUBLISHED" ? String(earlier.value) : "none";

    await attempt.publish(PROGRESS, progressText(attempt.number, earlierText));

    if (value.case === "outlives") {
      await sleep(OUTLIVES_FOR);
    }

    const failure = ending(value, attempt.number);

    if (failure !== null) {
      return err(failure);
    }

    await ledger.applyEffect("capture", value.ref, facts);

    return ok({ ref: value.ref, attempt: attempt.number });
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

  const retry = Retry.exponential({
    maxAttempts: RETRY_ATTEMPTS,
    base: RETRY_BASE,
    maxDelay: RETRY_MAX_DELAY,
    jitterPct: 0,
    on: [GatewayBusy],
  });

  const wideRetry = Retry.exponential({
    maxAttempts: RETRY_ATTEMPTS,
    base: WIDE_RETRY_BASE,
    maxDelay: RETRY_MAX_DELAY,
    jitterPct: 0,
    on: [GatewayBusy],
  });

  const capture = makeCapture("tsk01_capture", retry, execution);
  const captureWide = makeCapture("tsk01_capture_wide", wideRetry, execution);

  const hold = defineTask({
    name: "tsk01_hold",
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const slowHold = defineTask({
    name: "tsk01_slow_hold",
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    timeout: BODY_TIMEOUT_LONG,
    queue: CAPPED,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const lateCapture = defineTask({
    name: "tsk01_late_capture",
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    timeout: BODY_TIMEOUT_LONG,
    queue: CAPPED,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const holdBody = implement(hold, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("hold", value.ref, facts);
    const closed = await ledger.waitGate(HOLD_GATE);

    if (closed !== undefined) {
      throw new Error(`hold ${value.ref}: the gate ${closed.gate} was never opened`);
    }

    return ok({ ref: value.ref });
  });

  const slowHoldBody = implement(slowHold, async (attempt, value) => {
    await ledger.recordStart("slow_hold", value.ref, factsOf(attempt));
    await sleep(SLOW_FOR);

    return ok({ ref: value.ref });
  });

  const lateCaptureBody = implement(lateCapture, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("late_capture", value.ref, facts);
    await ledger.applyEffect("late_capture", value.ref, facts);

    return ok({ ref: value.ref });
  });

  const captureJitter = makeCapture(
    "tsk01_capture_jitter",
    Retry.exponential({
      maxAttempts: RETRY_ATTEMPTS,
      base: JITTER_RETRY_BASE,
      maxDelay: RETRY_MAX_DELAY,
      jitterPct: JITTER_PERCENT,
      on: [GatewayBusy],
    }),
    execution,
  );

  const captureCapped = makeCapture(
    "tsk01_capture_capped",
    Retry.exponential({
      maxAttempts: CAPPED_ATTEMPTS,
      base: RETRY_BASE,
      maxDelay: CAPPED_MAX_DELAY,
      jitterPct: 0,
      on: [GatewayBusy],
    }),
    execution,
  );

  const captureCappedJitter = makeCapture(
    "tsk01_capture_capped_jitter",
    Retry.exponential({
      maxAttempts: CAPPED_JITTER_ATTEMPTS,
      base: RETRY_BASE,
      maxDelay: CAPPED_MAX_DELAY,
      jitterPct: JITTER_PERCENT,
      on: [GatewayBusy],
    }),
    execution,
  );

  const stream = defineTask({
    name: "tsk01_stream",
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const streamBody = implement(stream, async (attempt: Attempt, value) => {
    await attempt.output.write(chunkText(attempt.number, 1));
    await ledger.recordStart("stream", value.ref, factsOf(attempt));
    const closed = await ledger.waitGate(STREAM_GATE);

    if (closed !== undefined) {
      throw new Error(`stream ${value.ref}: the gate ${closed.gate} was never opened`);
    }

    await attempt.output.write(chunkText(attempt.number, 2));

    return ok({ ref: value.ref });
  });

  const definitions = scenarioDefinitions({
    tasks: [
      capture.body,
      captureWide.body,
      holdBody,
      slowHoldBody,
      lateCaptureBody,
      captureJitter.body,
      captureCapped.body,
      captureCappedJitter.body,
      streamBody,
    ],
  });

  const result: Program = {
    mode,
    definitions,
    capture: capture.definition,
    captureWide: captureWide.definition,
    hold,
    slowHold,
    lateCapture,
    captureJitter: captureJitter.definition,
    captureCapped: captureCapped.definition,
    captureCappedJitter: captureCappedJitter.definition,
    stream,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(mode: Mode): WorkerProfileOptions {
  return {
    isolated: ISOLATED_PROCESSES,
    sharedSeats: SEATS_PER_SHARED_PROCESS,
    ...(mode === "shared_thread" ? { sharedThread: SEATS_PER_SHARED_PROCESS } : {}),
  };
}

export function workerName(mode: Mode): string {
  return `tsk01-${mode}`;
}
