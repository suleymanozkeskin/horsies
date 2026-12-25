// Scenario DUR-06: failure catalogue.
//
// Durable function `failure_catalogue` runs one queued step per name of its input (each a failing task body) and returns
// the end of each step as a text (`COMPLETED`, the code of a built-in failure, or the code of a declared error). Each task
// fails in one way, on the seat kind of the mode.

import {
  Deadline,
  Duration,
  Retry,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type TaskDefinition,
  type TaskResult,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const STEPS = [
  "raises",
  "wrong_type",
  "unencodable",
  "returns_none",
  "times_out",
  "too_large",
  "drops_refusal",
  "returns_refusal",
  "drops_maybe",
  "exhausts",
  "blocked_by_deadline",
] as const;

/** The failing steps, in the order of the durable body. */
export const STEP_TIMEOUT = Duration.seconds(1);

/** The timeout of the task `times_out` (the smallest a task takes): its body sleeps past it. */
export const OVERRUN = Duration.seconds(30);

/** How long the body of `times_out` sleeps: far past its timeout, so only the timeout ends it. */
export const EXHAUST_ATTEMPTS = 3;
export const BLOCKED_DEADLINE = Duration.seconds(2);

/** Start-by time of the step `blocked_by_deadline` (every attempt): below `BLOCKED_RETRY_DELAY`. */
export const BLOCKED_RETRY_DELAY = Duration.seconds(4);

/** The retry delay of `blocked_by_deadline`: the retry would begin after its deadline, so it is refused. */
export const STORED_VALUE_LIMIT_BYTES = 64 * 1024;
export const OVERSIZE_CHARS = STORED_VALUE_LIMIT_BYTES + 1_024;

/** Characters (one byte each) of the result of `too_large`: over the stored-value limit. */
export const INVALID_PRIORITY = 0;

/** A priority that no send accepts (1 to 100): the send of `drops_refusal` and `returns_refusal` is refused. */
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 4;

export const Flaky = defineError("DUR06_FLAKY", h.object({ attempt: h.int() }));
export const Late = defineError("DUR06_LATE", h.object({ attempt: h.int() }));

export interface StepIn {
  readonly name: string;
}

export interface Value {
  readonly name: string;
}

export interface CatalogueIn {
  readonly names: readonly string[];
  /** The failing steps that this run makes, in order (names of `STEPS`). */
}

export interface Catalogue {
  readonly ends: readonly string[];
  /** One text per step of `CatalogueIn.names`, in order. */
}

export interface StepOutcomeSummary {
  readonly kind: string;
  readonly reason?: { readonly kind?: string; readonly code?: string } | undefined;
}

export function describe(outcome: StepOutcomeSummary): string {
  /** The text of a step end: COMPLETED, the code of a declared error, or the code of the failed reason. */
  if (outcome.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (outcome.kind === "DUR06_FLAKY") {
    return "FLAKY";
  }

  if (outcome.kind === "DUR06_LATE") {
    return "LATE";
  }

  if (outcome.kind === "NOT_COMPLETED") {
    if (outcome.reason?.kind === "BUILT_IN_FAILURE") {
      return String(outcome.reason.code);
    }

    if (outcome.reason?.kind === "FAILED_OUTCOME_RETURNED") {
      return String(outcome.reason.code);
    }

    if (outcome.reason?.kind === "CANCELLED") {
      return `CANCELLED ${String(outcome.reason.code)}`;
    }

    if (outcome.reason?.kind === "DEADLINE_PASSED") {
      return `DEADLINE ${String(outcome.reason.code)}`;
    }

    return `UNEXPECTED ${outcome.kind}`;
  }

  return `UNEXPECTED ${outcome.kind}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly failureCatalogue: DurableFunctionDefinition<CatalogueIn, Catalogue, never>;
  readonly tasks: Readonly<Record<string, TaskDefinition<any, any, any>>>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const exhaustRetry = Retry.fixed({ maxAttempts: EXHAUST_ATTEMPTS, delay: RETRY_DELAY, on: [Flaky] });
  const blockedRetry = Retry.fixed({ maxAttempts: 2, delay: BLOCKED_RETRY_DELAY, on: [Late] });
  const otherRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [Flaky] });

  // `too_large` also names RESULT_TOO_LARGE: the worker must not retry a result over the size limit.
  const tooLargeRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [Flaky, "RESULT_TOO_LARGE"] });

  const stepIn = h.object({ name: h.string() });
  const stepOut = h.object({ name: h.string() });

  const noop = defineTask({
    name: "dur06_noop",
    input: stepIn,
    output: stepOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const raises = defineTask({
    name: "dur06_raises",
    input: stepIn,
    output: stepOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const wrongType = defineTask({
    name: "dur06_wrong_type",
    input: stepIn,
    output: stepOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const unencodable = defineTask({
    name: "dur06_unencodable",
    input: stepIn,
    output: stepOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const returnsNone = defineTask({
    name: "dur06_returns_none",
    input: stepIn,
    output: stepOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const timesOut = defineTask({
    name: "dur06_times_out",
    input: stepIn,
    output: stepOut,
    errors: [Flaky],
    execution,
    timeout: STEP_TIMEOUT,
    retry: otherRetry,
    retention: RETENTION,
  });

  const tooLarge = defineTask({
    name: "dur06_too_large",
    input: stepIn,
    output: h.string(),
    errors: [Flaky],
    execution,
    timeout: BODY_TIMEOUT,
    retry: tooLargeRetry,
    retention: RETENTION,
  });

  const dropsRefusal = defineTask({
    name: "dur06_drops_refusal",
    input: stepIn,
    output: stepOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const dropsMaybe = defineTask({
    name: "dur06_drops_maybe",
    input: stepIn,
    output: stepOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const returnsRefusal = defineTask({
    name: "dur06_returns_refusal",
    input: stepIn,
    output: stepOut,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const exhausts = defineTask({
    name: "dur06_exhausts",
    input: stepIn,
    output: stepOut,
    errors: [Flaky],
    execution,
    timeout: BODY_TIMEOUT,
    retry: exhaustRetry,
    retention: RETENTION,
  });

  const blocked = defineTask({
    name: "dur06_blocked",
    input: stepIn,
    output: stepOut,
    errors: [Late],
    execution,
    timeout: BODY_TIMEOUT,
    retry: blockedRetry,
    retention: RETENTION,
  });

  const start = async (attempt: Attempt, value: StepIn): Promise<void> => {
    await ledger.recordStart(value.name, "step", factsOf(attempt));
  };

  const noopBody = implement(noop, async (_attempt, value) => ok({ name: value.name }));

  const raisesBody = implement(raises, async (attempt, value) => {
    await start(attempt, value);
    throw new Error("the body raised");
  });

  const wrongTypeBody = implement(wrongType, async (attempt, value) => {
    await start(attempt, value);

    // The wire value is a text, not a Value: the task output schema refuses it.
    return ok("text, not a Value" as unknown as Value);
  });

  const unencodableBody = implement(unencodable, async (attempt, value) => {
    await start(attempt, value);

    // The wire value is a function, which JSON cannot encode.
    return ok((() => 1) as unknown as Value);
  });

  const returnsNoneBody = implement(returnsNone, async (attempt, value) => {
    await start(attempt, value);

    // The body returns no task result at all.
    return null as unknown as TaskResult<Value, never>;
  });

  const timesOutBody = implement(timesOut, async (attempt, value) => {
    await start(attempt, value);
    await new Promise<void>((resolve) => {
      setTimeout(resolve, OVERRUN.microseconds / 1000);
    });

    return ok({ name: value.name });
  });

  const tooLargeBody = implement(tooLarge, async (attempt, value) => {
    await start(attempt, value);

    return ok("x".repeat(OVERSIZE_CHARS));
  });

  const dropsRefusalBody = implement(dropsRefusal, async (attempt, value) => {
    await start(attempt, value);
    // eslint-disable-next-line horsies/no-dropped-result -- the body drops the outcome on purpose (UNHANDLED_FAILED_OUTCOME)
    void (await attempt.app.send(noop, { name: "noop" }, { priority: INVALID_PRIORITY }));

    return ok({ name: value.name });
  });

  const dropsMaybeBody = implement(dropsMaybe, async (attempt, value) => {
    await start(attempt, value);
    // eslint-disable-next-line horsies/no-dropped-result -- the body drops the outcome on purpose (UNHANDLED_MAYBE_OUTCOME)
    void (await attempt.app.send(noop, { name: "noop" }));

    return ok({ name: value.name });
  });

  const returnsRefusalBody = implement(returnsRefusal, async (attempt, value) => {
    await start(attempt, value);
    const refused = await attempt.app.send(noop, { name: "noop" }, { priority: INVALID_PRIORITY });

    if (refused.kind === "SENT") {
      return ok({ name: value.name });
    }

    if (refused.kind === "NOT_SENT") {
      return refused;
    }

    throw new Error(`unexpected send outcome ${JSON.stringify(refused)}`);
  });

  const exhaustsBody = implement(exhausts, async (attempt, value) => {
    await start(attempt, value);

    return err(Flaky({ attempt: attempt.number }));
  });

  const blockedBody = implement(blocked, async (attempt, value) => {
    await start(attempt, value);

    return err(Late({ attempt: attempt.number }));
  });

  const failureCatalogue = defineDurableFunction({
    name: "dur06_failure_catalogue",
    version: 1,
    input: h.object({ names: h.array(h.string()) }),
    output: h.object({ ends: h.array(h.string()) }),
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
  });

  const catalogueBody = implement(failureCatalogue, async (ctx, value) => {
    const ends: string[] = [];

    for (const name of value.names) {
      const input: StepIn = { name };

      switch (name) {
        case "raises": {
          ends.push(describe(await ctx.runStep(raises, input) as unknown as StepOutcomeSummary));
          break;
        }

        case "wrong_type": {
          ends.push(describe(await ctx.runStep(wrongType, input) as unknown as StepOutcomeSummary));
          break;
        }

        case "unencodable": {
          ends.push(describe(await ctx.runStep(unencodable, input) as unknown as StepOutcomeSummary));
          break;
        }

        case "returns_none": {
          ends.push(describe(await ctx.runStep(returnsNone, input) as unknown as StepOutcomeSummary));
          break;
        }

        case "times_out": {
          ends.push(describe(await ctx.runStep(timesOut, input) as unknown as StepOutcomeSummary));
          break;
        }

        case "too_large": {
          ends.push(describe(await ctx.runStep(tooLarge, input) as unknown as StepOutcomeSummary));
          break;
        }

        case "drops_refusal": {
          ends.push(describe(await ctx.runStep(dropsRefusal, input) as unknown as StepOutcomeSummary));
          break;
        }

        case "drops_maybe": {
          ends.push(describe(await ctx.runStep(dropsMaybe, input)));
          break;
        }

        case "returns_refusal": {
          ends.push(describe(await ctx.runStep(returnsRefusal, input) as unknown as StepOutcomeSummary));
          break;
        }

        case "exhausts": {
          ends.push(describe(await ctx.runStep(exhausts, input) as unknown as StepOutcomeSummary));
          break;
        }

        case "blocked_by_deadline": {
          const outcome = await ctx.runStep(blocked, input, {
            deadline: Deadline.everyAttempt({ startBy: BLOCKED_DEADLINE }),
          });

          ends.push(describe(outcome as unknown as StepOutcomeSummary));
          break;
        }

        default:
          throw new Error(`no such step ${name}`);
      }
    }

    return ok({ ends });
  });

  const definitions = scenarioDefinitions({
    tasks: [
      noopBody,
      raisesBody,
      wrongTypeBody,
      unencodableBody,
      returnsNoneBody,
      timesOutBody,
      tooLargeBody,
      dropsRefusalBody,
      returnsRefusalBody,
      dropsMaybeBody,
      exhaustsBody,
      blockedBody,
    ],
    workflows: [catalogueBody],
    cluster: { storedValueLimitBytes: STORED_VALUE_LIMIT_BYTES },
  });

  const tasks: Record<string, TaskDefinition<any, any, any>> = {
    raises,
    wrong_type: wrongType,
    unencodable,
    returns_none: returnsNone,
    times_out: timesOut,
    too_large: tooLarge,
    drops_refusal: dropsRefusal,
    returns_refusal: returnsRefusal,
    drops_maybe: dropsMaybe,
    exhausts,
    blocked_by_deadline: blocked,
  };

  const result: Program = {
    mode,
    definitions,
    failureCatalogue,
    tasks,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return {
    isolated: ISOLATED_PROCESSES,
    sharedSeats: SEATS_PER_SHARED_PROCESS,
  };
}

export function workerName(mode: Mode): string {
  return `dur06-${mode}`;
}
