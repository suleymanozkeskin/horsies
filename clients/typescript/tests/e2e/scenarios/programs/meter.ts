// Scenario DUR-05: meter subscription.
//
// Durable function `meter` version 1 (`max_steps_per_segment` 12) bills each `Usage` signal with the queued step
// `bill_usage`. Each usage takes three steps: the record of `segment_steps_left()`, the wait and the bill. The body
// records the steps left before it decides on them, so its output shows each value. `segment_steps_left()` counts the
// steps up to the replay position, so every replay reads the same number (see `dur_05_repro_...`). When the recorded
// value is under `ROLL_BELOW`, it runs the inline step `checkpoint` (it stands at the gate `roll`; a lost try is
// repeated) and returns `ctx.new_segment(meter v2, carried totals)`. Version 2 records the steps left at its first line,
// bills the rest and returns after `TOTAL_USAGES` usages. The output holds every recorded value of the steps left, in
// order.
//
// Durable function `greedy` (`max_steps_per_segment` 5) records 8 values and never rolls.

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  ignore,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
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
  sharedExecutionOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const TOTAL_USAGES = 20;
export const V1_SEGMENT_STEPS = 12;
export const ROLL_BELOW = 5;

/** Version 1 rolls when fewer than this many steps are left before the record of the value: after 3 usages (9 steps)
 * 3 are left; the record takes 1, the checkpoint 1 and a repeat of it 1, so the segment ends exactly full. */
export const GREEDY_SEGMENT_STEPS = 5;
export const RAISED_GREEDY_SEGMENT_STEPS = 10;
/** The greedy segment limit of the build that completes the greedy run. */

export const GREEDY_STEPS = 8;
export const DEFAULT_SEGMENT_STEPS = 1_000;

/** The `max_steps_per_segment` of a durable function that names none (the API default). */
export const PROBE_SLEEP = Duration.seconds(2);

/** The sleep of the probe: it ends the first wake-up, so the body is replayed. */
export const ROLL_GATE = "roll";
export const USAGE_WINDOW = Duration.minutes(10);

/** The until bound of the wait for a usage: far above the scenario's run time. */
export const INLINE_GATED_TIMEOUT = Duration.seconds(45);

/** The timeout of the inline step that waits at a gate: below the 60 s wake-up time limit (a configuration rule), far
 * above the seconds that the harness takes to place a kill. */
export const CHECKPOINT_TRIES = 2;

/** The tries of `checkpoint`: the scenario kills one worker, which loses one try. */
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 8;
export const SIGNAL_BUFFER = 32;
/** The buffer of the usage signal: above the 20 usages that the scenario sends before the run consumes them. */

export const Usage = defineSignal({
  name: "dur05_usage",
  payload: h.object({ usageId: h.string(), cents: h.int() }),
  bufferLimit: SIGNAL_BUFFER,
});

export interface MeterIn {
  readonly customer: string;
  readonly billed: number;
  readonly cents: number;
  /** The recorded values of `segmentStepsLeft()` in the segments before this one, oldest first. */
  readonly stepsLeft: readonly number[];
}

export interface MeterOut {
  readonly customer: string;
  readonly usages: number;
  readonly cents: number;
  /** The recorded values of `segmentStepsLeft()` in every segment, oldest first. */
  readonly stepsLeft: readonly number[];
}

export interface BillIn {
  readonly customer: string;
  readonly usageId: string;
  readonly cents: number;
}

export interface Billed {
  readonly usageId: string;
}

export interface CheckpointIn {
  readonly customer: string;
}

export interface CheckpointDone {
  readonly customer: string;
}

export interface GreedyIn {
  readonly name: string;
}

export interface GreedyOut {
  readonly steps: number;
}

export interface ProbeIn {
  readonly name: string;
}

export interface ProbeOut {
  readonly leftAtStart: number;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly meterV1: DurableFunctionDefinition<MeterIn, MeterOut, never>;
  readonly meterV2: DurableFunctionDefinition<MeterIn, MeterOut, never>;
  readonly greedy: DurableFunctionDefinition<GreedyIn, GreedyOut, never>;
  readonly stepsLeftProbe: DurableFunctionDefinition<ProbeIn, ProbeOut, never>;
  readonly billUsage: TaskDefinition<BillIn, Billed, never>;
  readonly checkpoint: TaskDefinition<CheckpointIn, CheckpointDone, never>;
}

const programs = new Map<string, Program>();

export function program(mode: Mode, greedyLimit: number = GREEDY_SEGMENT_STEPS): Program {
  const cacheKey = `${mode}:${String(greedyLimit)}`;
  const existing = programs.get(cacheKey);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const sharedExecution = sharedExecutionOf(mode);

  const billUsage = defineTask({
    name: "dur05_bill_usage",
    input: h.object({ customer: h.string(), usageId: h.string(), cents: h.int() }),
    output: h.object({ usageId: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const checkpoint = defineTask({
    name: "dur05_checkpoint",
    input: h.object({ customer: h.string() }),
    output: h.object({ customer: h.string() }),
    execution: sharedExecution,
    timeout: INLINE_GATED_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const meterV2 = defineDurableFunction({
    name: "dur05_meter",
    version: 2,
    input: h.object({ customer: h.string(), billed: h.int(), cents: h.int(), stepsLeft: h.array(h.int()) }),
    output: h.object({ customer: h.string(), usages: h.int(), cents: h.int(), stepsLeft: h.array(h.int()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Usage],
  });

  const meterV1 = defineDurableFunction({
    name: "dur05_meter",
    version: 1,
    input: h.object({ customer: h.string(), billed: h.int(), cents: h.int(), stepsLeft: h.array(h.int()) }),
    output: h.object({ customer: h.string(), usages: h.int(), cents: h.int(), stepsLeft: h.array(h.int()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Usage],
    maxStepsPerSegment: V1_SEGMENT_STEPS,
  });

  const greedy = defineDurableFunction({
    name: "dur05_greedy",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ steps: h.int() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    maxStepsPerSegment: greedyLimit,
  });

  const stepsLeftProbe = defineDurableFunction({
    name: "dur05_steps_left_probe",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ leftAtStart: h.int() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const billBody = implement(billUsage, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("bill", value.usageId, facts);
    await ledger.applyEffect("bill", value.usageId, facts);

    return ok({ usageId: value.usageId });
  });

  const checkpointBody = implement(checkpoint, async (attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("checkpoint", value.customer, facts);
    const closed = await ledger.waitGate(ROLL_GATE);

    if (closed !== undefined) {
      throw new Error(`checkpoint ${value.customer}: the gate ${closed.gate} was never opened`);
    }

    return ok({ customer: value.customer });
  });

  const meterV2Body = implement(meterV2, async (ctx, value) => {
    let billed = value.billed;
    let cents = value.cents;
    const left = ctx.segmentStepsLeft();
    const recorded = await ctx.record(h.int(), () => left);

    if (recorded.kind !== "OK") {
      throw new Error(`record refused: ${JSON.stringify(recorded)}`);
    }

    const stepsLeft = [...value.stepsLeft, recorded.value];

    while (billed < TOTAL_USAGES) {
      const first = await ctx.wait(Usage.arrival(), { until: USAGE_WINDOW });

      if (first.kind === "TIME_REACHED") {
        throw new Error("no usage came within the window");
      }

      const received = first.payload;

      const result = await ctx.runStep(billUsage, {
        customer: value.customer,
        usageId: received.usageId,
        cents: received.cents,
      });

      if (result.kind === "COMPLETED") {
        billed += 1;
        cents += received.cents;
      } else if (result.kind === "NOT_COMPLETED") {
        return result;
      } else {
        throw new Error(`bill_usage ended ${JSON.stringify(result)}`);
      }
    }

    return ok({ customer: value.customer, usages: billed, cents, stepsLeft });
  });

  const meterV1Body = implement(meterV1, async (ctx, value) => {
    let billed = value.billed;
    let cents = value.cents;
    const stepsLeft = [...value.stepsLeft];

    while (billed < TOTAL_USAGES) {
      const left = ctx.segmentStepsLeft();
      const recorded = await ctx.record(h.int(), () => left);

      if (recorded.kind !== "OK") {
        throw new Error(`record refused: ${JSON.stringify(recorded)}`);
      }

      const seenLeft = recorded.value;

      stepsLeft.push(seenLeft);

      if (seenLeft < ROLL_BELOW) {
        const persistInput = { customer: value.customer };
        let outcome = await ctx.runInlineStep(checkpoint, persistInput);

        for (let attempt = 0; attempt < CHECKPOINT_TRIES - 1; attempt += 1) {
          if (outcome.kind === "COMPLETED") {
            break;
          }

          if (outcome.kind === "NOT_COMPLETED") {
            outcome = await ctx.runInlineStep(checkpoint, persistInput);
          }
        }

        if (outcome.kind === "COMPLETED") {
          const segment = ctx.newSegment(meterV2, {
            customer: value.customer,
            billed,
            cents,
            stepsLeft,
          });

          if (segment.kind === "OK") {
            return segment.value;
          }

          throw new Error(`new_segment refused: ${JSON.stringify(segment)}`);
        }

        if (outcome.kind === "NOT_COMPLETED") {
          return outcome;
        }

        throw new Error(`checkpoint ended ${JSON.stringify(outcome)}`);
      }

      const first = await ctx.wait(Usage.arrival(), { until: USAGE_WINDOW });

      if (first.kind === "TIME_REACHED") {
        throw new Error("no usage came within the window");
      }

      const received = first.payload;

      const result = await ctx.runStep(billUsage, {
        customer: value.customer,
        usageId: received.usageId,
        cents: received.cents,
      });

      if (result.kind === "COMPLETED") {
        billed += 1;
        cents += received.cents;
      } else if (result.kind === "NOT_COMPLETED") {
        return result;
      } else {
        throw new Error(`bill_usage ended ${JSON.stringify(result)}`);
      }
    }

    return ok({ customer: value.customer, usages: billed, cents, stepsLeft });
  });

  const greedyBody = implement(greedy, async (ctx, _value) => {
    for (let number = 0; number < GREEDY_STEPS; number += 1) {
      ignore(await ctx.record(h.int(), () => number));
    }

    return ok({ steps: GREEDY_STEPS });
  });

  const probeBody = implement(stepsLeftProbe, async (ctx, _value) => {
    const left = ctx.segmentStepsLeft();

    if (left === DEFAULT_SEGMENT_STEPS) {
      await ctx.sleep(PROBE_SLEEP);
    } else {
      await ctx.now();
    }

    return ok({ leftAtStart: left });
  });

  const definitions = scenarioDefinitions({
    tasks: [billBody, checkpointBody],
    workflows: [meterV1Body, meterV2Body, greedyBody, probeBody],
  });

  const result: Program = {
    mode,
    definitions,
    meterV1,
    meterV2,
    greedy,
    stepsLeftProbe,
    billUsage,
    checkpoint,
  };

  programs.set(cacheKey, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `dur05-${mode}`;
}
