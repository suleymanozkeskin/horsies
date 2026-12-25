// Scenario DUR-03: bulk re-pricing.
//
// Durable function `reprice` starts one queued step `price_sku` per sku (40) under the run limit `dur03_pricing`
// (4 open runs, `WAIT`, counted per creating run), collects them with `wait_all_list`, then starts 5 `probe` steps, waits
// with `wait_first` until 2 have completed and stops the other 3 with `stop_steps`.
//
// The first `GATED_SKUS` price bodies stand at the gate `price`; the probes of the first `PROBES_NEEDED` regions complete
// at once, the others stand at the gate `probe_hold` (never opened: only a stop ends them).

import {
  Duration,
  Retry,
  RunLimit,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type Pending,
  type TaskDefinition,
  type WorkflowContext,
} from "../../../../horsies/src/index.ts";
import type { StepOutcome } from "../../../../horsies/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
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

export const LIMIT_NAME = "dur03_pricing";
export const LIMIT_MAX_OPEN = 4;
export const SKU_COUNT = 40;
export const GATED_SKUS = 8;

/** The skus below this number stand at the gate `price`, so the four places of the limit are all held while the
 * scenario kills a worker. */
export const PRICE_GATE = "price";
export const PROBE_HOLD_GATE = "probe_hold";
export const PROBE_REGIONS = 5;
export const PROBES_NEEDED = 2;

/** How many probes must complete before the program stops the others. */
export const WAIT_WINDOW = Duration.minutes(10);

/** The until bound of the probe waits: far above the run time of the scenario, so only a probe's end ends a wait. */
export const ISOLATED_PROCESSES = 4;
export const SEATS_PER_SHARED_PROCESS = 8;

export const LIMIT = RunLimit(LIMIT_NAME, { initialMaxOpen: LIMIT_MAX_OPEN, whenFull: "WAIT" });

export interface PriceIn {
  readonly sku: number;
  readonly gated: boolean;
}

export interface Price {
  readonly sku: number;
}

export interface ProbeIn {
  readonly region: number;
  readonly hold: boolean;
}

export interface Probe {
  readonly region: number;
}

export interface RepriceIn {
  readonly skus: number;
  readonly gated: number;
}

export interface Repriced {
  readonly count: number;
  readonly probes: number;
  readonly stopped: number;
}

function stopRequested(attempt: Attempt): boolean {
  return attempt.stopRequest().kind === "STOP_REQUESTED";
}

function answerIndex(answer: { readonly kind: string }): number {
  const order = ["FIRST", "SECOND", "THIRD", "FOURTH", "FIFTH", "SIXTH"];

  for (let index = 0; index < order.length; index += 1) {
    if (answer.kind === order[index]) {
      return index;
    }
  }

  throw new Error(`a wait_first answer that names no member: ${JSON.stringify(answer)}`);
}

type ProbePending = Pending<StepOutcome<Probe, never>>;

async function waitFirstOpenProbes(
  ctx: WorkflowContext,
  openProbes: readonly ProbePending[],
): Promise<{ readonly kind: string; readonly value?: unknown }> {
  const [p0, p1, p2, p3, p4] = openProbes;

  switch (openProbes.length) {
    case 5: {
      const answer = await ctx.waitFirst([p0!, p1!, p2!, p3!, p4!], { until: WAIT_WINDOW });

      return answer.kind === "TIME_REACHED" ? { kind: answer.kind } : { kind: answer.kind, value: answer.value };
    }

    case 4: {
      const answer = await ctx.waitFirst([p0!, p1!, p2!, p3!], { until: WAIT_WINDOW });

      return answer.kind === "TIME_REACHED" ? { kind: answer.kind } : { kind: answer.kind, value: answer.value };
    }

    case 3: {
      const answer = await ctx.waitFirst([p0!, p1!, p2!], { until: WAIT_WINDOW });

      return answer.kind === "TIME_REACHED" ? { kind: answer.kind } : { kind: answer.kind, value: answer.value };
    }

    case 2: {
      const answer = await ctx.waitFirst([p0!, p1!], { until: WAIT_WINDOW });

      return answer.kind === "TIME_REACHED" ? { kind: answer.kind } : { kind: answer.kind, value: answer.value };
    }

    case 1: {
      const answer = await ctx.waitFirst([p0!], { until: WAIT_WINDOW });

      return answer.kind === "TIME_REACHED" ? { kind: answer.kind } : { kind: answer.kind, value: answer.value };
    }

    default:
      throw new Error(`waitFirstOpenProbes: ${String(openProbes.length)} open probes`);
  }
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly reprice: DurableFunctionDefinition<RepriceIn, Repriced, never>;
  readonly priceSku: TaskDefinition<PriceIn, Price, never>;
  readonly probe: TaskDefinition<ProbeIn, Probe, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const priceRetry = Retry.fixed({
    maxAttempts: 2,
    delay: RETRY_DELAY,
    on: [...LOSS_CODES],
  });

  const perCreatingRun = LIMIT.perCreatingRun();

  const priceSku = defineTask({
    name: "dur03_price_sku",
    input: h.object({ sku: h.int(), gated: h.bool() }),
    output: h.object({ sku: h.int() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: priceRetry,
    retention: RETENTION,
    runLimit: perCreatingRun,
  });

  const probe = defineTask({
    name: "dur03_probe",
    input: h.object({ region: h.int(), hold: h.bool() }),
    output: h.object({ region: h.int() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const reprice = defineDurableFunction({
    name: "dur03_reprice",
    version: 1,
    input: h.object({ skus: h.int(), gated: h.int() }),
    output: h.object({ count: h.int(), probes: h.int(), stopped: h.int() }),
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
  });

  const priceBody = implement(priceSku, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("price", String(value.sku), facts);

    if (value.gated) {
      const closed = await ledger.waitGate(PRICE_GATE);

      if (closed !== undefined) {
        throw new Error(`price ${String(value.sku)}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect("price", String(value.sku), facts);

    return ok({ sku: value.sku });
  });

  const probeBody = implement(probe, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("probe", String(value.region), facts);

    if (value.hold) {
      const closed = await ledger.waitGateOrStop(PROBE_HOLD_GATE, () => stopRequested(attempt));

      if (closed !== undefined && closed.kind === "GATE_STOPPED") {
        return ok({ region: value.region });
      }

      if (closed !== undefined) {
        throw new Error(`probe ${String(value.region)}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect("probe", String(value.region), facts);

    return ok({ region: value.region });
  });

  const repriceBody = implement(reprice, async (ctx, value) => {
    const priced: Pending<StepOutcome<Price, never>>[] = [];

    for (let n = 0; n < value.skus; n += 1) {
      priced.push(await ctx.startStep(priceSku, { sku: n, gated: n < value.gated }));
    }

    const outcomes = await ctx.waitAllList(priced);

    for (const outcome of outcomes) {
      if (outcome.kind !== "COMPLETED") {
        return outcome;
      }
    }

    const openProbes: ProbePending[] = [];

    for (let region = 0; region < PROBE_REGIONS; region += 1) {
      openProbes.push(
        await ctx.startStep(probe, { region, hold: region >= PROBES_NEEDED }),
      );
    }

    let completed = 0;

    while (completed < PROBES_NEEDED) {
      const answer = await waitFirstOpenProbes(ctx, openProbes);

      if (answer.kind === "TIME_REACHED") {
        throw new Error("no probe ended within the wait window");
      }

      const index = answerIndex(answer);
      const outcome = answer.value as { readonly kind: string };

      if (outcome.kind === "COMPLETED") {
        completed += 1;
      }

      openProbes.splice(index, 1);
    }

    await ctx.stopSteps(openProbes);

    return ok({
      count: value.skus,
      probes: completed,
      stopped: openProbes.length,
    });
  });

  const definitions = scenarioDefinitions({ tasks: [priceBody, probeBody], workflows: [repriceBody] });

  const result: Program = {
    mode,
    definitions,
    reprice,
    priceSku,
    probe,
  };

  programs.set(mode, result);

  return result;
}


export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `dur03-${mode}`;
}
