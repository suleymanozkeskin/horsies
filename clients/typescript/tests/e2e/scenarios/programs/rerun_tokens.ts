// Scenario TOK-01: the fencing token across the reruns of one task.
//
// Task `charge` fails with the declared error `ChargeBusy` on its first `FAILED_STARTS` body starts of a key and completes on
// the next one. One run has `CHARGE_ATTEMPTS` attempts, so a sent run and its first rerun fail, and the rerun of that rerun
// completes. Each start is recorded with its attempt, token and operation key; the start that completes applies the effect
// `charge` under the fence of the operation key.

import {
  Retry,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  RETRY_DELAY,
  executionOf,
  factsOf,
  scenarioDefinitions,
  type PortedMode,
  type WorkerProfileOptions,
} from "./common.ts";

export const CHARGE_ATTEMPTS = 2;

/** The sent run and its first rerun. */
export const FAILED_RUNS = 2;

export const FAILED_STARTS = CHARGE_ATTEMPTS * FAILED_RUNS;

export const ChargeBusy = defineError("TOK01_CHARGE_BUSY", h.object({ start: h.int() }));

export interface ChargeIn {
  readonly ref: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly charge: TaskDefinition<ChargeIn, ChargeIn, ReturnType<typeof ChargeBusy>>;
}

const programs = new Map<PortedMode, Program>();

export function program(mode: PortedMode): Program {
  const known = programs.get(mode);

  if (known !== undefined) {
    return known;
  }

  const ref = h.object({ ref: h.string() });

  const charge = defineTask({
    name: "tok01_charge",
    input: ref,
    output: ref,
    errors: [ChargeBusy],
    execution: executionOf(mode),
    timeout: BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: CHARGE_ATTEMPTS, delay: RETRY_DELAY, on: [ChargeBusy] }),
    retention: RETENTION,
  });

  const chargeBody = implement(charge, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const start = await ledger.recordCountedStart("charge", value.ref, facts);

    if (start <= FAILED_STARTS) {
      return err(ChargeBusy({ start }));
    }

    await ledger.applyEffect("charge", value.ref, facts);

    return ok({ ref: value.ref });
  });

  const made: Program = { definitions: scenarioDefinitions({ tasks: [chargeBody] }), charge };

  programs.set(mode, made);

  return made;
}

export function workerProfile(_mode: PortedMode): WorkerProfileOptions {
  return { isolated: 2, sharedSeats: 2 };
}

export function workerName(mode: PortedMode): string {
  return `tok01-${mode.replace("_", "-")}`;
}
