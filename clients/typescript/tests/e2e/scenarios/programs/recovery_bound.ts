// Scenario FLT-09: one task that stands at the gate `bound:<label>` and has no retry.

import {
  type Definitions as DefinitionsType,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import { type Mode, type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

export const BOUND_STAGE = "bound";
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 2;

export interface Program {
  readonly definitions: DefinitionsType;
  readonly hold: TaskDefinition<Label, Done, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const hold = gatedTask("flt09_hold", BOUND_STAGE, "isolated", { cooperative: false });

  cached = {
    definitions: scenarioDefinitions({ tasks: [hold.body] }),
    hold: hold.definition,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(): string {
  return "flt09";
}
