// Scenario OBS-01: the CMP-01 programme with a worker metrics endpoint on `HORSIES_METRICS_PORT`.

import { program as cmp01Program, uniform, workerProfile, type Program } from "./fulfilment.ts";
import type { WorkerProfileOptions } from "./common.ts";

export const METRICS_PORT_VARIABLE = "HORSIES_METRICS_PORT";
export const PLAN = uniform("shared_async");

let cached: Program | undefined;

export function program(): Program {
  if (cached === undefined) {
    cached = cmp01Program(PLAN);
  }

  return cached;
}

export function profile(): WorkerProfileOptions {
  return workerProfile("shared_async");
}

export function workerName(): string {
  return "cmp01-metrics-shared_async";
}
