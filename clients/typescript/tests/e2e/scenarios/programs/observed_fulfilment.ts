// Scenario OBS-03: the CMP-01 programme with OTLP trace export to a local collector stand-in.
//
// The worker reads its collector endpoint from `PERENNIAL_OTLP_ENDPOINT` (set by the scenario harness) and passes it in
// `Telemetry(otlp_trace_endpoint=...)`. The shared_async plan of the CMP-01 programme runs on one worker.

import { program as cmp01Program, uniform, type Program } from "./fulfilment.ts";

export const OTLP_ENDPOINT_VARIABLE = "PERENNIAL_OTLP_ENDPOINT";
export const PLAN = uniform("shared_async");

let cached: Program | undefined;

export function program(): Program {
  if (cached === undefined) {
    cached = cmp01Program(PLAN);
  }

  return cached;
}
