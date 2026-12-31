// A durable function whose code fails when a signal arrives, so the test decides when its run is quarantined.
//
// `fault_on_signal(Label)` waits for the signal `Fail` and throws.

import {
  Duration,
  defineDurableFunction,
  defineSignal,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
} from "../../../../perennial/src/index.ts";

import { RETENTION, WORKFLOW_DEADLINE, scenarioDefinitions, type Mode, type WorkerProfileOptions } from "./common.ts";

export const SIGNAL_WINDOW = Duration.minutes(5);
/** The bound of the wait for `Fail`: far above the scenario, so only the signal ends it. */

export const ISOLATED_PROCESSES = 1;
/** The smallest count of the worker profile: no work of the program is isolated. */

export const SEATS_PER_SHARED_PROCESS = 4;
/** Room for the wake-ups of the one open run. */

export const Fail = defineSignal({ name: "surface_fail", payload: h.object({ note: h.string() }), bufferLimit: 1 });

export interface Label {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly faultOnSignal: DurableFunctionDefinition<Label, Label, never>;
}

const labelSchema = h.object({ label: h.string() });

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const faultOnSignal = defineDurableFunction({
    name: "surface_fault_on_signal",
    version: 1,
    input: labelSchema,
    output: labelSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Fail],
  });

  const body = implement(faultOnSignal, async (ctx, value) => {
    const waited = await ctx.wait(Fail.arrival(),{ until: SIGNAL_WINDOW });

    if (waited.kind === "TIME_REACHED") {
      return ok(value);
    }

    throw new Error(`fault_on_signal ${value.label}: deliberate fault`);
  });

  cached = { definitions: scenarioDefinitions({ tasks: [], workflows: [body] }), faultOnSignal };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(): string {
  return "surface-fault-on-signal";
}
