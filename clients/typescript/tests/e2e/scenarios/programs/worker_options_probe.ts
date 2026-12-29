// Smallest program for the WRK-01 finding: a task reports the runtime flags of its child process.

import {
  defineTask,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type TaskDefinition,
  type TaskImplementation,
} from "../../../../perennial/src/index.ts";

import * as helpersN from "../helpers_n.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export interface ProbeIn {
  readonly label: string;
}

export interface Facts {
  readonly noWarnings: boolean;
  readonly noDeprecation: boolean;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly optionsProbe: TaskDefinition<ProbeIn, Facts, never>;
  readonly body: TaskImplementation;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const optionsProbe = defineTask({
    name: "wrk01_options_probe",
    input: h.object({ label: h.string() }),
    output: h.object({ noWarnings: h.bool(), noDeprecation: h.bool() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const body = implement(optionsProbe, async (_attempt, _value) => {
    const flags = helpersN.INTERPRETER_OPTION_FLAGS;

    return ok({
      noWarnings: process.execArgv.includes(flags[0]),
      noDeprecation: process.execArgv.includes(flags[1]),
    });
  });

  cached = {
    definitions: scenarioDefinitions({ tasks: [body] }),
    optionsProbe,
    body,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: 2, sharedSeats: 4 };
}

export function workerName(): string {
  return "wrk01-options-probe";
}
