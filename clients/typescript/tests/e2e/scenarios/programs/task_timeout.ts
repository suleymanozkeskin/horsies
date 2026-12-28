// The program of the task timeout test: an isolated task whose child process takes long to exit when it is killed.

import {
  Duration,
  Retry,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import { RETENTION, factsOf, scenarioDefinitions, type WorkerProfileOptions } from "./common.ts";

export const HELD_BYTES = 1024 ** 3;
/** The memory that `holdMemory` writes. The system frees it page by page when it kills the process, so the process takes
 * tens of milliseconds to exit. An end that Perennial writes before the exit is then visible. */

const HOLD_TIMEOUT = Duration.seconds(3);
const HOLD_MS = 60_000;
/** Far above the timeout, so only the timeout ends the body. */

export interface HoldIn {
  readonly key: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly holdMemory: TaskDefinition<HoldIn, number, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const holdMemory = defineTask({
    name: "tt_hold_memory",
    input: h.object({ key: h.string() }),
    output: h.int(),
    execution: "ISOLATED",
    timeout: HOLD_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const holdMemoryBody = implement(holdMemory, async (attempt: Attempt, value: HoldIn) => {
    const held = Buffer.alloc(HELD_BYTES, 1);

    await ledger.recordStart("hold_memory", value.key, factsOf(attempt));
    await new Promise<void>((resolve) => setTimeout(resolve, HOLD_MS));

    return ok(held.length);
  });

  cached = { definitions: scenarioDefinitions({ tasks: [holdMemoryBody], workflows: [] }), holdMemory };

  return cached;
}

export function workerProfile(): WorkerProfileOptions {
  return { isolated: 1, sharedSeats: 1 };
}

export function workerName(): string {
  return "task-timeout";
}
