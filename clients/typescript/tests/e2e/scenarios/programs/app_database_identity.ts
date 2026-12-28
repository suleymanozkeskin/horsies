// Scenario OBS-02: a worker from one app database URL, which a separate app database may name.

import {
  Definitions,
  Duration,
  Retry,
  defineTask,
  h,
  implement,
  ok,
  type AppDatabase,
  type Definitions as DefinitionsType,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import { BODY_TIMEOUT, RETENTION, type WorkerProfileOptions } from "./common.ts";

export const APP_DATABASE_NAME = "identity";
export const APP_DATABASE_URL_VARIABLE = "PERENNIAL_E2E_APP_DATABASE_URL";
export const POLL_EVERY = Duration.milliseconds(100);

export interface IdIn {
  readonly label: string;
}

export interface IdOut {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly ping: TaskDefinition<IdIn, IdOut, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const ping = defineTask({
    name: "obs02_identity_ping",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const pingBody = implement(ping, async (_attempt, value) => ok({ label: value.label }));

  cached = {
    definitions: Definitions({ tasks: [pingBody] }),
    ping,
  };

  return cached;
}

export function appDatabase(url: string): AppDatabase {
  return {
    name: APP_DATABASE_NAME,
    url,
    relayWake: { kind: "POLL", every: POLL_EVERY },
  };
}

export function profile(): WorkerProfileOptions {
  return { isolated: 1, sharedSeats: 2 };
}

export function workerName(): string {
  return "obs02-identity";
}
