// The worker app module of a generated live case: `perennial worker <this module>` serves the palette of PERENNIAL_GEN_MODE.

import { Duration, Perennial } from "../../../perennial/src/index.ts";

import { bodyTimeout } from "./live_hold.ts";
import { palette } from "./palette.ts";
import type { Mode } from "./case.ts";

export const ISOLATED_PROCESSES = 3;
export const SHARED_SEATS_PER_PROCESS = 4;

function modeOfEnvironment(): Mode {
  const raw = process.env["PERENNIAL_GEN_MODE"];

  if (raw === "isolated" || raw === "shared_async" || raw === "shared_thread" || raw === "mixed") {
    return raw;
  }

  throw new Error(`PERENNIAL_GEN_MODE must be a generated case mode, got ${JSON.stringify(raw)}`);
}

const mode = modeOfEnvironment();
const pal = palette(mode);
const databaseUrl = process.env["DATABASE_URL"] ?? process.env["PERENNIAL_CLI_DB_URL"] ?? "";
const wakeUpTimeLimit = Duration.microseconds(bodyTimeout().microseconds + 60_000_000);

const created = Perennial.create(pal.definitions as never, {
  database: { url: databaseUrl },
  worker: {
    name: `gen-${mode}`,
    isolated: { count: ISOLATED_PROCESSES },
    sharedAsync: {
      count: 1,
      seatsPerProcess: SHARED_SEATS_PER_PROCESS,
      maxDrainTime: Duration.seconds(5),
    },
    workflows: {
      wakeUpCrashLimit: 3,
      wakeUpTimeLimit,
    },
    claimLease: Duration.seconds(3),
    beatInterval: Duration.seconds(1),
    selfStopAfter: Duration.seconds(3),
    livenessMargin: Duration.seconds(1),
    shutdownWaitLimit: Duration.seconds(10),
  },
} as never);

if (created.kind !== "OK") {
  throw new Error(`generated worker app refused: ${JSON.stringify(created)}`);
}

export const definitions = pal.definitions;
export const app = created.value;
