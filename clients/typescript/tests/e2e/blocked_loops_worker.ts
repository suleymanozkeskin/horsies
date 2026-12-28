// The worker process of the live tests of a wake-up that blocks its event loop: one shared async child process, where the
// wake-up and its neighbour run beside each other, and one isolated child process, where the wake-up runs again.

import { Duration, Perennial } from "../../perennial/src/index.ts";
import { DEFINITIONS } from "../support/blocked_loops.ts";

const created = Perennial.create(DEFINITIONS, {
  database: { url: process.env["PERENNIAL_CLI_DB_URL"] ?? "" },
  worker: {
    name: "blocked-loops",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5), databaseStepConnections: 1 },
    isolated: { count: 1 },
    workflows: { wakeUpCrashLimit: 3 },
  },
});

if (created.kind !== "OK") {
  process.stderr.write(`create failed: ${JSON.stringify(created.error.problems)}\n`);
  process.exit(2);
}

const stopped = await created.value.serve();

process.exit(stopped.kind === "OK" ? 0 : 3);
