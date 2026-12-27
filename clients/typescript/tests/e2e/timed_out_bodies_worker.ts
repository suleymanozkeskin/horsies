// The worker process of the live tests of bodies that go on after a stop of their attempt: one shared async child
// process, and one isolated child process, where the worker runs the retry of a stuck attempt.

import { Duration, Perennial } from "../../perennial/src/index.ts";
import { DEFINITIONS } from "../support/timed_out_bodies.ts";

const created = Perennial.create(DEFINITIONS, {
  database: { url: process.env["PERENNIAL_CLI_DB_URL"] ?? "" },
  worker: {
    name: "timed-out-bodies",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(20) },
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
