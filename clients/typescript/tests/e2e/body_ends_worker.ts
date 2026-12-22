// The worker process of the live tests of how a body ends. The variable `HORSIES_BODY_END_CASES` holds the cases as JSON.
//
// Each child process has one seat. So a body that is stuck, or that ends its process, takes no other case with it. The
// linger is off: each suspend of a durable body ends its wake-up.

import { Duration, Horsies } from "../../horsies/src/index.ts";
import { definitionsOf, WAKE_UP_TIME_LIMIT_MS, type BodyEndCase } from "../support/body_end_cases.ts";

const cases = JSON.parse(process.env["HORSIES_BODY_END_CASES"] ?? "[]") as readonly BodyEndCase[];

const created = Horsies.create(definitionsOf(cases), {
  database: { url: process.env["HORSIES_CLI_DB_URL"] ?? "" },
  worker: {
    name: "body-ends",
    sharedAsync: { count: 8, seatsPerProcess: 1, maxDrainTime: Duration.seconds(20), databaseStepConnections: 1 },
    sharedThread: { count: 2, seatsPerProcess: 1, maxDrainTime: Duration.seconds(20) },
    isolated: { count: 3 },
    workflows: {
      wakeUpCrashLimit: 3,
      wakeUpTimeLimit: Duration.milliseconds(WAKE_UP_TIME_LIMIT_MS),
      wakeUpTimeSlice: Duration.seconds(5),
      linger: Duration.seconds(0),
    },
  },
});

if (created.kind !== "OK") {
  process.stderr.write(`create failed: ${JSON.stringify(created.error.problems)}\n`);
  process.exit(2);
}

const stopped = await created.value.serve();

process.exit(stopped.kind === "OK" ? 0 : 3);
