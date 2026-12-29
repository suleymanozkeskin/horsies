// A worker process of the live tests of how a body ends. The variable `PERENNIAL_BODY_END_PLAN` holds the plan of its stage as
// JSON.

import { Duration, Perennial } from "../../perennial/src/index.ts";
import type { Worker, WorkflowPolicy } from "../../perennial/src/index.ts";
import { definitionsOf, SEATS_PER_PROCESS, WAKE_UP_TIME_LIMIT_MS, type Stage, type StagePlan } from "../support/body_end_cases.ts";

const plan = JSON.parse(process.env["PERENNIAL_BODY_END_PLAN"] ?? "") as StagePlan;
const SEATS = { seatsPerProcess: SEATS_PER_PROCESS[plan.stage], maxDrainTime: Duration.seconds(20) } as const;

/** What a stage needs of its worker. */
type Profile = Pick<Worker, "sharedAsync" | "sharedThread" | "isolated" | "shutdownWaitLimit"> & Required<Pick<WorkflowPolicy, "wakeUpTimeLimit" | "wakeUpTimeSlice" | "linger">>;

/** With no linger, each suspend of a durable body ends its wake-up. */
const NO_LINGER = Duration.seconds(0);

/** The workers. With one seat for each child process, a body that is stuck, or that ends its process, takes no other case
 * with it. The retry of a body that was stuck needs an isolated process. */
const PROFILES: Readonly<Record<Stage, Profile>> = {
  SEATS_THAT_RUNS_WAIT_FOR: {
    sharedAsync: { count: 8, ...SEATS, databaseStepConnections: 1 },
    sharedThread: { count: 2, ...SEATS },
    isolated: { count: 3 },
    wakeUpTimeLimit: Duration.milliseconds(WAKE_UP_TIME_LIMIT_MS),
    wakeUpTimeSlice: Duration.seconds(5),
    linger: NO_LINGER,
  },
  ONE_PROCESS_WITH_TWO_SEATS: {
    sharedAsync: { count: 1, ...SEATS },
    sharedThread: { count: 1, ...SEATS },
    isolated: { count: 1 },
    wakeUpTimeLimit: Duration.seconds(30),
    wakeUpTimeSlice: Duration.seconds(20),
    linger: NO_LINGER,
  },
  // A wake-up lingers only while its time slice has time left, also after a body that went on for a time.
  WAKE_UPS_THAT_LINGER: {
    sharedAsync: { count: 4, ...SEATS },
    wakeUpTimeLimit: Duration.seconds(30),
    wakeUpTimeSlice: Duration.seconds(20),
    linger: Duration.seconds(2),
  },
  // A durable body makes its calls for as long as the second worker needs to start: no time slice ends its wake-up before.
  // The drain is longer than a body goes on for a time.
  A_SECOND_WORKER_TAKES_OVER: {
    sharedAsync: { count: 4, ...SEATS },
    sharedThread: { count: 1, ...SEATS },
    isolated: { count: 1 },
    shutdownWaitLimit: Duration.seconds(6),
    wakeUpTimeLimit: Duration.seconds(60),
    wakeUpTimeSlice: Duration.seconds(40),
    linger: NO_LINGER,
  },
};

const { wakeUpTimeLimit, wakeUpTimeSlice, linger, ...processes } = PROFILES[plan.stage];

const created = Perennial.create(definitionsOf(plan), {
  database: { url: process.env["PERENNIAL_CLI_DB_URL"] ?? "" },
  worker: {
    name: "body-ends",
    ...processes,
    workflows: { wakeUpCrashLimit: 3, wakeUpTimeLimit, wakeUpTimeSlice, linger },
  },
});

if (created.kind !== "OK") {
  process.stderr.write(`create failed: ${JSON.stringify(created.error.problems)}\n`);
  process.exit(2);
}

const stopped = await created.value.serve();

process.exit(stopped.kind === "OK" ? 0 : 3);
