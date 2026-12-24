// Scenario SCH-03: the schedule sets of two services on one database, and the scheduler that a schedule turns on.
//
// Every build has the same shape: the task `sch03_tick` and a worker with no `scheduler`. The builds differ only in their
// schedule set:
//
// - `billing`: the set `billing` with `sch03_invoices`.
// - `reports`: the set `reports` with `sch03_weekly`.
// - `no_set`: no set.
// - `billing_empty`: the set `billing` with no schedule.
// - `reports_takes_invoices`: the set `reports` with `sch03_weekly` and with `sch03_invoices`, a name of `billing`.

import {
  Definitions,
  Duration,
  Schedule,
  SchedulePattern,
  ScheduleSet,
  defineTask,
  h,
  implement,
  ok,
  type Worker,
} from "../../../../horsies/src/index.ts";

import { BODY_TIMEOUT, mixedWorker } from "./common.ts";

/** The interval of both schedules: the shortest one that a schedule takes. */
export const EVERY = Duration.seconds(1);

export const BILLING_SET = "billing";
export const REPORTS_SET = "reports";
export const INVOICES = "sch03_invoices";
export const WEEKLY = "sch03_weekly";

export const BUILDS = ["billing", "reports", "no_set", "billing_empty", "reports_takes_invoices"] as const;

export type ScheduleSetBuild = (typeof BUILDS)[number];

const tick = defineTask({
  name: "sch03_tick",
  input: h.object({ label: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: BODY_TIMEOUT,
});

const tickBody = implement(tick, async (_attempt, input) => ok(input.label));

function scheduleOf(name: string): Schedule {
  return Schedule({
    name,
    target: tick,
    input: { label: name },
    pattern: SchedulePattern.interval(EVERY),
    timezone: "UTC",
    catchUp: 1,
  });
}

function ofSet(name: string, schedules: readonly string[]): Definitions {
  return Definitions({
    tasks: [tickBody],
    schedules: ScheduleSet({ name, schedules: schedules.map((schedule) => scheduleOf(schedule)) }),
  });
}

export function definitionsOf(build: ScheduleSetBuild): Definitions {
  switch (build) {
    case "billing":
      return ofSet(BILLING_SET, [INVOICES]);
    case "reports":
      return ofSet(REPORTS_SET, [WEEKLY]);
    case "no_set":
      return Definitions({ tasks: [tickBody] });
    case "billing_empty":
      return ofSet(BILLING_SET, []);
    case "reports_takes_invoices":
      return ofSet(REPORTS_SET, [WEEKLY, INVOICES]);
  }
}

export function worker(): Worker {
  return mixedWorker("sch03-worker", { isolated: 1, sharedSeats: 2 });
}
