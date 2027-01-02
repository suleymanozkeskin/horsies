// A worker that loses its claim of a task in an outage, and gets the time to claim the same task again.

import assert from "node:assert/strict";

import * as H from "../../../perennial/src/index.ts";

import { attemptClaim, findAttemptClaim, type AttemptClaim } from "./claim_writes.ts";
import * as helpers from "./helpers.ts";
import * as helpersI from "./helpers_i.ts";
import * as harness from "./harness.ts";
import type { WorkerOutage } from "./worker_outage.ts";

/** The longest time between two claims of a worker (`CLAIM_POLL_INTERVAL` of core/worker/src/worker/config.rs). */
const CLAIM_POLL_INTERVAL_MS = 5_000;

/** Cut `worker`, which claimed `run` ahead of its busy seats, from the database until its claim lease ended and another
 * worker gave the task back. Then let it reach the database again. Gives the lost claim.
 *
 * The worker may claim the task again at once, or only when a seat is free. So this waits until the worker claimed it
 * again or two claim polls passed, whichever comes first, and it does not tell which one it was.
 *
 * The scenario needs a peer that recovers claims and has no seat for `run`. */
export async function loseClaimInOutage(
  app: H.Perennial,
  url: string,
  outage: WorkerOutage,
  worker: H.WorkerId,
  run: H.TaskRunRef<any, any, any>,
): Promise<AttemptClaim> {
  const lost = await attemptClaim(url, run);

  assert.equal(lost.state, "CLAIMED", JSON.stringify(lost));
  outage.begin();
  const status = await helpers.taskStatusWithin(app, run, "WAITING", { bound: harness.STEP_BOUND });

  assert.ok(status.kind === "OPEN" && status.code === "WAITING", `the claim did not end: ${JSON.stringify(status)}`);
  const lastBeat = (await helpersI.workerFacts(app, worker)).lastBeatAt;

  outage.end();
  assert.equal(await helpersI.stateAtNextBeat(app, worker, lastBeat), "LIVE");
  const pollsEnd = harness.monotonicMs() + 2 * CLAIM_POLL_INTERVAL_MS;

  while (await findAttemptClaim(url, run) === undefined && harness.monotonicMs() < pollsEnd) {
    await harness.sleepMs(harness.POLL_MS);
  }

  return lost;
}
