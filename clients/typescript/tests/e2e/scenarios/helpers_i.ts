// Shared reads and bounds of the fault scenarios of group i (FLT-01, FLT-02, FLT-03, FLT-05, FLT-06, FLT-08, FLT-09).

import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";

import { Client } from "pg";

import * as H from "../../../horsies/src/index.ts";

import * as harness from "./harness.ts";
import * as helpersH from "./helpers_h.ts";
import * as invariants from "./invariants.ts";
import { BEAT_INTERVAL_SECONDS, LIVENESS_MARGIN_SECONDS, SELF_STOP_AFTER_SECONDS } from "./programs/common.ts";

export const STEP_BOUND_MS = harness.STEP_BOUND.microseconds / 1000;

export const CHILD_KILL_WAIT_SECONDS = 5;
/** The bound that a worker waits for killed child processes to exit: `CHILD_KILL_WAIT_MICROS` of the core. */

export const DEATH_SPAN_OF_PROFILE_MS =
  (SELF_STOP_AFTER_SECONDS + BEAT_INTERVAL_SECONDS + CHILD_KILL_WAIT_SECONDS + LIVENESS_MARGIN_SECONDS) * 1000;
export const DEATH_SPAN_OF_PROFILE = H.Duration.milliseconds(DEATH_SPAN_OF_PROFILE_MS);
/** The silent span after which a peer declares a worker of the scenario profile dead (core liveness `death_span`):
 * self_stop_after + beat_interval + child_kill_wait + liveness_margin = 10 s. The 4 s self-stop time leaves out the
 * beat interval and the child kill wait. */

export const DEATH_WATCH_BOUND_MS = DEATH_SPAN_OF_PROFILE_MS + 3 * BEAT_INTERVAL_SECONDS * 1000;
export const DEATH_WATCH_BOUND = H.Duration.milliseconds(DEATH_WATCH_BOUND_MS);
/** From the SIGKILL of a worker to the end of its attempts: the death span and three beat intervals. */

export const RECOVERED_WORK_BOUND_MS = DEATH_WATCH_BOUND_MS + STEP_BOUND_MS;
export const RECOVERED_WORK_BOUND = H.Duration.milliseconds(RECOVERED_WORK_BOUND_MS);
/** From a worker kill to the end of a run whose lost work the recovery ended: the death watch bound and one step. */

export function isLostWithWorker(outcome: unknown): boolean {
  const value = outcome as { readonly kind?: string; readonly reason?: { readonly kind?: string; readonly code?: string } };

  return (
    value.kind === "NOT_COMPLETED"
    && value.reason?.kind === "SYSTEM_FAILURE"
    && value.reason.code === "ATTEMPT_LOST_WITH_WORKER"
  );
}

export async function nodeRead<I, O, E>(
  app: H.Horsies,
  run: invariants.AnyGraphRunRef,
  nodeId: string,
  definition: H.TaskDefinition<I, O, E>,
): Promise<H.StepState<O, E>> {
  const found = await app.step(run, nodeId, definition);

  assert.equal(found.kind, "FOUND", `node ${nodeId} of ${run.id.toText()}: ${JSON.stringify(found)}`);

  if (found.kind !== "FOUND") {
    throw new Error(`node ${nodeId} of ${run.id.toText()}: ${JSON.stringify(found)}`);
  }

  return found.value;
}

export function attemptInterval(attempt: H.AttemptFacts): [Date, Date] {
  assert.equal(attempt.kind, "ENDED", JSON.stringify(attempt));

  if (attempt.kind !== "ENDED") {
    throw new Error(`attempt is not ended: ${JSON.stringify(attempt)}`);
  }

  assert.ok(attempt.beganAt !== undefined, `attempt ${String(attempt.number)} never began`);

  if (attempt.beganAt === undefined) {
    throw new Error(`attempt ${String(attempt.number)} never began`);
  }

  return [attempt.beganAt, attempt.end.endedAt];
}

export async function checkLostOnce(
  app: H.Horsies,
  run: invariants.AnyTaskRunRef,
  options: { readonly worker: H.WorkerId; readonly subject: string },
): Promise<void> {
  const facts = await invariants.attempts(app, run);

  assert.equal(facts.length, 1, `${options.subject}: ${String(facts.length)} attempts, expected 1: ${JSON.stringify(facts)}`);
  const attempt = helpersH.must(facts[0], `${options.subject}: no attempt`);

  assert.equal(attempt.kind, "ENDED", `${options.subject}: ${JSON.stringify(attempt)}`);

  if (attempt.kind !== "ENDED") {
    throw new Error(`${options.subject}: ${JSON.stringify(attempt)}`);
  }

  const end = attempt.end;

  assert.equal(end.kind, "ATTEMPT_ENDED_BY_HORSIES", `${options.subject}: ${JSON.stringify(attempt)}`);

  if (end.kind !== "ATTEMPT_ENDED_BY_HORSIES") {
    throw new Error(`${options.subject}: ${JSON.stringify(attempt)}`);
  }

  assert.equal(end.code, "ATTEMPT_LOST_WITH_WORKER", `${options.subject}: ${JSON.stringify(attempt)}`);
  assert.equal(end.endedBy, "RECOVERY", `${options.subject}: ${JSON.stringify(attempt)}`);
  assert.ok(
    helpersH.sameId(attempt.worker, options.worker),
    `${options.subject}: lost on ${attempt.worker.toText()}, the killed worker is ${options.worker.toText()}`,
  );
}

export async function checkQueue(
  app: H.Horsies,
  run: invariants.AnyTaskRunRef,
  queueName: string,
  options: { readonly subject: string },
): Promise<void> {
  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", `${options.subject}: ${JSON.stringify(state)}`);

  if (state.kind !== "FOUND") {
    throw new Error(`${options.subject}: ${JSON.stringify(state)}`);
  }

  assert.equal(state.value.queue.kind, "ON_QUEUE", `${options.subject}: queue ${JSON.stringify(state.value.queue)}`);
  assert.equal(
    state.value.queue.kind === "ON_QUEUE" ? state.value.queue.name : undefined,
    queueName,
    `${options.subject}: queue ${JSON.stringify(state.value.queue)}`,
  );
}

export function maxOverlap(intervals: readonly (readonly [Date, Date])[]): number {
  const points: [number, number][] = [];

  for (const [begin, end] of intervals) {
    points.push([begin.getTime(), 1]);
    points.push([end.getTime(), -1]);
  }

  points.sort((left, right) => (left[0] === right[0] ? left[1] - right[1] : left[0] - right[0]));
  let held = 0;
  let most = 0;

  for (const [, change] of points) {
    held += change;
    most = Math.max(most, held);
  }

  return most;
}

export async function waitWorkerState(
  app: H.Horsies,
  pid: number,
  state: H.WorkerStateCode,
  options: { readonly what: string },
): Promise<void> {
  await harness.waitUntil(
    async () => {
      const health = await app.ops.health();

      if (health.kind !== "FOUND") {
        return undefined;
      }

      for (const facts of harness.liveWorkerFacts(health.value)) {
        if (facts.pid === pid && facts.state === state) {
          return true;
        }
      }

      return undefined;
    },
    { bound: harness.STEP_BOUND, what: options.what },
  );
}

export async function waitForBeatAfter(app: H.Horsies, pid: number, moment: Date): Promise<void> {
  await harness.waitUntil(
    async () => {
      const health = await app.ops.health();

      if (health.kind !== "FOUND") {
        return undefined;
      }

      for (const facts of harness.liveWorkerFacts(health.value)) {
        if (facts.pid === pid && facts.lastBeatAt.getTime() > moment.getTime()) {
          return true;
        }
      }

      return undefined;
    },
    { bound: harness.STEP_BOUND, what: `a beat of worker ${String(pid)} after the outage` },
  );
}

export const OUTAGE_TERMINATE_BOUND_MS = 10_000;
/** How long the harness ends backends of the refused database until none is left. */

function quotedIdentifier(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

function sleepMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

export class DatabaseOutage {
  readonly controlUrl: string;
  readonly subjectName: string;

  constructor(controlUrl: string, subjectName: string) {
    this.controlUrl = controlUrl;
    this.subjectName = subjectName;
  }

  /** Refuse new connections and end every backend of the subject database. */
  async begin(): Promise<void> {
    const client = new Client({ connectionString: this.controlUrl });

    await client.connect();

    try {
      await client.query(`ALTER DATABASE ${quotedIdentifier(this.subjectName)} ALLOW_CONNECTIONS false`);
      const deadline = performance.now() + OUTAGE_TERMINATE_BOUND_MS;

      for (;;) {
        await client.query(
          "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
          [this.subjectName],
        );
        const remaining = await client.query(
          "SELECT count(*)::int AS count FROM pg_stat_activity WHERE datname = $1",
          [this.subjectName],
        );
        const count = Number((remaining.rows[0] as { readonly count?: unknown } | undefined)?.count ?? -1);

        assert.ok(count >= 0, `outage: no backend count for ${this.subjectName}`);

        if (count === 0) {
          return;
        }

        if (performance.now() >= deadline) {
          assert.fail(`outage: ${String(count)} backends of ${this.subjectName} are still connected`);
        }

        await sleepMs(50);
      }
    } finally {
      await client.end();
    }
  }

  /** Accept connections again. */
  async end(): Promise<void> {
    const client = new Client({ connectionString: this.controlUrl });

    await client.connect();

    try {
      await client.query(`ALTER DATABASE ${quotedIdentifier(this.subjectName)} ALLOW_CONNECTIONS true`);
    } finally {
      await client.end();
    }
  }
}

export function databaseNameOf(url: string): string {
  return new URL(url).pathname.replace(/^\/+/u, "");
}
