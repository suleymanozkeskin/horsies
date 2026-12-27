// Shared reads and bounds of the fault scenarios of group i (FLT-01, FLT-02, FLT-03, FLT-05, FLT-06, FLT-08, FLT-09).

import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";

import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpersH from "./helpers_h.ts";
import * as invariants from "./invariants.ts";
import { BEAT_INTERVAL_SECONDS, DEATH_SPAN_MS, SETTLE_SPAN_MS } from "./programs/common.ts";

export { maxOverlap } from "./helpers_g.ts";

export const STEP_BOUND_MS = harness.durationMs(harness.STEP_BOUND);

/** The silent span after which a peer declares a worker of the scenario profile dead (core liveness `death_span`):
 * `DEATH_SPAN_MS` of the scenario profile in `programs/common.ts`. */
export const DEATH_SPAN_OF_PROFILE_MS = DEATH_SPAN_MS;
export const DEATH_SPAN_OF_PROFILE = H.Duration.milliseconds(DEATH_SPAN_OF_PROFILE_MS);

/** From the last beat of a worker to the end of its attempts at the earliest: the death span and the settle span. */
export const RECOVERY_SPAN_OF_PROFILE_MS = DEATH_SPAN_OF_PROFILE_MS + SETTLE_SPAN_MS;

export const DEATH_WATCH_BOUND_MS = RECOVERY_SPAN_OF_PROFILE_MS + 4 * BEAT_INTERVAL_SECONDS * 1000;
export const DEATH_WATCH_BOUND = H.Duration.milliseconds(DEATH_WATCH_BOUND_MS);
/** From the SIGKILL of a worker to the end of its attempts: the death span, the settle span and four beat intervals. */

export const RECOVERED_WORK_BOUND_MS = DEATH_WATCH_BOUND_MS + STEP_BOUND_MS;
export const RECOVERED_WORK_BOUND = H.Duration.milliseconds(RECOVERED_WORK_BOUND_MS);
/** From a worker kill to the end of a run whose lost work the recovery ended: the death watch bound and one step. */

export function isLostWithWorker(outcome: unknown): boolean {
  const value = outcome as { readonly kind?: string; readonly reason?: { readonly kind?: string; readonly code?: string } };

  return (
    value.kind === "NOT_COMPLETED"
    && value.reason?.kind === "BUILT_IN_FAILURE"
    && value.reason.code === "ATTEMPT_LOST_WITH_WORKER"
  );
}

export async function nodeRead<I, O, E>(
  app: H.Perennial,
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

export function attemptInterval(attempt: H.AttemptFacts): [H.Instant, H.Instant] {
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
  app: H.Perennial,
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

  assert.equal(end.kind, "ATTEMPT_ENDED_BY_ENGINE", `${options.subject}: ${JSON.stringify(attempt)}`);

  if (end.kind !== "ATTEMPT_ENDED_BY_ENGINE") {
    throw new Error(`${options.subject}: ${JSON.stringify(attempt)}`);
  }

  assert.equal(end.code, "ATTEMPT_LOST_WITH_WORKER", `${options.subject}: ${JSON.stringify(attempt)}`);
  assert.equal(end.endedBy, "RECOVERY", `${options.subject}: ${JSON.stringify(attempt)}`);
  assert.ok(
    invariants.isSameId(attempt.worker, options.worker),
    `${options.subject}: lost on ${attempt.worker.toText()}, the killed worker is ${options.worker.toText()}`,
  );
}

export async function checkQueue(
  app: H.Perennial,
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

export async function waitWorkerState(
  app: H.Perennial,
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

/** What `ops.health()` reads of `worker`; a worker that it does not list fails. */
export async function workerFacts(app: H.Perennial, worker: H.WorkerId): Promise<H.WorkerFacts | H.WorkerWithoutSnapshot> {
  const health = await app.ops.health();

  if (health.kind !== "FOUND") {
    throw new Error(JSON.stringify(health));
  }

  const found = health.value.workers.filter((facts) => invariants.isSameId(facts.id, worker));

  assert.equal(found.length, 1, `ops.health lists ${worker.toText()} ${String(found.length)} times`);

  return helpersH.must(found[0], `ops.health does not list ${worker.toText()}`);
}

/** The state of `worker` once it beat after `lastBeat`, or once it is no longer LIVE. */
export async function stateAtNextBeat(app: H.Perennial, worker: H.WorkerId, lastBeat: H.Instant): Promise<H.WorkerStateCode> {
  return await harness.waitUntil(
    async () => {
      const facts = await workerFacts(app, worker);

      return facts.state !== "LIVE" || facts.lastBeatAt.toDate().getTime() > lastBeat.toDate().getTime() ? facts.state : undefined;
    },
    { bound: harness.STEP_BOUND, what: `a beat of worker ${worker.toText()} after ${lastBeat.toDate().toISOString()}` },
  );
}

export const OUTAGE_TERMINATE_BOUND_MS = 10_000;
/** How long the harness ends backends of the refused database until none is left. */

function quotedIdentifier(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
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

        await harness.sleepMs(50);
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
