// Shared helpers of the scenarios MOD-01 to MOD-06 (a file of its own: the other scenario groups do not meet in it).

import assert from "node:assert/strict";
import { readdirSync } from "node:fs";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import { processAlive } from "./helpers.ts";
import { MODES, type Mode } from "./programs/common.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";

export type OpenTaskState = Exclude<H.TaskRunStateCode, "ENDED">;
/** The states of a task run that has not ended (`RunFilter.taskRuns` takes them). */

export const MODE_PARAMS: readonly Mode[] = MODES;

export const DEATH_BOUND = H.Duration.seconds(60);
/** How long a child process death takes to show in the history of a run: the worker sees the death of its own child
 * at once (no death span is involved: only a worker kill needs the death span); 60 s covers the retry delay (1 s) and
 * a loaded machine. */

export const SNAPSHOT_BOUND = H.Duration.milliseconds((harness.WORKER_BOOT_BOUND.microseconds / 1000) * 2);
/** How long a worker may take to write its first snapshot (children listed): the worker writes it at its boot and then
 * about every 30 s; twice the boot bound covers a loaded machine. */

/** The starts of `body` for `key`, oldest first. */
export async function startsOf(url: string, body: string, key: string): Promise<ledger.BodyStart[]> {
  return (await ledger.bodyStarts(url, body)).filter((start) => start.key === key);
}

export async function waitProcessGone(pid: number, options: { readonly what: string }): Promise<void> {
  await harness.waitUntil(
    async () => (processAlive(pid) ? undefined : true),
    { bound: harness.STEP_BOUND, what: options.what },
  );
}

/** The pids of the helper processes that bodies left a marker file for, oldest name first. */
export function helperPids(folder: string): number[] {
  return readdirSync(folder)
    .map((name) => Number.parseInt(name, 10))
    .sort((left, right) => left - right);
}

/** The attempts of a task run, every one ended (a scenario reads them after the end of its workflow run). */
export async function attemptsOfRun(app: H.Perennial, run: invariants.AnyTaskRunRef): Promise<H.AttemptEnded[]> {
  const found = await invariants.attempts(app, run);
  const ended: H.AttemptEnded[] = [];

  for (const attempt of found) {
    assert.equal(attempt.kind, "ENDED", `${run.id.toText()}: an attempt is not ended: ${JSON.stringify(attempt)}`);

    if (attempt.kind !== "ENDED") {
      throw new Error(`${run.id.toText()}: an attempt is not ended: ${JSON.stringify(attempt)}`);
    }

    ended.push(attempt);
  }

  return ended;
}

/** Wait until the worker snapshot lists every pid in `pids` as a child process of the seat kind `mode`. */
export async function waitChildModes(
  app: H.Perennial,
  workerPid: number,
  pids: ReadonlySet<number>,
  mode: H.ExecutionKind,
  options: { readonly what: string },
): Promise<void> {
  await harness.waitUntil(
    async () => {
      const health = await app.ops.health();

      if (health.kind !== "FOUND") {
        return undefined;
      }

      for (const facts of health.value.workers) {
        if (facts.kind !== "WORKER_FACTS" || facts.pid !== workerPid || facts.childProcesses.length === 0) {
          continue;
        }

        const modes = new Map(facts.childProcesses.map((child) => [child.pid, child.execution]));

        return [...pids].every((pid) => modes.get(pid) === mode) ? true : undefined;
      }

      return undefined;
    },
    { bound: SNAPSHOT_BOUND, what: options.what },
  );
}

/** The seat kinds of the child processes that the snapshot of the worker `pid` lists, once it lists any. */
export async function childrenModes(app: H.Perennial, pid: number): Promise<ReadonlySet<H.ExecutionKind>> {
  return await harness.waitUntil(
    async () => {
      const health = await app.ops.health();

      assert.equal(health.kind, "FOUND", JSON.stringify(health));

      if (health.kind !== "FOUND") {
        throw new Error(JSON.stringify(health));
      }

      for (const facts of health.value.workers) {
        if (facts.kind === "WORKER_FACTS" && facts.pid === pid && facts.childProcesses.length > 0) {
          return new Set(facts.childProcesses.map((child) => child.execution));
        }
      }

      return undefined;
    },
    { bound: SNAPSHOT_BOUND, what: `the snapshot of worker ${String(pid)} with its child processes` },
  );
}

/** Stop the worker with a drain (SIGTERM); it must exit with code 0. */
export async function drainWorker(worker: harness.WorkerProcess): Promise<void> {
  const code = await worker.terminate();

  assert.equal(code, 0, `${worker.name} did not stop cleanly: ${worker.logTail()}`);
}

/** Drain the worker and wait until no worker is live: the next topology starts alone. Use `drainWorker` when a worker
 * that crashed earlier is still listed live (only a live worker's reaper declares it dead). */
export async function stopWorker(app: H.Perennial, worker: harness.WorkerProcess): Promise<void> {
  await drainWorker(worker);

  await harness.waitUntil(
    async () => {
      const health = await app.ops.health();

      assert.equal(health.kind, "FOUND", JSON.stringify(health));

      if (health.kind !== "FOUND") {
        throw new Error(JSON.stringify(health));
      }

      return health.value.workers.some((facts) => facts.state === "LIVE") ? undefined : true;
    },
    { bound: harness.WORKER_BOOT_BOUND, what: `${worker.name} no longer live` },
  );
}

/** The task names of the task runs that are in `state` now. */
export async function runStates(app: H.Perennial, state: OpenTaskState): Promise<string[]> {
  const names: string[] = [];
  let after: H.PageCursor | undefined;

  for (let page = 0; page < invariants.PAGE_BOUND; page += 1) {
    const found = await app.ops.listRuns(H.RunFilter.openTaskRuns({ states: [state] }), {
      pageSize: invariants.PAGE_SIZE,
      ...(after === undefined ? {} : { after }),
    });

    assert.equal(found.kind, "FOUND", JSON.stringify(found));

    if (found.kind !== "FOUND") {
      throw new Error(JSON.stringify(found));
    }

    names.push(...found.value.items.map((item) => item.name));
    after = found.value.nextPage;

    if (after === undefined) {
      return names.sort();
    }
  }

  assert.fail(`${state} task runs: more pages than the bound`);
}
