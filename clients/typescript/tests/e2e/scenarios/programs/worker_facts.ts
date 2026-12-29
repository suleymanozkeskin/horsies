// The facts and health checks of live workers: one module of tasks, and one worker per case.

import {
  Duration,
  Retry,
  defineTask,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type TaskDefinition,
  type TaskImplementation,
  type Worker,
} from "../../../../perennial/src/index.ts";

import { RETENTION, scenarioDefinitions } from "./common.ts";

export const WORKER_CASES = ["claimed", "split", "full", "without_quick", "drain"] as const;

export type WorkerCase = (typeof WORKER_CASES)[number];

/** The `maxDrainTime` of the drain worker: above the about 30 s between two worker snapshots, so a snapshot is written
 * while the child process drains. */
export const DRAIN_LIMIT = Duration.seconds(60);

interface Seconds {
  readonly seconds: number;
}

type SleepTask = TaskDefinition<Seconds, Seconds, never>;

function sleeper(
  name: string,
  execution: "ISOLATED" | "SHARED_ASYNC" | "SHARED_THREAD",
  timeout: Duration,
): { readonly task: SleepTask; readonly body: TaskImplementation } {
  const task = defineTask({
    name,
    input: h.object({ seconds: h.float() }),
    output: h.object({ seconds: h.float() }),
    execution,
    timeout,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const body = implement(task, async (_attempt, value) => {
    if (execution === "SHARED_THREAD") {
      // A thread seat: the sleep blocks the thread, so a run past its timeout stays on its seat.
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, value.seconds * 1000);
    } else {
      await new Promise((resolve) => setTimeout(resolve, value.seconds * 1000));
    }

    return ok({ seconds: value.seconds });
  });

  return { task, body };
}

const slow = sleeper("wf_slow", "ISOLATED", Duration.seconds(60));
const quick = sleeper("wf_isolated_quick", "ISOLATED", Duration.seconds(30));
const shared = sleeper("wf_shared_sleep", "SHARED_ASYNC", Duration.seconds(60));
const pastTimeout = sleeper("wf_thread_past_its_timeout", "SHARED_THREAD", Duration.seconds(1));
const neighbour = sleeper("wf_thread_neighbour", "SHARED_THREAD", Duration.seconds(300));

export const SLOW = slow.task;
export const QUICK = quick.task;
export const SHARED = shared.task;
export const PAST_TIMEOUT = pastTimeout.task;
export const NEIGHBOUR = neighbour.task;

export function definitionsOf(worker: WorkerCase): DefinitionsType {
  switch (worker) {
    case "claimed":
    case "split":
    case "full":
      return scenarioDefinitions({ tasks: [slow.body, quick.body, shared.body], workflows: [] });
    case "without_quick":
      // A build that has no body for `wf_isolated_quick`.
      return scenarioDefinitions({ tasks: [slow.body], workflows: [] });
    case "drain":
      return scenarioDefinitions({ tasks: [pastTimeout.body, neighbour.body], workflows: [] });
  }
}

export function workerOf(worker: WorkerCase): Worker {
  switch (worker) {
    case "claimed":
      // One child and one claim-ahead place: the first run takes the child, the second is claimed and waits for it.
      return { name: "wf-claimed", isolated: { count: 1 }, prefetchBuffer: 1 };
    case "split":
      return { name: "wf-split", isolated: { count: 1 }, sharedAsync: { count: 2, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) } };
    case "full":
    case "without_quick":
      return { name: `wf-${worker}`, isolated: { count: 1 } };
    case "drain":
      return { name: "wf-drain", sharedThread: { count: 1, seatsPerProcess: 2, maxDrainTime: DRAIN_LIMIT } };
  }
}
