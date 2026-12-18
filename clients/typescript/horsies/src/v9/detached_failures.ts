// A failure that no code awaits (an unhandled rejection, an error thrown from a timer) while attempts run in a worker
// child process. The failure is logged with the runs that were running; it does not end the process: the run of the
// attempt ends as its body returned. Node ends a process for such a failure unless a handler is installed; Bun does not.

/** The ids of the task runs whose bodies are running in this process. */
const runningTaskRuns = new Set<string>();

/** Runs `body` with `taskRunId` listed as running in this process, whatever way `body` ends. */
export async function whileRunning<T>(taskRunId: string, body: () => Promise<T>): Promise<T> {
  runningTaskRuns.add(taskRunId);

  try {
    return await body();
  } finally {
    runningTaskRuns.delete(taskRunId);
  }
}

/** What a detached part of a body rejects or throws: any JavaScript value. */
type ThrownValue = Error | string | number | boolean | bigint | symbol | object | null | undefined;

function describeFailure(kind: "unhandled rejection" | "uncaught error", reason: ThrownValue): string {
  const text = reason instanceof Error ? (reason.stack ?? reason.message) : String(reason);
  const runs = runningTaskRuns.size === 0 ? "no body is running" : `running runs: ${[...runningTaskRuns].join(", ")}`;

  return `horsies child: ${kind} of a detached body part (${runs}): ${text}\n`;
}

/**
 * Installs the two handlers of this process. Call once, in a worker child process; the process keeps running after a
 * detached failure. Starts no work; the effect is on the process-wide handlers.
 */
export function installDetachedFailureHandlers(): void {
  process.on("unhandledRejection", (reason: ThrownValue) => {
    process.stderr.write(describeFailure("unhandled rejection", reason));
  });
  process.on("uncaughtException", (error: Error) => {
    process.stderr.write(describeFailure("uncaught error", error));
  });
}
