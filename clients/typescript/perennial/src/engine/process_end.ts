// The end of the process of a command: `perennial worker`, `perennial check`, and a child of the worker command.
//
// The module of the user runs in this process, so it may leave something open when the command ended: a cleanup that runs,
// a write that is under way, or a handle that nobody closes (a timer, a client that connected at import). From outside the
// three look the same. So the process stays for what is open, for a limited time, and a cleanup of the module has the
// longest time. Loads no addon.
//
// The process of a worker that stopped itself does not end here: the core ends it at once (`process_core/worker_end.rs` of
// the bridge, which has the rule for both ends of a worker process).

/** The signals that stop a worker. */
export const STOP_SIGNALS = ["SIGINT", "SIGTERM"] as const;

/** The longest time for what the module left open and no cleanup announced. In a child it is the time for a cleanup too: it
 * is the flush bound of `serveChild`, and the bridge ends a child that is still there one second after it. */
export const OPEN_WORK_LIMIT_MS = 5_000;

/** How long the process may stay for what the module left open. Each time counts from the end of the command. */
export interface EndLimits {
  /** For what no cleanup announced. */
  readonly openWorkMs: number;
  /** For a cleanup at `beforeExit`, which the runtime calls when nothing is open any more. */
  readonly cleanupMs: number;
}

/** The limits of a child, whose worker waits no longer for its end, and of a worker that was refused. */
export const LIMITS_WITHOUT_STOP: EndLimits = { openWorkMs: OPEN_WORK_LIMIT_MS, cleanupMs: OPEN_WORK_LIMIT_MS };

/** The longest time for what the module left open after `perennial check`, which runs no work of the module. Engine tuning: a
 * check with nothing open never waits for it, and a longer time only delays each check of a module that holds a handle. */
const CHECK_OPEN_WORK_LIMIT_MS = 500;

/** The limits of the `check` command. */
export const LIMITS_OF_CHECK: EndLimits = { openWorkMs: CHECK_OPEN_WORK_LIMIT_MS, cleanupMs: OPEN_WORK_LIMIT_MS };

/** The limits of a worker process. A cleanup of the module is a part of the stop, so it has the shutdown wait limit of the
 * worker. `cleanupMayRun`: the module got the stop signal, so what is open may be its cleanup. Pure. */
export function limitsOfWorker(shutdownWaitLimitMs: number, cleanupMayRun: boolean): EndLimits {
  return {
    openWorkMs: cleanupMayRun ? shutdownWaitLimitMs : Math.min(OPEN_WORK_LIMIT_MS, shutdownWaitLimitMs),
    cleanupMs: shutdownWaitLimitMs,
  };
}

/** The exit status of a command that got `SIGTERM` before `app.serve()`: the one that a shell shows for an end by that
 * signal. */
const STOPPED_BEFORE_SERVE_EXIT_STATUS = 143;

/** Ends the process, unless somebody else listens too: `app.serve()`, which drains, or the module of the user. */
function endWhenNobodyElseListens(): void {
  if (process.listenerCount("SIGTERM") === 1) {
    process.exit(STOPPED_BEFORE_SERVE_EXIT_STATUS);
  }
}

/** From now on `SIGTERM` ends the process at once while nobody else listens to it. The default action of the signal is no
 * substitute: the kernel drops a signal with no listener when the process is the first one of a container. */
export function endAtSigtermUntilServe(): void {
  process.on("SIGTERM", endWhenNobodyElseListens);
}

/** Whether the module listens to a signal that stops a worker. Ask before `app.serve()`, because the signal takes a
 * listener of `process.once` away, and after it, for a listener that came later. While it serves, its own listeners count. */
export function moduleListensToStopSignals(): boolean {
  return STOP_SIGNALS.some((signal) => process.listeners(signal).some((listener) => listener !== endWhenNobodyElseListens));
}

/** Waits until `stream` has given every byte written before to the system. */
function written(stream: NodeJS.WriteStream): Promise<void> {
  return new Promise((resolve) => {
    stream.write("", () => {
      resolve();
    });
  });
}

/** Ends the process with `exitStatus`.
 *
 * - With nothing open the process ends by itself, and its exit hooks write the last log lines.
 * - Else it exits at `limits.openWorkMs`, after its output is written. The timer itself holds nothing open.
 * - The runtime calls `beforeExit` when nothing is open. What is open after it is a cleanup of the module, so from then on
 *   the time is `limits.cleanupMs`. */
export function endProcess(exitStatus: number, limits: EndLimits): void {
  const endedAt = performance.now();

  process.exitCode = exitStatus;

  const exitAt = (limitMs: number): NodeJS.Timeout =>
    setTimeout(() => {
      void Promise.all([written(process.stdout), written(process.stderr)]).then(() => process.exit());
    }, Math.max(0, endedAt + limitMs - performance.now())).unref();

  const openWorkEnd = exitAt(limits.openWorkMs);

  process.once("beforeExit", () => {
    clearTimeout(openWorkEnd);
    exitAt(limits.cleanupMs);
  });
}
