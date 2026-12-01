// Tasks whose body ends its own child with `process.abort()` after it wrote a body marker (Rust
// `clients/rust/tests/worker/src/tasks/`, Python `clients/python/tests/e2e/tasks/`). The marker `<token>-body` gets one
// line per body start: `<pid> <start ms>`. A test counts the lines to learn how often a body started.
//
// - `e2e_crash_mid_body`: `ISOLATED`, the default retry policy (no retry on `WORKER_CRASHED`).
// - `e2e_crash_every_time`: `ISOLATED`, a bounded retry on `WORKER_CRASHED`; every attempt crashes.
// - `e2e_shared_crash`: `SHARED_ASYNC`; the abort ends the shared child and every run that lives in it.
// - `e2e_thread_crash`: `SHARED_THREAD`; a `SIGKILL` of the process from a seat isolate ends the whole thread child.
// - `e2e_pid_then_wait`: `ISOLATED`; writes its process id to `<token>-pid`, then waits on the event loop.

import { defineTask, h, type Horsies } from "#horsies";
import { appendLine, createOnce, markerErrorText, unixMillis } from "../markers.ts";
import { holdThread, PAST_THE_DEADLINE_MS, sleepFor } from "./waits.ts";

/** The intervals of the retry policy of `e2e_crash_every_time`, in seconds: one retry per interval. */
const CRASH_RETRY_INTERVALS_SECONDS = [1, 1, 1] as const;

/** The retries of `e2e_crash_every_time`: the task has at most `CRASH_MAX_RETRIES + 1` attempts. */
export const CRASH_MAX_RETRIES = CRASH_RETRY_INTERVALS_SECONDS.length;

/** How long `e2e_pid_then_wait` waits: far past every wait of the tests that use it. */
const PID_WAIT_MS = 600_000;

const CRASH_CODES = ["MARKER_FAILED"] as const;

/** The marker of the body starts of `token`. */
export function bodyMarkerName(token: string): string {
  return `${token}-body`;
}

/** Writes its body marker line, then ends its child with `process.abort()`. The default retry policy applies. */
export const crashMidBody = defineTask({
  name: "e2e_crash_mid_body",
  input: { token: h.string() },
  output: h.string(),
  errorCodes: CRASH_CODES,
});

/** As `e2e_crash_mid_body`, with `CRASH_MAX_RETRIES` retries 1 s apart on `WORKER_CRASHED`. */
export const crashEveryTime = defineTask({
  name: "e2e_crash_every_time",
  input: { token: h.string() },
  output: h.string(),
  errorCodes: CRASH_CODES,
  retryPolicy: { kind: "fixed", intervalsSeconds: CRASH_RETRY_INTERVALS_SECONDS, jitter: false, retryFor: ["WORKER_CRASHED"] },
});

/** Writes its body marker line, then ends its shared async child with `process.abort()`. */
export const sharedCrash = defineTask({
  name: "e2e_shared_crash",
  input: { token: h.string() },
  output: h.string(),
  errorCodes: CRASH_CODES,
  execution: "SHARED_ASYNC",
  timeoutMs: 30_000,
});

/** Writes its body marker line, then ends its thread child with a `SIGKILL` of the process from a seat isolate. */
export const threadCrash = defineTask({
  name: "e2e_thread_crash",
  input: { token: h.string() },
  output: h.string(),
  errorCodes: CRASH_CODES,
  execution: "SHARED_THREAD",
  timeoutMs: 30_000,
});

/** Writes its process id to the marker `<token>-pid`, then waits on the event loop for `PID_WAIT_MS`. */
export const pidThenWait = defineTask({
  name: "e2e_pid_then_wait",
  input: { token: h.string() },
  output: h.string(),
  errorCodes: CRASH_CODES,
});

/** Every contract of this module. */
export const CRASH_CONTRACTS = [crashMidBody, crashEveryTime, sharedCrash, threadCrash, pidThenWait] as const;

/** Write the body marker line of `token`, or the code of the marker failure. */
function writeBodyLine(token: string): { readonly kind: "written" } | { readonly kind: "failed"; readonly message: string } {
  const written = appendLine(bodyMarkerName(token), `${String(process.pid)} ${String(unixMillis())}`);

  return written.ok ? { kind: "written" } : { kind: "failed", message: markerErrorText(written.error) };
}

/** The implementations of this module on `app`. */
export function implementCrash(app: Horsies): void {
  app.implement(crashMidBody, ({ token }, { err }) => {
    const line = writeBodyLine(token);

    return line.kind === "failed" ? err({ code: "MARKER_FAILED", message: line.message }) : process.abort();
  });
  app.implement(crashEveryTime, ({ token }, { err }) => {
    const line = writeBodyLine(token);

    return line.kind === "failed" ? err({ code: "MARKER_FAILED", message: line.message }) : process.abort();
  });
  app.implement(sharedCrash, async ({ token }, { err }) => {
    const line = writeBodyLine(token);

    return line.kind === "failed" ? err({ code: "MARKER_FAILED", message: line.message }) : process.abort();
  });
  app.implement(threadCrash, ({ token }, { ok, err }) => {
    const line = writeBodyLine(token);

    if (line.kind === "failed") {
      return err({ code: "MARKER_FAILED", message: line.message });
    }

    // `process.abort()` is not supported in a worker thread; a `SIGKILL` of the process ends the child at once.
    process.kill(process.pid, "SIGKILL");
    holdThread(PAST_THE_DEADLINE_MS);

    return ok("never");
  });

  app.implement(pidThenWait, async ({ token }, { ok, err }) => {
    const created = createOnce(`${token}-pid`, String(process.pid));

    if (!created.ok) {
      return err({ code: "MARKER_FAILED", message: markerErrorText(created.error) });
    }

    await sleepFor(PID_WAIT_MS, "noSignal");

    return ok("ended");
  });
}
