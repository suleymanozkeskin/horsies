// Worker child-process entry point: detects child mode from argv and serves
// task/workflow/notice host callbacks with a 100 ms event-loop heartbeat.

import path from "node:path";

import { endAtHostDefect, reportSeatSetupRefused } from "./child_boot_failure.ts";
import { CHILD_MODE_FLAG, childFlagIndex } from "./child_flag.ts";
import { readChildProcessState } from "./child_process_state.ts";
import { installDetachedFailureHandlers } from "./detached_failures.ts";
import { createHostCallbacks, taskImplementationsOf } from "./app.ts";
import { withChildStartHook } from "./child_start_hook.ts";
import { getAddon, takeTurnsForAnswers, unwrapAsyncAtOnce, unwrapSync, wrapBodyCallback } from "./bridge.ts";
import { applyLogFormat } from "./log_format.ts";
import { checkSeatSetup, createSeatRunner } from "./seat_pool.ts";
import { loopMarksOn, runtimeCulpritMethod } from "./loop_marks.ts";
import type { NativeCoreClient, NativeNoticeAnswer, NativeNoticeInvocation } from "./bridge.ts";
import { OPEN_WORK_LIMIT_MS } from "./process_end.ts";
import { PerennialDefect } from "./results.ts";
import type { TaskDefinitionInternal } from "./definitions.ts";
import type { SeatTarget } from "./seat_marker.ts";
import { serializeDefinitions } from "./serialize.ts";
import { runNoticeHandler } from "./subsurfaces.ts";
import type { Definitions, FeedEvent, LogFormat, ValueCodec } from "./types.ts";

const LOOP_TURNED_INTERVAL_MS = 100;

function extractWorkerPidFromArgv(argv: readonly string[], socketFd: number): number | undefined {
  const fdStr = String(socketFd);

  for (let i = 0; i < argv.length - 1; i += 1) {
    if (argv[i] === fdStr) {
      const next = argv[i + 1];

      if (next !== undefined && /^\d+$/u.test(next)) {
        const parsed = Number.parseInt(next, 10);

        if (Number.isSafeInteger(parsed) && parsed > 0) {
          return parsed;
        }
      }
    }
  }

  return undefined;
}

/** The child mode that the native bridge names. An unknown mode is a defect. */
export function parseChildMode(rawMode: string): "WORKER" | "CHILD" | "BAD_ARGUMENTS" {
  switch (rawMode) {
    case "WORKER":
      return "WORKER";
    case "CHILD":
      return "CHILD";
    case "BAD_ARGUMENTS":
      return "BAD_ARGUMENTS";
    default:
      throw new PerennialDefect(
        "childMode",
        `core fact unknown: the native child mode ${JSON.stringify(rawMode)} is not WORKER, CHILD or BAD_ARGUMENTS`,
      );
  }
}

/**
 * Inspect argv (defaults to `process.argv`) to check whether this process was
 * launched by a Perennial worker parent as a child host. Pure; starts nothing.
 */
export function checkChildMode(argv?: readonly string[]): {
  readonly mode: "WORKER" | "CHILD" | "BAD_ARGUMENTS";
  readonly socketFd?: number;
  readonly workerPid?: number;
  readonly error?: string;
  /** The exit code of a child that cannot use its arguments. The core gives it. */
  readonly badArgumentsExitCode: number;
} {
  const recorded = argv === undefined ? readChildProcessState() : undefined;
  const args = recorded !== undefined ? [process.argv[0] ?? "perennial", CHILD_MODE_FLAG, String(recorded.socketFd), String(recorded.workerPid)] : argv !== undefined ? [...argv] : [...process.argv];
  const flagIndex = childFlagIndex(args);
  // The core reads the flag as the first argument after the program name; the entry point and module come before it.
  const coreArgs = flagIndex === undefined ? args : [args[0] ?? "perennial", ...args.slice(flagIndex)];
  const raw = unwrapSync("childMode", () => getAddon().childMode(coreArgs));
  const mode = parseChildMode(raw.mode);

  const socketFd = raw.socketFd !== null && raw.socketFd !== undefined ? raw.socketFd : undefined;

  const workerPid =
    raw.workerPid !== null && raw.workerPid !== undefined
      ? raw.workerPid
      : socketFd !== undefined
        ? extractWorkerPidFromArgv(args, socketFd)
        : undefined;

  const error = raw.error !== null && raw.error !== undefined ? raw.error : undefined;

  return {
    mode,
    badArgumentsExitCode: raw.badArgumentsExitCode,
    ...(socketFd !== undefined ? { socketFd } : {}),
    ...(workerPid !== undefined ? { workerPid } : {}),
    ...(error !== undefined ? { error } : {}),
  };
}

/** Whether `definitions` has a task that runs on a thread seat (`SHARED_THREAD`). */
export function declaresThreadTasks(definitions: Definitions): boolean {
  for (const impl of taskImplementationsOf(definitions).values()) {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown>;

    if (def._execution._mode === "SHARED_THREAD") {
      return true;
    }
  }

  return false;
}

/** The load target of a child process that serves a user program entry: the script that this process runs. */
function programScriptSeatTarget(): SeatTarget {
  const script = process.argv[1];

  if (script === undefined) {
    throw new PerennialDefect("serveChildProcess", "the child process has no script argument to load in a seat worker");
  }

  return { kind: "PROGRAM_SCRIPT", scriptPath: path.resolve(script) };
}

/**
 * Serve this process as a worker child host on `socketFd` for `workerPid`,
 * ticking `loopTurned` every 100 ms until `serveChild` resolves with the child exit code.
 */
export async function serveChildProcess(options: {
  readonly socketFd: number;
  readonly workerPid: number;
  /** The client of the app: a child whose app is not the app of its worker takes no work. */
  readonly client: NativeCoreClient;
  readonly definitions: Definitions;
  readonly valueCodec: ValueCodec | undefined;
  readonly noticeHandlers: ReadonlyMap<string, (event: FeedEvent) => void> | undefined;
  /** The `worker.childProcessStart.run` of the worker config: the child runs it once, before it serves a task. */
  readonly childProcessStart: (() => Promise<void>) | undefined;
  /** What a seat worker thread loads again: the CLI module and app name, or the user program script. */
  readonly seatTarget?: SeatTarget | undefined;
  readonly flushBoundMs?: number | undefined;
  /** The `telemetry.logs` of the app: the format of the stderr lines of the log of this process. Absent: text. */
  readonly logs: LogFormat | undefined;
}): Promise<number> {
  const addon = getAddon();

  applyLogFormat(options.logs ?? "TEXT");

  const serialized = serializeDefinitions(options.definitions, {
    valueCodec: options.valueCodec,
  });

  // The manifest of the child names the start hook exactly as the manifest of the worker does: the core refuses a child
  // whose init frame and app disagree about it.
  const codeManifestJson =
    options.childProcessStart === undefined
      ? serialized.codeManifestJson
      : withChildStartHook(serialized.codeManifestJson);

  // The serve below makes the loop of this process before any body runs, so the run marks are on.
  const loopMarks = loopMarksOn(addon, runtimeCulpritMethod());

  // The seat target is read when the first thread seat starts: a child with no thread task needs no script argument.
  const seatTargetOf = (): SeatTarget => options.seatTarget ?? programScriptSeatTarget();

  // A child whose app declares thread tasks checks its seat setup once, before it is ready: a target that cannot be
  // named or an option text that cannot be read is the same for every run, so no run is taken to end the child later.
  if (declaresThreadTasks(options.definitions)) {
    const check = checkSeatSetup(seatTargetOf);

    if (check.kind === "REFUSED") {
      reportSeatSetupRefused({ socketFd: options.socketFd, workerPid: options.workerPid }, check.message);
      addon.endAtSeatSetupRefused(`the seat setup of this child is refused: ${check.message}`);
    }
  }

  const seats = createSeatRunner(seatTargetOf);

  const callbacks = createHostCallbacks(
    options.definitions,
    loopMarks,
    options.valueCodec,
    options.childProcessStart,
    seats,
  );

  const noticeHandlerNames: string[] =
    options.noticeHandlers !== undefined ? [...options.noticeHandlers.keys()] : [];

  const noticeHandlerCallback =
    noticeHandlerNames.length > 0 && options.noticeHandlers !== undefined
      ? wrapBodyCallback<NativeNoticeInvocation, NativeNoticeAnswer>((inv) => {
          const handler = options.noticeHandlers?.get(inv.handlerName);

          if (handler === undefined) {
            return {
              ok: false,
              message: `unknown notice handler ${JSON.stringify(inv.handlerName)}`,
            };
          }

          return runNoticeHandler(handler, inv.eventJson);
        })
      : null;

  installDetachedFailureHandlers();
  takeTurnsForAnswers();

  const timer = setInterval(() => {
    try {
      addon.loopTurned();
    } catch {
      // Never throw from the event-loop watchdog ticker.
    }
  }, LOOP_TURNED_INTERVAL_MS);

  try {
    return await unwrapAsyncAtOnce("serveChild", () =>
      addon.serveChild(
        options.socketFd,
        options.workerPid,
        options.client,
        codeManifestJson,
        callbacks,
        noticeHandlerNames,
        noticeHandlerCallback,
        options.flushBoundMs ?? OPEN_WORK_LIMIT_MS,
        null,
      ),
    );
  } catch (defect) {
    return endAtHostDefect(
      { socketFd: options.socketFd, workerPid: options.workerPid },
      defect instanceof Error ? defect : String(defect),
    );
  } finally {
    clearInterval(timer);
    seats.close();
  }
}
