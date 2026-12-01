// The `worker` command: run a worker of a profile of the app until `SIGTERM` or `SIGINT`.
//
//   <entry> worker --profile NAME [--log-level LEVEL] [--metrics-listen HOST:PORT]
//
// - `--profile`: no default; the core refuses a start with no profile and names the profiles of the app.
// - `--log-level`: the lowest level of the core records of this process and of its children; default `INFO`.
// - `--metrics-listen`: serve `/metrics`, `/livez` and `/readyz` on `HOST:PORT`; the core's rule checks the value.
//
// Exit codes (`workerExitCode`): 0 after an operator stop and the drain; 82 ("superseded, do not restart") after an
// advance of the release line superseded the worker and it drained, and for a start that the line refused because the
// database moved past this build's line (`RELEASE_LINE_NEWER`, `RELEASE_LINE_SUPERSEDED`); 1 for each other error,
// `RELEASE_LINE_NOT_YET_ADVANCED` included; 2 for arguments that do not parse. `cli.run` ends the process with the
// code after its bounded wait for the core log records. The core ends the process itself with 77, 79 or 82 when the
// worker fails closed (82: the database moved past the line of the running worker before it stopped).

import type { MetricsEndpoint, ProfileRequest, WorkerLogLevel } from "../_catalog/worker_manifest.ts";
import type { AppContext } from "../app/context.ts";
import type { ListenAddressCheck, WorkerBootCauseName } from "../native/worker/addon.ts";
import { parseListenAddress } from "../native/worker/worker.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { unreachable } from "../native/call/never.ts";
import {
  processWorkerRunDeps,
  runWorkerOf,
  type WorkerRunError,
  workerRunErrorText,
  type WorkerStart,
  type WorkerStopped,
} from "../worker/run.ts";
import { processSignals, stopOnSignals } from "./signals.ts";
import {
  type CommandOutput,
  EXIT_FAILED,
  EXIT_PASSED,
  EXIT_SUPERSEDED,
  EXIT_USAGE,
  parseFlags,
  parseLogLevel,
  processOutput,
  textFlag,
  usageError,
  type UsageError,
  usageErrorLines,
  type WorkerExitCode,
} from "./usage.ts";

/** The usage line of `worker`. */
export const WORKER_USAGE = "<entry> worker --profile NAME [--log-level LEVEL] [--metrics-listen HOST:PORT]";

/** The default `--log-level` of `worker`. */
export const WORKER_DEFAULT_LOG_LEVEL: WorkerLogLevel = "INFO";

/** The flags of `worker`. */
export const WORKER_FLAGS = {
  profile: { type: "string" },
  "log-level": { type: "string" },
  "metrics-listen": { type: "string" },
} as const;

/** The endpoint of a start with no `--metrics-listen`. */
const NO_METRICS_ENDPOINT: MetricsEndpoint = { kind: "NO_METRICS_ENDPOINT" };

/** What `worker` calls that has effects. */
export interface WorkerCommandDeps {
  readonly output: CommandOutput;
  parseListenAddress(text: string): ListenAddressCheck;
  runWorker(start: WorkerStart): Promise<Result<WorkerStopped, WorkerRunError>>;
}

/** The dependencies of `worker` for the app of `context` in this process. */
export function processWorkerCommandDeps(context: AppContext): WorkerCommandDeps {
  const output = processOutput();

  return {
    output,
    parseListenAddress,
    runWorker: async (start) =>
      runWorkerOf(
        context,
        start,
        processWorkerRunDeps(context, (requestStop) =>
          stopOnSignals(processSignals(), "worker", requestStop, (line) => output.writeError(line)),
        ),
      ),
  };
}

/** Run `worker` with the arguments after the command name. Resolves with the exit code. */
export async function runWorkerCommand(args: readonly string[], deps: WorkerCommandDeps): Promise<WorkerExitCode> {
  const start = parseWorkerStart(args, deps.parseListenAddress);

  if (!start.ok) {
    for (const line of usageErrorLines("worker", WORKER_USAGE, start.error)) {
      deps.output.writeError(line);
    }

    return EXIT_USAGE;
  }

  const ended = await deps.runWorker(start.value);

  if (ended.ok) {
    return EXIT_PASSED;
  }

  deps.output.writeError(workerRunErrorText(ended.error));

  return workerExitCode(ended.error);
}

/** The exit code of a worker run error: 82 for a superseded run and a boot cause of a newer line, else 1. Pure. */
export function workerExitCode(error: WorkerRunError): WorkerExitCode {
  switch (error.kind) {
    case "superseded":
      return EXIT_SUPERSEDED;
    case "bootFailed":
      return bootCauseExitCode(error.cause);
    case "checkRefused":
    case "childCommandRefused":
    case "manifestBound":
    case "profileRefused":
    case "connectionSettingsRefused":
    case "sharedThreadUnavailable":
    case "coreRefused":
    case "failed":
      return EXIT_FAILED;
    default:
      return unreachable(error);
  }
}

/**
 * The exit code of a start that the core refused with `cause`: 82 when the database is at a line above this build's
 * (`RELEASE_LINE_NEWER`) or an advance away from this build's line runs (`RELEASE_LINE_SUPERSEDED`), so a supervisor
 * does not restart this build; 1 for every other cause.
 * `RELEASE_LINE_NOT_YET_ADVANCED` is 1: the same build starts after the advance settles. Pure.
 */
export function bootCauseExitCode(cause: WorkerBootCauseName): WorkerExitCode {
  switch (cause) {
    case "RELEASE_LINE_NEWER":
    case "RELEASE_LINE_SUPERSEDED":
      return EXIT_SUPERSEDED;
    case "RELEASE_LINE_NOT_YET_ADVANCED":
    case "SCHEMA_REFUSED":
    case "CLIENT_FAMILY_REFUSED":
    case "STATEMENT_POOLED_URL":
    case "SESSION_NOT_CAPABLE":
    case "START_TIMED_OUT":
    case "DATABASE_UNAVAILABLE":
    case "DATABASE_REFUSED":
    case "BOOT_ATTEMPTS_EXHAUSTED":
    case "CHILD_HOOK_FAILED":
    case "PRELOAD_REFUSED":
    case "BASELINE_OVER_LIMIT":
    case "PLACEMENT_REFUSED":
    case "SPAWNER_START_FAILED":
    case "CONFIG_REFUSED":
    case "LISTENER_REFUSED":
      return EXIT_FAILED;
    default:
      return unreachable(cause);
  }
}

/** The start of `worker` from its arguments, or the usage error of the first flag that does not parse. Pure. */
export function parseWorkerStart(
  args: readonly string[],
  checkAddress: (text: string) => ListenAddressCheck,
): Result<WorkerStart, UsageError> {
  const flags = parseFlags(args, WORKER_FLAGS);

  if (!flags.ok) {
    return flags;
  }

  const profileName = textFlag(flags.value, "profile");
  const levelText = textFlag(flags.value, "log-level");
  const logLevel = levelText === undefined ? ok(WORKER_DEFAULT_LOG_LEVEL) : parseLogLevel(levelText);

  if (!logLevel.ok) {
    return logLevel;
  }

  const listenText = textFlag(flags.value, "metrics-listen");
  const metricsEndpoint = listenText === undefined ? ok(NO_METRICS_ENDPOINT) : metricsEndpointOf(checkAddress(listenText));

  if (!metricsEndpoint.ok) {
    return metricsEndpoint;
  }

  const profile: ProfileRequest = profileName === undefined ? { kind: "NOT_GIVEN" } : { kind: "NAMED", name: profileName };

  return ok({ profile, logLevel: logLevel.value, metricsEndpoint: metricsEndpoint.value });
}

/** The endpoint of a checked `--metrics-listen` value, or its usage error with the core's text. Pure. */
function metricsEndpointOf(checked: ListenAddressCheck): Result<MetricsEndpoint, UsageError> {
  switch (checked.kind) {
    case "address":
      return ok({ kind: "LISTEN_ADDRESS", host: checked.host, port: checked.port });
    case "refused":
      return err(usageError(`--metrics-listen: ${checked.cause}`));
    default:
      return unreachable(checked);
  }
}
