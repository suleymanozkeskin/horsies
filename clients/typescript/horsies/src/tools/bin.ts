#!/usr/bin/env node
// Horsies CLI entry point (`horsies check <module>`, `horsies worker <module>`,
// plus automatic child-process bootstrap when spawned by the native worker host).

import path from "node:path";
import { pathToFileURL } from "node:url";
import { CLIENT_DEFAULTS } from "../_catalog/defaults.ts";
import { endProcess, LIMITS_OF_CHECK, LIMITS_WITHOUT_STOP, limitsOfWorker, moduleListensToStopSignals } from "../engine/process_end.ts";
import type { EndLimits } from "../engine/process_end.ts";
import { Duration, MICROS_PER_MILLISECOND } from "../engine/units.ts";
import { processToolDeps, runTool } from "./run.ts";
import type { serveChildProcess } from "../engine/child_host.ts";
import type { CheckExits, RenderedCheckReport, ReportDefault, ReportProblem } from "./check-exit.ts";
import type { DefinitionDefaults } from "../api/types.ts";
import type { Definitions, FeedEvent, Horsies, LogFormat, ValueCodec } from "../engine/types.ts";

type ChildPartsOfApp = Pick<Parameters<typeof serveChildProcess>[0], "noticeHandlers" | "valueCodec" | "childProcessStart" | "logs">;

const NO_CHILD_PARTS: ChildPartsOfApp = { noticeHandlers: undefined, valueCodec: undefined, childProcessStart: undefined, logs: undefined };

/**
 * What a child process takes from the app that its module exports: the notice handlers that the module registered
 * (the child delivers the notices to them), the value codec, the child start hook of the worker config, and the log format.
 */
function childPartsOfApp(app: Horsies): ChildPartsOfApp {
  // SAFETY: `Horsies.create` defines these four members, not enumerable, on every app it returns.
  const hidden = app as unknown as {
    readonly _noticeHandlers: ReadonlyMap<string, (event: FeedEvent) => void>;
    readonly _valueCodec: ValueCodec | undefined;
    readonly _childProcessStart: (() => Promise<void>) | undefined;
    readonly _logs: LogFormat | undefined;
  };

  return {
    noticeHandlers: hidden._noticeHandlers,
    valueCodec: hidden._valueCodec,
    childProcessStart: hidden._childProcessStart,
    logs: hidden._logs,
  };
}

/** How a command ended: its exit status, and how long its process may stay for what the module of the user left open. */
interface CommandEnd {
  readonly exitStatus: number;
  readonly limits: EndLimits;
}

/** The end of the worker command after the worker of `app` stopped. `cleanupMayRun`: a signal stopped it, and the module
 * listens to the signals that stop a worker. */
function endOfStoppedWorker(app: Horsies, cleanupMayRun: boolean): CommandEnd {
  // SAFETY: `Horsies.create` defines this member, not enumerable, on every app it returns. It is absent when the
  // configuration names no limit.
  const { _shutdownWaitLimit: named } = app as Horsies & { readonly _shutdownWaitLimit?: Duration | undefined };
  const limit = named ?? Duration.seconds(CLIENT_DEFAULTS.worker.shutdownWaitLimitSeconds);

  return {
    exitStatus: 0,
    limits: limitsOfWorker(limit.microseconds / MICROS_PER_MILLISECOND, cleanupMayRun),
  };
}

function printUsage(): void {
  process.stderr.write(
    [
      "Usage:",
      "  horsies check <module-path> [--live]  Check definitions exported by <module-path>; --live also checks the database",
      "  horsies worker <module-path>  Run app.serve() on the Horsies app exported by <module-path>",
      "  horsies get-docs [--output DIR] [--ref main]  Fetch the docs of this release",
      "  horsies skills install --target DIR [--force]  Copy the agent skill folder to DIR/horsies/",
      "  horsies --version             Print the package version",
      "",
    ].join("\n"),
  );
}

async function importUserModule(specifier: string): Promise<Record<string, unknown>> {
  const resolved = path.resolve(specifier);
  const url = pathToFileURL(resolved).href;

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  return (await import(url)) as Record<string, unknown>;
}

function findExportWithName<T>(
  mod: Record<string, unknown>,
  names: readonly string[],
): { readonly name: string; readonly value: T } | undefined {
  for (const name of names) {
    if (mod[name] !== undefined) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      return { name, value: mod[name] as T };
    }
  }

  return undefined;
}

function findExport<T>(mod: Record<string, unknown>, names: readonly string[]): T | undefined {
  return findExportWithName<T>(mod, names)?.value;
}

/** The exit status of a `horsies worker` refused for its configuration (`CONFIG_INVALID`). */
const CONFIG_INVALID_EXIT_STATUS = 1;

/** The exit status of a command line called wrong (`EX_USAGE` of sysexits.h), used before loading the addon. */
const USAGE_INVALID_EXIT_STATUS = 64;

function toReportProblems(
  problems: readonly { readonly severity: "PROBLEM" | "FINDING"; readonly code: string; readonly subject: { readonly text: string }; readonly detail: string }[],
): ReportProblem[] {
  return problems.map((p) => ({
    code: p.code,
    severity: p.severity,
    subject: p.subject.text,
    detail: p.detail,
  }));
}

function toReportDefaults(defaults: readonly DefinitionDefaults[]): ReportDefault[] {
  const out: ReportDefault[] = [];

  for (const definition of defaults) {
    for (const used of definition.used) {
      out.push({
        subject: definition.subject.text,
        option: used.option,
        value: used.value,
      });
    }
  }

  return out;
}

function writeReport(report: RenderedCheckReport): number {
  for (const line of report.lines) {
    const text = `${line.text}\n`;

    if (line.stream === "STDOUT") {
      process.stdout.write(text);
    } else {
      process.stderr.write(text);
    }
  }

  return report.exitCode;
}

/** The exit status of `horsies worker` when importing the module of the app raised (`MODULE_IMPORT_FAILED`). */
const MODULE_IMPORT_FAILED_EXIT_STATUS = 6;

/** The exit status of a child that cannot serve, when its failure was reported before. */
const CHILD_NOT_SERVED_EXIT_STATUS = 1;

/** The exit statuses of `WorkerExitCode`, by its names. */
const WORKER_CONFIG_MISSING_EXIT_STATUS = 2;
const DEPLOYMENT_PROBLEM_EXIT_STATUS = 3;
const DATABASE_UNREACHABLE_EXIT_STATUS = 4;

type CommandArguments =
  | { readonly kind: "PARSED"; readonly modulePath: string | undefined; readonly flags: readonly string[] }
  | { readonly kind: "UNKNOWN_FLAG"; readonly flag: string };

/** Splits the arguments after the command into the module path and the flags; a flag outside `knownFlags` is refused. Pure. */
function parseCommandArguments(rest: readonly string[], knownFlags: readonly string[]): CommandArguments {
  const flags: string[] = [];
  let modulePath: string | undefined;

  for (const argument of rest) {
    if (!argument.startsWith("-")) {
      modulePath ??= argument;

      continue;
    }

    if (!knownFlags.includes(argument)) {
      return { kind: "UNKNOWN_FLAG", flag: argument };
    }

    flags.push(argument);
  }

  return { kind: "PARSED", modulePath, flags };
}

/** The exit status of `horsies worker` for the refusal of `serve`, by `WorkerExitCode`. Pure. */
function workerExitStatusOf(refusal: { readonly kind: string; readonly code: string }): number {
  switch (refusal.kind) {
    case "TRANSIENT_ERROR":
      return DATABASE_UNREACHABLE_EXIT_STATUS;
    case "DEPLOY_ERROR":
      return DEPLOYMENT_PROBLEM_EXIT_STATUS;
    case "INVALID_CALL":
      return refusal.code === "WORKER_CONFIG_MISSING" ? WORKER_CONFIG_MISSING_EXIT_STATUS : CONFIG_INVALID_EXIT_STATUS;
    default:
      return CONFIG_INVALID_EXIT_STATUS;
  }
}

/** Runs `ops.checkLive` on the `app` export of the module and writes its core-rendered answer (carrying static findings). */
async function runLiveCheck(
  mod: Record<string, unknown>,
  modulePath: string,
  exits: CheckExits,
  staticFindings: readonly ReportProblem[],
  renderLive: typeof import("./check-exit.ts").renderLiveCheckReport,
): Promise<number> {
  const app = findExport<Horsies>(mod, ["app", "default"]);

  if (app === undefined || typeof app.ops?.checkLive !== "function") {
    process.stderr.write(`horsies check --live: no Horsies 'app' export found in ${modulePath}\n`);

    return exits.usageInvalid;
  }

  try {
    const outcome = await app.ops.checkLive();

    switch (outcome.kind) {
      case "LIVE_CHECK_PASSED":
        return writeReport(renderLive("PASSED", outcome.installation, staticFindings, []));
      case "LIVE_CHECK_FOUND_PROBLEMS":
        return writeReport(
          renderLive("FOUND_PROBLEMS", outcome.installation, staticFindings, toReportProblems(outcome.problems)),
        );
      case "NOT_CHECKED":
        return writeReport(
          renderLive(
            outcome.reason.kind === "TRANSIENT_ERROR" ? "TRANSIENT_FAULT" : "DEPLOY_REFUSAL",
            null,
            staticFindings,
            [],
            outcome.reason.code,
            outcome.reason.detail,
          ),
        );
      default:
        return outcome satisfies never;
    }
  } finally {
    await app.close();
  }
}

/**
 * A panic in a background thread of the core (a defect of horsies) aborts the process of `horsies worker`, after one line on
 * stderr, so that its supervisor starts it again. The first core call fixes the rule of the process, so the command sets it
 * before it imports the module of the user. A program that used the core before the command (a preload) keeps its rule.
 */
async function abortProcessAtCorePanic(): Promise<void> {
  const { getAddon, unwrapSync } = await import("../engine/bridge.ts");
  const answer = getAddon().setPanicRule("ABORT_PROCESS");

  if (answer.kind === "thrown" && answer.thrown.code === "PANIC_RULE_FIXED") {
    return;
  }

  unwrapSync("setPanicRule", () => answer);
}

/** Runs the command of the arguments. Gives its exit status; the worker command gives its whole end after a stop. */
async function run(): Promise<number | CommandEnd> {
  const args = process.argv.slice(2);
  const command = args[0];

  // The tool commands, help, and no-command load no native addon: this branch runs before any addon module is imported.
  if (command === "get-docs" || command === "skills" || command === "-V" || command === "--version") {
    return runTool(args, processToolDeps());
  }

  if (command === undefined) {
    printUsage();

    return USAGE_INVALID_EXIT_STATUS;
  }

  if (command === "--help" || command === "-h") {
    if (args.length > 1) {
      printUsage();

      return USAGE_INVALID_EXIT_STATUS;
    }

    printUsage();

    return 0;
  }

  if ((command === "worker" || command === "check") && args.slice(1).some((a) => a === "--help" || a === "-h")) {
    printUsage();

    return 0;
  }

  const { checkChildMode, serveChildProcess } = await import("../engine/child_host.ts");
  const { loadCheckExits, renderLiveCheckReport, renderStaticCheckReport } = await import("./check-exit.ts");
  const exits = loadCheckExits();
  const childMode = checkChildMode();

  if (childMode.mode === "CHILD") {
    // The launcher took the marker out of `process.argv`: its arguments are the ones of the worker command, `worker <module>`.
    const modulePath = process.argv.slice(2).filter((a) => !a.startsWith("-"))[1];

    if (modulePath === undefined || childMode.socketFd === undefined || childMode.workerPid === undefined) {
      process.stderr.write("horsies child process: missing module path, socket fd, or worker pid\n");

      return 2;
    }

    const { reportRefusedAtBoot, reportThrownAtBoot } = await import("../engine/child_boot_failure.ts");
    const child = { socketFd: childMode.socketFd, workerPid: childMode.workerPid };
    let mod: Record<string, unknown>;

    try {
      mod = await importUserModule(modulePath);
    } catch (error) {
      return reportThrownAtBoot(child, error instanceof Error ? error : String(error)) ?? CHILD_NOT_SERVED_EXIT_STATUS;
    }

    const definitions = findExport<Definitions>(mod, ["definitions", "default"]);
    const appEntry = findExportWithName<Horsies>(mod, ["app", "default"]);
    const app = appEntry?.value;
    const childParts = app === undefined ? NO_CHILD_PARTS : childPartsOfApp(app);

    if (definitions === undefined) {
      return reportRefusedAtBoot(child, "MissingExport", `no 'definitions' export found in ${modulePath}`) ?? CHILD_NOT_SERVED_EXIT_STATUS;
    }

    if (appEntry === undefined) {
      return reportRefusedAtBoot(child, "MissingExport", `no 'app' export found in ${modulePath}`) ?? CHILD_NOT_SERVED_EXIT_STATUS;
    }

    try {
      return await serveChildProcess({
        ...child,
        definitions,
        ...childParts,
        seatTarget: { kind: "MODULE_APP", modulePath: path.resolve(modulePath), appName: appEntry.name },
      });
    } catch (error) {
      const exitStatus = reportThrownAtBoot(child, error instanceof Error ? error : String(error));

      // Once the child host runs, there is nothing to report at boot: the error is a defect of the running child.
      if (exitStatus === undefined) {
        throw error;
      }

      return exitStatus;
    }
  }

  const parsed = parseCommandArguments(args.slice(1), command === "check" ? ["--live"] : []);

  if (parsed.kind === "UNKNOWN_FLAG") {
    process.stderr.write(`horsies ${command ?? ""}: unknown option ${parsed.flag}\n`);
    printUsage();

    return exits.usageInvalid;
  }

  const modulePath = parsed.modulePath;
  const live = parsed.flags.includes("--live");

  if (modulePath === undefined) {
    printUsage();

    return exits.usageInvalid;
  }

  if (command === "worker") {
    await abortProcessAtCorePanic();
  }

  let mod: Record<string, unknown>;

  try {
    mod = await importUserModule(modulePath);
  } catch (error) {
    // The Python command writes the text of the exception (`APP_IMPORT_RAISED: <message>`), without a traceback.
    process.stderr.write(`APP_IMPORT_RAISED: ${error instanceof Error ? error.message : String(error)}\n`);

    return command === "worker" ? MODULE_IMPORT_FAILED_EXIT_STATUS : exits.appImportRaised;
  }

  if (command === "check") {
    const { check } = await import("../engine/app.ts");
    const definitions = findExport<Definitions>(mod, ["definitions", "default"]);

    if (definitions === undefined) {
      process.stderr.write(`horsies check: no 'definitions' export found in ${modulePath}\n`);

      return exits.appImportRaised;
    }

    const result = check(definitions);

    switch (result.kind) {
      case "ERR":
        return writeReport(renderStaticCheckReport(false, 0, 0, toReportProblems(result.error.problems), []));
      case "OK": {
        const staticFindings = toReportProblems(result.value.findings);

        if (live) {
          return await runLiveCheck(mod, modulePath, exits, staticFindings, renderLiveCheckReport);
        }

        return writeReport(
          renderStaticCheckReport(
            true,
            result.value.definitions,
            result.value.buildersRun,
            staticFindings,
            toReportDefaults(result.value.defaults),
          ),
        );
      }

      default:
        return result satisfies never;
    }
  }

  if (command === "worker") {
    const app = findExport<Horsies>(mod, ["app", "default"]);

    if (app === undefined || typeof app.serve !== "function") {
      process.stderr.write(`horsies worker: no Horsies 'app' export found in ${modulePath}\n`);

      return 2;
    }

    const listenedBefore = moduleListensToStopSignals();
    const result = await app.serve();

    switch (result.kind) {
      case "ERR":
        process.stderr.write(`horsies worker refused [${result.error.code}]: ${result.error.detail}\n`);

        return workerExitStatusOf(result.error);
      case "OK":
        return endOfStoppedWorker(app, result.value.cause === "STOP_SIGNAL" && (listenedBefore || moduleListensToStopSignals()));
      default:
        return result satisfies never;
    }
  }

  printUsage();

  return exits.usageInvalid;
}

/** The limits of this process when `run` gives an exit status only. A child has the arguments of the worker command. */
const LIMITS_OF_COMMAND = process.argv[2] === "check" ? LIMITS_OF_CHECK : LIMITS_WITHOUT_STOP;

run()
  .then((ended) => {
    if (typeof ended === "number") {
      endProcess(ended, LIMITS_OF_COMMAND);
    } else {
      endProcess(ended.exitStatus, ended.limits);
    }
  })
  .catch((error: unknown) => {
    process.stderr.write(`${error instanceof Error ? error.stack ?? error.message : String(error)}\n`);
    endProcess(1, LIMITS_OF_COMMAND);
  });
