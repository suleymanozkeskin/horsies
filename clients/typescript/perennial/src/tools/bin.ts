#!/usr/bin/env node
// Perennial CLI entry point (`perennial check <module>`, `perennial worker <module>`,
// plus automatic child-process bootstrap when spawned by the native worker host).

import path from "node:path";
import { pathToFileURL } from "node:url";
import { CLIENT_DEFAULTS } from "../_catalog/defaults.ts";
import { PerennialDefect } from "../defect.ts";
import { endProcess, LIMITS_OF_CHECK, LIMITS_WITHOUT_STOP, limitsOfWorker, moduleListensToStopSignals } from "../engine/process_end.ts";
import type { EndLimits } from "../engine/process_end.ts";
import type { NativeCheckProblem, NativeCoreClient } from "../engine/bridge.ts";
import type { ThrownValue } from "../engine/detached_failures.ts";
import { nativeProblemOf } from "../engine/native_problems.ts";
import { Duration, MICROS_PER_MILLISECOND } from "../engine/units.ts";
import { thrownText } from "../thrown-facts.ts";
import { importErrorText, stoppedWorkerLine } from "./command-texts.ts";
import { appExportOf, definitionsExportOf } from "./module-exports.ts";
import { processToolDeps, runTool } from "./run.ts";
import { WORKER_CONFIG_MISSING_EXIT_STATUS, WORKER_DEFECT_EXIT_STATUS, workerExitStatusOf } from "./worker-exit.ts";
import type { serveChildProcess } from "../engine/child_host.ts";
import type { CheckExits, RenderedCheckReport, ReportDefault } from "./check-exit.ts";
import type { DefinitionDefaults } from "../api/types.ts";
import type { AppExport } from "./module-exports.ts";
import type { FeedEvent, Perennial, LogFormat, ValueCodec } from "../engine/types.ts";

type ChildPartsOfApp = Pick<Parameters<typeof serveChildProcess>[0], "client" | "noticeHandlers" | "valueCodec" | "childProcessStart" | "logs">;

/**
 * What a child process takes from the app that its module exports: the notice handlers that the module registered
 * (the child delivers the notices to them), the value codec, the child start hook of the worker config, and the log format.
 */
function childPartsOfApp(app: Perennial): ChildPartsOfApp {
  // SAFETY: `Perennial.create` defines these five members, not enumerable, on every app it returns.
  const hidden = app as unknown as {
    readonly _client: NativeCoreClient;
    readonly _noticeHandlers: ReadonlyMap<string, (event: FeedEvent) => void>;
    readonly _valueCodec: ValueCodec | undefined;
    readonly _childProcessStart: (() => Promise<void>) | undefined;
    readonly _logs: LogFormat | undefined;
  };

  return {
    client: hidden._client,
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
function endOfStoppedWorker(app: Perennial, cleanupMayRun: boolean): CommandEnd {
  // SAFETY: `Perennial.create` defines this member, not enumerable, on every app it returns. It is absent when the
  // configuration names no limit.
  const { _shutdownWaitLimit: named } = app as Perennial & { readonly _shutdownWaitLimit?: Duration | undefined };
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
      "  perennial check <module-path> [--live]  Check the definitions of <module-path>; --live also checks the database",
      "  perennial worker <module-path>  Run app.serve() on the Perennial app exported by <module-path>",
      "  perennial get-docs [--output DIR] [--ref main]  Fetch the docs of this release",
      "  perennial skills install --target DIR [--force]  Copy the agent skill folder to DIR/perennial/",
      "  perennial --version             Print the package version",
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

/** The exit status of a command line called wrong (`EX_USAGE` of sysexits.h), used before loading the addon. */
const USAGE_INVALID_EXIT_STATUS = 64;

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

    switch (line.stream) {
      case "STDOUT":
        process.stdout.write(text);
        break;
      case "STDERR":
        process.stderr.write(text);
        break;
      default:
        throw new PerennialDefect("perennial check", `the core gave a line of the report the stream ${JSON.stringify(line.stream)}`);
    }
  }

  return report.exitCode;
}

/** The exit status of `perennial worker` when importing the module of the app raised (`MODULE_IMPORT_FAILED`). */
const MODULE_IMPORT_FAILED_EXIT_STATUS = 6;

/** The exit status of a check that an error ended (`CHECK_CRASHED`): `EX_SOFTWARE` of sysexits.h. It is a constant here, because
 * the addon that has the statuses of the core can be the part that failed. */
const CHECK_CRASHED_EXIT_STATUS = 70;

/** The exit status of a child that cannot serve, when its failure was reported before. */
const CHILD_NOT_SERVED_EXIT_STATUS = 1;

type CommandArguments =
  | { readonly kind: "PARSED"; readonly modulePath: string | undefined; readonly flags: readonly string[] }
  | { readonly kind: "UNKNOWN_FLAG"; readonly flag: string }
  | { readonly kind: "EXTRA_ARGUMENT"; readonly argument: string };

/** Splits the arguments after the command into the module path and the flags; a flag outside `knownFlags` and a second
 * module path are refused. Pure. */
function parseCommandArguments(rest: readonly string[], knownFlags: readonly string[]): CommandArguments {
  const flags: string[] = [];
  let modulePath: string | undefined;

  for (const argument of rest) {
    if (!argument.startsWith("-")) {
      if (modulePath !== undefined) {
        return { kind: "EXTRA_ARGUMENT", argument };
      }

      modulePath = argument;

      continue;
    }

    if (!knownFlags.includes(argument)) {
      return { kind: "UNKNOWN_FLAG", flag: argument };
    }

    flags.push(argument);
  }

  return { kind: "PARSED", modulePath, flags };
}

/** Runs `ops.checkLive` on the app of the module and writes its core-rendered answer (carrying static findings). */
async function runLiveCheck(
  served: AppExport | undefined,
  modulePath: string,
  exits: CheckExits,
  staticFindings: readonly NativeCheckProblem[],
  tools: Pick<typeof import("./check-exit.ts"), "oldestTransactionLineOf" | "renderLiveCheckReport">,
): Promise<number> {
  if (served === undefined) {
    process.stderr.write(`perennial check --live: no Perennial 'app' export found in ${modulePath}\n`);

    return exits.usageInvalid;
  }

  const { app } = served;

  try {
    const outcome = await app.ops.checkLive();
    const renderLive = tools.renderLiveCheckReport;
    const oldestTransactionLine = () => tools.oldestTransactionLineOf(childPartsOfApp(app).client);

    switch (outcome.kind) {
      case "LIVE_CHECK_PASSED":
        return writeReport(renderLive("PASSED", outcome.installation, await oldestTransactionLine(), staticFindings, []));
      case "LIVE_CHECK_REPORT":
        return writeReport(
          renderLive(
            "FOUND_PROBLEMS",
            outcome.installation,
            await oldestTransactionLine(),
            staticFindings,
            [...outcome.problems, ...outcome.findings].map((found) => nativeProblemOf(found)),
          ),
        );
      case "NOT_CHECKED":
        return writeReport(
          renderLive(
            outcome.reason.kind === "TRANSIENT_ERROR" ? "TRANSIENT_FAULT" : "DEPLOY_REFUSAL",
            null,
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
 * A panic in a background thread of the core (a defect of Perennial) aborts the process of `perennial worker`, after one line on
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

  if (command !== "worker" && command !== "check") {
    process.stderr.write(`perennial: unknown command ${command}\n`);
    printUsage();

    return USAGE_INVALID_EXIT_STATUS;
  }

  if (args.slice(1).some((a) => a === "--help" || a === "-h")) {
    printUsage();

    return 0;
  }

  const { checkChildMode, serveChildProcess } = await import("../engine/child_host.ts");
  const { loadCheckExits } = await import("./check-exit.ts");
  const exits = loadCheckExits();
  const childMode = checkChildMode();

  if (childMode.mode === "CHILD") {
    // The launcher took the marker out of `process.argv`: its arguments are the ones of the worker command, `worker <module>`.
    const modulePath = process.argv.slice(2).filter((a) => !a.startsWith("-"))[1];

    if (modulePath === undefined || childMode.socketFd === undefined || childMode.workerPid === undefined) {
      process.stderr.write("Perennial child process: missing module path, socket fd, or worker pid\n");

      return 2;
    }

    const { reportRefusedAtBoot, reportThrownAtBoot } = await import("../engine/child_boot_failure.ts");
    const child = { socketFd: childMode.socketFd, workerPid: childMode.workerPid };
    let served: AppExport | undefined;

    try {
      // The look at the export reads the definitions, and code of the user can throw there too.
      served = appExportOf(await importUserModule(modulePath));
    } catch (error) {
      return reportThrownAtBoot(child, error instanceof Error ? error : String(error)) ?? CHILD_NOT_SERVED_EXIT_STATUS;
    }

    if (served === undefined) {
      return reportRefusedAtBoot(child, "MissingExport", `no 'app' export found in ${modulePath}`) ?? CHILD_NOT_SERVED_EXIT_STATUS;
    }

    try {
      return await serveChildProcess({
        ...child,
        definitions: served.definitions,
        ...childPartsOfApp(served.app),
        seatTarget: { kind: "MODULE_APP", modulePath: path.resolve(modulePath), appName: served.name },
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

  if (parsed.kind !== "PARSED") {
    const refused = parsed.kind === "UNKNOWN_FLAG" ? `unknown option ${parsed.flag}` : `unexpected argument ${parsed.argument}`;

    process.stderr.write(`perennial ${command}: ${refused}\n`);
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
    // SAFETY: a module can throw any value.
    process.stderr.write(importErrorText(error as ThrownValue, import.meta.url));

    return command === "worker" ? MODULE_IMPORT_FAILED_EXIT_STATUS : exits.appImportRaised;
  }

  return command === "check" ? runCheck(mod, modulePath, live, exits) : runWorker(mod, modulePath);
}

/** Runs the check of the app or the definitions of the module and writes its report. Gives its exit status. */
async function runCheck(mod: Record<string, unknown>, modulePath: string, live: boolean, exits: CheckExits): Promise<number> {
  const { configFindingsOf, lostWorkerLineOf, oldestTransactionLineOf, renderLiveCheckReport, renderStaticCheckReport } = await import("./check-exit.ts");
  const served = appExportOf(mod);
  const { check } = await import("../engine/app.ts");
  const exported = definitionsExportOf(mod);
  const definitions = served?.definitions ?? exported?.definitions;

  if (definitions === undefined) {
    process.stderr.write(`perennial check: no 'definitions' export found in ${modulePath}\n`);

    return exits.appImportRaised;
  }

  if (exported !== undefined && exported.definitions !== definitions) {
    process.stderr.write(
      `perennial check: the export '${exported.name}' of ${modulePath} is not the value that its app was created with. `
        + "A worker serves the definitions of the app, and this check reads those.\n",
    );
  }

  const result = check(definitions);

  switch (result.kind) {
    case "ERR":
      return writeReport(renderStaticCheckReport(false, 0, 0, result.error.problems.map((problem) => nativeProblemOf(problem)), [], null));
    case "OK": {
      const client = served === undefined ? undefined : childPartsOfApp(served.app).client;

      const staticFindings = [
        ...result.value.findings.map((finding) => nativeProblemOf(finding)),
        ...(client === undefined ? [] : configFindingsOf(client)),
      ];

      if (live) {
        return await runLiveCheck(served, modulePath, exits, staticFindings, { oldestTransactionLineOf, renderLiveCheckReport });
      }

      return writeReport(
        renderStaticCheckReport(
          true,
          result.value.definitions,
          result.value.buildersRun,
          staticFindings,
          toReportDefaults(result.value.defaults),
          client === undefined ? null : lostWorkerLineOf(client),
        ),
      );
    }

    default:
      return result satisfies never;
  }
}

/** Serves the app of the module to the end of its worker. Gives its exit status, or its whole end after a stop. */
async function runWorker(mod: Record<string, unknown>, modulePath: string): Promise<number | CommandEnd> {
  const served = appExportOf(mod);

  if (served === undefined) {
    process.stderr.write(`perennial worker: no Perennial 'app' export found in ${modulePath}\n`);

    return WORKER_CONFIG_MISSING_EXIT_STATUS;
  }

  const { app } = served;
  const listenedBefore = moduleListensToStopSignals();
  const result = await app.serve();

  switch (result.kind) {
    case "ERR":
      process.stderr.write(`perennial worker refused [${result.error.code}]: ${result.error.detail}\n`);

      return workerExitStatusOf(result.error);
    case "OK":
      process.stdout.write(stoppedWorkerLine(result.value));

      return endOfStoppedWorker(app, result.value.cause === "STOP_SIGNAL" && (listenedBefore || moduleListensToStopSignals()));
    default:
      return result satisfies never;
  }
}

/** The limits of this process when `run` gives an exit status only. A child has the arguments of the worker command. */
const LIMITS_OF_COMMAND = process.argv[2] === "check" ? LIMITS_OF_CHECK : LIMITS_WITHOUT_STOP;

/** The exit status of a command that an error ended before it came to its own end. */
interface Crash {
  /** The word before the error on the last line of stderr. */
  readonly name: string;
  readonly exitStatus: number;
}

/** The crash of the command of this process. The status of a check and of a worker is no other status of the command: 1 is
 * a check that lists findings only, and a worker that was refused for its settings. */
function crashOfCommand(command: string | undefined): Crash {
  switch (command) {
    case "check":
      return { name: "CHECK_CRASHED", exitStatus: CHECK_CRASHED_EXIT_STATUS };
    case "worker":
      return { name: "WORKER_DEFECT", exitStatus: WORKER_DEFECT_EXIT_STATUS };
    case undefined:
    default:
      return { name: "perennial", exitStatus: 1 };
  }
}

run()
  .then((ended) => {
    if (typeof ended === "number") {
      endProcess(ended, LIMITS_OF_COMMAND);
    } else {
      endProcess(ended.exitStatus, ended.limits);
    }
  })
  .catch((cause: unknown) => {
    const crash = crashOfCommand(process.argv[2]);

    process.stderr.write(`${cause instanceof Error ? cause.stack ?? cause.message : String(cause)}\n${crash.name}: ${thrownText(cause)}\n`);
    endProcess(crash.exitStatus, LIMITS_OF_COMMAND);
  });
