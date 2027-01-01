#!/usr/bin/env node
// Perennial CLI entry point (`perennial check <module>`, `perennial worker <module>`,
// plus automatic child-process bootstrap when spawned by the native worker host).

import "./early_stop.ts";

import { existsSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { CLIENT_DEFAULTS } from "../_catalog/defaults.ts";
import { PerennialDefect } from "../defect.ts";
import { endProcess, LIMITS_OF_CHECK, LIMITS_WITHOUT_STOP, limitsOfWorker, moduleListensToStopSignals } from "../engine/process_end.ts";
import type { EndLimits } from "../engine/process_end.ts";
import type { NativeCheckProblem, NativeCoreClient } from "../engine/bridge.ts";
import type { RefusedAtBoot } from "../engine/child_boot_failure.ts";
import type { ThrownValue } from "../engine/detached_failures.ts";
import { nativeProblemOf } from "../engine/native_problems.ts";
import { Duration, MICROS_PER_MILLISECOND } from "../engine/units.ts";
import { thrownText } from "../thrown-facts.ts";
import { importErrorText, noCreateResultText, stoppedWorkerLine } from "./command-texts.ts";
import { definitionsExportOf, loadedModuleOf, moduleLocatorOf } from "./module-exports.ts";
import { processToolDeps, runTool } from "./run.ts";
import { CONFIG_INVALID_EXIT_STATUS, WORKER_CONFIG_MISSING_EXIT_STATUS, WORKER_DEFECT_EXIT_STATUS, workerExitStatusOf } from "./worker-exit.ts";
import type { serveChildProcess } from "../engine/child_host.ts";
import type { CheckExits, RenderedCheckReport, ReportDefault } from "./check-exit.ts";
import type { DefinitionDefaults, InvalidConfig } from "../api/types.ts";
import type { AppExport, DefinitionsExport, LoadedModule, ModuleLocator } from "./module-exports.ts";
import type { Definitions, FeedEvent, Perennial, LogFormat, ValueCodec } from "../engine/types.ts";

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
      "  perennial check <module> [--live]  Check the definitions of <module>; --live also checks the database",
      "  perennial worker <module>       Run app.serve() on the app of <module>",
      "    <module> is a module path (app.ts), or a module path with an export: app.ts:buildApp. The export is an app,",
      "    or a function that returns the result of Perennial.create.",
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

/** A module that was imported, with what the command reads of it. */
interface ImportedModule {
  readonly exports: Record<string, unknown>;
  readonly locator: ModuleLocator;
  readonly loaded: LoadedModule;
}

/** Imports the module of `text`, and calls the function that `text` names. An error of either leaves this function. */
async function importModuleOf(text: string): Promise<ImportedModule> {
  const locator = moduleLocatorOf(text, existsSync);
  const exports = await importUserModule(locator.modulePath);

  return { exports, locator, loaded: loadedModuleOf(exports, locator) };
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

/** The exit status of a child that got arguments it cannot use (`BAD_ARGUMENTS_EXIT_CODE`). */
const CHILD_BAD_ARGUMENTS_EXIT_STATUS = 73;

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
  let exitStatus: number;

  try {
    const outcome = await app.ops.checkLive();
    const renderLive = tools.renderLiveCheckReport;
    const oldestTransactionLine = () => tools.oldestTransactionLineOf(childPartsOfApp(app).client);

    switch (outcome.kind) {
      case "LIVE_CHECK_PASSED":
        exitStatus = writeReport(renderLive("PASSED", outcome.installation, await oldestTransactionLine(), staticFindings, []));
        break;
      case "LIVE_CHECK_REPORT":
        exitStatus = writeReport(
          renderLive(
            "FOUND_PROBLEMS",
            outcome.installation,
            await oldestTransactionLine(),
            staticFindings,
            [...outcome.problems, ...outcome.findings].map((found) => nativeProblemOf(found)),
          ),
        );
        break;
      case "NOT_CHECKED":
        exitStatus = writeReport(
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
        break;
      default:
        return outcome satisfies never;
    }
  } catch (checkError: unknown) {
    try {
      await app.close();
    } catch (closeError: unknown) {
      process.stderr.write(`perennial check --live: close also failed: ${thrownText(closeError)}\n`);
    }

    throw checkError;
  }

  await app.close();

  return exitStatus;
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

    return runTool(args, processToolDeps());
  }

  if (command !== "worker" && command !== "check") {
    process.stderr.write(`perennial: unknown command ${command}\n`);
    printUsage();

    return USAGE_INVALID_EXIT_STATUS;
  }

  if (args.slice(1).some((a) => a === "--help" || a === "-h")) {
    return runTool(["--help"], processToolDeps());
  }

  const { checkChildMode, serveChildProcess } = await import("../engine/child_host.ts");
  const { loadCheckExits } = await import("./check-exit.ts");
  const exits = loadCheckExits();
  const childMode = checkChildMode();

  if (childMode.mode === "BAD_ARGUMENTS") {
    process.stderr.write(`Perennial child process: the arguments are refused: ${String(childMode.error)}\n`);

    return CHILD_BAD_ARGUMENTS_EXIT_STATUS;
  }

  if (childMode.mode === "CHILD") {
    // The launcher took the marker out of `process.argv`: its arguments are the ones of the worker command, `worker <module>`.
    const modulePath = process.argv.slice(2).filter((a) => !a.startsWith("-"))[1];

    if (modulePath === undefined || childMode.socketFd === undefined || childMode.workerPid === undefined) {
      process.stderr.write("Perennial child process: missing module path, socket fd, or worker pid\n");

      return CHILD_BAD_ARGUMENTS_EXIT_STATUS;
    }

    const { reportRefusedAtBoot, reportThrownAtBoot } = await import("../engine/child_boot_failure.ts");
    const child = { socketFd: childMode.socketFd, workerPid: childMode.workerPid };
    let imported: ImportedModule;

    try {
      // The look at the export reads the definitions, and code of the user can throw there too.
      imported = await importModuleOf(modulePath);
    } catch (error) {
      return reportThrownAtBoot(child, error instanceof Error ? error : String(error)) ?? CHILD_NOT_SERVED_EXIT_STATUS;
    }

    const { loaded, locator } = imported;

    if (loaded.kind !== "APP") {
      const [name, detail] = refusalOfTheChild(loaded, modulePath);

      return reportRefusedAtBoot(child, name, detail) ?? CHILD_NOT_SERVED_EXIT_STATUS;
    }

    const { served } = loaded;

    try {
      return await serveChildProcess({
        ...child,
        definitions: served.definitions,
        ...childPartsOfApp(served.app),
        seatTarget: { kind: "MODULE_APP", modulePath: path.resolve(locator.modulePath), appName: served.name },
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

  let imported: ImportedModule;

  try {
    imported = await importModuleOf(modulePath);
  } catch (error) {
    // SAFETY: a module can throw any value.
    process.stderr.write(importErrorText(error as ThrownValue, import.meta.url));

    return command === "worker" ? MODULE_IMPORT_FAILED_EXIT_STATUS : exits.appImportRaised;
  }

  return command === "check" ? runCheck(imported, modulePath, live, exits) : runWorker(imported.loaded, modulePath);
}

/** Why a child has no app to serve: a name for the worker, and a text. Pure. */
function refusalOfTheChild(loaded: Exclude<LoadedModule, { readonly kind: "APP" }>, modulePath: string): readonly [name: RefusedAtBoot, detail: string] {
  switch (loaded.kind) {
    case "REFUSED":
      return ["InvalidConfig", loaded.refusal.detail];
    case "NO_CREATE_RESULT":
      return ["NoCreateResult", noCreateResultText(loaded.returned)];
    case "DEFINITIONS":
    case "NONE":
      return ["MissingExport", `no 'app' export found in ${modulePath}`];
    default:
      return loaded satisfies never;
  }
}

/** Writes the problems of a refused app as the check writes them. Gives the exit status of a check with problems. */
async function reportRefusedApp(refusal: InvalidConfig): Promise<number> {
  const { renderStaticCheckReport } = await import("./check-exit.ts");

  return writeReport(renderStaticCheckReport(false, 0, 0, refusal.problems.map((problem) => nativeProblemOf(problem)), [], null));
}

/** Runs the check of the app or the definitions of the module and writes its report. Gives its exit status. */
async function runCheck(imported: ImportedModule, modulePath: string, live: boolean, exits: CheckExits): Promise<number> {
  const { exports, locator, loaded } = imported;

  switch (loaded.kind) {
    case "REFUSED":
      return reportRefusedApp(loaded.refusal);
    case "NO_CREATE_RESULT":
      process.stderr.write(`perennial check: ${noCreateResultText(loaded.returned)}\n`);

      return exits.usageInvalid;
    case "NONE":
      process.stderr.write(`perennial check: no 'definitions' export found in ${modulePath}\n`);

      return exits.appImportRaised;
    case "APP": {
      const beside = locator.kind === "KNOWN_EXPORTS" ? definitionsExportOf(exports) : undefined;

      return checkDefinitions(loaded.served.definitions, loaded.served, beside, modulePath, live, exits);
    }

    case "DEFINITIONS":
      return checkDefinitions(loaded.exported.definitions, undefined, undefined, modulePath, live, exits);
    default:
      return loaded satisfies never;
  }
}

/** Checks `definitions`, and with `live` the database of `served`. `exported`: the definitions that the module exports beside
 * its app. */
async function checkDefinitions(
  definitions: Definitions,
  served: AppExport | undefined,
  exported: DefinitionsExport | undefined,
  modulePath: string,
  live: boolean,
  exits: CheckExits,
): Promise<number> {
  const { configFindingsOf, lostWorkerLineOf, oldestTransactionLineOf, renderLiveCheckReport, renderStaticCheckReport } = await import("./check-exit.ts");
  const { check } = await import("../engine/app.ts");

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
async function runWorker(loaded: LoadedModule, modulePath: string): Promise<number | CommandEnd> {
  switch (loaded.kind) {
    case "APP":
      return serveApp(loaded.served.app);
    case "REFUSED":
      await reportRefusedApp(loaded.refusal);

      return CONFIG_INVALID_EXIT_STATUS;
    case "NO_CREATE_RESULT":
      process.stderr.write(`perennial worker: ${noCreateResultText(loaded.returned)}\n`);

      return CONFIG_INVALID_EXIT_STATUS;
    case "DEFINITIONS":
    case "NONE":
      process.stderr.write(`perennial worker: no Perennial 'app' export found in ${modulePath}\n`);

      return WORKER_CONFIG_MISSING_EXIT_STATUS;
    default:
      return loaded satisfies never;
  }
}

async function serveApp(app: Perennial): Promise<number | CommandEnd> {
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

/** The crash of the command of this process. `CHECK_CRASHED_EXIT_STATUS` and `WORKER_DEFECT_EXIT_STATUS` are no other
 * status of `check` or `worker`. For `worker`, `CONFIG_INVALID_EXIT_STATUS` is a worker refused for its settings. For
 * `check`, findings alone give `CheckExitCode::Findings` and problems give `CheckExitCode::Problems` (the rule of
 * `CheckExits.ofListed` in `check-exit.ts`). Other commands end with `TOOL_FAILED`. */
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
