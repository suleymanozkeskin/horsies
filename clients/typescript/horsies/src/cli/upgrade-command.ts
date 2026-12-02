// The `upgrade` command: advance the release line of the app's database to the line of this build, through the core
// operation of `horsies upgrade` (the Python and Rust commands of the same name).
//
//   <entry> upgrade [--withdraw] [--log-level LEVEL]
//
// - Run it once per contract change, before the workers of the new build start. Workers of the older line drain and
//   exit with code 82; the run waits for them, runs the migrations and settles the line. The core owns every step,
//   every wait bound and the report text.
// - The run is on a core handle of its own, with the schema mode `OBSERVE_ONLY` (the run does its own install), closed
//   at the end. The app's handle is not used.
// - `SIGTERM` and `SIGINT` cancel the run at its next safe point (before a write, during a wait); an install that
//   started runs to its end. A later signal writes one line and changes nothing. The report names what stays, and a
//   rerun continues from the stored state.
// - `--withdraw`: instead of the advance, withdraw the advance request that no running `horsies upgrade` holds, at once
//   (the core operation `withdraw_advance`): the database stays at its settled line and its workers start again. A held
//   request, a migrating advance and a database with no request are refused with nothing written. The command takes
//   no stop signal: the run is one read and one statement. It is the same command as `horsies upgrade --withdraw` of
//   Python and Rust.
// - `--log-level`: the lowest level of the core records of this process; default `INFO`.
//
// Exit codes: 0 with the core's report on stdout when the database is at this build's line (`SETTLED`,
// `FIRST_LINE_SETTLED`, `ALREADY_SETTLED`), or, with `--withdraw`, when the request was withdrawn (`WITHDRAWN`); 1 with the report on stderr for every other outcome, and for a core of
// this process that refused the run (`CORE_CALL_REFUSED`); 2 for arguments that do not parse. The core writes the
// outcome name in the last record of the run (logger `horsies.cli`). Sends stay suppressed in this command.

import type { WorkerLogLevel } from "../_catalog/worker_manifest.ts";
import type { SchemaMode } from "../_catalog/manifest.ts";
import type { AppContext } from "../app/context.ts";
import type { AppConfig } from "../config/app-config.ts";
import { type CommandLogging, configureCommandLogging, logWarning } from "../logging.ts";
import { unreachable } from "../native/call/never.ts";
import { buildCoreHandle, type CoreHandle } from "../native/handle/core-handle.ts";
import type { AppConfigCheck } from "../native/sends/addon.ts";
import { checkAppConfig } from "../native/sends/sends.ts";
import type { NativeUpgradeCancel, UpgradeEnded } from "../native/upgrade/addon.ts";
import { cancelUpgrade, newUpgradeCancel, runUpgrade, withdrawUpgrade } from "../native/upgrade/upgrade.ts";
import { ClientDefect, CoreError, RuntimeStartFailed, TooManyPendingCalls } from "../thrown-errors.ts";
import { ok, type Result } from "../wire/result.ts";
import { cancelOnSignals, processSignals } from "./signals.ts";
import {
  type CommandExitCode,
  type CommandOutput,
  EXIT_FAILED,
  EXIT_PASSED,
  EXIT_USAGE,
  parseFlags,
  parseLogLevel,
  processOutput,
  switchFlag,
  textFlag,
  type UsageError,
  usageErrorLines,
} from "./usage.ts";

/** The usage line of `upgrade`. */
export const UPGRADE_USAGE = "<entry> upgrade [--withdraw] [--log-level LEVEL]";

/** The default `--log-level` of `upgrade`, as in the Python and Rust commands. */
export const UPGRADE_DEFAULT_LOG_LEVEL: WorkerLogLevel = "INFO";

/** The flags of `upgrade`. */
export const UPGRADE_FLAGS = {
  withdraw: { type: "boolean" },
  "log-level": { type: "string" },
} as const;

/** What the command does: advance the release line, or withdraw the advance request that no run holds. */
export type UpgradeAction = "advance" | "withdraw";

/** The parsed flags of `upgrade`. */
export type UpgradeFlags = { readonly action: UpgradeAction; readonly logLevel: WorkerLogLevel };

/** The schema mode of the core handle of the run: the handle installs nothing; the run does its own install. */
export const UPGRADE_SCHEMA_MODE: SchemaMode = "OBSERVE_ONLY";

/** The outcome name of a run that the core of this process refused: it could not start, it stopped, or a fork. */
export const CORE_CALL_REFUSED = "CORE_CALL_REFUSED";

/** How the run of the command ended: the core's report, or the refusal of the core of this process. */
export type UpgradeCommandEnd = UpgradeEnded | { readonly kind: "coreRefused"; readonly error: CoreError };

/** What `upgrade` calls that has effects. */
export interface UpgradeCommandDeps {
  readonly output: CommandOutput;
  /** Set the default threshold of the core log of this process, and the app's log format. */
  setLogLevel(level: WorkerLogLevel): void;
  /** The run on a handle of its own, with the stop signals installed. */
  upgrade(): Promise<UpgradeCommandEnd>;
  /** The withdraw on a handle of its own. It installs no stop signal. */
  withdraw(): Promise<UpgradeCommandEnd>;
}

/** The dependencies of `upgrade` for the app of `context` in this process; `commandLogging` sets the log of the command. */
export function processUpgradeCommandDeps(context: AppContext, commandLogging: CommandLogging = configureCommandLogging): UpgradeCommandDeps {
  const output = processOutput();

  const onSignals = (cancel: () => void): void => {
    cancelOnSignals(processSignals(), "upgrade", cancel, (line) => output.writeError(line));
  };

  return {
    output,
    setLogLevel: (level) => commandLogging(level, context.config.logFormat),
    upgrade: async () => upgradeEnd(async () => upgradeOnOwnHandle(context.config, NATIVE_UPGRADE, onSignals)),
    withdraw: async () => upgradeEnd(async () => withdrawOnOwnHandle(context.config, NATIVE_WITHDRAW)),
  };
}

/** The addon calls that the run and the withdraw share, over a handle of type `H`. */
export interface OwnHandleNative<H> {
  checkAppConfig(appConfigJson: string, schemaMode: SchemaMode): AppConfigCheck;
  /** A core handle of the producer manifest `manifestJson` with the producer pool profile. Starts nothing. */
  buildHandle(manifestJson: string): H;
  close(handle: H): Promise<undefined>;
  /** Write `message` as a WARNING record of `horsies.app`. */
  warn(message: string): void;
}

/** The addon calls of the withdraw, over a handle of type `H`. */
export interface WithdrawNative<H> extends OwnHandleNative<H> {
  withdraw(handle: H): Promise<UpgradeEnded>;
}

/** The addon calls of the run, over a handle of type `H` and a cancel of type `C`. The process gives the addon's; a test gives fakes. */
export interface UpgradeNative<H, C> extends OwnHandleNative<H> {
  /** A new cancel of one run. Starts nothing. */
  newCancel(): C;
  /** Cancel the run of `cancel` at its next safe point. Returns at once. */
  cancel(cancel: C): void;
  run(handle: H, cancel: C): Promise<UpgradeEnded>;
}

/** The logger of the warning of a handle that did not close: the app logger, as for `check --live`. */
const UPGRADE_LOGGER = "horsies.app";

/** The addon calls of the run in this process. */
const NATIVE_UPGRADE: UpgradeNative<CoreHandle, NativeUpgradeCancel> = Object.freeze({
  checkAppConfig,
  buildHandle: (manifestJson: string) => buildCoreHandle(manifestJson, "PRODUCER"),
  newCancel: newUpgradeCancel,
  cancel: cancelUpgrade,
  run: runUpgrade,
  close: async (handle: CoreHandle) => handle.close(),
  warn: (message: string) => logWarning(UPGRADE_LOGGER, message),
});

/** The addon calls of the withdraw in this process. */
const NATIVE_WITHDRAW: WithdrawNative<CoreHandle> = Object.freeze({
  checkAppConfig,
  buildHandle: (manifestJson: string) => buildCoreHandle(manifestJson, "PRODUCER"),
  withdraw: withdrawUpgrade,
  close: async (handle: CoreHandle) => handle.close(),
  warn: (message: string) => logWarning(UPGRADE_LOGGER, message),
});

/**
 * The run for the database of `config` on a core handle of its own, with `UPGRADE_SCHEMA_MODE`, closed after the run.
 * `onSignals` installs the stop signals with the cancel of this run, before the run starts. A config that the core
 * refuses again is a defect: `ClientDefect`. A rejection of the run passes on after the close. A close that the core
 * cannot run (`TooManyPendingCalls`, `RuntimeStartFailed`) is a WARNING record, and the report of the run stands.
 * `CoreStopped` and `ForkedAfterCoreStart` of the close pass on.
 */
export async function upgradeOnOwnHandle<H, C>(
  config: AppConfig,
  native: UpgradeNative<H, C>,
  onSignals: (cancel: () => void) => void,
): Promise<UpgradeEnded> {
  const checked = native.checkAppConfig(config.coreConfigJson, UPGRADE_SCHEMA_MODE);

  switch (checked.kind) {
    case "refused":
      throw new ClientDefect({ subject: "upgrade", rule: "the config check refuses the config that Horsies.create accepted" });
    case "accepted": {
      const handle = native.buildHandle(checked.manifestJson);
      const cancel = native.newCancel();

      onSignals(() => native.cancel(cancel));

      try {
        return await native.run(handle, cancel);
      } finally {
        await closeOwnHandle(handle, native);
      }
    }

    default:
      return unreachable(checked);
  }
}

/**
 * The withdraw for the database of `config` on a core handle of its own, with `UPGRADE_SCHEMA_MODE`, closed after the
 * call. The close rules are those of `upgradeOnOwnHandle`. A config that the core refuses again is a defect:
 * `ClientDefect`.
 */
export async function withdrawOnOwnHandle<H>(config: AppConfig, native: WithdrawNative<H>): Promise<UpgradeEnded> {
  const checked = native.checkAppConfig(config.coreConfigJson, UPGRADE_SCHEMA_MODE);

  switch (checked.kind) {
    case "refused":
      throw new ClientDefect({ subject: "upgrade", rule: "the config check refuses the config that Horsies.create accepted" });
    case "accepted": {
      const handle = native.buildHandle(checked.manifestJson);

      try {
        return await native.withdraw(handle);
      } finally {
        await closeOwnHandle(handle, native);
      }
    }

    default:
      return unreachable(checked);
  }
}

/** Close the handle of the run; a close that the core cannot run is a warning record. */
async function closeOwnHandle<H>(handle: H, native: OwnHandleNative<H>): Promise<void> {
  try {
    await native.close(handle);
  } catch (cause) {
    if (cause instanceof TooManyPendingCalls || cause instanceof RuntimeStartFailed) {
      native.warn(`the core handle of the upgrade did not close: ${cause.name}: ${cause.message}`);

      return;
    }

    throw cause;
  }
}

/** The end of the run that `run` gives, or the core refusal that it rejects with. A defect passes on. */
export async function upgradeEnd(run: () => Promise<UpgradeEnded>): Promise<UpgradeCommandEnd> {
  try {
    return await run();
  } catch (cause) {
    if (cause instanceof CoreError) {
      return { kind: "coreRefused", error: cause };
    }

    throw cause;
  }
}

/** Run `upgrade` with the arguments after the command name. Resolves with the exit code. */
export async function runUpgradeCommand(args: readonly string[], deps: UpgradeCommandDeps): Promise<CommandExitCode> {
  const flags = parseUpgradeFlags(args);

  if (!flags.ok) {
    for (const line of usageErrorLines("upgrade", UPGRADE_USAGE, flags.error)) {
      deps.output.writeError(line);
    }

    return EXIT_USAGE;
  }

  deps.setLogLevel(flags.value.logLevel);

  const end = await upgradeEndOf(flags.value.action, deps);

  switch (end.kind) {
    case "done":
      deps.output.writeOut(end.text);

      return EXIT_PASSED;
    case "refused":
      // Every refused outcome ends with exit 1, `POOL_SETTINGS_REFUSED` included. That outcome cannot come from this
      // command: the run builds the broker first (`bridge/src/upgrade/mod.rs`, `connection.broker()`), and its connect
      // builds the pools (`core/src/broker/postgres.rs` `connect_with_profile`, `CoreHandle::open`), so a pool settings
      // refusal there is `CONNECT_FAILED`. The pools stay open for the whole run, so the second pool check of
      // `PostgresBroker::upgrade` (`core/src/broker/postgres.rs` `pools_for_write`) always finds them open.
      deps.output.writeError(end.text);

      return EXIT_FAILED;
    case "coreRefused":
      deps.output.writeError(`horsies upgrade: ${CORE_CALL_REFUSED}: ${end.error.name}: ${end.error.message}`);

      return EXIT_FAILED;
    default:
      return unreachable(end);
  }
}

/** The end of the action of the command. */
async function upgradeEndOf(action: UpgradeAction, deps: UpgradeCommandDeps): Promise<UpgradeCommandEnd> {
  switch (action) {
    case "advance":
      return deps.upgrade();
    case "withdraw":
      return deps.withdraw();
    default:
      return unreachable(action);
  }
}

/** The flags of `upgrade`, or the usage error of the first flag that does not parse. Pure. */
export function parseUpgradeFlags(args: readonly string[]): Result<UpgradeFlags, UsageError> {
  const flags = parseFlags(args, UPGRADE_FLAGS);

  if (!flags.ok) {
    return flags;
  }

  const levelText = textFlag(flags.value, "log-level");
  const logLevel = levelText === undefined ? ok(UPGRADE_DEFAULT_LOG_LEVEL) : parseLogLevel(levelText);

  if (!logLevel.ok) {
    return logLevel;
  }

  return ok({ action: switchFlag(flags.value, "withdraw") ? "withdraw" : "advance", logLevel: logLevel.value });
}
