// A child runs the program of the worker again, and its child host starts inside that program (`app.serve()`, or the worker
// command). A program that throws or ends before that sends nothing to the worker, which then knows only an exit code.
// This module writes the cause on stderr and tells it to the worker, in the place of the ready frame: the worker names it
// in its log and in its refusal, and a shortage of a system resource counts as a cause that can clear.

import { writeSync } from "node:fs";
import { inspect } from "node:util";

import { thrownFacts } from "../thrown-facts.ts";
import { getAddon, unwrapSync } from "./bridge.ts";
import type { ChildProcessState } from "./child_process_state.ts";
import type { ThrownValue } from "./detached_failures.ts";

const STDERR_DESCRIPTOR = 2;

/** Why the program of a child cannot serve, as the worker gets it. The worker writes `<errorName>: <detail>`. */
interface BootFailure {
  readonly errorName: string;
  readonly detail: string;
  /** The code of the system error (`EMFILE`), or `null` when the failure is none. */
  readonly errno: string | null;
}

/** The process reported its failed boot: it ends now, and its exit is no second failure. */
let reported = false;

/** Writes one text on stderr before the process ends. A stream that takes no text loses it: the worker still gets the cause. */
function writeLastWords(text: string): void {
  try {
    writeSync(STDERR_DESCRIPTOR, `perennial child: ${text}\n`);
  } catch {
    // The stream is closed or full, and there is no other place for the text.
  }
}

/** The code of the error `error` (`EMFILE`), or `null` when it has none. Never throws. */
function errnoOf(error: ThrownValue): string | null {
  try {
    return error instanceof Error && "code" in error ? String(error.code) : null;
  } catch {
    return null;
  }
}

/** The error with its stack, its code and its causes, as the runtime shows it; else its name and message. Never throws. */
function errorText(error: ThrownValue, short: string): string {
  try {
    return inspect(error);
  } catch {
    return short;
  }
}

/** Writes `text` on stderr, when there is one, then `failure` to the worker of `child`. Gives the exit code of the
 * process, or `undefined` when nothing is to report: the child host runs and ends the process itself, or the failure was
 * reported before. The process must end after a report: the worker kills it when it has the cause. */
function report(child: ChildProcessState, failure: BootFailure, text: string | undefined): number | undefined {
  const addon = getAddon();

  if (reported || unwrapSync("childHostStarted", () => addon.childHostStarted())) {
    return undefined;
  }

  reported = true;

  if (text !== undefined) {
    writeLastWords(text);
  }

  const { errno, errorName, detail } = failure;
  const { exitCode, notSent } = unwrapSync("reportBootFailure", () => addon.reportBootFailure(child.socketFd, errno, errorName, detail));

  if (notSent !== undefined && notSent !== null) {
    writeLastWords(`the worker does not get this cause: ${notSent}`);
  }

  return exitCode;
}

/** Reports that the program of `child` threw `error` before its child host started. See `report` for the answer. */
export function reportThrownAtBoot(child: ChildProcessState, error: ThrownValue): number | undefined {
  const { name, message } = thrownFacts(error);
  const short = `${name}: ${message}`;

  return report(child, { errorName: name, detail: message, errno: errnoOf(error) }, `the program threw before app.serve(): ${errorText(error, short)}`);
}

/** The exit code of a child that cannot serve, when `report` had nothing to report: its failure was reported before, or its
 * program failed beside the running child host. */
export function bootFailedExitCode(): number {
  return unwrapSync("childExitCodes", () => getAddon().childExitCodes()).bootFailed;
}

/** Ends the process of `child`, whose child host ended with the defect `error`. The handler for detached failures would take
 * the error, and the process would end with 0, as a child whose program ended by itself. The cause goes to stderr, and to
 * the worker when the child is not ready yet. */
export function endAtHostDefect(child: ChildProcessState, error: ThrownValue): never {
  const { name, message } = thrownFacts(error);
  const short = `${name}: ${message}`;
  const text = `the host of this child ended with a defect: ${errorText(error, short)}`;
  const exitCode = report(child, { errorName: name, detail: message, errno: errnoOf(error) }, text);

  if (exitCode !== undefined) {
    process.exit(exitCode);
  }

  writeLastWords(text);
  process.exit(unwrapSync("childExitCodes", () => getAddon().childExitCodes()).hostDefect);
}

/** Why the module of a child has no app to serve. `InvalidConfig`: its function gave the refusal of `Perennial.create`. */
export type RefusedAtBoot = "ProgramEnded" | "MissingExport" | "NoCreateResult" | "InvalidConfig";

/** Reports that `child` cannot serve because of `detail`, which no error names: its program ended, or its module exports
 * too little. See `report` for the answer. */
export function reportRefusedAtBoot(child: ChildProcessState, errorName: RefusedAtBoot, detail: string): number | undefined {
  return report(child, { errorName, detail, errno: null }, detail);
}

/** Tells the worker of `child` that the seats of its thread tasks cannot start because of `detail`. The end of the process
 * writes the same cause on stderr (`endAtSeatSetupRefused`). */
export function reportSeatSetupRefused(child: ChildProcessState, detail: string): void {
  void report(child, { errorName: "SeatSetupRefused", detail, errno: null }, undefined);
}

/** Watches the program of `child` until its child host starts: an error that ends the process, and an end with no error,
 * reach the worker with their cause. An error that the program handles itself (`uncaughtException`) is not reported. */
export function watchBoot(child: ChildProcessState): void {
  process.on("uncaughtExceptionMonitor", (error) => {
    if (process.listenerCount("uncaughtException") > 0) {
      return;
    }

    const exitCode = reportThrownAtBoot(child, error);

    if (exitCode !== undefined) {
      process.exit(exitCode);
    }
  });
  process.on("exit", (code) => {
    reportRefusedAtBoot(child, "ProgramEnded", `the program ended with the exit code ${String(code)} before app.serve()`);
  });
}
