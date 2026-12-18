// The command line that a child of a worker runs, and the entries that cannot be run again.

import { existsSync } from "node:fs";
import path from "node:path";

import { CHILD_MODE_FLAG } from "./child_flag.ts";

/** The node flags that run code that is not a file: a child cannot start the same code again. */
const NODE_FLAGS_OF_INLINE_ENTRY: readonly string[] = ["-e", "--eval", "-p", "--print", "-i", "--interactive"];

/** The extensions that the runtime tries when the entry path names no file. */
const ENTRY_EXTENSIONS: readonly string[] = [".js", ".mjs", ".cjs", ".ts", ".mts", ".cts"];

/** The path prefixes of the virtual file system of a Bun compiled executable. */
const BUN_COMPILED_PREFIXES: readonly string[] = ["/$bunfs/", "B:\\~BUN\\", "B:/~BUN/"];

/** The facts of the running process that decide whether its command can be run again. */
export interface ProcessCommand {
  readonly execPath: string;
  readonly execArgv: readonly string[];
  readonly argv: readonly string[];
  readonly workingDirectory: string;
}

export type NotRerunnableCause =
  | "INLINE_CODE"
  | "NO_SCRIPT_ARGUMENT"
  | "SCRIPT_FROM_STDIN"
  | "COMPILED_EXECUTABLE"
  | "ENTRY_FILE_MISSING";

export type WorkerEntry =
  | { readonly kind: "RERUNNABLE"; readonly program: string; readonly args: readonly string[] }
  | { readonly kind: "NOT_RERUNNABLE"; readonly cause: NotRerunnableCause; readonly detail: string };

function entryFileExists(entry: string, workingDirectory: string): boolean {
  const resolved = path.resolve(workingDirectory, entry);

  return existsSync(resolved) || ENTRY_EXTENSIONS.some((extension) => existsSync(`${resolved}${extension}`));
}

function notRerunnable(cause: NotRerunnableCause, detail: string): WorkerEntry {
  return { kind: "NOT_RERUNNABLE", cause, detail };
}

/**
 * The command of a child of this worker: the runtime, its flags, the script and the arguments of the worker, then the
 * child marker; or the cause that the entry of the process cannot be run again. Reads the file system to find the
 * entry; starts nothing.
 */
export function workerEntryOf(command: ProcessCommand): WorkerEntry {
  const inlineFlag = command.execArgv.find((flag) => NODE_FLAGS_OF_INLINE_ENTRY.includes(flag.split("=")[0] ?? flag));

  if (inlineFlag !== undefined) {
    return notRerunnable("INLINE_CODE", `the process runs inline code (${inlineFlag}); a child has no script to run`);
  }

  const entry = command.argv[1];

  if (entry === undefined) {
    return notRerunnable("NO_SCRIPT_ARGUMENT", "the process has no script argument (an interactive session); a child has no script to run");
  }

  if (entry === "-") {
    return notRerunnable("SCRIPT_FROM_STDIN", "the script comes from stdin; a child cannot read it again");
  }

  if (entry === command.execPath || BUN_COMPILED_PREFIXES.some((prefix) => entry.startsWith(prefix))) {
    return notRerunnable("COMPILED_EXECUTABLE", `the entry ${entry} is a compiled executable; a child cannot run it as a script`);
  }

  if (!entryFileExists(entry, command.workingDirectory)) {
    return notRerunnable("ENTRY_FILE_MISSING", `the entry ${entry} does not exist from the working directory ${command.workingDirectory}`);
  }

  return {
    kind: "RERUNNABLE",
    program: command.execPath,
    args: [...command.execArgv, ...command.argv.slice(1), CHILD_MODE_FLAG],
  };
}
