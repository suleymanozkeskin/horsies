// The command line that a child of a worker runs, and the entries that cannot be run again.

import { existsSync } from "node:fs";
import path from "node:path";

import { CHILD_MODE_FLAG } from "./child_flag.ts";

/** The flags of a runtime that run code that is not a file: a child cannot start the same code again. By the launcher
 * flag of the runtime: Node (`--import`) and Bun (`--preload`), where `-i` installs missing packages. */
const FLAGS_OF_INLINE_ENTRY: Readonly<Record<ProcessCommand["launcher"]["flag"], readonly string[]>> = {
  "--import": ["-e", "--eval", "-p", "--print", "-i", "--interactive"],
  "--preload": ["-e", "--eval", "-p", "--print"],
};

/** The extensions that the runtime tries when the entry path names no file. */
const ENTRY_EXTENSIONS: readonly string[] = [".js", ".mjs", ".cjs", ".ts", ".mts", ".cts"];

/** The path prefixes of the virtual file system of a Bun compiled executable. */
const BUN_COMPILED_PREFIXES: readonly string[] = ["/$bunfs/", "B:\\~BUN\\", "B:/~BUN/"];

/** The facts of the running process that decide whether its command can be run again. */
export interface ProcessCommand {
  /** The runtime flag that preloads the launcher, the text that names the launcher after the flag, and the path of its file. */
  readonly launcher: { readonly flag: "--preload" | "--import"; readonly file: string; readonly path: string };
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
  | "ENTRY_FILE_MISSING"
  | "BUNDLED_WITH_HORSIES";

export type WorkerEntry =
  | { readonly kind: "RERUNNABLE"; readonly program: string; readonly args: readonly string[] }
  | { readonly kind: "NOT_RERUNNABLE"; readonly cause: NotRerunnableCause; readonly detail: string };

/** The runtime flags without the launcher pair that an earlier worker put in (a child runs with its launcher). Pure. */
function withoutLauncher(execArgv: readonly string[], launcher: ProcessCommand["launcher"]): readonly string[] {
  const kept: string[] = [];

  for (let index = 0; index < execArgv.length; index += 1) {
    const flag = execArgv[index] ?? "";
    const next = execArgv[index + 1];

    if (flag === launcher.flag && next === launcher.file) {
      index += 1;

      continue;
    }

    kept.push(flag);
  }

  return kept;
}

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
  const inlineFlags = FLAGS_OF_INLINE_ENTRY[command.launcher.flag];
  const inlineFlag = command.execArgv.find((flag) => inlineFlags.includes(flag.split("=")[0] ?? flag));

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

  if (!existsSync(command.launcher.path)) {
    return notRerunnable(
      "BUNDLED_WITH_HORSIES",
      `the program holds the horsies package in its own bundle, and a child starts with a file of the package that is not there (${command.launcher.path}); keep the package out of the bundle`,
    );
  }

  return {
    kind: "RERUNNABLE",
    program: command.execPath,
    args: [...withoutLauncher(command.execArgv, command.launcher), command.launcher.flag, command.launcher.file, ...command.argv.slice(1), CHILD_MODE_FLAG],
  };
}
