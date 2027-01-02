// The `get-docs`, `skills install` and `--version` commands of the `perennial` command of the npm package, as the Python
// client's `perennial` command has them: the same flags and the same output lines. `bin.ts` routes these arguments here and
// the others (`check`, `worker`, the child process mode) to its own code. No module of this tool loads the native addon.
//
// Exit codes: `TOOL_PASSED` when a command succeeds; `TOOL_FAILED` when a command fails; `TOOL_USAGE` for arguments
// that do not parse.

import type { CommandExitCode } from "./result.ts";
import { processToolOutput, reportUsageError, TOOL_FAILED, TOOL_PASSED, TOOL_USAGE, type ToolOutput } from "./command-line.ts";
import { type GetDocsDeps, processGetDocsDeps, runGetDocs } from "./docs-command.ts";
import { docsErrorText, packageVersionOf } from "./docs.ts";
import { packageFolder } from "./files.ts";
import { runSkillsInstall, SKILLS_INSTALL_USAGE } from "./skills-command.ts";

/** The usage line of the tool. */
export const TOOL_USAGE_LINE = "perennial [-h] [-V] {check,worker,get-docs,skills} ...";

/** The help of the tool. */
export const TOOL_HELP: readonly string[] = [
  `usage: ${TOOL_USAGE_LINE}`,
  "",
  "The Perennial command of the TypeScript client.",
  "",
  "commands:",
  "  check MODULE [--live]  Check the definitions of MODULE; --live also checks the database",
  "  worker MODULE          Run app.serve() on the app of MODULE",
  "  get-docs               Fetch the docs of this release for AI agents: the shared pages and the TypeScript pages",
  "  skills install         Copy the skill folder of this release to <target>/perennial/",
  "",
  "MODULE is a module path (app.ts), or a module path with an export: app.ts:buildApp. The export is an app,",
  "or a function that returns the result of Perennial.create.",
  "",
  "options:",
  "  -h, --help      show this help message and exit",
  "  -V, --version   show the version of the package and exit",
  "",
  "Examples:",
  "  perennial check ./src/app.ts",
  "  perennial get-docs",
  "  perennial skills install --target .claude/skills",
];

/** The command of the tool's arguments. */
export type ToolCommand =
  | { readonly kind: "help" }
  | { readonly kind: "version" }
  | { readonly kind: "getDocs"; readonly args: readonly string[] }
  | { readonly kind: "skillsInstall"; readonly args: readonly string[] }
  | { readonly kind: "notThisTool" }
  | { readonly kind: "usageError"; readonly command: string | undefined; readonly usage: string; readonly message: string };

/** The command of `args`, the arguments after the tool's name. Pure. */
export function toolCommandOf(args: readonly string[]): ToolCommand {
  const [command, ...rest] = args;

  switch (command) {
    case undefined:
      return { kind: "usageError", command: undefined, usage: TOOL_USAGE_LINE, message: "the following arguments are required: command" };
    case "-h":
    case "--help":
      return { kind: "help" };
    case "-V":
    case "--version":
      return { kind: "version" };
    case "get-docs":
      return { kind: "getDocs", args: rest };
    case "skills":
      return skillsCommandOf(rest);
    default:
      return { kind: "notThisTool" };
  }
}

/** The command of the arguments after `skills`. Pure. */
function skillsCommandOf(args: readonly string[]): ToolCommand {
  const [subcommand, ...rest] = args;

  switch (subcommand) {
    case "install":
      return { kind: "skillsInstall", args: rest };
    case undefined:
      return { kind: "usageError", command: "skills", usage: SKILLS_INSTALL_USAGE, message: "the following arguments are required: install" };
    default:
      return {
        kind: "usageError",
        command: "skills",
        usage: SKILLS_INSTALL_USAGE,
        message: `argument skills_command: invalid choice: ${JSON.stringify(subcommand)} (choose from install)`,
      };
  }
}

/** What the tool reads and writes outside its arguments. */
export interface ToolDeps {
  readonly output: ToolOutput;
  /** The folder of the installed package: its `package.json` and its skill folder. */
  readonly packageFolder: string;
  /** The deps of `get-docs`. */
  readonly getDocs: GetDocsDeps;
}

/** The deps of the tool in this process. */
export function processToolDeps(): ToolDeps {
  const output = processToolOutput();
  const folder = packageFolder();

  return { output, packageFolder: folder, getDocs: processGetDocsDeps(output, folder) };
}

/**
 * Write `perennial <version>` with the version of the package's own `package.json`, as the Rust tool's `--version`.
 * Exit codes: 0; 1 when the version cannot be read, with `error: <message>` on stderr.
 */
function writeVersion(deps: ToolDeps): CommandExitCode {
  const version = packageVersionOf(deps.packageFolder);

  if (!version.ok) {
    deps.output.writeError(`error: ${docsErrorText(version.error)}`);

    return TOOL_FAILED;
  }

  deps.output.writeOut(`perennial ${version.value}`);

  return TOOL_PASSED;
}

/** Run the command of `args` (the arguments after the tool's name) and give its exit code. */
export function runTool(args: readonly string[], deps: ToolDeps): CommandExitCode {
  const command = toolCommandOf(args);

  switch (command.kind) {
    case "help":
      for (const line of TOOL_HELP) {
        deps.output.writeOut(line);
      }

      return TOOL_PASSED;
    case "version":
      return writeVersion(deps);
    case "getDocs":
      return runGetDocs(command.args, deps.getDocs);
    case "skillsInstall":
      return runSkillsInstall(command.args, deps);
    case "notThisTool":
      return TOOL_USAGE;
    case "usageError":
      return reportUsageError(deps.output, command.command, command.usage, { kind: "usageError", message: command.message });
  }
}
