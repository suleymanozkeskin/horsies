// The docs check of a set of pages: the blocks of each page, their program files, and one compile of all the files with
// each compiler of the two lanes: `tsc` of TypeScript 7 (the tests workspace) and `tsc` of TypeScript 6.0 (the floor
// compiler in `ci/typescript-floor/`). The files compile as the code of a user's project: against the client's source
// (`paths` of `tests/tsconfig.json`), with the client's compiler options, and with the packages that a block can import.

import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import type { Result } from "../packages/json.ts";
import { type ExtractError, readBlocks, SKIP_KINDS, type SkipKind } from "./extract.ts";
import type { Page } from "./pages.ts";
import { type BlockProblem, pageLineOf, type ProgramFile, programFiles } from "./program.ts";

/** The `clients/typescript/` folder. */
const WORKSPACE_DIR: string = fileURLToPath(new URL("../../", import.meta.url));

/** The tests folder, whose `tsconfig.json` maps `horsies` to the client's source. */
const TESTS_DIR = `${WORKSPACE_DIR}tests/`;

/** The project whose compiler options the blocks compile with. */
const BASE_PROJECT = `${TESTS_DIR}tsconfig.json`;

/** The types that the blocks see: a block is the code of a user's project on Node or Bun (it can call `Bun.serve`). */
const BLOCK_TYPES: readonly string[] = ["node", "bun"];

/**
 * The packages that a block can import besides `horsies`: the optional peers of the package, the OpenTelemetry packages
 * that a tracing setup imports, and the types of `pg`, Node and Bun. Each is its folder name in `node_modules`; it is
 * looked up in the tests workspace first, then in the workspace root.
 */
const BLOCK_PACKAGES: readonly string[] = [
  "zod",
  "pg",
  "postgres",
  "@opentelemetry/api",
  "@opentelemetry/context-async-hooks",
  "@opentelemetry/core",
  "@opentelemetry/sdk-trace",
  "@types/pg",
  "@types/node",
  "@types/bun",
];

/** The time that one compile may take, in milliseconds: the project of a full docs site is a few hundred files. */
export const COMPILE_TIMEOUT_MS = 900_000;

/** The bytes of compiler output that one run may give: the site has a few thousand findings of under 1 KiB each. */
export const COMPILE_OUTPUT_BOUND_BYTES = 256 * 1024 * 1024;

/** A compiler lane: its name and the command that starts it. */
export type LaneCompiler = { readonly name: string; readonly command: string; readonly arguments: readonly string[] };

/** The compilers of the two lanes. */
export const COMPILERS: readonly LaneCompiler[] = [
  { name: "tsc 7", command: `${TESTS_DIR}node_modules/.bin/tsc`, arguments: [] },
  { name: "tsc 6.0", command: "node", arguments: [`${WORKSPACE_DIR}ci/typescript-floor/node_modules/typescript/lib/tsc.js`] },
];

/** A block that does not compile: its page, its fence line, its kind and its reason. */
export type SkippedBlock = { readonly page: string; readonly fenceLine: number; readonly skip: SkipKind; readonly reason: string };

/** The blocks of the pages: the program files, the count of compiled blocks, and the skipped blocks. */
export type ExtractedPages = {
  readonly files: readonly ProgramFile[];
  readonly checkedBlocks: number;
  readonly skipped: readonly SkippedBlock[];
};

/** A page whose reading stopped. */
export type PageError = { readonly page: string; readonly error: ExtractError };

/** The blocks of `pages`. Every page is read before the errors are returned, so one run lists the errors of every page. Pure. */
export function extractPages(pages: readonly Page[]): Result<ExtractedPages, readonly PageError[]> {
  const errors: PageError[] = [];
  const files: ProgramFile[] = [];
  const skipped: SkippedBlock[] = [];
  let checkedBlocks = 0;

  for (const [pageIndex, page] of pages.entries()) {
    const blocks = readBlocks(page.kind, page.text);

    if (!blocks.ok) {
      errors.push({ page: page.path, error: blocks.error });
      continue;
    }

    files.push(...programFiles(pageIndex, page.path, blocks.value));

    for (const block of blocks.value) {
      switch (block.mode.kind) {
        case "chained":
        case "alone":
          checkedBlocks += 1;
          break;
        case "skipped":
          skipped.push({ page: page.path, fenceLine: block.fenceLine, skip: block.mode.skip, reason: block.mode.reason });
          break;
      }
    }
  }

  return errors.length === 0 ? { ok: true, value: { files, checkedBlocks, skipped } } : { ok: false, error: errors };
}

/** Why a compile did not give findings. */
export type CompileFailed =
  | { readonly kind: "NotStarted"; readonly cause: string }
  | { readonly kind: "TimedOut"; readonly milliseconds: number }
  | { readonly kind: "OutputNotRead"; readonly status: number | "signal"; readonly head: string };

/** The outcome of one compiler: the problems of the files, or the failure of the compile. */
export type CompilerRun =
  | { readonly state: "compiled"; readonly compiler: LaneCompiler; readonly problems: readonly BlockProblem[] }
  | { readonly state: "notCompiled"; readonly compiler: LaneCompiler; readonly failure: CompileFailed };

/** Why the files were not compiled. */
export type CompileSetupFailed = { readonly kind: "WorkFolderNotWritten"; readonly cause: string } | { readonly kind: "PackageMissing"; readonly name: string };

/** The folder of the package `name`, in the tests workspace or the workspace root; `none` when neither has it. */
function packageFolder(name: string): string | "none" {
  return [`${TESTS_DIR}node_modules/${name}`, `${WORKSPACE_DIR}node_modules/${name}`].find((folder) => existsSync(folder)) ?? "none";
}

/** Writes the project of `files` into `workFolder`; returns the path of its `tsconfig.json`. */
function writeProject(workFolder: string, files: readonly ProgramFile[]): Result<string, CompileSetupFailed> {
  try {
    for (const name of BLOCK_PACKAGES) {
      const folder = packageFolder(name);

      if (folder === "none") {
        return { ok: false, error: { kind: "PackageMissing", name } };
      }

      const link = join(workFolder, "node_modules", name);

      mkdirSync(dirname(link), { recursive: true });
      symlinkSync(folder, link);
    }

    const blocksFolder = join(workFolder, "blocks");

    writeFileSync(join(workFolder, "package.json"), JSON.stringify({ private: true, type: "module" }));

    for (const file of files) {
      const path = join(blocksFolder, file.name);

      mkdirSync(dirname(path), { recursive: true });
      writeFileSync(path, file.text);
    }

    const project = join(workFolder, "tsconfig.json");

    writeFileSync(
      project,
      JSON.stringify({
        extends: BASE_PROJECT,
        compilerOptions: { types: BLOCK_TYPES, allowImportingTsExtensions: true, isolatedDeclarations: false, declaration: false, noEmit: true },
        files: files.map((file) => join(blocksFolder, file.name)),
        include: [],
      }),
    );

    return { ok: true, value: project };
  } catch (error) {
    return { ok: false, error: { kind: "WorkFolderNotWritten", cause: String(error) } };
  }
}

/** A line of compiler output: `path(line,column): error TSnnnn: message`. */
const DIAGNOSTIC_LINE = /^(.+?)\((\d+),\d+\): error (TS\d+): (.*)$/;

/** The problems of the compiler output `text`, each at its page line. Pure. */
export function problemsOf(text: string, blocksFolder: string, files: readonly ProgramFile[]): readonly BlockProblem[] {
  const problems: BlockProblem[] = [];

  for (const outputLine of text.split(/\r?\n/)) {
    const [, path, lineText, code, message] = DIAGNOSTIC_LINE.exec(outputLine) ?? [];

    if (path === undefined || lineText === undefined || code === undefined || message === undefined) {
      continue;
    }

    const absolute = path.startsWith("/") ? path : join(blocksFolder, "..", path);
    const file = files.find((candidate) => join(blocksFolder, candidate.name) === absolute);
    const line = Number(lineText);
    const pageLine = file === undefined ? "none" : pageLineOf(file.segments, line);

    problems.push(
      file !== undefined && pageLine !== "none"
        ? { kind: "Diagnostic", page: file.page, line: pageLine, code, message }
        : { kind: "OutsideBlocks", file: path, line, code, message },
    );
  }

  return problems;
}

/** Compiles the project with one compiler. */
function compileWith(compiler: LaneCompiler, project: string, workFolder: string, files: readonly ProgramFile[]): CompilerRun {
  const run = spawnSync(compiler.command, [...compiler.arguments, "-p", project, "--pretty", "false"], {
    encoding: "utf8",
    cwd: workFolder,
    timeout: COMPILE_TIMEOUT_MS,
    maxBuffer: COMPILE_OUTPUT_BOUND_BYTES,
  });

  if (run.error !== undefined) {
    const timedOut = "code" in run.error && run.error.code === "ETIMEDOUT";

    return {
      state: "notCompiled",
      compiler,
      failure: timedOut ? { kind: "TimedOut", milliseconds: COMPILE_TIMEOUT_MS } : { kind: "NotStarted", cause: String(run.error) },
    };
  }

  const problems = problemsOf(run.stdout, join(workFolder, "blocks"), files);

  if (run.status !== 0 && problems.length === 0) {
    return { state: "notCompiled", compiler, failure: { kind: "OutputNotRead", status: run.status ?? "signal", head: run.stdout.slice(0, 500) } };
  }

  return { state: "compiled", compiler, problems };
}

/** The report of a check. */
export type CheckReport = { readonly extracted: ExtractedPages } & (
  | { readonly state: "nothingToCompile" }
  | { readonly state: "compiled"; readonly runs: readonly CompilerRun[] }
);

/** Why a check stopped before it had a report. */
export type CheckFailed =
  | { readonly kind: "PagesRefused"; readonly errors: readonly PageError[] }
  | CompileSetupFailed;

/** Reads the blocks of `pages` and compiles all their files with each compiler of `COMPILERS`. */
export function checkPages(pages: readonly Page[], compilers: readonly LaneCompiler[] = COMPILERS): Result<CheckReport, CheckFailed> {
  const extracted = extractPages(pages);

  if (!extracted.ok) {
    return { ok: false, error: { kind: "PagesRefused", errors: extracted.error } };
  }

  if (extracted.value.files.length === 0) {
    return { ok: true, value: { extracted: extracted.value, state: "nothingToCompile" } };
  }

  const workFolder = realpathSync(mkdtempSync(join(tmpdir(), "horsies-docs-check-")));
  const project = writeProject(workFolder, extracted.value.files);

  if (!project.ok) {
    rmSync(workFolder, { recursive: true, force: true });

    return project;
  }

  try {
    const runs = compilers.map((compiler) => compileWith(compiler, project.value, workFolder, extracted.value.files));

    return { ok: true, value: { extracted: extracted.value, state: "compiled", runs } };
  } finally {
    rmSync(workFolder, { recursive: true, force: true });
  }
}

/** The text of a compile failure, for a message. */
export function compileFailedText(compiler: string, failure: CompileFailed): string {
  switch (failure.kind) {
    case "NotStarted":
      return `${compiler}: did not start: ${failure.cause}`;
    case "TimedOut":
      return `${compiler}: no result after ${failure.milliseconds} ms`;
    case "OutputNotRead":
      return `${compiler}: exit status ${failure.status} with no finding that can be read: ${failure.head}`;
  }
}

/** The text of a setup failure, for a message. */
export function compileSetupFailedText(failure: CompileSetupFailed): string {
  switch (failure.kind) {
    case "WorkFolderNotWritten":
      return `the work folder was not written: ${failure.cause}`;
    case "PackageMissing":
      return `the package ${failure.name} is not installed (run bun install --frozen-lockfile in clients/typescript)`;
  }
}

export { SKIP_KINDS };
