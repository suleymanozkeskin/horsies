// The docs check of TypeScript code blocks: every `ts` block of the TypeScript docs pages, of the skill files and of
// the package READMEs
// compiles against the client's source, with each compiler of the two lanes (tsc of TypeScript 7, tsc of TypeScript
// 6.0). The rules of a block and of its markers are in `extract.ts`. Run from `clients/typescript/`:
//
//   bun tests/docs-check/run.ts [repository folder]
//
// The folder argument reads the pages of another checkout of the repository (the client is this checkout's).
//
// Both roots must have a folder: a missing one stops the run with its path. Exit status: 0 when every block passes;
// 1 when a root or a page does not read, no block is compiled, or a block fails; 2 when a tool fails. Needs
// `bun install --frozen-lockfile` in `clients/typescript/` and in `clients/typescript/ci/typescript-floor/`.

import { fileURLToPath } from "node:url";

import { type CheckReport, checkPages, compileFailedText, type CompilerRun, compileSetupFailedText, type ExtractedPages } from "./check.ts";
import { extractErrorText, SKIP_KINDS } from "./extract.ts";
import { type DocRoot, type Page, readDocFile, readDocRoot, walkFailedText } from "./pages.ts";
import { blockProblemText } from "./program.ts";

/** The repository folder. */
const OWN_REPOSITORY_DIR: string = fileURLToPath(new URL("../../../../", import.meta.url));

/** The folders whose pages hold the checked blocks, from the repository folder. */
const DOC_ROOTS: readonly DocRoot[] = [
  { path: "website/src/content/docs/typescript", presence: "required" },
  { path: "clients/typescript/perennial/.agents/skills/perennial", presence: "required" },
];

/** The docs files that stand outside the roots, from the repository folder: the READMEs of the packages. */
const DOC_FILES: readonly string[] = ["clients/typescript/perennial/README.md", "clients/typescript/eslint-plugin/README.md"];

/** The exit status of a run. */
export type Verdict = "passed" | "refused" | "toolFailed";

const EXIT_STATUS: Readonly<Record<Verdict, number>> = { passed: 0, refused: 1, toolFailed: 2 };

/** `count word`, with the plural of `word` for a count other than 1. */
function counted(count: number, word: string): string {
  return `${count} ${word}${count === 1 ? "" : "s"}`;
}

function worse(first: Verdict, second: Verdict): Verdict {
  return EXIT_STATUS[first] >= EXIT_STATUS[second] ? first : second;
}

/** The pages of every root, each root printed; `refused` when a root does not read. */
function rootPages(repositoryDir: string): readonly Page[] | "refused" {
  const pages: Page[] = [];

  for (const root of DOC_ROOTS) {
    const read = readDocRoot(repositoryDir, root);

    if (!read.ok) {
      console.error(walkFailedText(read.error));

      return "refused";
    }

    switch (read.value.state) {
      case "absent":
        console.log(`${root.path}: no folder`);
        break;
      case "read":
        console.log(`${root.path}: ${counted(read.value.pages.length, "page")}`);

        if (root.presence === "required" && read.value.pages.length === 0) {
          console.error(`${root.path}: no pages in required docs root`);

          return "refused";
        }

        pages.push(...read.value.pages);
        break;
    }
  }

  for (const path of DOC_FILES) {
    const read = readDocFile(repositoryDir, path);

    if (!read.ok) {
      console.error(walkFailedText(read.error));

      return "refused";
    }

    console.log(`${path}: 1 page`);
    pages.push(read.value);
  }

  return pages;
}

function printBlocks(extracted: ExtractedPages): void {
  const skipCounts = SKIP_KINDS.map((kind) => `${extracted.skipped.filter((block) => block.skip === kind).length} ${kind}`);

  console.log(
    `${counted(extracted.checkedBlocks, "checked block")}, ` +
      `${counted(extracted.skipped.length, "skipped block")} (${skipCounts.join(", ")})`,
  );

  for (const block of extracted.skipped.filter((skipped) => skipped.skip === "defect")) {
    console.log(`${block.page}:${block.fenceLine}: skipped as a docs defect: ${block.reason}`);
  }
}

/** Prints the problems of a compiler run; its verdict. */
function runVerdict(run: CompilerRun, fileCount: number): Verdict {
  switch (run.state) {
    case "notCompiled":
      console.error(compileFailedText(run.compiler.name, run.failure));

      return "toolFailed";
    case "compiled":
      for (const problem of run.problems) {
        console.error(`${run.compiler.name}: ${blockProblemText(problem)}`);
      }

      const failingPages = [...new Set(run.problems.map((problem) => (problem.kind === "Diagnostic" ? problem.page : problem.file)))];

      for (const failingPage of failingPages) {
        console.log(`FAIL ${run.compiler.name}: ${failingPage}`);
      }

      console.log(
        `${run.compiler.name}: ${counted(fileCount, "file")}: ${run.problems.length === 0 ? "passed" : `failed, ${counted(run.problems.length, "problem")} on ${counted(failingPages.length, "page")}`}`,
      );

      return run.problems.length === 0 ? "passed" : "refused";
  }
}

/** Prints the report; its verdict. */
export function reportVerdict(report: CheckReport): Verdict {
  printBlocks(report.extracted);

  switch (report.state) {
    case "nothingToCompile":
      console.error("no block to compile");

      return "refused";
    case "compiled":
      return report.runs.map((run) => runVerdict(run, report.extracted.files.length)).reduce(worse, "passed");
  }
}

export function main(repositoryDir: string): Verdict {
  const pages = rootPages(repositoryDir);

  if (pages === "refused") {
    return "refused";
  }

  const report = checkPages(pages);

  if (report.ok) {
    return reportVerdict(report.value);
  }

  switch (report.error.kind) {
    case "PagesRefused":
      for (const { page, error } of report.error.errors) {
        console.error(extractErrorText(page, error));
      }

      return "refused";
    case "WorkFolderNotWritten":
    case "PackageMissing":
      console.error(compileSetupFailedText(report.error));

      return "toolFailed";
  }
}

if (import.meta.main) {
  process.exitCode = EXIT_STATUS[main(process.argv[2] ?? OWN_REPOSITORY_DIR)];
}
