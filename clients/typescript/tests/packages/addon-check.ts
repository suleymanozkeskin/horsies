// The load check of one built addon file, on the runtime that runs this script (Node 26 or Bun 1.4):
//
//   node tests/packages/addon-check.ts <absolute path of the .node file>
//   bun tests/packages/addon-check.ts <absolute path of the .node file>
//
// The file opens with `process.dlopen`, the export object has every export that the client calls and no test-only
// export, and `baselineSqlFileTexts()` answers (a call that starts no core and connects to no database). Exit status: 0 when every check passes; 1 when a check fails; 2 when the argument is not an absolute path.

import { isAbsolute } from "node:path";

import { openAddonFile } from "../../perennial/src/native/addon-file.ts";
import { baselineAnswerProblem, missingExportsIn, testOnlyExportsIn } from "./addon-exports.ts";

/** The name and version of the runtime that runs this script. */
function runtimeText(): string {
  const bun = process.versions["bun"];

  return bun === undefined ? `node ${process.version}` : `bun ${bun}`;
}

/** The answer problem of `baselineSqlFileTexts()`. Effects: calls the function, which starts no core. */
function baselineProblem(exports: object): readonly string[] {
  const call = (exports as { readonly baselineSqlFileTexts?: () => unknown }).baselineSqlFileTexts;

  if (typeof call !== "function") {
    return [];
  }

  let problem: string | "none";

  try {
    problem = baselineAnswerProblem(call());
  } catch (cause) {
    problem = `baselineSqlFileTexts() did not answer: ${cause instanceof Error ? cause.message : String(cause)}`;
  }

  return problem === "none" ? [] : [problem];
}

/** The problems of the loaded export object. Effects: as `baselineProblem`. */
function exportProblems(exports: object): readonly string[] {
  return [
    ...testOnlyExportsIn(exports).map((name) => `the addon exports the test-only ${name}`),
    ...missingExportsIn(exports).map((name) => `the addon lacks the export ${name}`),
    ...baselineProblem(exports),
  ];
}

/** Run the check; the exit status. Effects: opens the addon file; writes stdout and stderr. */
function main(args: readonly string[]): number {
  const [path] = args;

  if (args.length !== 1 || path === undefined || !isAbsolute(path)) {
    console.error("give one argument: the absolute path of the .node file");

    return 2;
  }

  const opened = openAddonFile(path);

  if (opened.kind === "openFailed") {
    console.error(`FAIL (${runtimeText()}): ${path} did not open: ${opened.cause}`);

    return 1;
  }

  const problems = exportProblems(opened.exports);

  for (const problem of problems) {
    console.error(`FAIL (${runtimeText()}): ${problem}`);
  }

  if (problems.length > 0) {
    return 1;
  }

  console.log(`OK (${runtimeText()}): ${path} loads, has every required export, no test-only export`);

  return 0;
}

process.exitCode = main(process.argv.slice(2));
