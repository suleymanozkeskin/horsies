import { describe, expect, test } from "bun:test";

import { checkPages, COMPILERS, problemsOf } from "./check.ts";
import type { Page } from "./pages.ts";
import { programFiles } from "./program.ts";

const PAGE = "docs/typescript/page.md";

function page(path: string, text: string): Page {
  return { path, kind: "md", text };
}

describe("problemsOf", () => {
  test("a compiler line in a block file is a diagnostic at its page line; a line elsewhere is outside the blocks", () => {
    const files = programFiles(0, PAGE, [{ fenceLine: 5, mode: { kind: "chained" }, title: { kind: "untitled" }, code: ["const a: number = 'x';"] }]);
    const [file] = files;

    const output = [
      `blocks/${file?.name}(2,7): error TS2322: Type 'string' is not assignable to type 'number'.`,
      "../elsewhere/source.ts(4,1): error TS2304: Cannot find name 'x'.",
    ].join("\n");

    expect(problemsOf(output, "/work/blocks", files)).toEqual([
      { kind: "Diagnostic", page: PAGE, line: 6, code: "TS2322", message: "Type 'string' is not assignable to type 'number'." },
      { kind: "OutsideBlocks", file: "../elsewhere/source.ts", line: 4, code: "TS2304", message: "Cannot find name 'x'." },
    ]);
  });
});

describe("checkPages: a live compile with each compiler", () => {
  const [floorless] = COMPILERS;

  test("a correct block passes; a block with a wrong type is reported at its page line", () => {
    const good = page("docs/typescript/good.md", "```ts\nconst a: number = 1;\nexport { a };\n```\n");
    const bad = page("docs/typescript/bad.md", "Text.\n\n```ts\nconst a: number = 'x';\n```\n");
    const report = checkPages([good, bad], floorless === undefined ? [] : [floorless]);

    expect(report.ok).toBe(true);

    if (!report.ok || report.value.state !== "compiled") {
      throw new Error("the check did not compile");
    }

    const [run] = report.value.runs;

    expect(run?.state === "compiled" && run.problems.map((problem) => (problem.kind === "Diagnostic" ? [problem.page, problem.line, problem.code] : []))).toEqual([
      ["docs/typescript/bad.md", 4, "TS2322"],
    ]);
  }, 120_000);

  test("a block of the client's API compiles against the client's source", () => {
    const text = '```ts\nimport { Definitions } from "perennial-engine";\nexport const definitions = Definitions;\n```\n';
    const report = checkPages([page("docs/typescript/api.md", text)], floorless === undefined ? [] : [floorless]);

    expect(report.ok && report.value.state === "compiled" && report.value.runs.map((run) => run.state === "compiled" && run.problems)).toEqual([[]]);
  }, 120_000);

  test("a page that does not read stops the check before any compile", () => {
    const report = checkPages([page("docs/typescript/broken.md", "<!-- ts-check: skip -->\n```ts\n```\n")], []);

    expect(report).toEqual({ ok: false, error: { kind: "PagesRefused", errors: [{ page: "docs/typescript/broken.md", error: { kind: "SkipWithoutKind", line: 1 } }] } });
  });
});
