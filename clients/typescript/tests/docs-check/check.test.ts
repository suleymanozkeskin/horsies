import { describe, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { checkPages, COMPILERS, problemsOf } from "./check.ts";
import type { Page } from "./pages.ts";
import { programFiles } from "./program.ts";
import { main, reportVerdict } from "./run.ts";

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

describe("reportVerdict and empty checks", () => {
  test("nothingToCompile refuses when there are no pages or no checkable blocks", () => {
    const noPages = checkPages([], []);

    expect(noPages.ok && noPages.value.state).toBe("nothingToCompile");

    if (!noPages.ok) {
      throw new Error("expected nothingToCompile report");
    }

    expect(reportVerdict(noPages.value)).toBe("refused");

    const noBlocks = checkPages([page("docs/typescript/empty.md", "No code.\n")], []);

    expect(noBlocks.ok && noBlocks.value.state).toBe("nothingToCompile");

    if (!noBlocks.ok) {
      throw new Error("expected nothingToCompile report");
    }

    expect(reportVerdict(noBlocks.value)).toBe("refused");

    const skippedPage = page("docs/typescript/skipped.md", "<!-- ts-check: skip partial -- no context -->\n```ts\nconst x = 1;\n```\n");
    const allSkipped = checkPages([skippedPage], []);

    expect(allSkipped.ok && allSkipped.value.state).toBe("nothingToCompile");

    if (!allSkipped.ok) {
      throw new Error("expected nothingToCompile report");
    }

    expect(reportVerdict(allSkipped.value)).toBe("refused");
  });

  test("main refuses when a required docs root has no pages", () => {
    const repository = mkdtempSync(join(tmpdir(), "perennial-docs-run-test-"));

    try {
      mkdirSync(join(repository, "website/src/content/docs/typescript"), { recursive: true });
      mkdirSync(join(repository, "clients/typescript/perennial/.agents/skills/perennial"), { recursive: true });
      mkdirSync(join(repository, "clients/typescript/eslint-plugin"), { recursive: true });
      writeFileSync(join(repository, "clients/typescript/perennial/.agents/skills/perennial/SKILL.md"), "```ts\nconst a = 1;\nexport { a };\n```\n");
      writeFileSync(join(repository, "clients/typescript/perennial/README.md"), "No code.\n");
      writeFileSync(join(repository, "clients/typescript/eslint-plugin/README.md"), "No code.\n");

      expect(main(repository)).toBe("refused");
    } finally {
      rmSync(repository, { recursive: true, force: true });
    }
  });

  test("main refuses when all pages have no checkable blocks", () => {
    const repository = mkdtempSync(join(tmpdir(), "perennial-docs-run-test-"));

    try {
      mkdirSync(join(repository, "website/src/content/docs/typescript"), { recursive: true });
      mkdirSync(join(repository, "clients/typescript/perennial/.agents/skills/perennial"), { recursive: true });
      mkdirSync(join(repository, "clients/typescript/eslint-plugin"), { recursive: true });
      writeFileSync(join(repository, "website/src/content/docs/typescript/index.md"), "No code.\n");
      writeFileSync(join(repository, "clients/typescript/perennial/.agents/skills/perennial/SKILL.md"), "No code.\n");
      writeFileSync(join(repository, "clients/typescript/perennial/README.md"), "No code.\n");
      writeFileSync(join(repository, "clients/typescript/eslint-plugin/README.md"), "No code.\n");

      expect(main(repository)).toBe("refused");
    } finally {
      rmSync(repository, { recursive: true, force: true });
    }
  });
});
