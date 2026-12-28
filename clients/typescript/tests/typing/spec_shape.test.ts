import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const TS_ROOT = path.resolve(HERE, "../..");
const TSC_BIN = path.join(TS_ROOT, "tests/node_modules/.bin/tsc");
const PERENNIAL_ENTRY = path.join(TS_ROOT, "perennial/src/index.ts");
const PERENNIAL_SETS = path.join(TS_ROOT, "perennial/src/sets.ts");
const NODE_TYPES_ROOT = path.join(TS_ROOT, "node_modules/@types");
const SPEC_ROOT = path.resolve(TS_ROOT, "../../spec");
const NEGATIVE_CASE_DIR = path.join(SPEC_ROOT, "tests/typescript/shape");
const PG_DECLARATIONS = path.join(SPEC_ROOT, "typescript/pg.d.ts");

interface Diagnostic {
  readonly file: string;
  readonly line: number;
  readonly code: string;
}

/** Runs tsc on one shape file against the real client. */
function runNegativeCase(file: string): { readonly status: number | null; readonly diagnostics: Diagnostic[]; readonly output: string } {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "perennial-v10-shape-"));

  try {
    const config = {
      compilerOptions: {
        target: "ES2022",
        lib: ["ES2022", "ESNext.Disposable"],
        module: "ESNext",
        moduleResolution: "bundler",
        allowImportingTsExtensions: true,
        paths: { "perennial-engine": [PERENNIAL_ENTRY], "perennial-engine/sets": [PERENNIAL_SETS], pg: [PG_DECLARATIONS] },
        strict: true,
        noEmit: true,
        exactOptionalPropertyTypes: true,
        noUncheckedIndexedAccess: true,
        noImplicitReturns: true,
        noFallthroughCasesInSwitch: true,
        noImplicitOverride: true,
        noPropertyAccessFromIndexSignature: true,
        verbatimModuleSyntax: true,
        isolatedModules: true,
        skipLibCheck: true,
        typeRoots: [NODE_TYPES_ROOT],
        types: ["node"],
      },
      files: [path.join(NEGATIVE_CASE_DIR, file)],
    };

    const configPath = path.join(tmp, "tsconfig.json");

    writeFileSync(configPath, JSON.stringify(config), "utf8");

    const res = spawnSync(TSC_BIN, ["-p", configPath, "--pretty", "false"], { cwd: TS_ROOT, encoding: "utf8", timeout: 120_000 });
    const output = `${res.stdout}\n${res.stderr}`;
    const diagnostics: Diagnostic[] = [];

    for (const line of output.split("\n")) {
      const match = /^(.*)\((\d+),\d+\): error (TS\d+)/.exec(line);

      if (match !== null) {
        diagnostics.push({ file: path.basename(match[1] ?? ""), line: Number(match[2]), code: match[3] ?? "" });
      }
    }

    return { status: res.status, diagnostics, output };
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
}

/** The "line code" pairs of the `// expect:` markers. */
function expectedOf(file: string): Map<number, readonly string[]> {
  const expected = new Map<number, readonly string[]>();

  readFileSync(path.join(NEGATIVE_CASE_DIR, file), "utf8")
    .split("\n")
    .forEach((text, index) => {
      const match = /\/\/ expect: ((?:TS\d+|ANY)(?: (?:TS\d+|ANY))*)/.exec(text);

      if (match !== null) {
        expected.set(index + 1, (match[1] ?? "").split(" "));
      }
    });

  return expected;
}

const NEGATIVE: readonly string[] = [
  "n1-missing-answer.ts",
  "n2-no-shared-arm.ts",
  "n4-short-form-new-error.ts",
  "n5-request-end-graph.ts",
  "n6-keyed-batch-item.ts",
  "n7-maybe-is-not-not.ts",
];

describe("v10 shape tests against the real client", () => {
  it("the control is accepted", () => {
    const res = runNegativeCase("fixture.ts");

    assert.equal(res.status, 0, res.output);
  });

  it("n3 (a dropped outcome) is accepted by tsc; the lint rule refuses it", () => {
    const res = runNegativeCase("n3-dropped-outcome.ts");

    assert.equal(res.status, 0, res.output);
  });

  for (const file of NEGATIVE) {
    it(`${file} is refused on exactly the marked lines with the marked codes`, () => {
      const res = runNegativeCase(file);
      const expected = expectedOf(file);

      assert.notEqual(res.status, 0, "tsc accepted the file");

      for (const [line, codes] of expected) {
        for (const code of codes) {
          const found = res.diagnostics.some((d) => d.file === file && d.line === line && (code === "ANY" || d.code === code));

          assert.equal(found, true, `line ${line} has no ${code}\n${res.output}`);
        }
      }

      for (const d of res.diagnostics) {
        const marked = d.file === file && (expected.get(d.line) ?? []).some((c) => c === "ANY" || c === d.code);

        assert.equal(marked, true, `unexpected ${d.file}:${d.line} ${d.code}\n${res.output}`);
      }
    });
  }
});
