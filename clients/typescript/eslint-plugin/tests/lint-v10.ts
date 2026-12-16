// Runs the real `horsies/no-dropped-result` rule over TypeScript files against the real client types.
// Usage: node eslint-plugin/tests/lint-v10.ts <file-or-folder>...  (prints `file:line ruleId messageId` per report).
// Exit status: 0 no report, 1 reports, 2 a file did not lint.

import { mkdtempSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { ESLint } from "eslint";

import { lintConfig } from "../lint-config.ts";

const TS_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const V10_ROOT = path.resolve(TS_ROOT, "../../../../roadmap/durable-execution/redesign/api/v10");

function collect(target: string): string[] {
  if (!statSync(target).isDirectory()) {
    return [target];
  }

  return readdirSync(target)
    .filter((entry) => entry !== "node_modules")
    .flatMap((entry) => collect(path.join(target, entry)));
}

export interface LintReport {
  readonly file: string;
  readonly line: number;
  readonly messageId: string;
}

/** Lints `files` with the real rule. Returns the reports, or throws when a file does not lint. */
export async function lintFiles(files: readonly string[]): Promise<LintReport[]> {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "horsies-lint-v10-"));

  try {
    const tsconfig = path.join(tmp, "tsconfig.json");

    writeFileSync(
      tsconfig,
      JSON.stringify({
        compilerOptions: {
          target: "ES2022",
          lib: ["ES2022", "ESNext.Disposable"],
          module: "ESNext",
          moduleResolution: "bundler",
          allowImportingTsExtensions: true,
          paths: { horsies: [path.join(TS_ROOT, "horsies/src/index.ts")], pg: [path.join(V10_ROOT, "typescript/pg.d.ts")] },
          strict: true,
          exactOptionalPropertyTypes: true,
          noEmit: true,
          skipLibCheck: true,
          typeRoots: [path.join(TS_ROOT, "node_modules/@types")],
          types: ["node"],
        },
        files: [...files],
      }),
    );

    const eslint = new ESLint({
      cwd: path.parse(TS_ROOT).root,
      overrideConfigFile: true,
      overrideConfig: lintConfig({ kind: "projects", rootDir: tmp, tsconfigFiles: [tsconfig] }),
    });

    const results = await eslint.lintFiles([...files]);
    const reports: LintReport[] = [];

    for (const result of results) {
      for (const message of result.messages) {
        if (message.fatal === true) {
          throw new Error(`${result.filePath}: ${message.message}`);
        }

        if (message.ruleId === "horsies/no-dropped-result") {
          reports.push({ file: result.filePath, line: message.line, messageId: message.messageId ?? "" });
        }
      }
    }

    return reports;
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const files = process.argv.slice(2).flatMap(collect).filter((f) => f.endsWith(".ts"));
  const reports = await lintFiles(files);

  for (const r of reports) {
    console.log(`${r.file}:${r.line} ${r.messageId}`);
  }

  process.exit(reports.length === 0 ? 0 : 1);
}
