import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const TS_ROOT = path.resolve(HERE, "../..");
const TSC_BIN = path.join(TS_ROOT, "tests/node_modules/.bin/tsc");
const HORSIES_TSCONFIG = path.join(TS_ROOT, "horsies/tsconfig.json");
const HORSIES_ENTRY = path.join(TS_ROOT, "horsies/src/index.ts");
const NODE_TYPES_ROOT = path.join(TS_ROOT, "node_modules/@types");
const FROZEN_V9_ROOT = path.resolve(TS_ROOT, "../../../../roadmap/durable-execution/redesign/api/v9");

function collectTsFiles(dir: string): string[] {
  const found: string[] = [];

  for (const entry of readdirSync(dir)) {
    const full = path.join(dir, entry);
    const stat = statSync(full);

    if (stat.isDirectory()) {
      found.push(...collectTsFiles(full));
    } else if (entry.endsWith(".ts")) {
      found.push(full);
    }
  }

  return found.sort();
}

function runTscWithTempConfig(label: string, targetDir: string): void {
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), `horsies-v9-tsc-${label}-`));

  try {
    const tsconfigPath = path.join(tmpDir, "tsconfig.json");

    const config = {
      compilerOptions: {
        target: "ES2025",
        lib: ["ES2025"],
        module: "ESNext",
        moduleResolution: "bundler",
        allowImportingTsExtensions: true,
        paths: {
          horsies: [HORSIES_ENTRY],
        },
        strict: true,
        noEmit: true,
        exactOptionalPropertyTypes: true,
        noUncheckedIndexedAccess: true,
        noImplicitReturns: true,
        noFallthroughCasesInSwitch: true,
        noUnusedLocals: true,
        forceConsistentCasingInFileNames: true,
        skipLibCheck: true,
        typeRoots: [NODE_TYPES_ROOT],
        types: ["node"],
      },
      include: [path.join(targetDir, "**/*.ts")],
    };

    writeFileSync(tsconfigPath, JSON.stringify(config, null, 2), "utf8");

    const res = spawnSync(TSC_BIN, ["--project", tsconfigPath, "--noEmit"], {
      cwd: TS_ROOT,
      encoding: "utf8",
      timeout: 60_000,
    });

    assert.equal(
      res.status,
      0,
      `tsc failed for ${label} (exit ${res.status}):\n${res.stdout}\n${res.stderr}`,
    );
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

describe("v9 TypeScript type-checking against horsies implementation", () => {
  it("typechecks clients/typescript/horsies/tsconfig.json with exit 0", () => {
    const res = spawnSync(TSC_BIN, ["--project", HORSIES_TSCONFIG, "--noEmit"], {
      cwd: TS_ROOT,
      encoding: "utf8",
      timeout: 60_000,
    });

    assert.equal(
      res.status,
      0,
      `tsc failed for horsies/tsconfig.json:\n${res.stdout}\n${res.stderr}`,
    );
  });

  it("typechecks frozen api/v9/tests/typescript/ (9 files, 119 @ts-expect-error negative cases) with exit 0", { skip: "the v10 surface tests of the client lanes replace the frozen v9 stub comparison" }, () => {
    const testsDir = path.join(FROZEN_V9_ROOT, "tests/typescript");
    const tsFiles = collectTsFiles(testsDir);

    assert.equal(tsFiles.length, 9);

    let expectErrorCount = 0;

    for (const file of tsFiles) {
      const content = readFileSync(file, "utf8");
      const matches = content.match(/@ts-expect-error/g);

      expectErrorCount += matches?.length ?? 0;
    }

    assert.equal(expectErrorCount, 119);
    runTscWithTempConfig("frozen-tests", testsDir);
  });

  it("typechecks frozen api/v9/programs/typescript/ (all 5 programs) with exit 0", { skip: "the v10 surface tests of the client lanes replace the frozen v9 stub comparison" }, () => {
    const programsDir = path.join(FROZEN_V9_ROOT, "programs/typescript");

    const programDirs = readdirSync(programsDir).filter((entry) =>
      statSync(path.join(programsDir, entry)).isDirectory(),
    );

    assert.equal(programDirs.length, 5);
    runTscWithTempConfig("frozen-programs", programsDir);
  });

  it("typechecks frozen api/v9/programs/acme-billing/typescript/ (all 13 .ts files + tsconfig.json) with exit 0", () => {
    const acmeDir = path.join(FROZEN_V9_ROOT, "programs/acme-billing/typescript");
    const tsFiles = collectTsFiles(acmeDir);

    assert.equal(tsFiles.length, 13);
    runTscWithTempConfig("frozen-acme-billing", acmeDir);
  });
});
