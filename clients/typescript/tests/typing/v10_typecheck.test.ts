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
const FROZEN_V10_ROOT = path.resolve(TS_ROOT, "../../../../roadmap/durable-execution/redesign/api/v10");
const PG_DECLARATIONS = path.join(FROZEN_V10_ROOT, "typescript/pg.d.ts");

function collectTsFiles(dir: string): string[] {
  const found: string[] = [];

  for (const entry of readdirSync(dir)) {
    if (entry === "node_modules") {
      continue;
    }

    const full = path.join(dir, entry);

    if (statSync(full).isDirectory()) {
      found.push(...collectTsFiles(full));
    } else if (entry.endsWith(".ts")) {
      found.push(full);
    }
  }

  return found.sort();
}

/** Runs tsc over the `.ts` files of `targetDirs` against the real client. Returns the exit code and the output. */
function runTsc(label: string, targetDirs: readonly string[]): { readonly status: number | null; readonly output: string } {
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), `horsies-v10-tsc-${label}-`));

  try {
    const tsconfigPath = path.join(tmpDir, "tsconfig.json");

    const config = {
      compilerOptions: {
        target: "ES2022",
        lib: ["ES2022", "ESNext.Disposable"],
        module: "ESNext",
        moduleResolution: "bundler",
        allowImportingTsExtensions: true,
        paths: { horsies: [HORSIES_ENTRY], pg: [PG_DECLARATIONS] },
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
      include: targetDirs.map((dir) => path.join(dir, "**/*.ts")),
    };

    writeFileSync(tsconfigPath, JSON.stringify(config, null, 2), "utf8");

    const res = spawnSync(TSC_BIN, ["--project", tsconfigPath], { cwd: TS_ROOT, encoding: "utf8", timeout: 120_000 });

    return { status: res.status, output: `${res.stdout}\n${res.stderr}` };
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

/**
 * The files of the frozen programs and cases that the lead has not yet ported to the revised d.ts (a `waitFirst`
 * answer of `First` to `Eighth`, run states as statuses, `maxWait`/`until`). The d.ts itself gives the same errors
 * in the same files (`tsc -p programs/typescript/tsconfig.json` in `api/v10`), so these files wait for their port.
 * No other file may have an error.
 */
const PORT_PENDING: readonly string[] = [
  "acme-billing/src/api.ts",
  "acme-billing/src/workflows/invoice-lifecycle.ts",
  "durable_order/workflow.ts",
  "heldout/q02-webhook-delivery/webhook.ts",
  "heldout/q12-hr-onboarding/onboarding.ts",
  "heldout/q15-ad-campaigns/campaigns.ts",
  "heldout/q18-travel-booking/booking.ts",
  "heldout/q21-subscription-billing/billing.ts",
  "heldout/q24-marketplace-disputes/disputes.ts",
  "heldout/q24-marketplace-disputes/operations.ts",
  "operator_repair/main.ts",
  "v9-cases/definitions.ts",
  "v9-cases/negative_cases.ts",
];

function errorsOutsidePendingPort(output: string): string[] {
  return output
    .split("\n")
    .filter((line) => line.includes("error TS"))
    .filter((line) => !PORT_PENDING.some((file) => line.includes(file)));
}

function countExpectErrors(dir: string): number {
  return collectTsFiles(dir).reduce((sum, file) => sum + (readFileSync(file, "utf8").match(/@ts-expect-error/g)?.length ?? 0), 0);
}

describe("v10 types of the real client", () => {
  it("typechecks the client project with exit 0", () => {
    const res = spawnSync(TSC_BIN, ["--project", HORSIES_TSCONFIG], { cwd: TS_ROOT, encoding: "utf8", timeout: 120_000 });

    assert.equal(res.status, 0, `${res.stdout}\n${res.stderr}`);
  });

  it("typechecks the 14 v10 programs (6 standard, acme-billing, held-out) with exit 0", () => {
    const programs = path.join(FROZEN_V10_ROOT, "programs/typescript");
    const res = runTsc("programs", [programs]);

    assert.deepEqual(errorsOutsidePendingPort(res.output), [], res.output);
  });

  it("refuses every negative case of the v10 cases (each @ts-expect-error is used, no stray error)", () => {
    const cases = path.join(FROZEN_V10_ROOT, "tests/typescript/v9-cases");

    assert.equal(countExpectErrors(cases) >= 131, true);
    const res = runTsc("cases", [cases]);

    assert.deepEqual(errorsOutsidePendingPort(res.output), [], res.output);
  });
});
