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
const PERENNIAL_TSCONFIG = path.join(TS_ROOT, "perennial/tsconfig.json");
const PERENNIAL_ENTRY = path.join(TS_ROOT, "perennial/src/index.ts");
const PERENNIAL_SETS = path.join(TS_ROOT, "perennial/src/sets.ts");
const NODE_TYPES_ROOT = path.join(TS_ROOT, "node_modules/@types");
const SPEC_ROOT = path.resolve(TS_ROOT, "../../spec");
const PG_DECLARATIONS = path.join(SPEC_ROOT, "typescript/pg.d.ts");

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
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), `perennial-v10-tsc-${label}-`));

  try {
    const tsconfigPath = path.join(tmpDir, "tsconfig.json");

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
      include: targetDirs.map((dir) => path.join(dir, "**/*.ts")),
    };

    writeFileSync(tsconfigPath, JSON.stringify(config, null, 2), "utf8");

    const res = spawnSync(TSC_BIN, ["--project", tsconfigPath], { cwd: TS_ROOT, encoding: "utf8", timeout: 120_000 });

    return { status: res.status, output: `${res.stdout}\n${res.stderr}` };
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

function countExpectErrors(dir: string): number {
  return collectTsFiles(dir).reduce((sum, file) => sum + (readFileSync(file, "utf8").match(/@ts-expect-error/g)?.length ?? 0), 0);
}

/** The task and the three cases of the Maybe rule. `NEG v10-28`, `NEG v10-29` and the keyed control. */
const MAYBE_RULE_SOURCE = `
import { defineTask, Duration, h, implement, ok, Once, Queue, Retention, Retry, type TaskResult } from "perennial-engine";

const notify = defineTask({
  name: "notify",
  input: h.object({ orderId: h.string() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  queue: Queue.DEFAULT,
  timeout: Duration.seconds(5),
  retry: Retry.none(),
  retention: Retention.forever(),
});

export const returnsUnkeyedMaybeBody = implement(notify, async (attempt, input): Promise<TaskResult<null>> => {
  const sent = await attempt.app.send(notify, input);
  if (sent.kind === "SENT") return ok(null);
  // @ts-expect-error NEG v10-28: an unkeyed MAYBE_SENT is not a task result.
  return sent;
});

export const returnsKeyedMaybeBody = implement(notify, async (attempt, input): Promise<TaskResult<null>> => {
  const sent = await attempt.app.sendKeyed(notify, input, { key: Once("k", { keep: Duration.days(1) }) });
  if (sent.kind === "SENT" || sent.kind === "ALREADY_SENT" || sent.kind === "KEY_CONFLICT") return ok(null);
  return sent;
});

export const retryNamesUnhandledMaybe = Retry.fixed({
  maxAttempts: 3,
  delay: Duration.seconds(1),
  // @ts-expect-error NEG v10-29: a retry policy never names UNHANDLED_MAYBE_OUTCOME.
  on: ["UNHANDLED_MAYBE_OUTCOME"],
});

export const retryNamesExponentialUnhandledMaybe = Retry.exponential({
  maxAttempts: 3,
  base: Duration.seconds(1),
  maxDelay: Duration.seconds(8),
  jitterPct: 0,
  // @ts-expect-error NEG v10-29: the exponential form refuses it too.
  on: ["UNHANDLED_MAYBE_OUTCOME"],
});

export const retryNamesRunLimitFull = Retry.fixed({
  maxAttempts: 3,
  delay: Duration.seconds(1),
  // @ts-expect-error NEG v10-48: a retry policy names no code that the check refuses.
  on: ["RUN_LIMIT_FULL", "UNHANDLED_EXCEPTION"],
});

export const retryNamesFailedOutcome = Retry.fixed({
  maxAttempts: 3,
  delay: Duration.seconds(1),
  on: ["UNHANDLED_FAILED_OUTCOME", "FAILED_OUTCOME_RETURNED"],
});
`;

/** Runs tsc over one source file against the real client. */
function runTscOnSource(label: string, source: string): { readonly status: number | null; readonly output: string } {
  const dir = mkdtempSync(path.join(os.tmpdir(), `perennial-v10-src-${label}-`));

  try {
    writeFileSync(path.join(dir, "case.ts"), source, "utf8");

    return runTsc(label, [dir]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

describe("v10 types of the real client", () => {
  it("typechecks the client project with exit 0", () => {
    const res = spawnSync(TSC_BIN, ["--project", PERENNIAL_TSCONFIG], { cwd: TS_ROOT, encoding: "utf8", timeout: 120_000 });

    assert.equal(res.status, 0, `${res.stdout}\n${res.stderr}`);
  });

  it("typechecks the 14 v10 programs (6 standard, acme-billing, held-out) with exit 0", () => {
    const programs = path.join(SPEC_ROOT, "programs/typescript");
    const res = runTsc("programs", [programs]);

    assert.equal(res.status, 0, res.output);
  });

  it("refuses every negative case of the v10 cases (each @ts-expect-error is used, no stray error)", () => {
    const cases = path.join(SPEC_ROOT, "tests/typescript/negative_cases");

    assert.equal(countExpectErrors(cases) >= 148, true);
    const res = runTsc("cases", [cases]);

    assert.equal(res.status, 0, res.output);
  });

  it("holds v10-30 and v10-31 (a run read on a step with no run, and on a step whose run is not made yet) and the client refuses both", () => {
    const cases = path.join(SPEC_ROOT, "tests/typescript/negative_cases");

    const source = collectTsFiles(cases)
      .map((file) => readFileSync(file, "utf8"))
      .join("\n");

    for (const caseId of ["v10-30", "v10-31"]) {
      assert.equal(source.includes(`@ts-expect-error NEG ${caseId}:`), true, `the case ${caseId} is missing`);
    }

    const res = runTsc("step-run-cases", [cases]);

    assert.equal(res.status, 0, res.output);
  });

  it("refuses v10-28 and v10-29 and accepts the keyed Maybe and the other built-in codes (the Maybe rule)", () => {
    const res = runTscOnSource("maybe-rule", MAYBE_RULE_SOURCE);

    assert.equal(res.status, 0, res.output);
  });
});
