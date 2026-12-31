import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import * as catalog from "../../perennial/src/_catalog/catalog.ts";
import {
  CLIENT_DEFAULTS,
  CLUSTER_BATCHES_AT_ONCE,
  CLUSTER_INCIDENT_RECORDS_SECONDS,
  CLUSTER_LOCK_ENTRIES_FOR_OTHER_APPS,
  CLUSTER_REPEAT_RECORDS_SECONDS,
  CLUSTER_STORED_VALUE_LIMIT_BYTES,
  CLUSTER_WORKER_SNAPSHOTS_SECONDS,
  DATABASE_ACQUIRE_TIMEOUT_SECONDS,
  DATABASE_POOL_SIZE,
  DATABASE_RECYCLE_AFTER_SECONDS,
  DATABASE_TCP_USER_TIMEOUT_SECONDS,
  GRAPH_BLUEPRINT_DATA_VERSION,
  SCHEDULER_CHECK_INTERVAL_SECONDS,
  WORKER_BEAT_INTERVAL_SECONDS,
  WORKER_CLAIM_LEASE_SECONDS,
  WORKER_LIVENESS_MARGIN_SECONDS,
  WORKER_SELF_STOP_AFTER_SECONDS,
  WORKER_SHUTDOWN_WAIT_LIMIT_SECONDS,
  WORKFLOW_MAX_STEPS_PER_SEGMENT,
  WORKFLOW_POLICY_LINGER_SECONDS,
  WORKFLOW_POLICY_WAKE_UP_TIME_LIMIT_SECONDS,
  WORKFLOW_POLICY_WAKE_UP_TIME_SLICE_SECONDS,
} from "../../perennial/src/_catalog/defaults.ts";
import type { FireRefusalNotice } from "../../perennial/src/_catalog/events.ts";
import { PACKAGE_VERSION } from "../../perennial/src/_catalog/package_version.ts";
import type { ListScheduleFiresAnsEntriesItemKindRefused } from "../../perennial/src/_catalog/wire_ops.ts";
import type { FireRefusalCode } from "../../perennial/src/index.ts";
import * as perennial from "../../perennial/src/index.ts";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const TS_ROOT = path.resolve(HERE, "../..");
const PERENNIAL_ROOT = path.join(TS_ROOT, "perennial");

const FROZEN_DTS_PATH = path.resolve(
  TS_ROOT,
  "../../spec/typescript/perennial.d.ts",
);

function parseFrozenRuntimeExports(source: string): string[] {
  const names = new Set<string>();
  const re = /^export declare (?:const|function|class) ([A-Za-z0-9_]+)/gm;

  for (const match of source.matchAll(re)) {
    const name = match[1];

    if (name !== undefined) {
      names.add(name);
    }
  }

  return [...names].sort();
}

function parseFrozenTypeExports(source: string): string[] {
  const names = new Set<string>();
  const re = /^export (?:declare )?(?:interface|type|const|function|class|namespace) ([A-Za-z0-9_]+)/gm;

  for (const match of source.matchAll(re)) {
    const name = match[1];

    if (name !== undefined) {
      names.add(name);
    }
  }

  return [...names].sort();
}

/**
 * The members of each union that `source` declares as a type, by the name of the type: their texts with no white space, sorted.
 * A `|` inside brackets or quotes ends no member. A type that is no union has one member.
 */
function parseTypeMembers(source: string): Map<string, string[]> {
  const code = source.replace(/\/\*[\s\S]*?\*\//g, "").replace(/(^|\s)\/\/[^\n]*/g, "$1");
  const members = new Map<string, string[]>();

  for (const match of code.matchAll(/^export type (\w+)/gm)) {
    const found: string[] = [];
    let member = "";
    let depth = 0;
    let quoted = false;

    for (let at = match.index + match[0].length; at < code.length; at += 1) {
      const char = code.charAt(at);

      if (char === '"') {
        quoted = !quoted;
      } else if (!quoted && "<({[".includes(char)) {
        depth += 1;
      } else if (!quoted && (")}]".includes(char) || (char === ">" && code.charAt(at - 1) !== "="))) {
        depth -= 1;
      }

      const ends = !quoted && depth === 0 && (char === "|" || char === ";");
      // The sign after the name and its type parameters: a default of a parameter is inside brackets.
      const begins = !quoted && depth === 0 && char === "=" && code.charAt(at + 1) !== ">";

      if (begins) {
        member = "";
      } else if (ends) {
        found.push(member.replace(/\s+/g, ""));
        member = "";
      } else {
        member += char;
      }

      if (ends && char === ";") {
        break;
      }
    }

    members.set(match[1] ?? "", found.filter((text) => text.length > 0).sort());
  }

  return members;
}

function parseIndexTypeExports(source: string): string[] {
  const names = new Set<string>();
  const typeBlockRe = /export type \{([\s\S]*?)\}/gm;

  for (const match of source.matchAll(typeBlockRe)) {
    const body = match[1] ?? "";

    for (const raw of body.split(",")) {
      const cleaned = raw.replace(/\/\/[^\n]*/g, "").trim();

      if (cleaned.length > 0) {
        const aliasParts = cleaned.split(/\s+as\s+/);
        const exportedName = aliasParts[aliasParts.length - 1]?.trim();

        if (exportedName !== undefined && exportedName.length > 0) {
          names.add(exportedName);
        }
      }
    }
  }

  // Value exports that also re-export a same-named type (e.g. `Duration`, `Queue`, `Perennial`).
  const valueBlockRe = /export \{([\s\S]*?)\} from /gm;

  for (const match of source.matchAll(valueBlockRe)) {
    const body = match[1] ?? "";

    for (const raw of body.split(",")) {
      const cleaned = raw.replace(/\/\/[^\n]*/g, "").trim();

      if (cleaned.length > 0) {
        names.add(cleaned);
      }
    }
  }

  return [...names].sort();
}

function collectSourceFiles(dir: string, extensions: readonly string[]): string[] {
  const found: string[] = [];

  for (const entry of readdirSync(dir)) {
    const full = path.join(dir, entry);
    const stat = statSync(full);

    if (stat.isDirectory()) {
      found.push(...collectSourceFiles(full, extensions));
    } else if (extensions.some((ext) => entry.endsWith(ext))) {
      found.push(full);
    }
  }

  return found;
}

/** Type names that the client exports beyond the frozen d.ts: none. */
const LEAD_DECISION_EXTRA_NAMES: readonly RegExp[] = [];

/** Runs tsc on a probe file that imports every name from the client file `entry`; returns the exit code and the output. */
function typeCheckImportOfNames(names: readonly string[], entry: string): { readonly status: number | null; readonly output: string } {
  const dir = mkdtempSync(path.join(os.tmpdir(), "perennial-surface-"));

  try {
    const probe = path.join(dir, "probe.ts");
    const indexPath = path.join(PERENNIAL_ROOT, entry);

    writeFileSync(probe, `import type {\n  ${names.join(",\n  ")},\n} from ${JSON.stringify(indexPath)};\n`, "utf8");

    const config = path.join(dir, "tsconfig.json");

    writeFileSync(
      config,
      JSON.stringify({
        compilerOptions: {
          target: "ES2022",
          lib: ["ES2022", "ESNext.Disposable"],
          module: "ESNext",
          moduleResolution: "bundler",
          allowImportingTsExtensions: true,
          noEmit: true,
          strict: true,
          skipLibCheck: true,
          typeRoots: [path.join(TS_ROOT, "node_modules/@types")],
          types: ["node"],
        },
        files: [probe],
      }),
      "utf8",
    );

    const res = spawnSync(path.join(TS_ROOT, "tests/node_modules/.bin/tsc"), ["--project", config], {
      encoding: "utf8",
      timeout: 120_000,
    });

    return { status: res.status, output: `${res.stdout}\n${res.stderr}` };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

describe("v10 public surface parity with frozen perennial.d.ts", () => {
  const frozenDts = readFileSync(FROZEN_DTS_PATH, "utf8");
  const indexSource = readFileSync(path.join(PERENNIAL_ROOT, "src/index.ts"), "utf8");

  it("exports every runtime value of the frozen d.ts, and no other runtime value", () => {
    const expected = parseFrozenRuntimeExports(frozenDts);
    const actual = Object.keys(perennial).sort();

    assert.deepEqual(
      expected.filter((name) => !actual.includes(name)),
      [],
      "missing runtime exports",
    );
    assert.deepEqual(
      actual.filter((name) => !expected.includes(name)),
      [],
      "extra runtime exports",
    );
  });

  it("exports every name of the frozen d.ts as a type that the compiler resolves", () => {
    const expected = parseFrozenTypeExports(frozenDts);

    assert.ok(expected.length > 500, `only ${expected.length} type names in the d.ts`);
    const res = typeCheckImportOfNames(expected, "src/index.ts");

    assert.equal(res.status, 0, res.output);
  });

  it("exports no type name beyond the frozen d.ts, except the names that the d.ts lacks", () => {
    const expected = new Set(parseFrozenTypeExports(frozenDts));
    const exported = parseIndexTypeExports(indexSource);
    const isLeadDecision = (name: string): boolean => LEAD_DECISION_EXTRA_NAMES.some((pattern) => pattern.test(name));
    const extra = exported.filter((name) => !expected.has(name) && !isLeadDecision(name));

    assert.deepEqual(extra, [], `extra type exports in index.ts: ${extra.join(", ")}`);
  });
});

describe("the members of the declared types", () => {
  const members = parseTypeMembers(readFileSync(path.join(PERENNIAL_ROOT, "src/api/types.ts"), "utf8"));

  for (const { file, codeSetsAtLeast } of [
    { file: "sets.d.ts", codeSetsAtLeast: 200 },
    { file: "perennial.d.ts", codeSetsAtLeast: 50 },
  ]) {
    it(`are those of ${file} of the spec, and no other member`, () => {
      const source = readFileSync(path.resolve(TS_ROOT, "../../spec/typescript", file), "utf8");
      const expected = parseTypeMembers(source);
      const codeSets = [...expected.values()].filter((codes) => codes.every((code) => code.startsWith('"')));

      assert.equal(expected.size, [...source.matchAll(/^export type \w/gm)].length);
      assert.ok(codeSets.length > codeSetsAtLeast, `only ${codeSets.length} sets of codes in ${file}`);

      for (const [name, wanted] of expected) {
        assert.deepEqual(members.get(name), wanted, `the members of ${name}`);
      }
    });
  }
});

describe("the entry perennial-engine/sets", () => {
  const specSets = parseFrozenTypeExports(readFileSync(path.resolve(TS_ROOT, "../../spec/typescript/sets.d.ts"), "utf8"));
  const rootExports = parseIndexTypeExports(readFileSync(path.join(PERENNIAL_ROOT, "src/index.ts"), "utf8"));

  it("exports each name of the spec, and no other name", () => {
    assert.ok(specSets.length > 100, `only ${specSets.length} names in sets.d.ts`);
    assert.deepEqual(parseIndexTypeExports(readFileSync(path.join(PERENNIAL_ROOT, "src/sets.ts"), "utf8")), specSets);
  });

  it("exports names that the compiler resolves", () => {
    const res = typeCheckImportOfNames(specSets, "src/sets.ts");

    assert.equal(res.status, 0, res.output);
  });

  it("holds no name that the root exports", () => {
    assert.deepEqual(specSets.filter((name) => rootExports.includes(name)), []);
  });
});

describe("generated catalog, defaults, and package metadata", () => {
  const identityCatalogTables = [
    ["CallName", catalog.CallName],
    ["RefusalCode", catalog.RefusalCode],
    ["DefectCauseCode", catalog.DefectCauseCode],
    ["CheckProblemCode", catalog.CheckProblemCode],
    ["ClientFamily", catalog.ClientFamily],
    ["BuiltInCode", catalog.BuiltInCode],
    ["WorkflowFailureCause", catalog.WorkflowFailureCause],
    ["CancelCause", catalog.CancelCause],
    ["DeadlineCause", catalog.DeadlineCause],
    ["QuarantineReason", catalog.QuarantineReason],
    ["RetryCondition", catalog.RetryCondition],
    ["RunEndKind", catalog.RunEndKind],
    ["TaskRunStateCode", catalog.TaskRunStateCode],
    ["WorkflowRunStateCode", catalog.WorkflowRunStateCode],
    ["WorkflowCommand", catalog.WorkflowCommand],
    ["LimitPlace", catalog.LimitPlace],
    ["ChildProcessExitKind", catalog.ChildProcessExitKind],
    ["SeatEndCode", catalog.SeatEndCode],
    ["WakeUpEndCode", catalog.WakeUpEndCode],
    ["WorkflowStateChangeCause", catalog.WorkflowStateChangeCause],
    ["ExecutionMode", catalog.ExecutionMode],
    ["RunLimitWhenFull", catalog.RunLimitWhenFull],
    ["Weekday", catalog.Weekday],
    ["CrashPoint", catalog.CrashPoint],
  ] as const;

  it("exposes all generated catalog enum tables with non-empty self-mapped entries", () => {
    assert.ok(identityCatalogTables.length >= 22);

    for (const [label, table] of identityCatalogTables) {
      const entries = Object.entries(table);

      assert.ok(entries.length > 0, `${label} must be non-empty`);

      for (const [key, val] of entries) {
        assert.equal(key, val, `${label}.${key} should equal ${JSON.stringify(key)}`);
      }
    }
  });

  it("exposes CallField matching CALL_FIELDS tuple with 1-to-1 coverage", () => {
    const values = Object.values(catalog.CallField);

    assert.ok(values.length > 0);
    assert.deepEqual(values, [...catalog.CALL_FIELDS]);
  });

  it("exports PROCESS_LOSS_CODES matching BuiltInCode members and public Perennial export", () => {
    const builtInValues = new Set<string>(Object.values(catalog.BuiltInCode));

    assert.ok(Object.isFrozen(catalog.PROCESS_LOSS_CODES));
    assert.equal(catalog.PROCESS_LOSS_CODES.length, 12);
    assert.deepEqual(perennial.PROCESS_LOSS_CODES, catalog.PROCESS_LOSS_CODES);

    for (const code of catalog.PROCESS_LOSS_CODES) {
      assert.ok(builtInValues.has(code), `${code} must belong to BuiltInCode`);
    }
  });

  it("exports TIMEOUT_CODES as the two ends of an attempt over its timeout, and a retry policy takes them", () => {
    assert.ok(Object.isFrozen(perennial.TIMEOUT_CODES));
    assert.deepEqual(perennial.TIMEOUT_CODES, ["TASK_TIMEOUT", "TASK_STUCK"]);
    assert.deepEqual(perennial.TIMEOUT_CODES, catalog.TIMEOUT_CODES);
    assert.doesNotThrow(() =>
      perennial.Retry.fixed({ maxAttempts: 2, delay: perennial.Duration.seconds(1), on: [...perennial.TIMEOUT_CODES] }),
    );
  });

  it("exports SUPPORTED_EXECUTION_KINDS as frozen ['ISOLATED', 'SHARED_ASYNC', 'SHARED_THREAD']", () => {
    assert.ok(Object.isFrozen(perennial.SUPPORTED_EXECUTION_KINDS));
    assert.deepEqual(perennial.SUPPORTED_EXECUTION_KINDS, ["ISOLATED", "SHARED_ASYNC", "SHARED_THREAD"]);
  });

  it("matches CLIENT_DEFAULTS against individual generated default constants", () => {
    assert.equal(CLIENT_DEFAULTS.database.poolSize, DATABASE_POOL_SIZE);
    assert.equal(CLIENT_DEFAULTS.database.acquireTimeoutSeconds, DATABASE_ACQUIRE_TIMEOUT_SECONDS);
    assert.equal(CLIENT_DEFAULTS.database.recycleAfterSeconds, DATABASE_RECYCLE_AFTER_SECONDS);
    assert.equal(CLIENT_DEFAULTS.database.tcpUserTimeoutSeconds, DATABASE_TCP_USER_TIMEOUT_SECONDS);

    assert.equal(CLIENT_DEFAULTS.cluster.storedValueLimitBytes, CLUSTER_STORED_VALUE_LIMIT_BYTES);
    assert.equal(CLIENT_DEFAULTS.cluster.repeatRecordsSeconds, CLUSTER_REPEAT_RECORDS_SECONDS);
    assert.equal(CLIENT_DEFAULTS.cluster.workerSnapshotsSeconds, CLUSTER_WORKER_SNAPSHOTS_SECONDS);
    assert.equal(CLIENT_DEFAULTS.cluster.incidentRecordsSeconds, CLUSTER_INCIDENT_RECORDS_SECONDS);
    assert.equal(CLIENT_DEFAULTS.cluster.batchesAtOnce, CLUSTER_BATCHES_AT_ONCE);
    assert.equal(
      CLIENT_DEFAULTS.cluster.lockEntriesForOtherApps,
      CLUSTER_LOCK_ENTRIES_FOR_OTHER_APPS,
    );

    assert.equal(
      CLIENT_DEFAULTS.workflowPolicy.wakeUpTimeLimitSeconds,
      WORKFLOW_POLICY_WAKE_UP_TIME_LIMIT_SECONDS,
    );
    assert.equal(
      CLIENT_DEFAULTS.workflowPolicy.wakeUpTimeSliceSeconds,
      WORKFLOW_POLICY_WAKE_UP_TIME_SLICE_SECONDS,
    );
    assert.equal(CLIENT_DEFAULTS.workflowPolicy.lingerSeconds, WORKFLOW_POLICY_LINGER_SECONDS);

    assert.equal(CLIENT_DEFAULTS.worker.claimLeaseSeconds, WORKER_CLAIM_LEASE_SECONDS);
    assert.equal(CLIENT_DEFAULTS.worker.beatIntervalSeconds, WORKER_BEAT_INTERVAL_SECONDS);
    assert.equal(CLIENT_DEFAULTS.worker.selfStopAfterSeconds, WORKER_SELF_STOP_AFTER_SECONDS);
    assert.equal(CLIENT_DEFAULTS.worker.livenessMarginSeconds, WORKER_LIVENESS_MARGIN_SECONDS);
    assert.equal(
      CLIENT_DEFAULTS.worker.shutdownWaitLimitSeconds,
      WORKER_SHUTDOWN_WAIT_LIMIT_SECONDS,
    );

    assert.equal(CLIENT_DEFAULTS.scheduler.checkIntervalSeconds, SCHEDULER_CHECK_INTERVAL_SECONDS);
    assert.equal(CLIENT_DEFAULTS.workflow.maxStepsPerSegment, WORKFLOW_MAX_STEPS_PER_SEGMENT);
  });

  it("matches PACKAGE_VERSION to perennial/package.json and pins GRAPH_BLUEPRINT_DATA_VERSION === 6", () => {
    // SAFETY: perennial/package.json is a valid JSON object containing a string `version` field.
    const pkgJson = JSON.parse(
      readFileSync(path.join(PERENNIAL_ROOT, "package.json"), "utf8"),
    ) as { readonly version: string };

    assert.equal(PACKAGE_VERSION, pkgJson.version);
    assert.equal(GRAPH_BLUEPRINT_DATA_VERSION, 6);
  });
});

describe("zero stub markers in TypeScript client, bridge, and codegen sources", () => {
  const stubPatterns: readonly RegExp[] = [
    /\btodo!\s*\(/,
    /\bunimplemented!\s*\(/,
    /throw\s+new\s+Error\s*\(\s*["'`]not implemented/i,
  ];

  const roots = [
    { label: "perennial/src", dir: path.join(TS_ROOT, "perennial/src"), exts: [".ts"] },
    { label: "bridge/src", dir: path.join(TS_ROOT, "bridge/src"), exts: [".rs"] },
    { label: "codegen/src", dir: path.join(TS_ROOT, "codegen/src"), exts: [".rs"] },
  ] as const;

  for (const { label, dir, exts } of roots) {
    it(`contains zero stub markers under ${label}`, () => {
      const files = collectSourceFiles(dir, exts);

      assert.ok(files.length > 0, `expected at least one source file under ${label}`);

      const hits: string[] = [];

      for (const file of files) {
        const content = readFileSync(file, "utf8");

        for (const pattern of stubPatterns) {
          if (pattern.test(content)) {
            hits.push(`${path.relative(TS_ROOT, file)} matched ${pattern.source}`);
          }
        }
      }

      assert.deepEqual(hits, []);
    });
  }
});

describe("the code of a refused fire", () => {
  it("has the codes of the list of the fires and of the feed, and no other", () => {
    // The three records are checked by the compiler: a missing or an additional code does not compile.
    const ofTheClient = {
      ID_RANGE_CLOSED: true,
      RUN_LIMIT_FULL: true,
      QUEUE_NOT_SERVED_FOR_TASK_MODE: true,
      VALUE_OVER_REGISTERED_LIMIT: true,
      FIRE_TIME_TAKEN_BY_ANOTHER_RUN: true,
      LIMIT_KEY_INVALID: true,
      STORED_INPUT_UNREADABLE: true,
      TARGET_IS_NOT_A_QUEUED_TASK: true,
    } satisfies Record<FireRefusalCode, true>;

    const ofTheFeed: Record<FireRefusalNotice, true> = ofTheClient;
    const ofTheList: Record<ListScheduleFiresAnsEntriesItemKindRefused["cause"], true> = ofTheClient;
    const backFromTheFeed: Record<FireRefusalCode, true> = ofTheFeed;
    const backFromTheList: Record<FireRefusalCode, true> = ofTheList;

    assert.equal(Object.keys(backFromTheFeed).length, 8);
    assert.equal(Object.keys(backFromTheList).length, 8);
  });
});
