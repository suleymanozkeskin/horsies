// The runner of generated cases on the TypeScript test runtime: selection, case run, observation files and one Python
// checker call per batch. The Python runner's options come from the environment because `bun test` gives the test
// process no custom options: PERENNIAL_GEN_SEED (one seed or a comma list), PERENNIAL_GEN_CASE (a case text file),
// PERENNIAL_GEN_SET (landing, nightly or gate), PERENNIAL_GEN_SHARD (INDEX/COUNT), PERENNIAL_GEN_DATE (YYYY-MM-DD) and
// PERENNIAL_GEN_OUT (the folder for plan, observations, manifest and verdicts). PERENNIAL_GEN_PYTHON_COMMIT optionally
// names a Python generated worktree commit to read instead of the working tree files.

import { spawnSync } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";

import { MAX_WINDOWS, WINDOW_REAL_SECONDS_MAXIMUM } from "./bounds.ts";
import { parseCase } from "./case.ts";
import { observationText } from "./observe.ts";
import { runCase } from "./run_case.ts";

/** The repository of this file, which holds the Python generated program layer (read-only: case selection and the
 * checker). */
const DEFAULT_PYTHON_ROOT = path.resolve(import.meta.dirname, "../../../../..");

/** The interpreter of the Python checker: the virtual environment of the Python client of this repository. */
const DEFAULT_PYTHON = path.join(DEFAULT_PYTHON_ROOT, "clients/python/.venv/bin/python");

const BRIDGE_FILE = path.join(import.meta.dirname, "generated_runner_bridge.py");
const TS_CORPUS_DIR = path.join(import.meta.dirname, "corpus");
const SET_NAMES = ["landing", "nightly", "gate"];
const MAX_TIMER_MS = 2_147_483_647;

/** The driver bounds one case's real time by `MAX_WINDOWS` windows of `WINDOW_REAL_SECONDS_MAXIMUM` seconds. */
export const CASE_REAL_TIME_BOUND_MS = MAX_WINDOWS * WINDOW_REAL_SECONDS_MAXIMUM * 1000;

export interface SignatureJson {
  readonly invariant: string;
  readonly subject_kind: string;
  readonly engine_code: string | null;
  readonly difference: string | null;
}

export interface TargetSignature {
  readonly signature: SignatureJson;
  readonly text: string;
}

export interface CorpusInfo {
  readonly name: string;
  readonly status: "open" | "fixed";
  readonly reason: string;
  readonly target: SignatureJson;
  readonly known: readonly SignatureJson[];
  readonly source: "python" | "typescript";
}

export type ItemKind = "seed" | "file" | "corpus" | "twice";

export interface PlanItem {
  readonly id: string;
  readonly kind: ItemKind;
  readonly seed: number | null;
  readonly case_text: string;
  readonly listing: string;
  readonly corpus: CorpusInfo | null;
}

export interface Plan {
  readonly items: readonly PlanItem[];
}

export interface RunnerOptions {
  readonly seeds: readonly number[];
  readonly caseFiles: readonly string[];
  readonly setName: string | null;
  readonly shard: string;
  readonly date: string | null;
  readonly outDir: string;
  readonly pythonRoot: string;
  readonly python: string;
  readonly pythonCommit: string | null;
  readonly helperTimeoutMs: number;
}

export type VerdictOutcome = "passed" | "known" | "failed" | "not_observed";

export interface Verdict {
  readonly id: string;
  readonly outcome: VerdictOutcome;
  readonly names: readonly string[];
  readonly broken: readonly string[];
  readonly signatures: readonly string[];
  readonly target?: TargetSignature | null;
  readonly message: string;
}

export interface BatchReport {
  readonly results: readonly Verdict[];
  readonly seconds: readonly number[];
}

interface ObservedRun {
  readonly kind: "observed";
  readonly observation: string;
}

interface NotObservedRun {
  readonly kind: "not_observed";
  readonly failure: unknown;
}

type ManifestRun = ObservedRun | NotObservedRun;

interface ManifestItem {
  readonly id: string;
  readonly kind: ItemKind;
  readonly case_text: string;
  readonly listing: string;
  readonly corpus: CorpusInfo | null;
  readonly runs: readonly ManifestRun[];
}

function optionalEnv(env: NodeJS.ProcessEnv, name: string): string | undefined {
  const value = env[name];

  return value === undefined || value.length === 0 ? undefined : value;
}

function parseSeeds(text: string | undefined): number[] {
  if (text === undefined) {
    return [];
  }

  return text.split(",").map((part) => {
    const trimmed = part.trim();

    if (!/^[0-9]+$/.test(trimmed)) {
      throw new Error(`PERENNIAL_GEN_SEED has a part that is not a seed: ${JSON.stringify(part)}`);
    }

    const value = Number(trimmed);

    if (!Number.isSafeInteger(value)) {
      throw new Error(`PERENNIAL_GEN_SEED is not a safe whole number: ${JSON.stringify(trimmed)}`);
    }

    return value;
  });
}

function positiveWhole(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const text = optionalEnv(env, name);

  if (text === undefined) {
    return fallback;
  }

  if (!/^[0-9]+$/.test(text) || Number(text) < 1 || !Number.isSafeInteger(Number(text))) {
    throw new Error(`${name} must be a whole number of at least 1: ${JSON.stringify(text)}`);
  }

  return Number(text);
}

function absolutePath(value: string, cwd: string, name: string): string {
  const resolved = path.isAbsolute(value) ? value : path.resolve(cwd, value);

  if (name === "PERENNIAL_GEN_PYTHON" && !path.isAbsolute(value)) {
    throw new Error(`${name} must be an absolute path: ${JSON.stringify(value)}`);
  }

  return resolved;
}

export function optionsFromEnvironment(
  env: NodeJS.ProcessEnv,
  cwd: string,
  generatedDir: string,
): RunnerOptions {
  const seedText = optionalEnv(env, "PERENNIAL_GEN_SEED");
  const caseText = optionalEnv(env, "PERENNIAL_GEN_CASE");
  const setName = optionalEnv(env, "PERENNIAL_GEN_SET") ?? null;

  if (setName !== null && !SET_NAMES.includes(setName)) {
    throw new Error(`PERENNIAL_GEN_SET must be one of ${SET_NAMES.join(", ")}: ${JSON.stringify(setName)}`);
  }

  const outText = optionalEnv(env, "PERENNIAL_GEN_OUT");

  const outDir =
    outText === undefined
      ? path.join(generatedDir, ".out", `run-${String(process.pid)}-${String(Date.now())}`)
      : path.resolve(cwd, outText);

  const pythonRoot = absolutePath(
    optionalEnv(env, "PERENNIAL_GEN_PYTHON_ROOT") ?? DEFAULT_PYTHON_ROOT,
    cwd,
    "PERENNIAL_GEN_PYTHON_ROOT",
  );

  const python = absolutePath(optionalEnv(env, "PERENNIAL_GEN_PYTHON") ?? DEFAULT_PYTHON, cwd, "PERENNIAL_GEN_PYTHON");
  const commitText = env["PERENNIAL_GEN_PYTHON_COMMIT"];
  const pythonCommit = commitText === undefined || commitText === "" || commitText === "working-tree" ? null : commitText;

  return {
    seeds: parseSeeds(seedText),
    caseFiles: caseText === undefined ? [] : [path.resolve(cwd, caseText)],
    setName,
    shard: optionalEnv(env, "PERENNIAL_GEN_SHARD") ?? "0/1",
    date: optionalEnv(env, "PERENNIAL_GEN_DATE") ?? null,
    outDir,
    pythonRoot,
    python,
    pythonCommit,
    helperTimeoutMs: positiveWhole(
      env,
      "PERENNIAL_GEN_HELPER_TIMEOUT_MS",
      Math.min(MAX_TIMER_MS, CASE_REAL_TIME_BOUND_MS),
    ),
  };
}

export function batchTimeoutMs(itemCount: number): number {
  return Math.min(MAX_TIMER_MS, (itemCount + 1) * CASE_REAL_TIME_BOUND_MS);
}

function pythonCorpusDir(options: RunnerOptions): string {
  return path.join(options.pythonRoot, "clients/python/tests/e2e/generated/corpus");
}

export function runGeneratedBridge(options: RunnerOptions, args: readonly string[]): void {
  runPythonHelper(options, args);
}

function runPythonHelper(options: RunnerOptions, args: readonly string[]): void {
  const pythonPath = path.join(options.pythonRoot, "clients/python");
  const gitRoot = path.resolve(import.meta.dirname, "../../../../..");

  const result = spawnSync(options.python, ["-B", BRIDGE_FILE, ...args], {
    cwd: options.pythonRoot,
    encoding: "utf8",
    env: {
      ...process.env,
      PYTHONPATH: pythonPath,
      PYTHONDONTWRITEBYTECODE: "1",
      PERENNIAL_GEN_PYTHON_COMMIT: options.pythonCommit ?? "",
      PERENNIAL_GEN_GIT_ROOT: gitRoot,
    },
    timeout: options.helperTimeoutMs,
  });

  if (result.error !== undefined) {
    throw new Error(`generated runner: the Python helper did not finish: ${result.error.message}`);
  }

  if (result.status !== 0) {
    throw new Error(
      `generated runner: the Python helper exited ${String(result.status)}: ${(result.stderr ?? "").trim()}`,
    );
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function readJsonFile(file: string, what: string): unknown {
  try {
    return JSON.parse(readFileSync(file, "utf8")) as unknown;
  } catch (failure) {
    throw new Error(`generated runner: cannot read the ${what} ${file}: ${String(failure)}`);
  }
}

function parsePlan(file: string): Plan {
  const parsed = readJsonFile(file, "plan");

  if (!isRecord(parsed) || !Array.isArray(parsed["items"])) {
    throw new Error(`generated runner: the plan ${file} has no items list`);
  }

  return parsed as unknown as Plan;
}

export function selectPlan(options: RunnerOptions): Plan {
  if (options.seeds.length === 0 && options.caseFiles.length === 0 && options.setName === null) {
    return { items: [] };
  }

  mkdirSync(options.outDir, { recursive: true });
  const planPath = path.join(options.outDir, "plan.json");

  const args = [
    "select",
    "--python-corpus",
    pythonCorpusDir(options),
    "--ts-corpus",
    TS_CORPUS_DIR,
    "--shard",
    options.shard,
    "--out",
    planPath,
  ];

  for (const seed of options.seeds) {
    args.push("--seed", String(seed));
  }

  for (const file of options.caseFiles) {
    args.push("--case", file);
  }

  if (options.setName !== null) {
    args.push("--set", options.setName);
  }

  if (options.date !== null) {
    args.push("--date", options.date);
  }

  runPythonHelper(options, args);

  return parsePlan(planPath);
}

function safeName(id: string): string {
  return id.replace(/[^A-Za-z0-9_.-]/g, "_");
}

function parseVerdicts(file: string, plan: Plan): Verdict[] {
  const parsed = readJsonFile(file, "verdicts");

  if (!isRecord(parsed) || !Array.isArray(parsed["results"])) {
    throw new Error(`generated runner: the verdicts ${file} have no results list`);
  }

  const byId = new Map<string, Verdict>();

  for (const value of parsed["results"] as unknown[]) {
    if (!isRecord(value) || typeof value["id"] !== "string") {
      throw new Error(`generated runner: a verdict has no id: ${JSON.stringify(value)}`);
    }

    byId.set(value["id"], value as unknown as Verdict);
  }

  return plan.items.map((item) => {
    const verdict = byId.get(item.id);

    if (verdict === undefined) {
      throw new Error(`generated runner: the checker gave no verdict for ${item.id}`);
    }

    return verdict;
  });
}

async function runItem(
  options: RunnerOptions,
  observationsDir: string,
  item: PlanItem,
  manifest: ManifestItem[],
  seconds: number[],
): Promise<void> {
  const parsedCase = parseCase(item.case_text);
  const runCount = item.kind === "twice" ? 2 : 1;
  const runs: ManifestRun[] = [];

  for (let index = 0; index < runCount; index += 1) {
    const started = performance.now();
    const result = await runCase(parsedCase);

    seconds.push((performance.now() - started) / 1000);

    if (result.kind === "not_observed") {
      runs.push({ kind: "not_observed", failure: result.failure });
    } else {
      const suffix = runCount === 2 ? `-${String(index + 1)}` : "";
      const observationPath = path.join(observationsDir, `${safeName(item.id)}${suffix}.json`);

      await Bun.write(observationPath, observationText(result.observation));
      runs.push({ kind: "observed", observation: observationPath });
    }
  }

  manifest.push({
    id: item.id,
    kind: item.kind,
    case_text: item.case_text,
    listing: item.listing,
    corpus: item.corpus,
    runs,
  });
}

interface SignatureList {
  readonly passed: boolean;
  readonly signatures: readonly SignatureJson[];
}

interface MovesResult {
  readonly candidates: readonly string[];
  readonly runs_limit: number;
}

function sameSignature(first: SignatureJson, second: SignatureJson): boolean {
  return (
    first.invariant === second.invariant &&
    first.subject_kind === second.subject_kind &&
    first.engine_code === second.engine_code &&
    first.difference === second.difference
  );
}

function writeCaseFile(dir: string, label: string, caseText: string): string {
  const casePath = path.join(dir, `${safeName(label)}.case.json`);

  writeFileSync(casePath, caseText, "utf8");

  return casePath;
}

function movesOf(options: RunnerOptions, dir: string, label: string, caseText: string): MovesResult {
  const casePath = writeCaseFile(dir, label, caseText);
  const outPath = path.join(dir, `${safeName(label)}.moves.json`);

  runGeneratedBridge(options, ["moves", "--case", casePath, "--out", outPath]);

  return readJsonFile(outPath, "moves") as MovesResult;
}

function signaturesOfCase(
  options: RunnerOptions,
  dir: string,
  label: string,
  caseText: string,
  observationPath: string,
): readonly SignatureJson[] {
  const casePath = writeCaseFile(dir, label, caseText);
  const outPath = path.join(dir, `${safeName(label)}.signatures.json`);

  runGeneratedBridge(options, [
    "signatures",
    "--case",
    casePath,
    "--observation",
    observationPath,
    "--out",
    outPath,
  ]);

  const parsed = readJsonFile(outPath, "signatures") as SignatureList;

  return parsed.signatures;
}

async function shrinkFailedItem(
  options: RunnerOptions,
  item: PlanItem,
  originalObservationPath: string,
  target: TargetSignature,
): Promise<string> {
  const dir = path.join(options.outDir, "shrink", safeName(item.id));

  mkdirSync(dir, { recursive: true });

  const tried = new Set<string>([item.case_text]);
  let currentText = item.case_text;
  let currentObservationPath = originalObservationPath;
  let runs = 1;
  let rounds = 0;
  let runsLimit: number | null = null;
  let stop: "fixed_point" | "runs_limit" = "fixed_point";

  while (true) {
    rounds += 1;

    const moves = movesOf(options, dir, `round-${String(rounds)}`, currentText);

    runsLimit ??= moves.runs_limit;

    let accepted: { readonly caseText: string; readonly observationPath: string } | null = null;
    let limitHit = false;

    for (const [position, candidateText] of moves.candidates.entries()) {
      if (tried.has(candidateText)) {
        continue;
      }

      if (runs >= runsLimit) {
        limitHit = true;
        break;
      }

      tried.add(candidateText);
      runs += 1;

      const candidate = parseCase(candidateText);
      const result = await runCase(candidate);

      if (result.kind !== "observed") {
        continue;
      }

      const observationPath = path.join(dir, `candidate-${String(rounds)}-${String(position)}.json`);

      writeFileSync(observationPath, observationText(result.observation), "utf8");
      const signatures = signaturesOfCase(options, dir, `candidate-${String(rounds)}-${String(position)}`, candidateText, observationPath);

      if (signatures.some((signature) => sameSignature(signature, target.signature))) {
        accepted = { caseText: candidateText, observationPath };
        break;
      }
    }

    if (limitHit) {
      stop = "runs_limit";
      break;
    }

    if (accepted === null) {
      stop = "fixed_point";
      break;
    }

    currentText = accepted.caseText;
    currentObservationPath = accepted.observationPath;
  }

  const originalCasePath = writeCaseFile(dir, "original", item.case_text);
  const shrunkCasePath = writeCaseFile(dir, "shrunk", currentText);
  const reportPath = path.join(dir, "report.txt");

  runGeneratedBridge(options, [
    "describe-failure",
    "--original-case",
    originalCasePath,
    "--original-observation",
    originalObservationPath,
    "--shrunk-case",
    shrunkCasePath,
    "--shrunk-observation",
    currentObservationPath,
    "--target-text",
    target.text,
    "--runs",
    String(runs),
    "--rounds",
    String(rounds),
    "--stop",
    stop,
    "--out",
    reportPath,
  ]);

  return readFileSync(reportPath, "utf8");
}

async function enrichFailures(
  options: RunnerOptions,
  plan: Plan,
  manifest: readonly ManifestItem[],
  verdicts: readonly Verdict[],
): Promise<Verdict[]> {
  const results: Verdict[] = [];

  for (const [index, verdict] of verdicts.entries()) {
    const item = plan.items[index];
    const manifestItem = manifest[index];
    const firstRun = manifestItem?.runs[0];
    const target = verdict.target ?? null;

    if (
      verdict.outcome !== "failed" ||
      target === null ||
      item === undefined ||
      firstRun === undefined ||
      firstRun.kind !== "observed"
    ) {
      results.push(verdict);
      continue;
    }

    const report = await shrinkFailedItem(options, item, firstRun.observation, target);

    results.push({ ...verdict, message: `${verdict.message}\n\n${report}` });
  }

  return results;
}

export async function runBatch(options: RunnerOptions, plan: Plan): Promise<BatchReport> {
  const observationsDir = path.join(options.outDir, "observations");
  const manifestPath = path.join(options.outDir, "manifest.json");
  const verdictsPath = path.join(options.outDir, "verdicts.json");
  const manifest: ManifestItem[] = [];
  const seconds: number[] = [];

  mkdirSync(observationsDir, { recursive: true });

  for (const item of plan.items) {
    await runItem(options, observationsDir, item, manifest, seconds);
  }

  writeFileSync(manifestPath, JSON.stringify({ items: manifest }), "utf8");
  runPythonHelper(options, [
    "judge",
    "--manifest",
    manifestPath,
    "--python-corpus",
    pythonCorpusDir(options),
    "--ts-corpus",
    TS_CORPUS_DIR,
    "--out",
    verdictsPath,
  ]);

  const verdicts = parseVerdicts(verdictsPath, plan);

  return { results: await enrichFailures(options, plan, manifest, verdicts), seconds };
}

export function summaryLine(report: BatchReport): string {
  const counts: Record<VerdictOutcome, number> = { passed: 0, known: 0, failed: 0, not_observed: 0 };

  for (const result of report.results) {
    counts[result.outcome] += 1;
  }

  const total = report.seconds.reduce((sum, value) => sum + value, 0);
  const maximum = report.seconds.length === 0 ? 0 : Math.max(...report.seconds);
  const mean = report.seconds.length === 0 ? 0 : total / report.seconds.length;

  return (
    `generated cases: ${String(report.results.length)} items; ${String(counts.passed)} passed, ` +
    `${String(counts.known)} known, ${String(counts.failed)} failed, ${String(counts.not_observed)} not observed; ` +
    `case runs ${String(report.seconds.length)}; case seconds total ${total.toFixed(2)} ` +
    `mean ${mean.toFixed(2)} max ${maximum.toFixed(2)}`
  );
}

export function optionsLabel(options: RunnerOptions): string {
  const parts: string[] = [];

  if (options.seeds.length > 0) {
    parts.push(`seeds ${options.seeds.join(",")}`);
  }

  for (const file of options.caseFiles) {
    parts.push(`case ${path.basename(file)}`);
  }

  if (options.setName !== null) {
    parts.push(`set ${options.setName}`);
  }

  if (options.shard !== "0/1") {
    parts.push(`shard ${options.shard}`);
  }

  if (options.date !== null) {
    parts.push(`date ${options.date}`);
  }

  return parts.length === 0 ? "no options" : parts.join(" ");
}
