// Runs one case on the TypeScript test runtime in a database of its own and gives its observation.

import "../../support/dev_addon_preload.ts";

import * as H from "../../../perennial/src/index.ts";
import { Client } from "pg";

import { createTestDatabase } from "../../support/pg.ts";

import { parseCase } from "./case.ts";
import type { Case } from "./case.ts";
import { drive } from "./driver.ts";
import type { Driven, DriverEngineFailure, GridViolation } from "./driver.ts";
import { canonicalJson } from "./json.ts";
import type { JsonObject } from "./json.ts";
import * as ledger from "./ledger.ts";
import { observe, observationText } from "./observe.ts";
import { clearLogs, palette } from "./palette.ts";
import type { EngineFailure } from "./runs.ts";

const DEFAULT_ADMIN_URL = "postgresql://postgres@127.0.0.1:55433/postgres";
const DEFAULT_PREFIX = "perennial_gents_ts_";

export interface CaseObserved {
  readonly kind: "observed";
  readonly seed: string;
  readonly observation: JsonObject;
  readonly driven: Driven;
}

export interface CaseNotObserved {
  readonly kind: "not_observed";
  readonly seed: string;
  readonly failure: GridViolation | DriverEngineFailure | EngineFailure;
}

export type CaseResult = CaseObserved | CaseNotObserved;

function adminDatabaseUrl(): string {
  const url = process.env["PERENNIAL_TEST_DATABASE_URL"];

  return url === undefined || url.length === 0 ? DEFAULT_ADMIN_URL : url;
}

function databasePrefix(): string {
  const prefix = process.env["PERENNIAL_TEST_DATABASE_PREFIX"];

  return prefix === undefined || prefix.length === 0 ? DEFAULT_PREFIX : prefix;
}

async function createTempDatabase(): Promise<{ readonly admin: Client; readonly name: string; readonly url: string }> {
  const adminUrl = adminDatabaseUrl();
  const parsed = new URL(adminUrl);
  const prefix = databasePrefix();
  const random = Math.floor(Math.random() * 1_000_000);
  const name = `${prefix}gen_${String(Date.now())}_${String(random)}`.toLowerCase();
  const admin = new Client({ connectionString: adminUrl });

  await admin.connect();
  await createTestDatabase(admin, name);
  parsed.pathname = `/${name}`;

  return { admin, name, url: parsed.toString() };
}

async function dropTempDatabase(admin: Client, name: string): Promise<void> {
  try {
    await admin.query(
      "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
      [name],
    );
    await admin.query(`DROP DATABASE IF EXISTS "${name}"`);
  } finally {
    await admin.end();
  }
}

/** `driveCase` drives the case on the runtime; a test of the driver gives one whose app calls are slow. */
export async function runCase(case_: Case, driveCase: typeof drive = drive): Promise<CaseResult> {
  const pal = palette(case_.mode);

  clearLogs(pal);
  const opened = await createTempDatabase();
  const previousUrl = process.env[ledger.DATABASE_URL_VARIABLE];

  try {
    await ledger.install(opened.url);

    const tableClient = new Client({ connectionString: opened.url });

    await tableClient.connect();

    try {
      await tableClient.query(ledger.DB_ROWS_SCHEMA);
    } finally {
      await tableClient.end();
    }

    process.env[ledger.DATABASE_URL_VARIABLE] = opened.url;
    const created = await H.TestRuntime.create(pal.definitions as never, { url: opened.url });

    if (created.kind !== "OK") {
      throw new Error(`seed ${case_.seed}: the test runtime was refused: ${JSON.stringify(created)}`);
    }

    const runtime = created.value;

    try {
      const driven = await driveCase(case_, pal, runtime);

      if (driven.kind !== "driven") {
        return {
          kind: "not_observed",
          seed: case_.seed,
          failure: driven.kind === "grid_violation" ? driven : driven,
        };
      }

      const observation = await observe(case_, pal, runtime.app, opened.url, driven);

      if ("call" in observation && !("runs" in observation)) {
        return {
          kind: "not_observed",
          seed: case_.seed,
          failure: observation as unknown as EngineFailure,
        };
      }

      return { kind: "observed", seed: case_.seed, observation, driven };
    } finally {
      await closeOfCase(runtime);
    }
  } finally {
    if (previousUrl === undefined) {
      delete process.env[ledger.DATABASE_URL_VARIABLE];
    } else {
      process.env[ledger.DATABASE_URL_VARIABLE] = previousUrl;
    }

    await dropTempDatabase(opened.admin, opened.name);
  }
}

/** Closes the runtime of a case. A case can arm a crash point that its work never reaches, or replace one: the driver
 * reports each point as armed and as fired, so the defect of the close about it is no failure of the case. */
async function closeOfCase(runtime: H.TestRuntime): Promise<void> {
  try {
    await runtime.close();
  } catch (error) {
    if (!(error instanceof H.PerennialDefect) || !error.cause.includes("armed a fault that never happened")) {
      throw error;
    }
  }
}

export async function runCaseText(text: string): Promise<CaseResult> {
  return await runCase(parseCase(text));
}

function parseArgs(argv: readonly string[]): { readonly caseFile: string | undefined; readonly outFile: string | undefined } {
  let caseFile: string | undefined;
  let outFile: string | undefined;

  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];

    if (arg === "--case") {
      index += 1;
      caseFile = argv[index];
    } else if (arg === "--out") {
      index += 1;
      outFile = argv[index];
    } else if (arg !== undefined && !arg.startsWith("--") && caseFile === undefined) {
      caseFile = arg;
    } else if (arg !== undefined && !arg.startsWith("--") && outFile === undefined) {
      outFile = arg;
    }
  }

  return { caseFile, outFile };
}

async function main(): Promise<void> {
  const { caseFile, outFile } = parseArgs(process.argv.slice(2));

  if (caseFile === undefined) {
    throw new Error("usage: bun run run_case.ts --case FILE [--out FILE]");
  }

  const text = await Bun.file(caseFile).text();
  const result = await runCaseText(text);

  if (result.kind === "not_observed") {
    process.stderr.write(`${canonicalJson(result.failure)}\n`);
    process.exitCode = 1;

    return;
  }

  const output = observationText(result.observation);

  if (outFile === undefined) {
    process.stdout.write(`${output}\n`);
  } else {
    await Bun.write(outFile, output);
  }
}

if (import.meta.main) {
  await main();
}
