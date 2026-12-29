// Shared reads of the worker-entry scenarios WRK-01 and WRK-02.
//
// A file of its own: it changes none of the shared helpers. The process-fact table records what each task body saw of
// its own process: pid, parent pid and the runtime flags (`process.execArgv`) of the entry. Python checks
// `sys.flags.dev_mode` and `sys.warnoptions` from `-X dev`/`-W default`; TypeScript has no such flags, so its entries
// pass Node/Bun runtime flags and the bodies read them from `process.execArgv`.

import { spawnSync } from "node:child_process";

import { Client } from "pg";

import * as harness from "./harness.ts";
import * as ledger from "./ledger.ts";

export const INTERPRETER_OPTION_FLAGS = ["--no-warnings", "--no-deprecation"] as const;
/** The runtime flags of the scenario's `options` interpreter parameter: valid in both Bun and Node and visible to
 * every child process in its `process.execArgv`. */

export const PROCESS_SCHEMA = `
CREATE TABLE IF NOT EXISTS e2e_process_facts (
    id bigserial PRIMARY KEY,
    body text NOT NULL,
    key text NOT NULL,
    pid integer NOT NULL,
    ppid integer NOT NULL,
    exec_argv text[] NOT NULL
);
`;
/** One row per task-body start of WRK-01. */

const INSERT_FACT =
  "INSERT INTO e2e_process_facts (body, key, pid, ppid, exec_argv) VALUES ($1, $2, $3, $4, $5)";

export interface ProcessFact {
  /** What one task body saw of its own process. */
  readonly body: string;
  readonly key: string;
  readonly pid: number;
  readonly ppid: number;
  readonly execArgv: readonly string[];
}

function bodyDatabaseUrl(): string {
  const url = process.env[ledger.DATABASE_URL_VARIABLE];

  if (url === undefined || url.length === 0) {
    throw new Error(`helpers_n: ${ledger.DATABASE_URL_VARIABLE} is not set in this process (the harness sets it)`);
  }

  return url;
}

async function withClient<T>(url: string, body: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return await body(client);
  } finally {
    await client.end();
  }
}

export async function installProcessTable(url: string): Promise<void> {
  /** Create the process-fact table in the scenario database. */
  await withClient(url, async (client) => {
    await client.query(PROCESS_SCHEMA);
  });
}

export async function recordProcess(body: string, key: string): Promise<void> {
  /** Record the process facts of this body. Call only from a task body. */
  await withClient(bodyDatabaseUrl(), async (client) => {
    await client.query(INSERT_FACT, [body, key, process.pid, process.ppid, [...process.execArgv]]);
  });
}

export async function processFacts(url: string, body?: string): Promise<ProcessFact[]> {
  /** Every recorded process fact, oldest first (optionally for one body name). */
  return await withClient(url, async (client) => {
    const picked = await client.query(
      "SELECT body, key, pid, ppid, exec_argv FROM e2e_process_facts"
        + " WHERE $1::text IS NULL OR body = $1 ORDER BY id",
      [body ?? null],
    );

    return picked.rows.map((row) => ({
      body: String(row.body),
      key: String(row.key),
      pid: Number(row.pid),
      ppid: Number(row.ppid),
      execArgv: Array.isArray(row.exec_argv) ? (row.exec_argv as readonly unknown[]).map(String) : [],
    }));
  });
}

export async function directChildPids(workerPid: number): Promise<Set<number>> {
  /** The pids of the direct child processes of `workerPid` now. */
  const listing = spawnSync("ps", ["-ax", "-o", "pid=,ppid=,stat="], { encoding: "utf8" });

  const rows = harness.parseProcessTable({
    status: listing.status,
    signal: listing.signal,
    error: listing.error,
    stdout: typeof listing.stdout === "string" ? listing.stdout : "",
    stderr: typeof listing.stderr === "string" ? listing.stderr : "",
  });

  const found = new Set<number>();

  for (const [pid, row] of rows) {
    if (row.ppid === workerPid) {
      found.add(pid);
    }
  }

  return found;
}
