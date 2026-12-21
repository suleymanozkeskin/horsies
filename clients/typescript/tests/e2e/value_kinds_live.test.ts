// End to end on a live TypeScript worker (real processes, real Postgres, the real seats): every value kind of `h` goes
// from a client to a worker and back through a task on each execution kind, a durable function and a graph; the
// bounds of the kinds hold on the worker side; the data of a declared error carries kinds. One worker serves all
// programs of `support/value_kinds_programs.ts` on a shared async seat and on an isolated child process.
// Needs the addon (HORSIES_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "node:test";

import { Duration, Horsies, Instant } from "../../horsies/src/index.ts";
import { HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertOk } from "../support/outcomes.ts";
import {
  ECHO_ASYNC,
  ECHO_ISOLATED,
  FAIL_TASK,
  GRAPH_STATIC_BIG,
  KINDS_DURABLE,
  KINDS_DURABLE_ERROR,
  KINDS_GRAPH,
  LATEST_INSTANT,
  SEED,
  VALUE_KINDS_DEFINITIONS,
  change,
  present,
} from "../support/value_kinds_programs.ts";
import type { AllKinds } from "../support/value_kinds_programs.ts";

const TIMEOUT_MS = 180_000;
const WAIT = { maxWait: Duration.seconds(40) } as const;
const INT64_MAXIMUM = 9_223_372_036_854_775_807n;

/** The boundary values of the kinds: the first instant, the first date, empty bytes and maps, the largest int64 after the change. */
const EDGE: AllKinds = Object.freeze({
  safe: Number.MIN_SAFE_INTEGER + 1,
  big: INT64_MAXIMUM - 1n,
  ratio: 5e-324,
  at: Instant.fromEpochMicroseconds(-62_135_596_800_000_000n),
  day: { year: 1, month: 1, day: 1 },
  clock: { hour: 0, minute: 0, second: 0, microsecond: 0 },
  local: { date: { year: 1, month: 1, day: 1 }, time: { hour: 23, minute: 59, second: 59, microsecond: 999_998 } },
  blob: new Uint8Array(),
  id: "ffffffff-ffff-ffff-ffff-ffffffffffff",
  price: "-0",
  doc: [],
  tally: new Map<string, bigint>(),
  level: 3,
  color: "green",
  maybe: INT64_MAXIMUM - 1n,
  absent: Instant.fromEpochMicroseconds(1n),
  list: [],
});

/** The boundary values for a chain of two changes: the first instant and date, a big negative int64, and a time that two changes keep below 1,000,000 microseconds. */
const GRAPH_EDGE: AllKinds = Object.freeze({
  ...EDGE,
  safe: Number.MIN_SAFE_INTEGER + 2,
  big: -9_000_000_000_000_000_000n,
  local: { date: { year: 1, month: 1, day: 1 }, time: { hour: 23, minute: 59, second: 59, microsecond: 999_997 } },
  maybe: undefined,
});

const WORKER_SCRIPT = `
import { Duration, Horsies } from ${JSON.stringify(HORSIES_INDEX_URL)};
import { checkChildMode, serveChildProcess } from ${JSON.stringify(pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href)};
import { VALUE_KINDS_DEFINITIONS as definitions } from ${JSON.stringify(pathToFileURL(path.join(TS_ROOT, "tests/support/value_kinds_programs.ts")).href)};

const childMode = checkChildMode(process.argv);
if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {
  const code = await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions });
  process.exit(code);
}

const created = Horsies.create(definitions, {
  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },
  worker: {
    name: "value-kinds-worker",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
    isolated: { count: 2 },
    workflows: { wakeUpCrashLimit: 3 },
    beatInterval: Duration.seconds(1),
    selfStopAfter: Duration.seconds(10),
  },
});
if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }
const stopped = await created.value.serve();
await created.value.close();
process.exit(stopped.kind === "OK" ? 0 : 3);
`;

async function withLiveWorker(label: string, body: (client: Horsies) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-kinds-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker_script.ts");

      writeFileSync(scriptPath, WORKER_SCRIPT, "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl);
      const client = assertOk(Horsies.create(VALUE_KINDS_DEFINITIONS, { database: { url: databaseUrl } }));

      try {
        await untilLive(client, worker.stderr);
        await body(client);
      } finally {
        worker.child.kill("SIGKILL");
        await client.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

/** Sends again while the worker has not opened the partitions of the run yet (a `LATER` refusal). */
async function untilSent<O extends { readonly kind: string }>(send: () => Promise<O>): Promise<O> {
  for (let attempt = 0; attempt < 40; attempt += 1) {
    const outcome = await send();
    // SAFETY: the test reads the retry word of a refusal next to the kind checked by the caller.
    const retry = (outcome as { readonly reason?: { readonly retry?: string } }).reason?.retry;

    if (retry !== "LATER") {
      return outcome;
    }

    await new Promise<void>((resolve) => setTimeout(resolve, 250));
  }

  return send();
}

describe("every value kind through a live worker", () => {
  test("a task on a shared async seat and a task on an isolated child process return every kind exactly", { timeout: TIMEOUT_MS }, async () => {
    await withLiveWorker("kinds_live_tasks", async (client) => {
      for (const task of [ECHO_ASYNC, ECHO_ISOLATED]) {
        for (const input of [SEED, EDGE]) {
          const sent = assertOk(await untilSent(() => client.send(task, input)));

          assert.deepStrictEqual(present(assertOk(await client.wait(sent.run, WAIT))), present(change(input)), task.name);
        }
      }
    });
  });

  test("a value that the worker cannot write back ends RETURN_TYPE_MISMATCH on each execution kind and the worker serves on", { timeout: TIMEOUT_MS }, async () => {
    await withLiveWorker("kinds_live_overflow", async (client) => {
      for (const task of [ECHO_ASYNC, ECHO_ISOLATED]) {
        const sent = assertOk(await untilSent(() => client.send(task, { ...SEED, big: INT64_MAXIMUM })));
        const ended = (await client.wait(sent.run, WAIT)) as unknown as { readonly kind: string; readonly reason: { readonly code: string } };

        assert.equal(ended.kind, "NOT_COMPLETED", task.name);
        assert.equal(ended.reason.code, "RETURN_TYPE_MISMATCH", task.name);
      }

      const after = assertOk(await client.send(ECHO_ASYNC, SEED));

      assert.deepStrictEqual(present(assertOk(await client.wait(after.run, WAIT))), present(change(SEED)));
    });
  });

  test("a durable function passes every kind through a step on each execution kind, and reads the kinds of a declared error", { timeout: TIMEOUT_MS }, async () => {
    await withLiveWorker("kinds_live_durable", async (client) => {
      const started = assertOk(await untilSent(() => client.start(KINDS_DURABLE, SEED)));

      assert.deepStrictEqual(present(assertOk(await client.wait(started.run, WAIT))), present(change(change(SEED))));

      const failing = assertOk(await untilSent(() => client.send(FAIL_TASK, EDGE)));
      const failed = await client.wait(failing.run, WAIT);

      assert.equal(failed.kind, "KINDS_FAILED");
      assert.deepStrictEqual({ big: failed.big, at: failed.at, tally: failed.tally, blob: failed.blob }, { big: EDGE.big, at: EDGE.at, tally: EDGE.tally, blob: EDGE.blob });

      const reading = assertOk(await client.start(KINDS_DURABLE_ERROR, SEED));

      assert.deepStrictEqual(assertOk(await client.wait(reading.run, WAIT)), { big: SEED.big, at: SEED.at, tally: SEED.tally, blob: SEED.blob });
    });
  });

  test("a graph passes every kind through a static input, a bound node value and a mixed input across both execution kinds", { timeout: TIMEOUT_MS }, async () => {
    await withLiveWorker("kinds_live_graph", async (client) => {
      for (const seed of [SEED, GRAPH_EDGE]) {
        const started = assertOk(await untilSent(() => client.start(KINDS_GRAPH, { seed })));
        const first = change(seed);
        const second = change(first);

        assert.deepStrictEqual(assertOk(await client.wait(started.run, WAIT)), {
          big: GRAPH_STATIC_BIG + first.big + second.big,
          at: LATEST_INSTANT,
          leftBlob: first.blob,
          rightBlob: second.blob,
          note: new Map([["10", "ten"], ["2", "two"], ["a", "alpha"]]),
        });
      }
    });
  });
});
