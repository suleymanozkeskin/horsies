// A number of the configuration that is no whole number of its range: `Perennial.create` answers `INVALID_CONFIG` with the
// place of the number. It raises nothing, and it takes no such number as "not set". The refusals need no addon; the
// accepted configuration needs it (PERENNIAL_NATIVE_ADDON_PATH). No database is opened.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, type ValueCodec } from "../../perennial/src/index.ts";

const TASK = defineTask({ name: "config_numbers_task", input: h.none(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retention: Retention.days(1) });
const DEFINITIONS = Definitions({ tasks: [implement(TASK, async () => ok(null))] });
const DATABASE = { url: "postgresql://user@127.0.0.1:55433/perennial_never_opened" };
const POOL = { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) };

type Config = Parameters<typeof Perennial.create>[1];

/** A codec that holds a client of a key service, as a program writes it: the client refers to itself, and it has numbers
 * of its own. */
class KeyServiceCodec implements ValueCodec {
  readonly client: { readonly retryBackoff: number; readonly offset: number; self?: unknown } = { retryBackoff: 0.5, offset: -1 };

  constructor() {
    this.client.self = this.client;
  }

  encode(data: Uint8Array): Uint8Array {
    return data;
  }

  decode(data: Uint8Array): Uint8Array {
    return data;
  }
}

/** The value of an environment variable that is not set, as a program often reads it. */
const NOT_SET = Number(undefined);

const REFUSED: Readonly<Record<string, readonly [Config, string]>> = {
  "a memory limit from a variable that is not set": [{ database: DATABASE, worker: { name: "w", sharedAsync: { ...POOL, recycleAboveMemoryBytes: NOT_SET } } }, "worker.sharedAsync.recycleAboveMemoryBytes"],
  "a memory limit without an end": [{ database: DATABASE, worker: { name: "w", sharedAsync: { ...POOL, recycleAboveMemoryBytes: Number.POSITIVE_INFINITY } } }, "worker.sharedAsync.recycleAboveMemoryBytes"],
  "a recycle count from a variable that is not set": [{ database: DATABASE, worker: { name: "w", isolated: { count: 1, recycleAfterCount: NOT_SET } } }, "worker.isolated.recycleAfterCount"],
  "connections of database steps from a variable that is not set": [{ database: DATABASE, worker: { name: "w", sharedAsync: { ...POOL, databaseStepConnections: NOT_SET } } }, "worker.sharedAsync.databaseStepConnections"],
  "one and a half processes": [{ database: DATABASE, worker: { name: "w", sharedAsync: { ...POOL, count: 1.5 } } }, "worker.sharedAsync.count"],
  "a count above 32 bits": [{ database: DATABASE, worker: { name: "w", sharedAsync: { ...POOL, count: 5_000_000_000 } } }, "worker.sharedAsync.count"],
  "a pool size from a variable that is not set": [{ database: { ...DATABASE, poolSize: NOT_SET } }, "database.poolSize"],
  "a prefetch below zero": [{ database: DATABASE, worker: { name: "w", sharedAsync: POOL, prefetchBuffer: -1 } }, "worker.prefetchBuffer"],
};

describe("a number of the configuration out of its range", () => {
  for (const [what, [config, place]] of Object.entries(REFUSED)) {
    test(`is refused with its place: ${what}`, () => {
      const created = Perennial.create(DEFINITIONS, config);

      assert.ok(created.kind === "ERR", "the configuration was accepted");
      assert.deepEqual(
        created.error.problems.map((problem) => [problem.code, problem.subject.text]),
        [["VALUE_OUT_OF_BOUND", `config ${place}`]],
      );
    });
  }

  test("is looked for in the configuration only, not in the value codec of the program", () => {
    const created = Perennial.create(DEFINITIONS, { database: DATABASE, valueCodec: new KeyServiceCodec(), worker: { name: "w", sharedAsync: { ...POOL, count: 1.5 } } });

    assert.ok(created.kind === "ERR", "the configuration was accepted");
    assert.deepEqual(created.error.problems.map((problem) => problem.subject.text), ["config worker.sharedAsync.count"]);
  });

  test("does not concern whole numbers in their range, and a codec with numbers of its own", () => {
    const created = Perennial.create(DEFINITIONS, {
      database: { ...DATABASE, poolSize: 8 },
      valueCodec: new KeyServiceCodec(),
      worker: { name: "w", sharedAsync: { ...POOL, recycleAfterCount: 1_000, recycleAboveMemoryBytes: 8 * 1_024 ** 3, databaseStepConnections: 1 }, prefetchBuffer: 0 },
    });

    assert.equal(created.kind, "OK", JSON.stringify(created));
  });
});
