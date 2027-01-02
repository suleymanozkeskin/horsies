// End to end on a live TypeScript worker (real processes, real Postgres): a keyed send through the public call makes
// its run id in the placement group of its key. The group is bits 50 to 61 of an id; the test computes the key digest
// itself and reads the run of the key from the key table. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test
// database.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";
import { Client } from "pg";
import { Definitions, defineTask, Duration, h, implement, ok, Once, Perennial, Retention } from "../../perennial/src/index.ts";
import { spawnWorker, untilLive, workerScriptSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const TASK_NAME = "live_group_echo";

/** The domain of the key digest of a task send (`DOMAIN_TASK_IDEMPOTENCY_KEY` of the core). */
const TASK_KEY_DOMAIN = Buffer.from("perennial:0.9:idem:task", "utf8");

const TASKS_SOURCE = `
const echo = defineTask({ name: "${TASK_NAME}", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });
const implementations = [implement(echo, async (_attempt, input) => ok(input + 1))];
`;

const ECHO = defineTask({ name: TASK_NAME, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });
const SENDER = Definitions({ tasks: [implement(ECHO, async () => ok(0))] });

/** A length as the core frames it: 8 bytes, big-endian. */
function lengthOf(count: number): Buffer {
  const bytes = Buffer.alloc(8);

  bytes.writeBigUInt64BE(BigInt(count));

  return bytes;
}

/** The 128-bit key digest, written out from the framing of the core: SHA-256 over the length-prefixed domain and
 * parts, its first 16 bytes. */
function keyDigest(domain: Buffer, parts: readonly Buffer[]): Buffer {
  const hash = createHash("sha256");

  hash.update(lengthOf(domain.length));
  hash.update(domain);
  hash.update(lengthOf(parts.length));

  for (const part of parts) {
    hash.update(lengthOf(part.length));
    hash.update(part);
  }

  return hash.digest().subarray(0, 16);
}

/** The UUID text of 16 bytes. */
function uuidText(bytes: Buffer): string {
  const hex = bytes.toString("hex");

  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

/** The placement group of a UUID text: its bits 50 to 61. */
function groupOf(text: string): bigint {
  return (BigInt(`0x${text.replaceAll("-", "")}`) >> 50n) & 0xfffn;
}

describe("the placement group of a run id", () => {
  test("a keyed send through the public call makes its run in the group of its key", { timeout: TIMEOUT_MS }, async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-ts-groups-"));

    try {
      await withTempDatabase("ts_group", async (databaseUrl) => {
        const scriptPath = path.join(directory, "worker_script.ts");

        writeFileSync(scriptPath, workerScriptSource(TASKS_SOURCE), "utf8");

        const worker = spawnWorker([scriptPath], databaseUrl);
        const created = Perennial.create(SENDER, { database: { url: databaseUrl } });

        assert.ok(created.kind === "OK");

        const pg = new Client({ connectionString: databaseUrl });

        try {
          await untilLive(created.value, worker.stderr);
          await pg.connect();

          for (const key of ["inv-42", "k\u00e9y-\u00fc"]) {
            const sent: { readonly kind: string } = await created.value.sendKeyed(ECHO, 1, { key: Once.forever(key) });

            assert.equal(sent.kind, "SENT", JSON.stringify(sent));

            const digest = uuidText(keyDigest(TASK_KEY_DOMAIN, [Buffer.from(TASK_NAME, "utf8"), Buffer.from(key, "utf8")]));

            const rows = await pg.query<{ readonly id: string }>(
              "SELECT subject_id::text AS id FROM perennial.perennial_idempotency_keys WHERE key_digest = $1::uuid",
              [digest],
            );

            assert.equal(rows.rows.length, 1, `the key row of ${key}`);
            assert.equal(groupOf(rows.rows[0]!.id), groupOf(digest), `the run of key ${key}`);
          }
        } finally {
          worker.child.kill("SIGKILL");
          await pg.end();
          await created.value.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});
