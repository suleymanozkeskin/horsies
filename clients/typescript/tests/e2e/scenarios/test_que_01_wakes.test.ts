// Scenario QUE-01: a queue wake is sent on enqueue and on capacity change, and a live worker claims before its poll.

import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { test } from "bun:test";
import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as ledger from "./ledger.ts";
import { QUEUE, WAKE_GATE, program } from "./programs/queue_wakes.ts";
import { microsOf } from "./time.ts";

const LOCATOR = "queue_wakes:isolated";
const WAKE_BOUND = H.Duration.seconds(3);
const WAKE_BOUND_MS = WAKE_BOUND.microseconds / 1000;

interface Notice {
  readonly channel: string;
  readonly payload: string;
}

class NotifyReader {
  private readonly client: Client;
  private readonly notices: Notice[] = [];

  private constructor(client: Client) {
    this.client = client;
  }

  static async connect(url: string, channels: readonly string[]): Promise<NotifyReader> {
    const client = new Client({ connectionString: url });

    await client.connect();

    for (const channel of channels) {
      await client.query(`LISTEN ${channel}`);
    }

    const reader = new NotifyReader(client);

    client.on("notification", (message) => {
      reader.notices.push({ channel: message.channel, payload: message.payload ?? "" });
    });

    return reader;
  }

  async next(timeoutMs: number): Promise<Notice[]> {
    const deadline = performance.now() + timeoutMs;

    while (this.notices.length === 0) {
      if (performance.now() >= deadline) {
        return [];
      }

      await harness.sleepMs(20);
    }

    const first = this.notices.shift();

    return first === undefined ? [] : [first];
  }

  async drain(timeoutMs = 300): Promise<void> {
    await harness.sleepMs(timeoutMs);
    this.notices.length = 0;
  }

  async close(): Promise<void> {
    await this.client.end();
  }
}

/** The channel that a returned permit of the queue is told on (`perennial_owe_permit_notice`). */
async function permitChannel(url: string): Promise<string> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const rows = await client.query("SELECT queue_id FROM perennial.perennial_queues WHERE name = $1", [QUEUE.name]);

    assert.ok(rows.rows.length > 0, QUEUE.name);
    const queueId = Number((rows.rows[0] as { readonly queue_id: unknown }).queue_id);

    return `perennial_permits_queue_${String(queueId)}`;
  } finally {
    await client.end();
  }
}

async function routeChannel(url: string): Promise<string> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const rows = await client.query(
      "SELECT cr.route_id FROM perennial.perennial_claim_routes cr "
        + "JOIN perennial.perennial_queues q ON q.queue_id = cr.queue_id "
        + "WHERE q.name = $1 AND cr.kind = 1 AND cr.execution_mode = 1",
      [QUEUE.name],
    );

    assert.ok(rows.rows.length > 0, QUEUE.name);
    const routeId = Number((rows.rows[0] as { readonly route_id: unknown }).route_id);

    return `perennial_route_${String(routeId)}`;
  } finally {
    await client.end();
  }
}

async function waitTaskWaiting(app: H.Perennial, run: H.TaskRunRef<{ readonly key: string }, { readonly key: string }, never>): Promise<void> {
  await harness.waitUntil(
    async () => {
      const state = await app.state(run);

      return state.kind === "FOUND"
        && state.value.state.kind === "OPEN"
        && state.value.state.code === "WAITING"
        ? true
        : undefined;
    },
    { bound: harness.STEP_BOUND, what: "the blocked task waiting for the queue place" },
  );
}

async function waitBodyStarts(
  url: string,
  body: string,
  key: string,
  count: number,
): Promise<ledger.BodyStart[]> {
  return await harness.waitUntil(
    async () => {
      const starts = (await ledger.bodyStarts(url, body)).filter((start) => start.key === key);

      return starts.length >= count ? starts : undefined;
    },
    { bound: harness.STEP_BOUND, what: `${String(count)} start(s) of ${body} for ${key}` },
  );
}

test("que_01_a_send_and_a_freed_place_wake_the_worker_before_the_claim_poll", async () => {
  await harness.withScenario("que01_wakes", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const warmup = await harness.whenRangeOpen(() => app.send(prog.quick, { key: "warmup" }));

      assert.equal(warmup.kind, "SENT", JSON.stringify(warmup));

      if (warmup.kind !== "SENT") {
        return;
      }

      assert.deepEqual(
        await helpers.waitForEnd(app, warmup.run, { bound: harness.STEP_BOUND }),
        { kind: "COMPLETED", value: { key: "warmup" } },
      );
      await harness.sleepMs(1_000);

      const channel = await routeChannel(url);
      const freedChannel = await permitChannel(url);
      const reader = await NotifyReader.connect(url, [channel, freedChannel]);

      try {
        const before = await helpersG.databaseTime(app);
        const beforeMicros = microsOf(before);
        const sent = await app.send(prog.quick, { key: "sent" });

        // guarantee: O8
        assert.equal(sent.kind, "SENT", JSON.stringify(sent));

        if (sent.kind !== "SENT") {
          return;
        }

        const enqueueNotices = await reader.next(WAKE_BOUND_MS);
        const starts = await waitBodyStarts(url, "wake_quick", "sent", 1);
        const sentEnd = await helpers.waitForEnd(app, sent.run, { bound: harness.STEP_BOUND });

        assert.deepEqual(sentEnd, { kind: "COMPLETED", value: { key: "sent" } }, JSON.stringify(sentEnd));
        // guarantee: O8
        assert.ok(
          enqueueNotices.length > 0 && enqueueNotices[0]?.channel === channel,
          JSON.stringify(enqueueNotices),
        );
        const firstStart = helpersH.must(starts[0], "missing sent body start");
        const delay = firstStart.startedAt - beforeMicros;

        // guarantee: O8
        assert.ok(delay < WAKE_BOUND.microseconds, `${String(delay)} us >= ${String(WAKE_BOUND.microseconds)} us`);

        const hold = await app.send(prog.hold, { key: "hold" });

        assert.equal(hold.kind, "SENT", JSON.stringify(hold));

        if (hold.kind !== "SENT") {
          return;
        }

        await waitBodyStarts(url, "wake_hold", "hold", 1);
        const blocked = await app.send(prog.quick, { key: "blocked" });

        assert.equal(blocked.kind, "SENT", JSON.stringify(blocked));

        if (blocked.kind !== "SENT") {
          return;
        }

        await waitTaskWaiting(app, blocked.run);
        await reader.drain(300);
        await ledger.openGate(url, WAKE_GATE);
        const capacityNotices = await reader.next(WAKE_BOUND_MS);
        const holdEnd = await helpers.waitForEnd(app, hold.run, { bound: harness.STEP_BOUND });
        const blockedEnd = await helpers.waitForEnd(app, blocked.run, { bound: harness.STEP_BOUND });

        assert.deepEqual(holdEnd, { kind: "COMPLETED", value: { key: "hold" } }, JSON.stringify(holdEnd));
        assert.deepEqual(blockedEnd, { kind: "COMPLETED", value: { key: "blocked" } }, JSON.stringify(blockedEnd));
        // guarantee: O8
        assert.ok(
          capacityNotices.length > 0 && capacityNotices[0]?.channel === freedChannel,
          JSON.stringify(capacityNotices),
        );
        const holdEffect = (await ledger.effectTimes(url, "wake_hold")).get("hold");

        assert.ok(holdEffect !== undefined, "missing wake_hold effect");
        const blockedStarts = (await ledger.bodyStarts(url, "wake_quick")).filter((start) => start.key === "blocked");

        assert.equal(blockedStarts.length, 1, JSON.stringify(blockedStarts));
        const blockedStart = helpersH.must(blockedStarts[0], "missing blocked body start");
        const gap = blockedStart.startedAt - holdEffect;

        // guarantee: O8
        assert.ok(gap < WAKE_BOUND.microseconds, `${String(gap)} us >= ${String(WAKE_BOUND.microseconds)} us`);
      } finally {
        await reader.close();
      }

      const exitCode = await worker.terminate();

      assert.equal(exitCode, 0, `${String(exitCode)}: ${worker.logTail()}`);
      assert.deepEqual(await worker.leakedChildren(), [], `w1 left child processes: ${JSON.stringify(await worker.leakedChildren())}`);
    });
  });
}, 180_000);
