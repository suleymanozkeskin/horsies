// A process with the most calls in flight refuses a call with a code of its own, and `close()` says what it found.

import assert from "node:assert/strict";
import { createServer, type AddressInfo, type Socket } from "node:net";
import { describe, test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";

import { Client } from "pg";

import {
  Definitions,
  Duration,
  Perennial,
  Queue,
  Retention,
  Retry,
  TestRuntime,
  defineTask,
  h,
  ignore,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** The bound of a process (`MAX_CALLS_IN_FLIGHT` of the native module). */
const MOST_CALLS_IN_FLIGHT = 65_536;

/** How long the app waits for a connection: longer than the calls that fill the queue need to start. */
const PATIENCE = Duration.seconds(300);

const QUEUE = Queue("full_queue", { priority: 1 });

const Work = defineTask({
  name: "full_queue_work",
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  queue: QUEUE,
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const DEFINITIONS = Definitions({ tasks: [implement(Work, async (_attempt, input) => ok(input.n))] });

function appOn(url: string, giveUpAfter: Duration = Duration.seconds(30)): Perennial {
  return assertOk(Perennial.create(DEFINITIONS, { database: { url, acquireTimeout: PATIENCE }, giveUpAfter }));
}

/** Runs `body` with the URL of a server that takes each connection and never answers, and with the call that ends the
 * server and its connections. */
async function withSilentServer(body: (url: string, hangUp: () => void) => Promise<void>): Promise<void> {
  const held = new Set<Socket>();

  const server = createServer((socket) => {
    held.add(socket);
    socket.on("error", () => held.delete(socket));
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));

  const hangUp = (): void => {
    for (const socket of held) {
      socket.destroy();
    }

    server.close();
  };

  try {
    // SAFETY: the server listens on a TCP port, so its address is an `AddressInfo`.
    const { port } = server.address() as AddressInfo;

    await body(`postgresql://postgres@127.0.0.1:${port}/never_answers?sslmode=disable&connect_timeout=300`, hangUp);
  } finally {
    hangUp();
  }
}

describe("a full call queue", () => {
  test("a call past the bound is refused, a call in a caller transaction runs, and close is not refused", async () => {
    await withTempDatabase("full_queue", async (url) => {
      const runtime = assertOk(await TestRuntime.create(DEFINITIONS, { url }));
      const pg = new Client({ connectionString: url });

      await pg.connect();

      try {
        await withSilentServer(async (silent, hangUp) => {
          const waiting = appOn(silent, Duration.seconds(0));

          const reads = Promise.all(
            Array.from({ length: MOST_CALLS_IN_FLIGHT }, () => waiting.queues.state(QUEUE.name)),
          );

          const refused = assertKind(await runtime.app.send(Work, { n: 1 }), "NOT_SENT");

          assert.ok(refused.reason.kind === "TRANSIENT_ERROR", refused.reason.kind);
          assert.equal(refused.reason.code, "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED");
          assert.match(refused.reason.detail, /this process has 65536 calls in flight/u);

          const ended = await runtime.app.inTransaction(pg, async (tx) => {
            ignore(assertKind(await tx.now.send(Work, { n: 1 }), "SENT_ON_COMMIT"));
          });

          ignore(assertKind(ended, "COMMITTED"));

          assert.deepEqual(await appOn(url).close(), { kind: "NEVER_CONNECTED" });

          hangUp();
          assert.ok((await reads).every((read) => read.kind === "NOT_READ"));
          assert.deepEqual(await waiting.close(), { kind: "NEVER_CONNECTED" });
          ignore(assertKind(await runtime.app.send(Work, { n: 2 }), "SENT"));
        });
      } finally {
        await pg.end();
        await runtime.close();
      }
    });
  });
});

describe("app.close", () => {
  test("it tells an app that never connected, a closed one, and the writes that did not end", async () => {
    await withTempDatabase("close_answer", async (url) => {
      const runtime = assertOk(await TestRuntime.create(DEFINITIONS, { url }));
      const other = new Client({ connectionString: url });

      await other.connect();

      try {
        const unused = appOn(url);

        assert.deepEqual(await unused.close(), { kind: "NEVER_CONNECTED" });
        assert.deepEqual(await unused.close(), { kind: "ALREADY_CLOSED" });

        const used = appOn(url);

        ignore(assertKind(await used.send(Work, { n: 1 }), "SENT"));
        assert.deepEqual(await used.close(), { kind: "CLOSED" });

        const writing = appOn(url);

        ignore(assertKind(await writing.send(Work, { n: 1 }), "SENT"));
        await other.query("BEGIN");
        await other.query("SET LOCAL idle_in_transaction_session_timeout = 0");
        await other.query("LOCK TABLE perennial.perennial_task_runs IN ACCESS EXCLUSIVE MODE");

        const held = Promise.allSettled([writing.send(Work, { n: 2 })]);

        await delay(500);
        assert.deepEqual(await writing.close(), { kind: "CLOSED_WITH_WRITES_UNFINISHED", unfinished: 1 });
        await other.query("ROLLBACK");
        assert.equal((await held).length, 1);
      } finally {
        await other.end();
        await runtime.close();
      }
    });
  });

  test("the close of the app of a test runtime waits for a write while the runtime closes too", async () => {
    await withTempDatabase("close_runtime", async (url) => {
      const runtime = assertOk(await TestRuntime.create(DEFINITIONS, { url }));
      const other = new Client({ connectionString: url });

      await other.connect();

      try {
        ignore(assertKind(await runtime.app.send(Work, { n: 1 }), "SENT"));
        await other.query("BEGIN");
        await other.query("SET LOCAL idle_in_transaction_session_timeout = 0");
        await other.query("LOCK TABLE perennial.perennial_task_runs IN ACCESS EXCLUSIVE MODE");

        const write = Promise.allSettled([runtime.app.send(Work, { n: 2 })]);

        await delay(300);

        const ofTheRuntime = runtime.close();

        await delay(300);

        const ofTheApp = runtime.app.close();

        await delay(300);
        await other.query("ROLLBACK");
        assert.deepEqual(await ofTheApp, { kind: "CLOSED" });
        assert.equal((await write).length, 1);
        await ofTheRuntime;
      } finally {
        await other.end();
      }
    });
  });
});
