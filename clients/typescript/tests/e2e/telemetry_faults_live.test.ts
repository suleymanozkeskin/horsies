// Telemetry faults on live TypeScript workers: a busy metrics port, a slow scrape client, an absent trace collector,
// and a trace collector that never answers. Tasks complete and the worker stops within the bound in every case.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { get as httpGet, type IncomingMessage } from "node:http";
import { connect as netConnect, createServer as createNetServer, type Server as NetServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Perennial,
  Retention,
  Retry,
  defineTask,
  h,
  implement,
  ok,
  type TaskRunRef,
  type WorkerFacts,
} from "../../perennial/src/index.ts";
import type { SendOutcome } from "../../perennial/src/sets.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive } from "../support/cli_worker.ts";
import { assertKind } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 240_000;
const SNAPSHOT_WAIT_S = 90;
const SERVING_WAIT_S = 60;
const STOP_BOUND_MS = 25_000;
const ENDPOINT_MAX_CONNECTIONS = 16;
const ENDPOINT_REQUEST_TIMEOUT_MS = 5_000;
const SLOW_CLOSE_BOUND_MS = ENDPOINT_REQUEST_TIMEOUT_MS + 6_000;

const QUICK_TASK = defineTask({
  name: "ts_telemetry_quick",
  input: h.int(),
  output: h.int(),
  execution: "ISOLATED",
  timeout: Duration.seconds(30),
  cancelGrace: Duration.seconds(1),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const SENDER_DEFS = Definitions({
  tasks: [implement(QUICK_TASK, async (_attempt, input) => ok(input + 1))],
});

function workerSource(): string {
  return [
    `import { Definitions, Duration, Perennial, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `const quick = defineTask({ name: "ts_telemetry_quick", input: h.int(), output: h.int(), execution: "ISOLATED", timeout: Duration.seconds(30), cancelGrace: Duration.seconds(1), retry: Retry.none(), retention: Retention.days(1) });`,
    `const definitions = Definitions({ tasks: [implement(quick, async (_attempt, input) => ok(input + 1))] });`,
    `const telemetry = {};`,
    `const metricsPort = process.env.PERENNIAL_E2E_METRICS_PORT;`,
    `if (metricsPort !== undefined && metricsPort !== "") { telemetry.metrics = { port: Number(metricsPort) }; }`,
    `const otlpEndpoint = process.env.PERENNIAL_E2E_OTLP_ENDPOINT;`,
    `if (otlpEndpoint !== undefined && otlpEndpoint !== "") { telemetry.otlpTraceEndpoint = otlpEndpoint; }`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "ts-telemetry-worker",`,
    `    isolated: { count: 1 },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(10),`,
    `    shutdownWaitLimit: Duration.seconds(10),`,
    `  },`,
    `  telemetry,`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

async function sleep(ms: number): Promise<void> {
  await new Promise<void>((resolve) => setTimeout(resolve, ms));
}

async function untilSent<R>(call: () => Promise<SendOutcome<R>>): Promise<R> {
  const deadline = Date.now() + 60_000;

  for (;;) {
    const outcome = await call();

    if (outcome.kind === "SENT") {
      return outcome.run;
    }

    if (outcome.kind === "NOT_SENT" && outcome.reason.retry === "LATER" && Date.now() < deadline) {
      await sleep(200);
      continue;
    }

    assert.fail(`send did not commit: ${JSON.stringify(outcome)}`);
  }
}

async function waitQuick(client: Perennial, input: number): Promise<number> {
  const run: TaskRunRef<number, number, never> = await untilSent(() => client.send(QUICK_TASK, input));
  const ended = assertKind(await client.wait(run, { maxWait: Duration.seconds(30) }), "COMPLETED");

  return ended.value;
}

async function factsUntil(
  client: Perennial,
  predicate: (facts: WorkerFacts) => boolean,
  seconds: number,
): Promise<WorkerFacts> {
  const deadline = Date.now() + seconds * 1_000;
  let last: WorkerFacts[] = [];

  while (Date.now() < deadline) {
    const health = await client.ops.health();

    if (health.kind === "FOUND") {
      last = health.value.workers.filter((worker): worker is WorkerFacts => worker.kind === "WORKER_FACTS");
      const found = last.find(predicate);

      if (found !== undefined) {
        return found;
      }
    }

    await sleep(300);
  }

  throw new Error(`no worker snapshot met the condition in ${String(seconds)}s: ${JSON.stringify(last)}`);
}

interface HttpAnswer {
  readonly answered: true;
  readonly status: number;
  readonly body: string;
}

interface HttpNotAnswered {
  readonly answered: false;
  readonly cause: string;
}

type HttpResult = HttpAnswer | HttpNotAnswered;

function httpGetPort(port: number, pathName: string): Promise<HttpResult> {
  return new Promise((resolve) => {
    const request = httpGet(`http://localhost:${String(port)}${pathName}`, (response: IncomingMessage) => {
      const chunks: Buffer[] = [];

      response.on("data", (chunk: Buffer) => chunks.push(chunk));
      response.on("end", () => {
        resolve({ answered: true, status: response.statusCode ?? 0, body: Buffer.concat(chunks).toString("utf8") });
      });
    });

    request.setTimeout(5_000, () => {
      request.destroy(new Error("the request timed out"));
    });
    request.on("error", (error: Error) => {
      resolve({ answered: false, cause: String(error) });
    });
  });
}

function listenServer(server: NetServer, port: number, host: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const onError = (error: Error): void => {
      reject(error);
    };

    server.once("error", onError);
    server.listen(port, host, () => {
      server.off("error", onError);
      resolve();
    });
  });
}

function closeServer(server: NetServer): Promise<void> {
  return new Promise((resolve) => {
    server.close(() => resolve());
  });
}

interface PortHold {
  readonly port: number;
  release: () => Promise<void>;
}

async function holdLocalhostPort(): Promise<PortHold> {
  for (let attempt = 0; attempt < 50; attempt += 1) {
    const v4 = createNetServer();

    try {
      await listenServer(v4, 0, "127.0.0.1");
    } catch {
      v4.close();
      continue;
    }

    const address = v4.address();

    if (address === null || typeof address === "string") {
      await closeServer(v4);
      continue;
    }

    const port = address.port;
    const v6 = createNetServer();

    try {
      await listenServer(v6, port, "::1");
    } catch {
      await closeServer(v4);
      v6.close();
      continue;
    }

    let released = false;

    return {
      port,
      release: async (): Promise<void> => {
        if (released) {
          return;
        }

        released = true;
        await closeServer(v4);
        await closeServer(v6);
      },
    };
  }

  throw new Error("no port is free on both 127.0.0.1 and ::1");
}

async function freePort(): Promise<number> {
  const server = createNetServer();

  await listenServer(server, 0, "127.0.0.1");
  const address = server.address();

  if (address === null || typeof address === "string") {
    await closeServer(server);
    throw new Error("the free port probe has no address");
  }

  const port = address.port;

  await closeServer(server);

  return port;
}

function openSocket(port: number): Promise<Socket> {
  return new Promise((resolve, reject) => {
    const socket = netConnect({ host: "localhost", port });

    socket.on("error", () => undefined);

    const timer = setTimeout(() => {
      socket.destroy();
      reject(new Error("the connection did not open within 5s"));
    }, 5_000);

    socket.once("connect", () => {
      clearTimeout(timer);
      resolve(socket);
    });
  });
}

type ServerEnd = "closed" | "data" | "silent";

function serverEndOf(socket: Socket, seconds: number): Promise<ServerEnd> {
  if (socket.destroyed || socket.readableEnded) {
    return Promise.resolve("closed");
  }

  return new Promise((resolve) => {
    let settled = false;

    const settle = (result: ServerEnd): void => {
      if (settled) {
        return;
      }

      settled = true;
      clearTimeout(timer);
      socket.off("data", onData);
      socket.off("end", onClosed);
      socket.off("close", onClosed);
      socket.off("error", onClosed);
      resolve(result);
    };

    const onData = (): void => settle("data");
    const onClosed = (): void => settle("closed");
    const timer = setTimeout(() => settle("silent"), seconds * 1_000);

    socket.once("data", onData);
    socket.once("end", onClosed);
    socket.once("close", onClosed);
    socket.once("error", onClosed);
  });
}

async function withTelemetryWorker(
  label: string,
  extraEnvironment: Record<string, string>,
  body: (client: Perennial, worker: ReturnType<typeof spawnWorker>) => Promise<void>,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-ts-telemetry-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "telemetry_worker.ts");

      writeFileSync(scriptPath, workerSource(), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl, extraEnvironment);
      const created = Perennial.create(SENDER_DEFS, { database: { url: databaseUrl } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      try {
        await untilLive(created.value, worker.stderr);
        await body(created.value, worker);
      } catch (cause) {
        console.log("TELEMETRY WORKER STDERR", worker.stderr().slice(-3000));
        throw cause;
      } finally {
        if (worker.child.exitCode === null && worker.child.signalCode === null) {
          worker.child.kill("SIGKILL");
          await endedWithin(worker.ended, 10_000, "telemetry worker kill").catch(() => undefined);
        }

        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("telemetry faults on live workers", () => {
  test("a busy metrics port leaves the worker running tasks and the endpoint serves once the port is free", async () => {
    const hold = await holdLocalhostPort();

    try {
      await withTelemetryWorker(
        "telemetry_busy_port",
        { PERENNIAL_E2E_METRICS_PORT: String(hold.port) },
        async (client) => {
          assert.equal(await waitQuick(client, 1), 2);
          const down = await factsUntil(client, (facts) => facts.telemetryState === "DOWN", SNAPSHOT_WAIT_S);

          await hold.release();
          assert.equal(await waitQuick(client, 2), 3);
          const serving = await factsUntil(client, (facts) => facts.telemetryState === "SERVING", SERVING_WAIT_S);
          const answer = await httpGetPort(hold.port, "/metrics");

          assert.equal(down.telemetryState, "DOWN");
          assert.equal(serving.telemetryState, "SERVING");
          assert.equal(answer.answered, true, JSON.stringify(answer));

          if (answer.answered) {
            assert.equal(answer.status, 200, answer.body);
            assert.ok(answer.body.includes("perennial_"), answer.body);
          }
        },
      );
    } finally {
      await hold.release();
    }
  }, TEST_TIMEOUT_MS);

  test("a slow scrape client holds the endpoint without stopping tasks and every bound holds", async () => {
    const port = await freePort();

    await withTelemetryWorker("telemetry_slow_scrape", { PERENNIAL_E2E_METRICS_PORT: String(port) }, async (client) => {
      await factsUntil(client, (facts) => facts.telemetryState === "SERVING", SERVING_WAIT_S);

      const held: Socket[] = [];

      try {
        for (let index = 0; index < ENDPOINT_MAX_CONNECTIONS; index += 1) {
          held.push(await openSocket(port));
        }

        const over = await openSocket(port);
        const overEnd = await serverEndOf(over, 3);

        over.destroy();
        assert.equal(overEnd, "closed", "a connection over the bound was not closed at once");
        assert.equal(await waitQuick(client, 1), 2);

        const started = Date.now();
        const ends = await Promise.all(held.map((socket) => serverEndOf(socket, SLOW_CLOSE_BOUND_MS / 1_000)));
        const closedAfterMs = Date.now() - started;

        assert.ok(
          ends.every((end) => end === "closed"),
          `a held connection was not closed by the server: ${JSON.stringify(ends)}`,
        );
        assert.ok(closedAfterMs <= SLOW_CLOSE_BOUND_MS, `the held connections closed after ${String(closedAfterMs)}ms`);

        for (const socket of held) {
          socket.destroy();
        }

        const answer = await httpGetPort(port, "/metrics");

        assert.equal(answer.answered, true, JSON.stringify(answer));

        if (answer.answered) {
          assert.equal(answer.status, 200, answer.body);
          assert.ok(answer.body.includes("perennial_"), answer.body);
        }

        assert.equal(await waitQuick(client, 2), 3);
      } finally {
        for (const socket of held) {
          socket.destroy();
        }
      }
    });
  }, TEST_TIMEOUT_MS);

  test("tasks complete and the worker stops in time when the trace collector is absent", async () => {
    let attempts = 0;

    const collector = createNetServer((socket) => {
      socket.on("error", () => undefined);
      attempts += 1;
      socket.destroy();
    });

    await listenServer(collector, 0, "127.0.0.1");
    const address = collector.address();

    if (address === null || typeof address === "string") {
      await closeServer(collector);
      throw new Error("the absent collector has no address");
    }

    const endpoint = `http://127.0.0.1:${String(address.port)}/v1/traces`;

    try {
      await withTelemetryWorker("telemetry_absent_collector", { PERENNIAL_E2E_OTLP_ENDPOINT: endpoint }, async (client, worker) => {
        const outs: number[] = [];

        for (let input = 0; input < 3; input += 1) {
          outs.push(await waitQuick(client, input));
        }

        assert.deepEqual(outs, [1, 2, 3]);

        const acceptDeadline = Date.now() + 15_000;

        while (attempts === 0 && Date.now() < acceptDeadline) {
          await sleep(100);
        }

        assert.ok(attempts > 0, "the exporter did not attempt to connect to the absent collector");

        const started = Date.now();

        worker.child.kill("SIGTERM");
        const ended = await endedWithin(worker.ended, 40_000, "absent collector worker stop");
        const stopMs = Date.now() - started;

        assert.equal(ended.code, 0, JSON.stringify(ended));
        assert.ok(stopMs <= STOP_BOUND_MS, `the worker stopped after ${String(stopMs)}ms`);
      });
    } finally {
      await closeServer(collector);
    }
  }, TEST_TIMEOUT_MS);

  test("tasks complete and the worker stops in time when the trace collector never answers", async () => {
    const sockets: Socket[] = [];

    const collector = createNetServer((socket) => {
      socket.on("error", () => undefined);
      sockets.push(socket);
    });

    await listenServer(collector, 0, "127.0.0.1");
    const address = collector.address();

    if (address === null || typeof address === "string") {
      await closeServer(collector);
      throw new Error("the silent collector has no address");
    }

    const endpoint = `http://127.0.0.1:${String(address.port)}/v1/traces`;

    try {
      await withTelemetryWorker("telemetry_hung_collector", { PERENNIAL_E2E_OTLP_ENDPOINT: endpoint }, async (client, worker) => {
        const outs: number[] = [];

        for (let input = 0; input < 3; input += 1) {
          outs.push(await waitQuick(client, input));
        }

        assert.deepEqual(outs, [1, 2, 3]);

        const acceptDeadline = Date.now() + 15_000;

        while (sockets.length === 0 && Date.now() < acceptDeadline) {
          await sleep(100);
        }

        assert.ok(sockets.length > 0, "the exporter did not connect to the hung collector");

        const started = Date.now();

        worker.child.kill("SIGTERM");
        const ended = await endedWithin(worker.ended, 40_000, "hung collector worker stop");
        const stopMs = Date.now() - started;

        assert.equal(ended.code, 0, JSON.stringify(ended));
        assert.ok(stopMs <= STOP_BOUND_MS, `the worker stopped after ${String(stopMs)}ms`);
      });
    } finally {
      for (const socket of sockets) {
        socket.destroy();
      }

      await closeServer(collector);
    }
  }, TEST_TIMEOUT_MS);
});
