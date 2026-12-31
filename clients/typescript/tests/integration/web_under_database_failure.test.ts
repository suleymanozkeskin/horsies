// The web UI answers 503 DATABASE_UNAVAILABLE while the database does not answer and 200 after it returns.

import assert from "node:assert/strict";
import net from "node:net";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Retention,
  Retry,
  TestRuntime,
  defineTask,
  h,
  implement,
  ok,
  WebAccess,
} from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

requireDevAddon();

const TEST_TIMEOUT_MS = 60_000;

const ECHO_TASK = defineTask({
  name: "ts_web_db_failure_echo",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const DEFS = Definitions({
  tasks: [implement(ECHO_TASK, async (_a, s) => ok(s))],
});

const READ_ROUTES = [
  "/api/tasks",
  "/api/workflows",
  "/api/quarantines",
  "/api/run-limits",
  "/api/schedules",
  "/api/queues",
  "/api/health",
  "/api/workers",
  "/api/meta",
] as const;

class CuttableTcpProxy {
  private readonly openSockets = new Set<net.Socket>();
  private server: net.Server | undefined;
  private boundPort = 0;

  private readonly upstreamHost: string;
  private readonly upstreamPort: number;

  constructor(upstreamHost: string, upstreamPort: number) {
    this.upstreamHost = upstreamHost;
    this.upstreamPort = upstreamPort;
  }

  get port(): number {
    return this.boundPort;
  }

  async start(): Promise<void> {
    this.server = net.createServer((clientSocket) => {
      const upstreamSocket = net.connect(this.upstreamPort, this.upstreamHost);

      this.openSockets.add(clientSocket);
      this.openSockets.add(upstreamSocket);

      const cleanup = (): void => {
        this.openSockets.delete(clientSocket);
        this.openSockets.delete(upstreamSocket);
      };

      clientSocket.on("error", () => upstreamSocket.destroy());
      upstreamSocket.on("error", () => clientSocket.destroy());
      clientSocket.on("close", cleanup);
      upstreamSocket.on("close", cleanup);

      clientSocket.pipe(upstreamSocket);
      upstreamSocket.pipe(clientSocket);
    });

    await new Promise<void>((resolve, reject) => {
      this.server?.once("error", reject);
      this.server?.listen(this.boundPort, "127.0.0.1", () => {
        const addr = this.server?.address();

        if (addr !== null && typeof addr === "object") {
          this.boundPort = addr.port;
        }

        resolve();
      });
    });
  }

  async cut(): Promise<void> {
    for (const sock of this.openSockets) {
      sock.destroy();
    }

    this.openSockets.clear();

    const server = this.server;

    this.server = undefined;

    if (server !== undefined) {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  }
}

describe("web UI under database failure", () => {
  test("every route kind of the web app answers 503 DATABASE_UNAVAILABLE while the database does not answer and 200 after it returns", async () => {
    await withTempDatabase("web_db_fail", async (dbUrl) => {
      const parsed = new URL(dbUrl);
      const upstreamPort = Number(parsed.port || "5432");
      const proxy = new CuttableTcpProxy(parsed.hostname, upstreamPort);

      await proxy.start();

      const proxied = new URL(dbUrl);

      proxied.hostname = "127.0.0.1";
      proxied.port = String(proxy.port);

      const rt = assertOk(await TestRuntime.create(DEFS, { url: proxied.toString() }));
      const decoder = new TextDecoder();

      try {
        const webUi = rt.app.ops.webUi({ access: WebAccess.checkedBy(async () => ok("VIEW_AND_COMMAND")), allowCommands: true });

        for (const route of READ_ROUTES) {
          const okResp = await webUi.handle({
            method: "GET",
            path: route,
            headers: new Map(),
            body: new Uint8Array(),
          });

          assert.equal(okResp.status, 200, `${route} before cut returned ${okResp.status}`);
        }

        await proxy.cut();

        for (const route of READ_ROUTES) {
          const downResp = await webUi.handle({
            method: "GET",
            path: route,
            headers: new Map(),
            body: new Uint8Array(),
          });

          const bodyText = decoder.decode(downResp.body);

          if (route === "/api/meta") {
            // `/api/meta` of a warm app keeps the schema state read before the cut.
            assert.equal(downResp.status, 200, `/api/meta during cut returned ${downResp.status}: ${bodyText}`);
            assert.equal(JSON.parse(bodyText).schema.state, "MATCH", bodyText);
          } else {
            assert.equal(downResp.status, 503, `${route} during cut returned ${downResp.status}: ${bodyText}`);
            assert.ok(bodyText.includes("DATABASE_UNAVAILABLE"), `${route} missing DATABASE_UNAVAILABLE: ${bodyText}`);
          }
        }

        const runsResp = await webUi.handle({
          method: "GET",
          path: "/api/runs?list=OPEN_TASK_RUNS",
          headers: new Map(),
          body: new Uint8Array(),
        });

        const runsBody = decoder.decode(runsResp.body);

        assert.equal(runsResp.status, 503, `/api/runs?list=OPEN_TASK_RUNS during cut returned ${runsResp.status}: ${runsBody}`);
        assert.ok(runsBody.includes("DATABASE_UNAVAILABLE"), `/api/runs?list=OPEN_TASK_RUNS missing DATABASE_UNAVAILABLE: ${runsBody}`);

        const writeResp = await webUi.handle({
          method: "POST",
          path: "/api/queues/default/pause",
          headers: new Map([
            ["content-type", "application/json"],
            ["x-perennial-intent", "action"],
          ]),
          body: new TextEncoder().encode(JSON.stringify({ reason: "outage test" })),
        });

        const writeBody = decoder.decode(writeResp.body);

        assert.equal(writeResp.status, 503, `POST pause during cut returned ${writeResp.status}: ${writeBody}`);
        assert.ok(writeBody.includes("DATABASE_UNAVAILABLE"), `POST pause missing DATABASE_UNAVAILABLE: ${writeBody}`);

        await proxy.start();

        const restored = await webUi.handle({
          method: "GET",
          path: "/api/meta",
          headers: new Map(),
          body: new Uint8Array(),
        });

        assert.equal(restored.status, 200, `GET /api/meta after restore returned ${restored.status}`);
      } finally {
        await proxy.cut();
        await rt.close();
      }
    });
  }, TEST_TIMEOUT_MS);
});
