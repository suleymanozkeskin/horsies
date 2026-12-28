import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createServer } from "node:http";
import type { Server } from "node:http";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";
import { pathToFileURL } from "node:url";

import { Definitions, Duration, Perennial, Queue, Retention, Retry, check, defineTask, h, implement, ok } from "perennial-engine";

import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;

const PERENNIAL_INDEX_URL = pathToFileURL(path.resolve(import.meta.dirname, "../../perennial/src/index.ts")).href;

const TASK_NAME = "e2e_span_hold";
const SPAN_WAIT_MS = 20_000;
const LIVE_WAIT_MS = 25_000;
const POLL_MS = 150;

/** A local HTTP collector: answers every POST with 200 and keeps the bytes of all bodies. */
function startCollector(): Promise<{ readonly server: Server; readonly endpoint: string; readonly bodies: Buffer[] }> {
  const bodies: Buffer[] = [];

  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];

    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => {
      bodies.push(Buffer.concat(chunks));
      response.writeHead(200, { "Content-Type": "application/x-protobuf", "Content-Length": "0" });
      response.end();
    });
  });

  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address() as AddressInfo;

      resolve({ server, endpoint: `http://127.0.0.1:${port}/v1/traces`, bodies });
    });
  });
}

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

describe("ended spans (live worker with an OTLP trace endpoint)", () => {
  test("a worker with an endpoint sends a span for an isolated attempt that it killed at its timeout", { timeout: TEST_TIMEOUT_MS }, async () => {
    const collector = await startCollector();

    try {
      await withTempDatabase("e2e_ended_spans", async (dbUrl) => {
        const holdQueue = Queue("e2e_span_q", { priority: 50 });

        const holdTask = defineTask({
          name: TASK_NAME,
          input: h.object({ n: h.int() }),
          output: h.object({ n: h.int() }),
          execution: "ISOLATED",
          queue: holdQueue,
          cancelGrace: Duration.seconds(1),
          onStopRequest: "KILL_AFTER_GRACE",
          timeout: Duration.seconds(2),
          retry: Retry.none(),
          retention: Retention.days(7),
        });

        const defs = Definitions({
          tasks: [
            implement(holdTask, async (_attempt, input) => {
              await sleep(60_000);

              return ok({ n: input.n });
            }),
          ],
          workflows: [],
        });

        assertOk(check(defs));

        const tmpDir = mkdtempSync(path.join(tmpdir(), "perennial-e2e-spans-"));
        const workerScript = path.join(tmpDir, "span_worker.ts");

        writeFileSync(
          workerScript,
          `
import { Definitions, Duration, Perennial, Queue, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};


const holdQueue = Queue("e2e_span_q", { priority: 50 });
const holdTask = defineTask({
  name: ${JSON.stringify(TASK_NAME)},
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int() }),
  execution: "ISOLATED", queue: holdQueue, cancelGrace: Duration.seconds(1), onStopRequest: "KILL_AFTER_GRACE",
  timeout: Duration.seconds(2),
  retry: Retry.none(),
  retention: Retention.days(7),
});
const defs = Definitions({
  tasks: [implement(holdTask, async (_attempt, input) => {
    await new Promise<void>((resolve) => setTimeout(resolve, 60_000));
    return ok({ n: input.n });
  })],
  workflows: [],
});

const created = Perennial.create(defs, {
  database: { url: process.env["PERENNIAL_E2E_DB_URL"] ?? "" },
  worker: {
    name: "e2e-span-worker",
    isolated: { count: 1 },
    beatInterval: Duration.seconds(1),
    selfStopAfter: Duration.seconds(10),
  },
  telemetry: { otlpTraceEndpoint: process.env["PERENNIAL_E2E_OTLP_ENDPOINT"] ?? "" },
});
if (created.kind !== "OK") {
  process.stderr.write("create failed: " + JSON.stringify(created.error.problems) + "\\n");
  process.exit(2);
}
const stopped = await created.value.serve();
await created.value.close();
process.exit(stopped.kind === "OK" ? 0 : 3);
`,
          "utf8",
        );

        const worker = spawn(process.execPath, [workerScript], {
          env: { ...process.env, PERENNIAL_E2E_DB_URL: dbUrl, PERENNIAL_E2E_OTLP_ENDPOINT: collector.endpoint },
          stdio: ["ignore", "pipe", "pipe"],
        });

        let workerStderr = "";

        worker.stderr.on("data", (chunk: Buffer) => {
          workerStderr += chunk.toString("utf8");
        });
        worker.stdout.resume();

        const client = assertOk(Perennial.create(defs, { database: { url: dbUrl } }));

        try {
          const liveDeadline = Date.now() + LIVE_WAIT_MS;
          let live = false;

          while (!live && Date.now() < liveDeadline) {
            assert.equal(worker.exitCode, null, `the worker exited before it was LIVE; stderr=${workerStderr}`);

            const health = await client.ops.health();

            live = health.kind === "FOUND" && health.value.workers.some((w) => w.state === "LIVE");

            if (!live) {
              await sleep(POLL_MS);
            }
          }

          assert.ok(live, `no LIVE worker; stderr=${workerStderr}`);

          let sent = await client.send(holdTask, { n: 1 });

          for (let tries = 0; sent.kind !== "SENT" && tries < 40; tries += 1) {
            await sleep(250);
            sent = await client.send(holdTask, { n: 1 });
          }

          const run = assertOk(sent).run;
          const ended = await client.wait(run, { maxWait: Duration.seconds(30) });

          assert.equal(ended.kind, "NOT_COMPLETED", `the run did not end at its timeout: ${JSON.stringify(ended)}`);

          const spanDeadline = Date.now() + SPAN_WAIT_MS;
          let seen = false;

          while (!seen && Date.now() < spanDeadline) {
            seen = collector.bodies.some(
              (body) => body.includes(Buffer.from(TASK_NAME)) && body.includes(Buffer.from("TASK_TIMEOUT")),
            );

            if (!seen) {
              await sleep(200);
            }
          }

          assert.ok(
            seen,
            `no span for the killed attempt reached the collector: ${collector.bodies.length} bodies; stderr=${workerStderr}`,
          );
        } finally {
          worker.kill("SIGKILL");
          await client.close();
          rmSync(tmpDir, { recursive: true, force: true });
        }
      });
    } finally {
      collector.server.close();
    }
  });
});
