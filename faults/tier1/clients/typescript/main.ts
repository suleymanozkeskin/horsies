// Entry point for TypeScript fault worker, children, and black-box `ctl` CLI.

import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { isMainThread } from "node:worker_threads";

import {
  allowAll,
  cli,
  createMonitoringHandler,
  type Horsies,
} from "../../../../clients/typescript/horsies/src/index.ts";
import { requireDevAddon } from "../../../../clients/typescript/horsies/src/native/dev-addon.ts";
import {
  buildApp,
  faultEcho,
  faultHealthcheck,
  faultL2FinalizeOnce,
  faultL2FinalizeRetryable,
  faultL3StartProbe,
  faultL5Zombie,
  faultL5ZombieDefaultPolicy,
  faultL5ZombieSharedAsync,
  faultL5ZombieSharedThread,
  normalizeDetail,
  type NormalizedTaskDetail,
  waitForGate,
  writeMarker,
} from "./app.ts";

if (isMainThread) {
  void requireDevAddon();
}

const TERMINAL_STATUSES = new Set(["COMPLETED", "FAILED", "CANCELLED", "EXPIRED"]);
const HEALTHCHECK_WAIT_SLICE_MS = 5_000;
const HEALTHCHECK_WAIT_MIN_MS = 500;
const HEALTHCHECK_POLL_MS = 250;
const GATED_SEND_WAIT_S = 30;
const WAIT_TASKS_POLL_MS = 100;
const WORKER_STATE_POLL_MS = 200;

function parseBool(raw: string, label: string): boolean {
  if (raw === "true") {
    return true;
  }
  if (raw === "false") {
    return false;
  }
  throw new Error(`bad ${label} ${JSON.stringify(raw)}`);
}

function parseFiniteNumber(raw: string, label: string): number {
  const value = Number(raw);
  if (!Number.isFinite(value)) {
    throw new Error(`bad ${label} ${JSON.stringify(raw)}`);
  }
  return value;
}

async function runCtl(app: Horsies, args: readonly string[]): Promise<unknown> {
  const cmd = args[0];

  if (cmd === "healthcheck" && args.length === 2) {
    const timeoutS = Math.max(1, parseFiniteNumber(args[1]!, "timeout_s"));
    const deadlineMs = Date.now() + timeoutS * 1000;
    let lastErr = "";
    while (Date.now() < deadlineMs) {
      const sent = await app.send(faultHealthcheck, {});
      if (sent.ok) {
        const remMs = Math.max(
          HEALTHCHECK_WAIT_MIN_MS,
          Math.min(HEALTHCHECK_WAIT_SLICE_MS, Math.floor(deadlineMs - Date.now())),
        );
        const res = await sent.value.get({ waitMs: remMs });
        if (res.ok && res.value.kind === "succeeded") {
          return { task_id: sent.value.taskId };
        }
        lastErr = JSON.stringify(res);
      } else {
        lastErr = JSON.stringify(sent.error);
      }
      await new Promise((resolve) => setTimeout(resolve, HEALTHCHECK_POLL_MS));
    }
    throw new Error(`healthcheck timed out: ${lastErr}`);
  }

  if (cmd === "send-echo" && args.length === 3) {
    const prefix = args[1]!;
    const count = Math.trunc(parseFiniteNumber(args[2]!, "count"));
    if (count < 0) {
      throw new Error(`bad count ${args[2]}`);
    }
    const promises = Array.from({ length: count }, (_, i) =>
      app.send(faultEcho, { label: `${prefix}_${i}` }),
    );
    const results = await Promise.all(promises);
    const ids: string[] = [];
    for (const res of results) {
      if (!res.ok) {
        throw new Error(`send-echo failed: ${JSON.stringify(res.error)}`);
      }
      ids.push(res.value.taskId);
    }
    return { task_ids: ids };
  }

  if (cmd === "send-echo-gated" && args.length === 6) {
    const runId = args[1]!;
    const readyName = args[2]!;
    const gateName = args[3]!;
    const prefix = args[4]!;
    const count = Math.trunc(parseFiniteNumber(args[5]!, "count"));
    if (count < 0) {
      throw new Error(`bad count ${args[5]}`);
    }
    const ping = await app.pingDatabase();
    if (!ping.ok) {
      throw new Error(`pingDatabase failed: ${JSON.stringify(ping.error)}`);
    }
    writeMarker(runId, readyName, { ready: true });
    const released = await waitForGate(runId, gateName, GATED_SEND_WAIT_S);
    if (!released) {
      throw new Error(`send-echo-gated timed out waiting for gate ${gateName}`);
    }
    const promises = Array.from({ length: count }, (_, i) =>
      app.send(faultEcho, { label: `${prefix}_${i}` }),
    );
    const results = await Promise.all(promises);
    const ids: string[] = [];
    for (const res of results) {
      if (!res.ok) {
        throw new Error(`send-echo-gated failed: ${JSON.stringify(res.error)}`);
      }
      ids.push(res.value.taskId);
    }
    return { task_ids: ids };
  }

  if (cmd === "send-l3-start" && args.length === 5) {
    const runId = args[1]!;
    const prefix = args[2]!;
    const count = Math.trunc(parseFiniteNumber(args[3]!, "count"));
    const sleepMs = Math.trunc(parseFiniteNumber(args[4]!, "sleep_ms"));
    if (count < 0 || sleepMs < 0) {
      throw new Error(`bad count/sleep_ms ${args[3]} ${args[4]}`);
    }
    const promises = Array.from({ length: count }, (_, i) =>
      app.send(faultL3StartProbe, {
        run_id: runId,
        label: `${prefix}_${i}`,
        sleep_ms: sleepMs,
      }),
    );
    const results = await Promise.all(promises);
    const ids: string[] = [];
    for (const res of results) {
      if (!res.ok) {
        throw new Error(`send-l3-start failed: ${JSON.stringify(res.error)}`);
      }
      ids.push(res.value.taskId);
    }
    return { task_ids: ids };
  }

  if (cmd === "send-l3-start-gated" && args.length === 7) {
    const runId = args[1]!;
    const readyName = args[2]!;
    const gateName = args[3]!;
    const prefix = args[4]!;
    const count = Math.trunc(parseFiniteNumber(args[5]!, "count"));
    const sleepMs = Math.trunc(parseFiniteNumber(args[6]!, "sleep_ms"));
    if (count < 0 || sleepMs < 0) {
      throw new Error(`bad count/sleep_ms ${args[5]} ${args[6]}`);
    }
    const ping = await app.pingDatabase();
    if (!ping.ok) {
      throw new Error(`pingDatabase failed: ${JSON.stringify(ping.error)}`);
    }
    writeMarker(runId, readyName, { ready: true });
    const released = await waitForGate(runId, gateName, GATED_SEND_WAIT_S);
    if (!released) {
      throw new Error(`send-l3-start-gated timed out waiting for gate ${gateName}`);
    }
    const promises = Array.from({ length: count }, (_, i) =>
      app.send(faultL3StartProbe, {
        run_id: runId,
        label: `${prefix}_${i}`,
        sleep_ms: sleepMs,
      }),
    );
    const results = await Promise.all(promises);
    const ids: string[] = [];
    for (const res of results) {
      if (!res.ok) {
        throw new Error(`send-l3-start-gated failed: ${JSON.stringify(res.error)}`);
      }
      ids.push(res.value.taskId);
    }
    return { task_ids: ids };
  }

  if (cmd === "send-l2" && args.length === 5) {
    const runId = args[1]!;
    const caseId = args[2]!;
    const retryable = parseBool(args[3]!, "retryable");
    const holdTimeoutS = parseFiniteNumber(args[4]!, "hold_timeout_s");
    const contract = retryable ? faultL2FinalizeRetryable : faultL2FinalizeOnce;
    const sent = await app.send(contract, {
      run_id: runId,
      case_id: caseId,
      hold_timeout_s: holdTimeoutS,
    });
    if (!sent.ok) {
      throw new Error(`send-l2 failed: ${JSON.stringify(sent.error)}`);
    }
    return { task_id: sent.value.taskId };
  }

  if (cmd === "send-l5" && args.length === 6) {
    const runId = args[1]!;
    const caseId = args[2]!;
    const mode = args[3]!;
    const retryable = parseBool(args[4]!, "retryable");
    const holdTimeoutS = parseFiniteNumber(args[5]!, "hold_timeout_s");
    const payload = { run_id: runId, case_id: caseId, hold_timeout_s: holdTimeoutS };

    let sent;
    if (mode === "ISOLATED" && retryable) {
      sent = await app.send(faultL5Zombie, payload);
    } else if (mode === "ISOLATED" && !retryable) {
      sent = await app.send(faultL5ZombieDefaultPolicy, payload);
    } else if (mode === "SHARED_ASYNC" && retryable) {
      sent = await app.send(faultL5ZombieSharedAsync, payload);
    } else if (mode === "SHARED_THREAD" && retryable) {
      sent = await app.send(faultL5ZombieSharedThread, payload);
    } else {
      throw new Error(`unsupported send-l5 mode=${mode} retryable=${retryable}`);
    }
    if (!sent.ok) {
      throw new Error(`send-l5 failed: ${JSON.stringify(sent.error)}`);
    }
    return { task_id: sent.value.taskId };
  }

  if (cmd === "task-details" && args.length >= 2) {
    const out: Array<NormalizedTaskDetail | null> = [];
    for (const taskId of args.slice(1)) {
      const read = await app.monitoring.getTaskDetail(taskId);
      if (!read.ok) {
        throw new Error(`getTaskDetail(${taskId}) failed: ${JSON.stringify(read.error)}`);
      }
      if (read.value.kind === "found") {
        out.push(normalizeDetail(read.value.taskDetail));
      } else {
        out.push(null);
      }
    }
    return out;
  }

  if (cmd === "wait-tasks" && args.length >= 3) {
    const timeoutS = Math.max(1, parseFiniteNumber(args[1]!, "timeout_s"));
    const taskIds = args.slice(2);
    const deadlineMs = Date.now() + timeoutS * 1000;
    const settled = new Map<string, NormalizedTaskDetail>();

    while (settled.size < taskIds.length && Date.now() < deadlineMs) {
      for (const taskId of taskIds) {
        if (settled.has(taskId)) {
          continue;
        }
        const read = await app.monitoring.getTaskDetail(taskId);
        if (
          read.ok &&
          read.value.kind === "found" &&
          TERMINAL_STATUSES.has(read.value.taskDetail.taskRow.status)
        ) {
          settled.set(taskId, normalizeDetail(read.value.taskDetail));
        }
      }
      if (settled.size < taskIds.length) {
        await new Promise((resolve) => setTimeout(resolve, WAIT_TASKS_POLL_MS));
      }
    }

    if (settled.size < taskIds.length) {
      throw new Error(
        `wait-tasks timed out after ${timeoutS}s: ${settled.size}/${taskIds.length} terminal`,
      );
    }

    return taskIds.map((id) => settled.get(id)!);
  }

  if (cmd === "wait-worker-state" && args.length === 4) {
    const hostname = args[1]!;
    const sinceEpochS = parseFiniteNumber(args[2]!, "since_epoch_s");
    const timeoutS = Math.max(1, parseFiniteNumber(args[3]!, "timeout_s"));
    const deadlineMs = Date.now() + timeoutS * 1000;
    let lastErr = "";
    while (Date.now() < deadlineMs) {
      const read = await app.monitoring.listWorkerStates();
      if (read.ok) {
        for (const state of read.value) {
          const snapS = state.snapshotAt.epochMilliseconds / 1000;
          if (state.hostname === hostname && snapS >= sinceEpochS) {
            return { worker_id: state.workerId, hostname: state.hostname };
          }
        }
      } else {
        lastErr = JSON.stringify(read.error);
      }
      await new Promise((resolve) => setTimeout(resolve, WORKER_STATE_POLL_MS));
    }
    throw new Error(
      `worker state for hostname=${JSON.stringify(hostname)} not published within ${timeoutS}s: ${lastErr}`,
    );
  }

  throw new Error(`unknown ctl args: ${JSON.stringify(args)}`);
}

async function readNodeRequestBody(incoming: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of incoming) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : Buffer.from(chunk as Uint8Array));
  }
  return Buffer.concat(chunks);
}

async function runWebMount(app: Horsies, args: readonly string[]): Promise<number> {
  let host = "0.0.0.0";
  let port = 8082;
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (arg === "--host" && i + 1 < args.length) {
      host = args[i + 1]!;
      i += 1;
    } else if (arg === "--port" && i + 1 < args.length) {
      port = Math.trunc(parseFiniteNumber(args[i + 1]!, "port"));
      i += 1;
    } else {
      process.stderr.write(`horsies-fault-ts web-mount unknown arg: ${JSON.stringify(arg)}\n`);
      return 2;
    }
  }

  const handler = createMonitoringHandler(app, {
    authorizationPolicy: allowAll(),
    basePath: "/monitoring",
  });

  const server = createServer((incoming: IncomingMessage, outgoing: ServerResponse) => {
    void (async () => {
      try {
        const method = incoming.method ?? "GET";
        const url = `http://${incoming.headers.host ?? `127.0.0.1:${port}`}${incoming.url ?? "/"}`;
        const headers = new Headers();
        for (const [key, value] of Object.entries(incoming.headers)) {
          if (value === undefined) {
            continue;
          }
          if (Array.isArray(value)) {
            for (const item of value) {
              headers.append(key, item);
            }
          } else {
            headers.set(key, value);
          }
        }
        const hasBody = method !== "GET" && method !== "HEAD";
        const body = hasBody ? await readNodeRequestBody(incoming) : undefined;
        const fetchReq = new Request(url, {
          method,
          headers,
          body: body && body.length > 0 ? body : undefined,
        });
        const response = await handler(fetchReq);
        const outHeaders: Record<string, string | string[]> = {};
        response.headers.forEach((v, k) => {
          outHeaders[k] = v;
        });
        outgoing.writeHead(response.status, outHeaders);
        const payload = Buffer.from(await response.arrayBuffer());
        outgoing.end(payload);
      } catch (cause) {
        const msg = cause instanceof Error ? cause.message : String(cause);
        process.stderr.write(`horsies-fault-ts web-mount request error: ${msg}\n`);
        if (!outgoing.headersSent) {
          outgoing.writeHead(500, { "content-type": "text/plain" });
        }
        outgoing.end("Internal Server Error");
      }
    })();
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen({ host, port }, () => {
      server.off("error", reject);
      resolve();
    });
  });

  await new Promise<void>((resolve) => {
    const stop = (): void => {
      void handler.close().catch(() => undefined);
      server.close(() => resolve());
      server.closeIdleConnections();
      setTimeout(() => {
        server.closeAllConnections();
        resolve();
      }, 2_000).unref();
    };
    process.once("SIGTERM", stop);
    process.once("SIGINT", stop);
  });
  return 0;
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  if (argv[0] === "web-mount") {
    const built = buildApp(undefined, { observeOnly: true });
    if (!built.ok) {
      process.stderr.write(`horsies-fault-ts: buildApp refused: ${built.error}\n`);
      process.exitCode = 1;
      return;
    }
    process.exitCode = await runWebMount(built.value, argv.slice(1));
    return;
  }
  if (argv[0] === "metrics") {
    const built = buildApp(undefined, { observeOnly: true });
    if (!built.ok) {
      process.stderr.write(`horsies-fault-ts: buildApp refused: ${built.error}\n`);
      process.exitCode = 1;
      return;
    }
    process.exitCode = await cli.run(built.value);
    return;
  }
  if (argv[0] === "ctl") {
    const directUrl = process.env["FAULT_DIRECT_DB_URL"] ?? "";
    const built = buildApp(directUrl.length > 0 ? directUrl : undefined);
    if (!built.ok) {
      process.stderr.write(`horsies-fault-ts: buildApp refused: ${built.error}\n`);
      process.exit(1);
    }
    try {
      const value = await runCtl(built.value, argv.slice(1));
      process.stdout.write(`${JSON.stringify(value)}\n`, () => process.exit(0));
      return;
    } catch (cause) {
      const msg = cause instanceof Error ? cause.message : String(cause);
      process.stderr.write(`horsies-fault-ts ctl error: ${msg}\n`, () => process.exit(1));
      return;
    }
  }

  const built = buildApp();
  if (!built.ok) {
    process.stderr.write(`horsies-fault-ts: buildApp refused: ${built.error}\n`);
    process.exitCode = 1;
    return;
  }
  process.exitCode = await cli.run(built.value);
}

await main();
