// A live worker and a real Postgres: the target that a refusal names when the database does not answer, the queues
// that the definitions declare (a priority outside 1 to 100 is one problem with and without a worker: the worker serves
// the queues of the definitions), and the numbers of a declaration, which reach the core's check as the app wrote them
// (a number that its field does not hold is one problem at create with the code of its cause, never a defect; a retry
// policy on the bounds of its numbers runs), and a declaration with one cause (a negative run deadline, a cluster
// window of 36 hours, a signal with two buffer limits, two queues of one name, a fixed retry whose waits do not match
// its attempts, a cron text that the core cannot parse), which is one problem with the code of its cause while the
// worker serves the app.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "bun:test";
import { pathToFileURL } from "node:url";

import { Duration, Horsies } from "../../horsies/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";
import {
  DEFINITIONS,
  WORKER,
  definitionsWithQueuePriority,
  quickHighest,
  quickLowest,
  retryOnBounds,
} from "../support/call_kind_program.ts";
import { clusterCases, definitionsCases, OPTION_CASES } from "../support/declared_numbers.ts";
import type { RefusedDeclaration } from "../support/declared_numbers.ts";
import { oneCauseCases } from "../support/one_cause_cases.ts";

const PROGRAM_URL = pathToFileURL(path.resolve(import.meta.dirname, "../support/call_kind_program.ts")).href;
const CHILD_HOST_URL = pathToFileURL(path.resolve(import.meta.dirname, "../../horsies/src/engine/child_host.ts")).href;
const UNREACHABLE_URL = "postgresql://postgres@127.0.0.1:1/horsies_closed?connect_timeout=1";
const WAIT = Duration.seconds(20);
const LIVE_WAIT_MS = 30_000;
const TEST_TIMEOUT_MS = 120_000;
const SPAWN_POLL_MS = 150;

interface LiveWorker {
  readonly stderr: () => string;
  readonly exited: () => boolean;
  readonly kill: () => void;
}

/** Starts the program of `call_kind_program.ts` as a live worker: `buildApp()` then `serve()`, or the child host. */
function spawnWorker(dbUrl: string, scratch: string): LiveWorker {
  const script = path.join(scratch, "worker.ts");

  writeFileSync(
    script,
    `import { serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};
import { DEFINITIONS, buildApp } from ${JSON.stringify(PROGRAM_URL)};
const rawArgs = process.argv.slice(2);
if (rawArgs.length === 2 && /^\\d+$/.test(rawArgs[0] ?? "") && /^\\d+$/.test(rawArgs[1] ?? "")) {
  const code = await serveChildProcess({
    socketFd: Number.parseInt(rawArgs[0], 10),
    workerPid: Number.parseInt(rawArgs[1], 10),
    definitions: DEFINITIONS,
  });
  process.exit(code);
}
const app = buildApp();
const stopped = await app.serve();
await app.close();
process.exit(stopped.kind === "OK" ? 0 : 3);
`,
    "utf8",
  );

  const child = spawn(process.execPath, [script], {
    env: { ...process.env, DATABASE_URL: dbUrl },
    stdio: ["ignore", "pipe", "pipe"],
  });

  let stderr = "";
  let exited = false;

  child.once("exit", () => {
    exited = true;
  });
  child.stderr?.on("data", (chunk: Buffer) => {
    stderr += chunk.toString("utf8");
  });
  child.stdout?.on("data", () => undefined);

  return {
    stderr: () => stderr,
    exited: () => exited,
    kill: () => {
      if (!exited) {
        child.kill("SIGKILL");
      }
    },
  };
}

async function untilLive(client: Horsies, worker: LiveWorker): Promise<void> {
  const deadline = Date.now() + LIVE_WAIT_MS;

  while (Date.now() < deadline) {
    assert.equal(worker.exited(), false, `the worker exited before it was LIVE: ${worker.stderr()}`);

    const health = await client.ops.health();

    if (health.kind === "FOUND" && health.value.workers.some((candidate) => candidate.state === "LIVE")) {
      return;
    }

    await new Promise((resolve) => setTimeout(resolve, SPAWN_POLL_MS));
  }

  assert.fail(`no LIVE worker in ${LIVE_WAIT_MS} ms: ${worker.stderr()}`);
}

/** Repeats a call while its outcome says `LATER`: a worker that has just become live opens its id range a moment later. */
async function whileLater<T extends { readonly kind: string }>(call: () => Promise<T>): Promise<T> {
  const deadline = Date.now() + 20_000;

  for (;;) {
    const outcome = await call();
    // SAFETY: an outcome that has a `reason` holds the closed reason shape; one that has none reads as `undefined`.
    const reason = (outcome as { readonly reason?: { readonly retry?: string } }).reason;

    if (reason?.retry !== "LATER" || Date.now() > deadline) {
      return outcome;
    }

    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

async function withLiveWorker(label: string, body: (client: Horsies, dbUrl: string) => Promise<void>): Promise<void> {
  await withTempDatabase(label, async (dbUrl) => {
    const scratch = mkdtempSync(path.join(os.tmpdir(), "horsies-cck-live-"));
    const created = Horsies.create(DEFINITIONS, { database: { url: dbUrl } });

    assert.equal(created.kind, "OK", `Horsies.create failed: ${JSON.stringify(created)}`);

    if (created.kind !== "OK") {
      return;
    }

    const client = created.value;
    const worker = spawnWorker(dbUrl, scratch);

    try {
      await untilLive(client, worker);
      await body(client, dbUrl);
    } finally {
      worker.kill();
      await client.close();
      rmSync(scratch, { recursive: true, force: true });
    }
  });
}

/** The target that the reason of an outcome names, for an outcome that is a transient refusal of an unreachable database. */
function targetOf(name: string, outcome: unknown): unknown {
  // SAFETY: the test reads the members that a refused outcome has, and asserts each one before it reads the next.
  const refused = outcome as { readonly kind?: string; readonly reason?: { readonly code?: string; readonly subject?: { readonly target?: unknown } } };

  assert.ok(
    refused.kind === "NOT_READ" || refused.kind === "NOT_APPLIED" || refused.kind === "NOT_SENT",
    `${name}: ${JSON.stringify(outcome)}`,
  );
  assert.equal(refused.reason?.code, "DATABASE_UNREACHABLE", `${name}: ${JSON.stringify(outcome)}`);

  return refused.reason?.subject?.target;
}

describe("the target of a refusal and the declared queues, on a live worker", () => {
  it("the calls of an app whose database does not answer name their run, task or queue", async () => {
    await withLiveWorker("cck_targets", async (client) => {
      const sent = await whileLater(() => client.send(quickLowest, { n: 6 }));

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      const end = await client.wait(sent.run, { maxWait: WAIT });

      assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
      assert.deepEqual(end.value, { n: 7 });

      const dark = Horsies.create(DEFINITIONS, { database: { url: UNREACHABLE_URL } });

      assert.equal(dark.kind, "OK", JSON.stringify(dark));

      if (dark.kind !== "OK") {
        return;
      }

      try {
        const runText = sent.run.id.toText();

        const answers = {
          state: await dark.value.state(sent.run),
          attempts: await dark.value.attempts(sent.run),
          wait: await dark.value.wait(sent.run, { maxWait: Duration.seconds(2) }),
          cancel: await dark.value.cancel(sent.run, { scope: "STOP_IF_RUNNING", reason: "x" }),
        };

        for (const [name, outcome] of Object.entries(answers)) {
          const target = targetOf(name, outcome) as { readonly kind?: string; readonly toText?: () => string };

          assert.equal(target.kind, "TASK_RUN_ID", `${name}: ${JSON.stringify(outcome)}`);
          assert.equal(target.toText?.(), runText, name);
        }

        assert.deepEqual(targetOf("send", await dark.value.send(quickHighest, { n: 1 })), {
          kind: "TASK",
          name: "cck_quick_highest",
        });
        assert.deepEqual(targetOf("queue state", await dark.value.queues.state("cck_lowest")), {
          kind: "QUEUE",
          name: "cck_lowest",
        });
        assert.deepEqual(targetOf("queue pause", await dark.value.queues.pause("cck_lowest", { reason: "x" })), {
          kind: "QUEUE",
          name: "cck_lowest",
        });
      } finally {
        await dark.value.close();
      }

      const after = await client.state(sent.run);

      assert.equal(after.kind, "FOUND", JSON.stringify(after));
    });
  }, TEST_TIMEOUT_MS);

  it("a queue priority that its field does not hold is one problem with and without a worker, and priorities 1 and 100 run", async () => {
    await withLiveWorker("cck_priorities", async (client, dbUrl) => {
      for (const priority of [0, 101, -1, 1.5, 2 ** 64]) {
        const definitions = definitionsWithQueuePriority(priority);
        const producerOnly = Horsies.create(definitions, { database: { url: dbUrl } });
        const withWorker = Horsies.create(definitions, { database: { url: dbUrl }, worker: WORKER });

        for (const created of [producerOnly, withWorker]) {
          assert.equal(created.kind, "ERR", `${String(priority)}: ${JSON.stringify(created)}`);

          if (created.kind !== "ERR") {
            return;
          }

          assert.deepEqual(
            created.error.problems.map((problem) => [problem.code, problem.subject.text]),
            [["VALUE_OUT_OF_BOUND", "queue cck_probe"]],
            String(priority),
          );
          assert.ok(created.error.problems[0]?.detail.includes(`\`priority\` is ${String(priority)};`), JSON.stringify(created));
        }
      }

      const lowest = await whileLater(() => client.send(quickLowest, { n: 1 }));
      const highest = await whileLater(() => client.send(quickHighest, { n: 1 }));

      assert.equal(lowest.kind, "SENT", JSON.stringify(lowest));
      assert.equal(highest.kind, "SENT", JSON.stringify(highest));

      const ends = [
        await client.wait(lowest.run, { maxWait: WAIT }),
        await client.wait(highest.run, { maxWait: WAIT }),
      ];

      assert.deepEqual(
        ends.map((end) => (end.kind === "COMPLETED" ? end.value.n : end.kind)),
        [2, 3],
      );
    });
  }, TEST_TIMEOUT_MS);

  it("a declaration number that its field does not hold is one problem with the code of its cause at create, and a retry policy on its bounds runs", async () => {
    await withLiveWorker("cck_wide_numbers", async (client, dbUrl) => {
      const refused: readonly RefusedDeclaration[] = [
        ...definitionsCases(1.5),
        ...definitionsCases(2 ** 64),
        ...clusterCases(Number.NaN),
        ...OPTION_CASES,
      ];

      for (const declaration of refused) {
        const created = Horsies.create(declaration.definitions, {
          database: { url: dbUrl },
          worker: {
            ...WORKER,
            workflows: { wakeUpCrashLimit: 3 },
            ...(declaration.cluster === undefined ? {} : { cluster: declaration.cluster }),
          },
        });

        assert.equal(created.kind, "ERR", `${declaration.label}: ${JSON.stringify(created)}`);

        if (created.kind !== "ERR") {
          return;
        }

        assert.deepEqual(
          created.error.problems.map((problem) => [problem.code, problem.subject.text]),
          [[declaration.code, declaration.subject]],
          declaration.label,
        );
        assert.ok(created.error.problems[0]?.detail.includes(declaration.detail), JSON.stringify(created));
      }

      const sent = await whileLater(() => client.send(retryOnBounds, { n: 4 }));

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      const end = await client.wait(sent.run, { maxWait: WAIT });

      assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
      assert.deepEqual(end.value, { n: 4, attempt: 2 });
    });
  }, TEST_TIMEOUT_MS);

  it("a declaration with one cause is one problem with the code of its cause at create, and the live worker serves the app", async () => {
    await withLiveWorker("cck_one_cause", async (client, dbUrl) => {
      for (const declaration of oneCauseCases()) {
        const created = Horsies.create(declaration.definitions, {
          database: { url: dbUrl },
          worker: {
            ...WORKER,
            workflows: { wakeUpCrashLimit: 3 },
            ...(declaration.cluster === undefined ? {} : { cluster: declaration.cluster }),
          },
        });

        assert.equal(created.kind, "ERR", `${declaration.label}: ${JSON.stringify(created)}`);

        if (created.kind !== "ERR") {
          return;
        }

        assert.deepEqual(
          created.error.problems.map((problem) => [problem.code, problem.subject.text]),
          [[declaration.code, declaration.subject]],
          declaration.label,
        );
      }

      const sent = await whileLater(() => client.send(quickLowest, { n: 9 }));

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      const end = await client.wait(sent.run, { maxWait: WAIT });

      assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
      assert.deepEqual(end.value, { n: 10 });
    });
  }, TEST_TIMEOUT_MS);
});
