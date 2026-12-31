// End to end on a live TypeScript worker (real processes, real Postgres): the refusals and ends that the client gives.
// One worker serves the task bodies; a client in this process sends to it. A worker with a bad schedule is started
// on its own and must refuse to start. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";

import { Client } from "pg";

import { Definitions, defineDurableFunction, defineTask, Duration, h, Perennial, ignore, implement, Once, ok, Retention, RunDeadline, RunFilter } from "../../perennial/src/index.ts";
import type { CallerTransaction } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive, workerScriptSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;

const TASKS_SOURCE = `
const options = { execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) };
const echo = defineTask({ name: "live_echo", input: h.int(), output: h.int(), ...options });
const notAResult = defineTask({ name: "live_not_a_result", input: h.int(), output: h.int(), ...options });
const wrongType = defineTask({ name: "live_wrong_type", input: h.int(), output: h.int(), ...options });
const wrongTypeThread = defineTask({ name: "live_wrong_type_thread", input: h.int(), output: h.int(), ...options, execution: "SHARED_THREAD" });
const wrongTypeIsolated = defineTask({ name: "live_wrong_type_isolated", input: h.int(), output: h.int(), ...options, execution: "ISOLATED" });
const undeclared = defineTask({ name: "live_undeclared", input: h.int(), output: h.int(), ...options });
const fractional = defineTask({ name: "live_fractional", input: h.int(), output: h.int(), ...options });
const strictInput = defineTask({ name: "live_strict_input", input: h.int(), output: h.int(), ...options });
const dated = defineTask({ name: "live_dated", input: h.instant(), output: h.int(), ...options });
const listed = defineTask({ name: "live_listed", input: h.array(h.int()), output: h.int(), ...options });
const ticket = defineTask({ name: "live_ticket", input: h.object({ seat: h.int(), line: h.object({ quantity: h.int() }) }), output: h.int(), ...options });
const ticketThread = defineTask({ name: "live_ticket_thread", input: h.object({ seat: h.int(), line: h.object({ quantity: h.int() }) }), output: h.int(), ...options, execution: "SHARED_THREAD" });
const ticketIsolated = defineTask({ name: "live_ticket_isolated", input: h.object({ seat: h.int(), line: h.object({ quantity: h.int() }) }), output: h.int(), ...options, execution: "ISOLATED" });
const implementations = [
  implement(ticket, async (_attempt, input) => ok(input.seat)),
  implement(ticketThread, async (_attempt, input) => ok(input.seat)),
  implement(ticketIsolated, async (_attempt, input) => ok(input.seat)),
  implement(echo, async (_attempt, input) => ok(input + 1)),
  implement(notAResult, async () => 5),
  implement(wrongType, async () => ok("not a number")),
  implement(wrongTypeThread, async () => ok("not a number")),
  implement(wrongTypeIsolated, async () => ok("not a number")),
  implement(undeclared, async () => ({ kind: "ERR", error: { kind: "NOT_DECLARED" } })),
  implement(fractional, async () => ok(1.5)),
  implement(strictInput, async (_attempt, input) => ok(input)),
  implement(dated, async () => ok(1)),
  implement(listed, async () => ok(1)),
];
`;

/** The seats of the worker beside its shared async seats: one group for each other execution mode. */
const OTHER_SEATS = "isolated: { count: 1 }, sharedThread: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) }, ";

const OPTIONS = { execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) } as const;
const ECHO = defineTask({ name: "live_echo", input: h.int(), output: h.int(), ...OPTIONS });
const NOT_A_RESULT = defineTask({ name: "live_not_a_result", input: h.int(), output: h.int(), ...OPTIONS });
const WRONG_TYPE = defineTask({ name: "live_wrong_type", input: h.int(), output: h.int(), ...OPTIONS });
const WRONG_TYPE_THREAD = defineTask({ name: "live_wrong_type_thread", input: h.int(), output: h.int(), ...OPTIONS, execution: "SHARED_THREAD" });
const WRONG_TYPE_ISOLATED = defineTask({ name: "live_wrong_type_isolated", input: h.int(), output: h.int(), ...OPTIONS, execution: "ISOLATED" });
const UNDECLARED = defineTask({ name: "live_undeclared", input: h.int(), output: h.int(), ...OPTIONS });
const FRACTIONAL = defineTask({ name: "live_fractional", input: h.int(), output: h.int(), ...OPTIONS });

/** The sender names the input as text; the worker's schema is an integer, so the stored input does not read there. */
const TEXT_INPUT = defineTask({ name: "live_strict_input", input: h.string(), output: h.int(), ...OPTIONS });
const DATED = defineTask({ name: "live_dated", input: h.instant(), output: h.int(), ...OPTIONS });
const LISTED = defineTask({ name: "live_listed", input: h.array(h.int()), output: h.int(), ...OPTIONS });

const TICKET_INPUT = h.object({ seat: h.int(), line: h.object({ quantity: h.int() }) });
const TICKET = defineTask({ name: "live_ticket", input: TICKET_INPUT, output: h.int(), ...OPTIONS });
const TICKET_THREAD = defineTask({ name: "live_ticket_thread", input: TICKET_INPUT, output: h.int(), ...OPTIONS, execution: "SHARED_THREAD" });
const TICKET_ISOLATED = defineTask({ name: "live_ticket_isolated", input: TICKET_INPUT, output: h.int(), ...OPTIONS, execution: "ISOLATED" });

const OPTION_WORKFLOW = defineDurableFunction({
  name: "live_option_workflow",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(1)),
  retention: Retention.days(1),
});

const SENDER = Definitions({
  tasks: [ECHO, NOT_A_RESULT, WRONG_TYPE, WRONG_TYPE_THREAD, WRONG_TYPE_ISOLATED, UNDECLARED, FRACTIONAL, TEXT_INPUT, DATED, LISTED, TICKET, TICKET_THREAD, TICKET_ISOLATED].map((task) => implement(task, async () => ok(0))),
  workflows: [implement(OPTION_WORKFLOW, async (_ctx, input) => ok(input))],
});

type AnyTask = Parameters<Perennial["send"]>[0];

async function endOf(client: Perennial, task: AnyTask, input: unknown): Promise<Record<string, unknown>> {
  const sent = (await client.send(task, input as never)) as unknown as { readonly kind: string; readonly run: never };

  assert.equal(sent.kind, "SENT");

  return (await client.wait(sent.run, { maxWait: Duration.seconds(25) })) as unknown as Record<string, unknown>;
}

function codeOf(end: Record<string, unknown>): string {
  assert.equal(end["kind"], "NOT_COMPLETED");

  return (end["reason"] as { readonly code: string }).code;
}

async function withLiveWorker(label: string, body: (client: Perennial, databaseUrl: string) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-ts-fixes-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker_script.ts");

      writeFileSync(scriptPath, workerScriptSource(TASKS_SOURCE, OTHER_SEATS), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl);
      const created = Perennial.create(SENDER, { database: { url: databaseUrl } });

      assert.ok(created.kind === "OK");

      try {
        await untilLive(created.value, worker.stderr);
        await body(created.value, databaseUrl);
        assert.equal(await endOf(created.value, ECHO, 1).then((end) => end["kind"]), "COMPLETED", worker.stderr());
      } finally {
        worker.child.kill("SIGKILL");
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("a live worker ends and refuses as the spec says", () => {
  test("the end of a body that is no result, has the wrong type or names an undeclared error; refused send options and inputs", { timeout: TIMEOUT_MS }, async () => {
    await withLiveWorker("tsfix_ends", async (client) => {
      assert.equal(codeOf(await endOf(client, NOT_A_RESULT, 1)), "RETURN_NOT_A_TASK_RESULT");

      for (const task of [WRONG_TYPE, WRONG_TYPE_THREAD, WRONG_TYPE_ISOLATED]) {
        const wrongType = await endOf(client, task, 1);
        assert.equal(codeOf(wrongType), "RETURN_TYPE_MISMATCH", task.name);
        // guarantee: K14
        assert.equal(
          (wrongType["reason"] as { readonly detail?: string }).detail,
          "the return value does not fit the declared type: $: expected safe integer, got string",
          `detail of the wrong return type: ${task.name}`,
        );
      }

      assert.equal(codeOf(await endOf(client, UNDECLARED, 1)), "RETURN_TYPE_MISMATCH");
      assert.equal(codeOf(await endOf(client, FRACTIONAL, 1)), "RETURN_TYPE_MISMATCH");
      assert.equal(codeOf(await endOf(client, TEXT_INPUT, "not an integer")), "STORED_INPUT_UNREADABLE");

      const refusedOptions = [
        { priority: 1.5 },
        { retention: Retention.days(1.5) },
        { delay: new Date("+010000-01-01T00:00:00Z") },
      ];

      for (const options of refusedOptions) {
        const refused = (await client.send(ECHO, 1, options as never)) as unknown as { readonly kind: string };

        assert.equal(refused.kind, "NOT_SENT", JSON.stringify(Object.keys(options)));
      }

      const keyed = (await client.sendKeyed(ECHO, 1, { key: Once("k\ud800", { keep: Duration.days(1) }) } as never)) as unknown as { readonly kind: string };

      assert.equal(keyed.kind, "NOT_SENT");

      const holey = [1, 2, 3];

      delete holey[1];

      const hole = (await client.send(LISTED, holey as never)) as unknown as { readonly kind: string };
      const number = (await client.send(DATED, 5 as never)) as unknown as { readonly kind: string };
      const noOffset = (await client.send(DATED, "2026-12-18T10:00:00" as never)) as unknown as { readonly kind: string };

      assert.deepEqual([hole.kind, number.kind, noOffset.kind], ["NOT_SENT", "NOT_SENT", "NOT_SENT"]);
    });
  });

  test("a send of a record with a member its type does not name is refused with the path and writes nothing", { timeout: TIMEOUT_MS }, async () => {
    await withLiveWorker("tsfix_unnamed_member", async (client) => {
      // The type check accepts both values, since a value with more members fits a type with fewer: only the send refuses them.
      const noteOnTheTicket = { seat: 3, line: { quantity: 1 }, note: "extra" };
      const noteOnTheLine = { seat: 3, line: { quantity: 1, note: "extra" } };

      const extras: ReadonlyArray<{ readonly input: { seat: number; line: { quantity: number } }; readonly detail: string }> = [
        { input: noteOnTheTicket, detail: "$[entry 2]: expected no member: the schema names seat, line" },
        { input: noteOnTheLine, detail: "$.line[entry 1]: expected no member: the schema names quantity" },
      ];

      for (const task of [TICKET, TICKET_THREAD, TICKET_ISOLATED]) {
        for (const extra of extras) {
          const refused = await client.send(task, extra.input);

          // guarantee: K4
          assert.ok(
            refused.kind === "NOT_SENT"
              && refused.reason.kind === "INVALID_CALL"
              && refused.reason.code === "INPUT_REFUSED"
              && refused.reason.detail === extra.detail,
            `refusal of the member that the type does not name: ${task.name}: ${JSON.stringify(refused)}`,
          );
        }
      }

      for (const filter of [RunFilter.openTaskRuns(), RunFilter.endedTaskRuns()]) {
        const listed = await client.ops.listRuns(filter, { pageSize: 10 });

        assert.ok(listed.kind === "FOUND" && listed.value.items.length === 0, JSON.stringify(listed));
      }

      for (const task of [TICKET, TICKET_THREAD, TICKET_ISOLATED]) {
        const end = await endOf(client, task, { seat: 4, line: { quantity: 1 } });

        assert.equal(end["kind"], "COMPLETED", `${task.name}: ${JSON.stringify(end)}`);
      }
    });
  });

  test("a priority, retention or delay the wire cannot carry is refused at every send and start entry, in and out of a caller transaction", { timeout: TIMEOUT_MS }, async () => {
    await withLiveWorker("tsfix_options", async (client, databaseUrl) => {
      const refusedOptions: ReadonlyArray<readonly [string, string, Record<string, unknown>]> = [
        ["priority", "COUNT_OUT_OF_RANGE", { priority: 1.5 }],
        ["retention", "COUNT_OUT_OF_RANGE", { retention: Retention.days(1.5) }],
        ["delay", "DUE_TIME_OVER_MAXIMUM", { delay: new Date("+010000-01-01T00:00:00Z") }],
      ];

      type Refused = { readonly kind: string; readonly reason?: { readonly code: string; readonly item?: number; readonly cause?: { readonly code: string } } };

      /** A single call gives the code itself. A batch names the refused item and gives the code as its cause. */
      const assertRefusedWith = (outcome: Refused, code: string, isBatch: boolean, message: string): void => {
        if (isBatch) {
          assert.deepEqual([outcome.reason?.code, outcome.reason?.item, outcome.reason?.cause?.code], ["BATCH_ITEM_REFUSED", 0, code], message);
        } else {
          assert.equal(outcome.reason?.code, code, message);
        }
      };

      const keyOf = (label: string) => Once(`option-${label}`, { keep: Duration.days(1) });
      const pg = new Client({ connectionString: databaseUrl });

      await pg.connect();

      const countRuns = async (): Promise<number> =>
        Number((await pg.query("SELECT (SELECT count(*) FROM perennial.perennial_task_runs) + (SELECT count(*) FROM perennial.perennial_workflow_runs) AS n")).rows[0]?.n);

      try {
        const before = await countRuns();

        for (const [label, code, options] of refusedOptions) {
          const app = client as unknown as Record<string, (...args: unknown[]) => Promise<Refused>>;

          const entries: ReadonlyArray<readonly [string, string, Refused]> = [
            ["send", "NOT_SENT", await app["send"]!(ECHO, 1, options)],
            ["sendKeyed", "NOT_SENT", await app["sendKeyed"]!(ECHO, 1, { ...options, key: keyOf(label) })],
            ["sendBatch", "NOT_SENT", await app["sendBatch"]!(ECHO, [{ input: 1, ...options }])],
            ["sendBatchKeyed", "NOT_SENT", await app["sendBatchKeyed"]!(ECHO, [{ input: 1, ...options, key: keyOf(label) }])],
            ["start", "NOT_STARTED", await app["start"]!(OPTION_WORKFLOW, 1, options)],
            ["startKeyed", "NOT_STARTED", await app["startKeyed"]!(OPTION_WORKFLOW, 1, { ...options, key: keyOf(label) })],
            ["startBatch", "NOT_STARTED", await app["startBatch"]!(OPTION_WORKFLOW, [{ input: 1, ...options }])],
            ["startBatchKeyed", "NOT_STARTED", await app["startBatchKeyed"]!(OPTION_WORKFLOW, [{ input: 1, ...options, key: keyOf(label) }])],
          ];

          for (const [entry, kind, outcome] of entries) {
            assert.equal(outcome.kind, kind, `${entry} with ${label}`);
            assertRefusedWith(outcome, code, entry.includes("Batch"), `${entry} with ${label}`);
          }

          let txEntries: ReadonlyArray<readonly [string, string, Refused]> = [];

          ignore(await client.inTransaction(pg, async (tx) => {
            // SAFETY: the options break the types on purpose; the client refuses each of them at run time.
            const written = tx.now as unknown as Record<string, (...args: unknown[]) => Promise<Refused>>;
            const held = tx.afterCommit as unknown as Record<string, (...args: unknown[]) => Promise<Refused>>;

            txEntries = [
              ["tx.now.send", "NOT_SENT", await written["send"]!(ECHO, 1, options)],
              ["tx.afterCommit.sendKeyed", "NOT_SENT", await held["sendKeyed"]!(ECHO, 1, { ...options, key: keyOf(label) })],
              ["tx.now.sendBatch", "NOT_SENT", await written["sendBatch"]!(ECHO, [{ input: 1, ...options }])],
              ["tx.now.start", "NOT_STARTED", await written["start"]!(OPTION_WORKFLOW, 1, options)],
              ["tx.now.startBatch", "NOT_STARTED", await written["startBatch"]!(OPTION_WORKFLOW, [{ input: 1, ...options }])],
            ];

          }));

          assert.equal(txEntries.length, 5);

          for (const [entry, kind, outcome] of txEntries) {
            assert.equal(outcome.kind, kind, `${entry} with ${label}`);
            assertRefusedWith(outcome, code, entry.includes("Batch"), `${entry} with ${label}`);
          }
        }

        assert.equal(await countRuns(), before);
      } finally {
        await pg.end();
      }
    });
  });

  test("a worker that another worker declared dead stops itself and exits with 5 (SELF_STOPPED_BY_LIVENESS)", { timeout: TIMEOUT_MS }, async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-ts-liveness-"));

    try {
      await withTempDatabase("tsfix_liveness", async (databaseUrl) => {
        const scriptPath = path.join(directory, "worker_script.ts");

        writeFileSync(scriptPath, workerScriptSource(TASKS_SOURCE, OTHER_SEATS), "utf8");

        const worker = spawnWorker([scriptPath], databaseUrl);
        const created = Perennial.create(SENDER, { database: { url: databaseUrl } });

        assert.ok(created.kind === "OK");

        const pg = new Client({ connectionString: databaseUrl });

        try {
          await untilLive(created.value, worker.stderr);
          await pg.connect();

          const declared = await pg.query("UPDATE perennial.perennial_workers SET dead_at = perennial.perennial_now() WHERE dead_at IS NULL");

          assert.ok((declared.rowCount ?? 0) >= 1);

          const ended = await endedWithin(worker.ended);

          assert.equal(ended.code, 5, worker.stderr());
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

  test("a caller transaction used after its commit or rollback sends nothing", { timeout: TIMEOUT_MS }, async () => {
    await withLiveWorker("tsfix_tx", async (client, databaseUrl) => {
      const pg = new Client({ connectionString: databaseUrl });

      await pg.connect();

      try {
        let committed: CallerTransaction<Client> | undefined;
        let rolledBack: CallerTransaction<Client> | undefined;

        ignore(await client.inTransaction(pg, async (tx) => {
          committed = tx;
        }));
        await assert.rejects(
          client.inTransaction(pg, async (tx) => {
            rolledBack = tx;
            throw new Error("rolled back");
          }),
        );

        const before = Number((await pg.query("SELECT count(*)::int AS n FROM perennial.perennial_task_runs")).rows[0]?.n);

        for (const tx of [committed, rolledBack]) {
          assert.ok(tx !== undefined, "the body of the transaction ran");

          const inTheTransaction = await tx.now.send(ECHO, 1);
          const afterIt = await tx.afterCommit.sendKeyed(ECHO, 1, { key: Once.forever("live-late-call") });

          for (const late of [inTheTransaction, afterIt]) {
            assert.equal(late.kind, "NOT_SENT", JSON.stringify(late));
            assert.equal(late.kind === "NOT_SENT" ? late.reason.code : undefined, "CALLER_TRANSACTION_NOT_OPEN");
          }
        }

        assert.equal(Number((await pg.query("SELECT count(*)::int AS n FROM perennial.perennial_task_runs")).rows[0]?.n), before);
      } finally {
        await pg.end();
      }
    });
  });
});

describe("a worker with a bad schedule", () => {
  // The code of each cause: the core names one code for one cause, and the worker prints it.
  const BAD_SCHEDULES: ReadonlyArray<readonly [string, string, string, string]> = [
    ["a time zone that does not exist", `"Nope/Zone"`, `SchedulePattern.hourly({ minute: 0 })`, "TIME_ZONE_UNKNOWN"],
    ["a cron text of four fields", `"UTC"`, `SchedulePattern.cron("0 0 * *")`, "CRON_EXPRESSION_MALFORMED"],
    ["an hourly minute of 60", `"UTC"`, `SchedulePattern.hourly({ minute: 60 })`, "VALUE_OUT_OF_BOUND"],
  ];

  for (const [label, timezone, pattern, code] of BAD_SCHEDULES) {
    test(`${label} stops the worker before it serves, with INVALID_CONFIG`, { timeout: TIMEOUT_MS }, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "perennial-ts-fixes-sched-"));

      try {
        await withTempDatabase("tsfix_sched", async (databaseUrl) => {
          const scriptPath = path.join(directory, "worker_script.ts");

          const source = [
            `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, RunDeadline, Schedule, ScheduleSet, SchedulePattern } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
            `const task = defineTask({ name: "sched_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retention: Retention.days(1) });`,
            `const definitions = Definitions({ tasks: [implement(task, async () => ok(1))], schedules: ScheduleSet({ name: "test", schedules: [Schedule({ name: "bad", target: task, input: 1, pattern: ${pattern}, timezone: ${timezone}, catchUp: 1 })] }) });`,
            `const created = Perennial.create(definitions, { database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" }, worker: { name: "sched-worker", sharedAsync: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) } } });`,
            `if (created.kind === "ERR") { process.stderr.write("REFUSED " + created.error.code + " " + created.error.problems.map((p) => p.code).join(",") + "\\n"); process.exit(4); }`,
            `await created.value.serve();`,
            "",
          ].join("\n");

          writeFileSync(scriptPath, source, "utf8");

          const worker = spawnWorker([scriptPath], databaseUrl);

          try {
            const ended = await endedWithin(worker.ended);

            assert.equal(ended.code, 4, worker.stderr());
            assert.match(worker.stderr(), new RegExp(`REFUSED INVALID_CONFIG ${code}`, "u"));
          } finally {
            worker.child.kill("SIGKILL");
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    });
  }
});
