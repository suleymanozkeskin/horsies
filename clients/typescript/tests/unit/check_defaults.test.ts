// `check` lists every default that a definition uses, and `perennial check` prints one line for each. The core gives the
// list; the three clients print the same line for it: `[DEFAULT] <option> (<subject>): <value>`. The exit statuses of the
// command are the closed `CheckExitCode` set of the core. Needs the addon; no database is opened.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import {
  check,
  Definitions,
  defineDurableFunction,
  defineTask,
  Duration,
  h,
  implement,
  ok,
  OutputLimit,
  Queue,
  Retention,
  Retry,
  RunDeadline,
} from "../../perennial/src/index.ts";
import { loadCheckExits, renderLiveCheckReport } from "../../perennial/src/tools/check-exit.ts";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const TS_ROOT = path.resolve(HERE, "../..");
const BIN_PATH = path.join(TS_ROOT, "perennial/src/tools/bin.ts");
const PERENNIAL_INDEX_URL = path.join(TS_ROOT, "perennial/src/index.ts");

const ALL_DEFAULTS = [
  { option: "QUEUE", value: "default (priority 50)" },
  { option: "RETRY", value: "none (at most one attempt)" },
  { option: "RETENTION", value: "7 days" },
  { option: "CANCEL_GRACE", value: "5 s" },
  { option: "OUTPUT_LIMIT", value: "1 GiB" },
] as const;

function definitionsOf(options: { readonly defaultRetention?: ReturnType<typeof Retention.days> } = {}): ReturnType<typeof Definitions> {
  const plain = defineTask({
    name: "plain_task",
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(30),
  });

  const named = defineTask({
    name: "named_task",
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(30),
    queue: Queue("named_queue", { priority: 10 }),
    retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(2), on: ["TASK_TIMEOUT"] }),
    retention: Retention.days(30),
    cancelGrace: Duration.seconds(2),
    outputLimit: OutputLimit.atMostBytes(1_000_000),
  });

  const flow = defineDurableFunction({
    name: "plain_flow",
    version: 1,
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(Duration.minutes(5)),
  });

  return Definitions({
    tasks: [implement(plain, async (_attempt, input) => ok(input)), implement(named, async (_attempt, input) => ok(input))],
    workflows: [implement(flow, async (_ctx, input) => ok(input))],
    ...(options.defaultRetention === undefined ? {} : { defaultRetention: options.defaultRetention }),
  });
}

describe("check lists the defaults that each definition uses", () => {
  it("a definition that names only the required parts uses all five defaults; one that names each option uses none", () => {
    const outcome = check(definitionsOf());

    assert.equal(outcome.kind, "OK");

    if (outcome.kind !== "OK") {
      return;
    }

    assert.deepEqual(outcome.value.defaults, [
      { subject: { text: "task plain_task" }, used: ALL_DEFAULTS },
      {
        subject: { text: "workflow plain_flow version 1" },
        used: [ALL_DEFAULTS[0], ALL_DEFAULTS[2]],
      },
    ]);
  });

  it("the default retention of the definitions is the retention that check lists", () => {
    const outcome = check(definitionsOf({ defaultRetention: Retention.days(14) }));

    assert.equal(outcome.kind, "OK");

    if (outcome.kind !== "OK") {
      return;
    }

    assert.deepEqual(outcome.value.defaults[0]?.used[2], { option: "RETENTION", value: "14 days" });
  });

  it("explicit default values are not listed, and isolated LEAVE_TO_BODY takes no default cancel grace", () => {
    const explicit = defineTask({
      name: "explicit_defaults",
      input: h.int(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      timeout: Duration.seconds(30),
      queue: Queue("default", { priority: 50 }),
      retry: Retry.none(),
      retention: Retention.days(7),
      cancelGrace: Duration.seconds(5),
      outputLimit: OutputLimit.atMostBytes(1_073_741_824),
    });

    const isoDefault = defineTask({
      name: "iso_default",
      input: h.int(),
      output: h.int(),
      execution: "ISOLATED",
      timeout: Duration.seconds(30),
    });

    const isoLeave = defineTask({
      name: "iso_leave",
      input: h.int(),
      output: h.int(),
      execution: "ISOLATED",
      timeout: Duration.seconds(30),
      onStopRequest: "LEAVE_TO_BODY",
    });

    const outcome = check(
      Definitions({
        tasks: [
          implement(explicit, async (_attempt, input) => ok(input)),
          implement(isoDefault, async (_attempt, input) => ok(input)),
          implement(isoLeave, async (attempt, input) => {
            const request = attempt.stopRequest();

            return request.kind === "STOP_REQUESTED" ? request : ok(input);
          }),
        ],
      }),
    );

    assert.equal(outcome.kind, "OK");

    if (outcome.kind !== "OK") {
      return;
    }

    const bySubject = new Map(outcome.value.defaults.map((entry) => [entry.subject.text, entry.used]));

    assert.equal(bySubject.has("task explicit_defaults"), false);
    assert.ok(
      bySubject.get("task iso_default")?.some((u) => u.option === "CANCEL_GRACE" && u.value === "5 s"),
    );
    assert.equal(
      bySubject.get("task iso_leave")?.some((u) => u.option === "CANCEL_GRACE"),
      false,
    );
  });
});

describe("live check report carries static findings", () => {
  const staticFinding = {
    code: "BODY_SOURCE_NOT_AVAILABLE",
    severity: "FINDING" as const,
    subject: "workflow f version 1",
    detail: "no source",
    locationKind: "AT_SOURCE" as const,
    locationFile: "src/flows.ts",
    locationLine: 12,
    locationColumn: 3,
  };

  const liveFinding = {
    code: "SYNCHRONOUS_REPLICATION_OFF",
    severity: "FINDING" as const,
    subject: "database",
    detail: "off",
    locationKind: "NO_SOURCE" as const,
    locationCause: "SERVER_SETTING" as const,
  };

  const liveProblem = {
    code: "IDLE_TRANSACTION_TIMEOUT_OFF",
    severity: "PROBLEM" as const,
    subject: "database",
    detail: "off",
    locationKind: "NO_SOURCE" as const,
    locationCause: "SERVER_SETTING" as const,
  };

  it("exits 7 on passed live check with static findings, 8 on live problem, 4 on transient, 3 on deploy", () => {
    const bodySource = [
      { stream: "STDERR", text: "  --> src/flows.ts:12:3" },
      { stream: "STDERR", text: "  = fix: Ship the source of the body with the app, so that the check can scan it." },
    ];

    const syncOff = [
      { stream: "STDERR", text: "  --> no source: a setting of the database server" },
      { stream: "STDERR", text: "  = fix: Set `synchronous_standby_names` and `synchronous_commit` on the server when commits must survive a failover." },
    ];

    const idleOff = [
      { stream: "STDERR", text: "  --> no source: a setting of the database server" },
      { stream: "STDERR", text: "  = fix: Set `idle_in_transaction_session_timeout` on the server, below the wake-up time limit." },
    ];

    const passed = renderLiveCheckReport("PASSED", "inst-1", "[TRANSACTION] the line of the core", [staticFinding], []);

    assert.equal(passed.exitCode, 7);
    assert.deepEqual(passed.lines, [
      { stream: "STDERR", text: "[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow f version 1): no source" },
      ...bodySource,
      { stream: "STDOUT", text: "installation id: inst-1" },
      { stream: "STDOUT", text: "[TRANSACTION] the line of the core" },
      { stream: "STDOUT", text: "live check passed" },
    ]);

    const foundFinding = renderLiveCheckReport("FOUND_PROBLEMS", "inst-1", "[TRANSACTION] the line of the core", [staticFinding], [liveFinding]);

    assert.equal(foundFinding.exitCode, 7);
    assert.deepEqual(foundFinding.lines, [
      { stream: "STDERR", text: "[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow f version 1): no source" },
      ...bodySource,
      { stream: "STDOUT", text: "installation id: inst-1" },
      { stream: "STDOUT", text: "[TRANSACTION] the line of the core" },
      { stream: "STDERR", text: "[FINDING] SYNCHRONOUS_REPLICATION_OFF (database): off" },
      ...syncOff,
    ]);

    const foundProblem = renderLiveCheckReport("FOUND_PROBLEMS", "inst-1", "[TRANSACTION] the line of the core", [staticFinding], [liveProblem]);

    assert.equal(foundProblem.exitCode, 8);
    assert.deepEqual(foundProblem.lines, [
      { stream: "STDERR", text: "[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow f version 1): no source" },
      ...bodySource,
      { stream: "STDOUT", text: "installation id: inst-1" },
      { stream: "STDOUT", text: "[TRANSACTION] the line of the core" },
      { stream: "STDERR", text: "[PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (database): off" },
      ...idleOff,
    ]);

    const transient = renderLiveCheckReport("TRANSIENT_FAULT", null, null, [staticFinding], [], "DATABASE_UNREACHABLE", "no route");

    assert.equal(transient.exitCode, 4);
    assert.deepEqual(transient.lines, [
      { stream: "STDERR", text: "[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow f version 1): no source" },
      ...bodySource,
      { stream: "STDERR", text: "transient error (DATABASE_UNREACHABLE): no route" },
    ]);

    const deploy = renderLiveCheckReport("DEPLOY_REFUSAL", null, null, [staticFinding], [], "DATABASE_SCHEMA_OBJECT_MISSING", "no schema");

    assert.equal(deploy.exitCode, 3);
    assert.deepEqual(deploy.lines, [
      { stream: "STDERR", text: "[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow f version 1): no source" },
      ...bodySource,
      { stream: "STDERR", text: "deploy error (DATABASE_SCHEMA_OBJECT_MISSING): no schema" },
    ]);

    const mayClear = renderLiveCheckReport("DEPLOY_REFUSAL", null, null, [], [], "DATABASE_SERVER_DISK_FULL", "no space");

    assert.equal(mayClear.exitCode, 9);
    assert.deepEqual(mayClear.lines, [{ stream: "STDERR", text: "deploy error (DATABASE_SERVER_DISK_FULL): no space" }]);
  });
});

describe("the exit statuses of `perennial check` are the closed set of the core", () => {
  it("each status is the number that the core gives", () => {
    const exits = loadCheckExits();

    assert.deepEqual([exits.passed, exits.appImportRaised, exits.usageInvalid], [0, 6, 64]);
    assert.equal(exits.ofListed([]), 0);
    assert.equal(exits.ofListed([{ severity: "FINDING" }]), 7);
    assert.equal(exits.ofListed([{ severity: "FINDING" }, { severity: "PROBLEM" }]), 8);
  });
});

describe("`perennial check` prints the defaults", () => {
  it("one line for each default after the passed line, and exit 0", () => {
    const folder = mkdtempSync(path.join(os.tmpdir(), "perennial-check-defaults-"));

    try {
      const module = path.join(folder, "defs.ts");

      writeFileSync(
        module,
        [
          `import { defineTask, Definitions, Duration, h, implement, ok, RunDeadline } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
          `const t = defineTask({ name: "plain_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30) });`,
          `export const definitions = Definitions({ tasks: [implement(t, async (_attempt, input) => ok(input))] });`,
          "",
        ].join("\n"),
        "utf8",
      );

      const res = spawnSync(process.execPath, [BIN_PATH, "check", module], { cwd: TS_ROOT, encoding: "utf8", timeout: 30_000 });

      assert.equal(res.status, 0, res.stderr);
      assert.deepEqual(res.stdout.split("\n").filter((line) => line !== ""), [
        "check passed: 1 definitions, 0 builders",
        "[DEFAULT] queue (task plain_task): default (priority 50)",
        "[DEFAULT] retry (task plain_task): none (at most one attempt)",
        "[DEFAULT] retention (task plain_task): 7 days",
        "[DEFAULT] cancel_grace (task plain_task): 5 s",
        "[DEFAULT] output_limit (task plain_task): 1 GiB",
      ]);
      assert.equal(res.stderr, "");
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  });
});

describe("`perennial check` of an app says when a lost worker is declared dead and its running work is recovered", () => {
  const lastLineOf = (worker: string): string | undefined => {
    const folder = mkdtempSync(path.join(os.tmpdir(), "perennial-check-lost-worker-"));

    try {
      const module = path.join(folder, "app.ts");

      writeFileSync(
        module,
        [
          `import { defineTask, Definitions, Duration, h, Perennial, implement, ok, RunDeadline } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
          `const t = defineTask({ name: "plain_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30) });`,
          `const definitions = Definitions({ tasks: [implement(t, async (_attempt, input) => ok(input))] });`,
          `const created = Perennial.create(definitions, { database: { url: "postgresql://user@127.0.0.1:1/none" }${worker} });`,
          `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
          `export const app = created.value;`,
          "",
        ].join("\n"),
        "utf8",
      );

      const res = spawnSync(process.execPath, [BIN_PATH, "check", module], { cwd: TS_ROOT, encoding: "utf8", timeout: 30_000 });

      assert.equal(res.status, 0, res.stderr);

      return res.stdout.split("\n").filter((line) => line !== "").at(-1);
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  };

  it("both times with the settings that make them, and no line for an app with no worker", () => {
    assert.equal(
      lastLineOf(`, worker: { name: "w", sharedAsync: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) } }`),
      "[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s "
        + "+ kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s "
        + "(+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)",
    );
    assert.equal(lastLineOf(""), "[DEFAULT] output_limit (task plain_task): 1 GiB");
  });
});

describe("`perennial check` of an app names a worker that lists schedules and has no scheduler, and `create` takes it", () => {
  const checked = (scheduler: string) => {
    const folder = mkdtempSync(path.join(os.tmpdir(), "perennial-check-scheduler-"));

    try {
      const module = path.join(folder, "app.ts");

      writeFileSync(
        module,
        [
          `import { defineTask, Definitions, Duration, h, Perennial, implement, ok, RunDeadline, Schedule, SchedulePattern, ScheduleSet } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
          `const t = defineTask({ name: "ticked", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30) });`,
          `const each = Schedule({ name: "each_second", target: t, input: 1, pattern: SchedulePattern.interval(Duration.seconds(1)), timezone: "UTC", catchUp: 1 });`,
          `const definitions = Definitions({ tasks: [implement(t, async (_attempt, input) => ok(input))], schedules: ScheduleSet({ name: "billing", schedules: [each] }) });`,
          `const worker = { name: "w", sharedAsync: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) } };`,
          `const created = Perennial.create(definitions, { database: { url: "postgresql://user@127.0.0.1:1/none" }, worker${scheduler} });`,
          `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
          `export const app = created.value;`,
          "",
        ].join("\n"),
        "utf8",
      );

      return spawnSync(process.execPath, [BIN_PATH, "check", module], { cwd: TS_ROOT, encoding: "utf8", timeout: 30_000 });
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  };

  it("one finding and the exit status 7 with no scheduler, and nothing with one", () => {
    const without = checked("");
    const lines = without.stderr.split("\n").filter((line) => line !== "");

    assert.equal(without.status, 7, without.stderr);
    assert.equal(lines.length, 3, without.stderr);
    assert.equal(
      lines[0],
      "[FINDING] WORKER_HAS_NO_SCHEDULER (worker profile w): the schedule set billing lists 1 schedule(s), and the app "
        + "has no scheduler: they do not fire on this worker",
    );
    const withOne = checked(", scheduler: {}");

    assert.deepEqual([withOne.status, withOne.stderr], [0, ""]);
  });
});

describe("`perennial check` prints the place of a problem", () => {
  it("the file, the line and the column of the definition that the module declares", () => {
    const folder = mkdtempSync(path.join(os.tmpdir(), "perennial-check-place-"));

    try {
      writeFileSync(
        path.join(folder, "defs.ts"),
        [
          `import { defineError, defineTask, Definitions, Duration, h, implement, ok, Retry, RunDeadline } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
          `const CardDeclined = defineError("CARD_DECLINED");`,
          "const charge = defineTask({",
          `  name: "charge", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30),`,
          "  retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(2), on: [CardDeclined] }),",
          "});",
          `export const definitions = Definitions({ tasks: [implement(charge, async (_attempt, input) => ok(input))] });`,
          "",
        ].join("\n"),
        "utf8",
      );

      const res = spawnSync(process.execPath, [BIN_PATH, "check", "defs.ts"], { cwd: folder, encoding: "utf8", timeout: 30_000 });
      const lines = res.stderr.split("\n");

      assert.equal(res.status, 8, res.stderr);
      assert.match(lines[0] ?? "", /^\[PROBLEM\] RETRY_CODE_NOT_DECLARED_BY_TASK \(task charge\): /);
      assert.match(lines[1] ?? "", /^ {2}--> defs\.ts:3:\d+$/);
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  });
});
