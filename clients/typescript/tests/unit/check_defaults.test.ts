// `check` lists every default that a definition uses, and `horsies check` prints one line for each. The core gives the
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
  Queue,
  Retention,
  Retry,
} from "../../horsies/src/index.ts";
import { loadCheckExits } from "../../horsies/src/tools/check-exit.ts";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const TS_ROOT = path.resolve(HERE, "../..");
const BIN_PATH = path.join(TS_ROOT, "horsies/src/tools/bin.ts");
const HORSIES_INDEX_URL = path.join(TS_ROOT, "horsies/src/index.ts");

const ALL_DEFAULTS = [
  { option: "QUEUE", value: "default (priority 50)" },
  { option: "RETRY", value: "none (at most one attempt)" },
  { option: "RETENTION", value: "7 days" },
  { option: "CANCEL_GRACE", value: "5 s" },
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
  });

  const flow = defineDurableFunction({
    name: "plain_flow",
    version: 1,
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    deadline: Duration.minutes(5),
  });

  return Definitions({
    tasks: [implement(plain, async (_attempt, input) => ok(input)), implement(named, async (_attempt, input) => ok(input))],
    workflows: [implement(flow, async (_ctx, input) => ok(input))],
    ...(options.defaultRetention === undefined ? {} : { defaultRetention: options.defaultRetention }),
  });
}

describe("check lists the defaults that each definition uses", () => {
  it("a definition that names only the required parts uses all four defaults; one that names each option uses none", () => {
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
});

describe("the exit statuses of `horsies check` are the closed set of the core", () => {
  it("each status is the number that the core gives", () => {
    const exits = loadCheckExits();

    assert.deepEqual([exits.passed, exits.appImportRaised, exits.usageInvalid], [0, 5, 64]);
    assert.equal(exits.ofListed([]), 0);
    assert.equal(exits.ofListed([{ severity: "FINDING" }]), 1);
    assert.equal(exits.ofListed([{ severity: "FINDING" }, { severity: "PROBLEM" }]), 2);
    assert.equal(exits.ofNotRun("TRANSIENT_FAULT"), 3);
    assert.equal(exits.ofNotRun("DEPLOY_REFUSAL"), 2);
  });
});

describe("`horsies check` prints the defaults", () => {
  it("one line for each default after the passed line, and exit 0", () => {
    const folder = mkdtempSync(path.join(os.tmpdir(), "horsies-check-defaults-"));

    try {
      const module = path.join(folder, "defs.ts");

      writeFileSync(
        module,
        [
          `import { defineTask, Definitions, Duration, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
          `const t = defineTask({ name: "plain_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30) });`,
          `export const definitions = Definitions({ tasks: [implement(t, async (_attempt, input) => ok(input))] });`,
          "",
        ].join("\n"),
        "utf8",
      );

      const res = spawnSync(process.execPath, [BIN_PATH, "check", module], { cwd: TS_ROOT, encoding: "utf8", timeout: 30_000 });

      assert.equal(res.status, 0, res.stderr);
      assert.deepEqual(res.stdout.split("\n").filter((line) => line !== ""), [
        "horsies check passed (1 definitions, 0 builders run)",
        "[DEFAULT] queue (task plain_task): default (priority 50)",
        "[DEFAULT] retry (task plain_task): none (at most one attempt)",
        "[DEFAULT] retention (task plain_task): 7 days",
        "[DEFAULT] cancel_grace (task plain_task): 5 s",
      ]);
      assert.equal(res.stderr, "");
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  });
});
