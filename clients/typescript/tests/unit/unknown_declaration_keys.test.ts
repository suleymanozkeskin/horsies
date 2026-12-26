// A typo in a declaration, a run filter or the app configuration is refused and named, never ignored.

import assert from "node:assert/strict";
import { test } from "node:test";

import { Definitions, defineTask, Duration, h, Horsies, HorsiesDefect, OutputLimit, Queue, RunFilter, ScheduleSet } from "../../horsies/src/index.ts";

/** An object that the type of the call refuses, as a program with no type check gives it. */
function untyped(value: object): never {
  // SAFETY: the test gives the call a key that its type does not have.
  return value as never;
}

function defectNames(subject: string, key: string): (thrown: unknown) => boolean {
  return (thrown) => thrown instanceof HorsiesDefect && thrown.message.includes(subject) && thrown.message.includes(key);
}

const task = { name: "typo_task", input: h.string(), output: h.string(), execution: "SHARED_ASYNC" as const, timeout: Duration.seconds(10) };

test("a definition function refuses an unknown key and names the definition", () => {
  assert.throws(() => defineTask(untyped({ ...task, retries: 3 })), defectNames("typo_task", "retries"));
  assert.throws(() => Queue("typo_queue", untyped({ priority: 1, prio: 2 })), defectNames("typo_queue", "prio"));
  assert.throws(() => ScheduleSet(untyped({ name: "typo_set", schedules: [], schedule: [] })), defectNames("typo_set", "schedule"));
  assert.throws(() => Definitions(untyped({ task: [] })), defectNames("Definitions", "task"));
});

test("a task with an output limit is accepted", () => {
  assert.doesNotThrow(() => defineTask({ ...task, outputLimit: OutputLimit.UNLIMITED }));
});

test("a run filter builder refuses an unknown key, so a typo never widens a list", () => {
  assert.throws(() => RunFilter.openTaskRuns(untyped({ tsak: "typo_task" })), defectNames("openTaskRuns", "tsak"));
});

test("an app configuration with an unknown key is refused at creation, at each place", () => {
  const definitions = Definitions({ tasks: [] });
  const database = { url: "postgresql://user@127.0.0.1:1/none" };

  const cases = [
    [{ database, telemetri: {} }, "telemetri"],
    [{ database: { ...database, poolsize: 1 } }, "database.poolsize"],
    [{ database, worker: { name: "w", isolated: { count: 1, recycle: 2 } } }, "worker.isolated.recycle"],
  ] as const;

  for (const [config, key] of cases) {
    const created = Horsies.create(definitions, untyped(config));

    assert.equal(created.kind, "ERR", JSON.stringify(created));
    assert.match(JSON.stringify(created), /CONFIG_KEY_UNKNOWN/);
    assert.match(JSON.stringify(created), new RegExp(key.replaceAll(".", "\\.")));
  }
});
