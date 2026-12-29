// What a task body that throws gives as the end of its run: every thrown value is UNHANDLED_EXCEPTION, and its detail is
// `Name: message` of an Error (the `Type: message` of the Python client), else the text of the value. 0.9.0 keeps no
// cause chain and no traceback, and cuts no message. Needs the addon
// (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { Definitions, defineTask, implement, Retention } from "../../perennial/src/index.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { TestRuntime } from "../../perennial/src/engine/test_runtime.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { withTempDatabase } from "../support/pg.ts";

requireDevAddon();

const TASK_OPTIONS = {
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
} as const;

const LONG_MESSAGE_LENGTH = 20_000;
const CHAIN_LINKS = 100;

const LongMessage = defineTask({ name: "old_thrown_long", ...TASK_OPTIONS });
const Chain = defineTask({ name: "old_thrown_chain", ...TASK_OPTIONS });
const Cycle = defineTask({ name: "old_thrown_cycle", ...TASK_OPTIONS });
const TextThrows = defineTask({ name: "old_thrown_text_throws", ...TASK_OPTIONS });
const NoPrototype = defineTask({ name: "old_thrown_no_prototype", ...TASK_OPTIONS });

const BODIES = [
  implement(LongMessage, async () => {
    throw new Error("\u00e9".repeat(LONG_MESSAGE_LENGTH));
  }),
  implement(Chain, async () => {
    let thrown = new Error("root");

    for (let link = 0; link < CHAIN_LINKS; link += 1) {
      thrown = new Error(`link${String(link)}`, { cause: thrown });
    }

    throw thrown;
  }),
  implement(Cycle, async () => {
    const thrown = new Error("cycle");

    thrown.cause = thrown;

    throw thrown;
  }),
  implement(TextThrows, async () => {
    // eslint-disable-next-line @typescript-eslint/only-throw-error -- the test throws a value that is not an Error
    throw {
      toString(): string {
        throw new Error("the text of this value cannot be made");
      },
    };
  }),
  implement(NoPrototype, async () => {
    throw Object.create(null);
  }),
];

async function endOf(task: typeof LongMessage): Promise<{ readonly kind: string; readonly code: string; readonly detail: string }> {
  return withTempDatabase("oldthrown", async (url) => {
    const created = await TestRuntime.create(Definitions({ tasks: BODIES }), { url });

    assert.equal(created.kind, "OK");

    if (created.kind !== "OK") {
      throw new Error("the test runtime was not created");
    }

    try {
      const sent = await created.value.app.send(task, 1);

      assert.equal(sent.kind, "SENT");

      if (sent.kind !== "SENT") {
        throw new Error("the send did not commit");
      }

      assert.equal((await created.value.runUntilIdle({ maxItems: 20 })).kind, "OK");

      const ended = (await created.value.app.wait(sent.run, { maxWait: Duration.seconds(5) })) as unknown as {
        readonly kind: string;
        readonly reason: { readonly code: string; readonly detail: string };
      };

      return { kind: ended.kind, code: ended.reason.code, detail: ended.reason.detail };
    } finally {
      await created.value.close();
    }
  });
}

describe("a body that throws", () => {
  test("a message of 20,000 characters is kept whole in the detail", async () => {
    const ended = await endOf(LongMessage);

    assert.deepEqual([ended.kind, ended.code], ["NOT_COMPLETED", "UNHANDLED_EXCEPTION"]);
    assert.equal(ended.detail, `Error: ${"\u00e9".repeat(LONG_MESSAGE_LENGTH)}`);
  });

  test("a cause chain of 100 links gives the message of the outermost error, and ends", async () => {
    const ended = await endOf(Chain);

    assert.deepEqual([ended.kind, ended.code, ended.detail], ["NOT_COMPLETED", "UNHANDLED_EXCEPTION", `Error: link${String(CHAIN_LINKS - 1)}`]);
  });

  test("an error that is its own cause gives its message, and ends", async () => {
    const ended = await endOf(Cycle);

    assert.deepEqual([ended.kind, ended.code, ended.detail], ["NOT_COMPLETED", "UNHANDLED_EXCEPTION", "Error: cycle"]);
  });

  test("a value whose text cannot be made ends the run as UNHANDLED_EXCEPTION", async () => {
    const ended = await endOf(TextThrows);

    assert.deepEqual([ended.kind, ended.code], ["NOT_COMPLETED", "UNHANDLED_EXCEPTION"]);
  });

  test("a value with no prototype ends the run as UNHANDLED_EXCEPTION", async () => {
    const ended = await endOf(NoPrototype);

    assert.deepEqual([ended.kind, ended.code], ["NOT_COMPLETED", "UNHANDLED_EXCEPTION"]);
  });
});
