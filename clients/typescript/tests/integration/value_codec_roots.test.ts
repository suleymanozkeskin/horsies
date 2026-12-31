// The root that a value codec gets with each value: the run, the schedule or the held call whose key protects the value.
// A codec that keeps one key for each tree finds the key by this root. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and
// the test database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import { type CodecContext, defineDurableFunction, defineSignal, Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry, RunDeadline, SchedulePattern, TestRuntime, type ValueCodec } from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";

requireDevAddon();

const UUID_FORM = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/u;
const OPTIONS = { execution: "SHARED_ASYNC", retention: Retention.days(1) } as const;
const GO = defineSignal({ name: "roots_go", payload: h.string(), bufferLimit: 4 });
const TASK = defineTask({ name: "roots_task", input: h.string(), output: h.none(), timeout: Duration.seconds(30), retry: Retry.none(), ...OPTIONS });
const FLOW = defineDurableFunction({ name: "roots_flow", version: 1, input: h.string(), output: h.none(), deadline: RunDeadline.after(Duration.minutes(5)), signals: [GO], ...OPTIONS });
const DEFINITIONS = Definitions({ tasks: [implement(TASK, async () => ok(null))], workflows: [implement(FLOW, async () => ok(null))] });

/** The kind, the id (of a schedule and a held call) and the text of the root of a context. */
function rootFacts(context: CodecContext): { readonly kind: string; readonly id: string; readonly text: string } {
  const { root } = context;

  return { kind: root.kind, id: "id" in root ? root.id : "", text: root.toText() };
}

/** A codec that changes no byte and keeps the context of each call, by its role. */
function recordingCodec(): { readonly codec: ValueCodec; readonly encoded: Map<string, CodecContext>; readonly decoded: Map<string, CodecContext> } {
  const encoded = new Map<string, CodecContext>();
  const decoded = new Map<string, CodecContext>();

  return {
    encoded,
    decoded,
    codec: {
      encode(data, context) {
        encoded.set(context.role, context);

        return data;
      },
      decode(data, context) {
        decoded.set(context.role, context);

        return data;
      },
    },
  };
}

function contextOf(contexts: ReadonlyMap<string, CodecContext>, role: string): CodecContext {
  const context = contexts.get(role);

  assert.ok(context !== undefined, `the codec got no value of the role ${role}; it got ${[...contexts.keys()].join(", ")}`);

  return context;
}

describe("the root of a value codec context", () => {
  test("names the task run, the workflow run, the schedule and the held call that own the value", async () => {
    await withTempDatabase("codec_roots", async (databaseUrl) => {
      // The test runtime installs the schema that the client with the codec works on.
      const runtime = assertOk(await TestRuntime.create(DEFINITIONS, { url: databaseUrl }));
      const { codec, encoded, decoded } = recordingCodec();
      const app = assertOk(Perennial.create(DEFINITIONS, { database: { url: databaseUrl }, valueCodec: codec }));
      const connection = new Client({ connectionString: databaseUrl });

      await connection.connect();

      try {
        const task = assertKind(await app.send(TASK, "input of the task"), "SENT");

        assert.deepEqual(rootFacts(contextOf(encoded, "INPUT")), { kind: "TASK_RUN_ID", id: "", text: task.run.id.toText() });

        const flow = assertKind(await app.start(FLOW, "input of the flow"), "STARTED");
        const flowRoot = { kind: "WORKFLOW_RUN_ID", id: "", text: flow.run.id.toText() };

        assert.deepEqual(rootFacts(contextOf(encoded, "INPUT")), flowRoot);
        assert.equal(assertOk(await app.input(flow.run)), "input of the flow");
        assert.deepEqual(rootFacts(contextOf(decoded, "INPUT")), flowRoot);

        const schedule = await app.schedules.create({ name: "roots_schedule", target: TASK, input: "input of the schedule", pattern: SchedulePattern.hourly({ minute: 0 }), timezone: "UTC", catchUp: 1, reason: "roots" });

        assert.equal(schedule.kind, "SCHEDULE_CREATED", JSON.stringify(schedule));

        const scheduleRoot = rootFacts(contextOf(encoded, "STORED_SCHEDULE_INPUT"));

        assert.match(scheduleRoot.id, UUID_FORM);
        assert.deepEqual(scheduleRoot, { kind: "CODEC_SCHEDULE_ROOT", id: scheduleRoot.id, text: `sc_${scheduleRoot.id}` });

        const committed = await app.inTransaction(connection, async (tx) => (await tx.afterCommit.signal(flow.run, GO, "payload of the held signal")).kind);

        assert.deepEqual(committed.kind === "COMMITTED" ? committed.value : committed, "SIGNAL_HELD");

        const heldRoot = rootFacts(contextOf(encoded, "SIGNAL_PAYLOAD"));

        assert.match(heldRoot.id, UUID_FORM);
        assert.deepEqual(heldRoot, { kind: "CODEC_HELD_CALL_ROOT", id: heldRoot.id, text: `hc_${heldRoot.id}` });
      } finally {
        await connection.end();
        await app.close();
        await runtime.close();
      }
    });
  });
});
