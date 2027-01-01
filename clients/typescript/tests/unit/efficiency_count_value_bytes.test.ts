// Exact count tests of the work for each value byte. Each test counts the calls, copies or allocations that one path
// makes, and asserts the exact number: a count is a test, a time is not.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { decodeEvent } from "../../perennial/src/_catalog/events.ts";
import { WireDecoder, WireEncoder } from "../../perennial/src/_catalog/wire_common.ts";
import type { WireJson } from "../../perennial/src/_catalog/wire_common.ts";
import { createHostCallbacks } from "../../perennial/src/engine/app.ts";
import { getAddon } from "../../perennial/src/engine/bridge.ts";
import type { NativeCoreDurableContext, NativeDurableInvocation, NativeTaskInvocation } from "../../perennial/src/engine/bridge.ts";
import { convertNativeCallerParam } from "../../perennial/src/engine/caller_tx.ts";
import { decodeEncodedValue, encodeSchemaBytes, unwrapStoredValueBytes } from "../../perennial/src/engine/schema.ts";
import type { SeatTarget } from "../../perennial/src/engine/seat_marker.ts";
import { createSeatRunner } from "../../perennial/src/engine/seat_pool.ts";
import type { SeatWorkerStarter } from "../../perennial/src/engine/seat_pool.ts";
import { base64Text, readBase64, readBase64Trusted } from "../../perennial/src/engine/value_kinds.ts";
import {
  Definitions,
  Duration,
  Queue,
  Retention,
  RunDeadline,
  defineDurableFunction,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { TransferRecordingWorker, spyProperty, withSpies } from "../support/efficiency_count_helpers.ts";
import { appOver, TASK_RUN } from "../support/wire_answer_calls.ts";

const DUMMY_TARGET: SeatTarget = { kind: "PROGRAM_SCRIPT", scriptPath: "/nonexistent/perennial/seat/program.ts" };

describe("Exact counts of the work for each value byte", () => {
  test("encodeSchemaBytes avoids Object.defineProperty on maps, Object.entries on objects, and parts.join", async () => {
    const mapSchema = h.array(h.map(h.string()));

    const maps = Array.from({ length: 100 }, (_, row) => {
      const m = new Map<string, string>();

      for (let col = 0; col < 10; col += 1) {
        m.set(`k${col}`, `v${row}_${col}`);
      }

      return m;
    });

    const objSchema = h.array(h.object({ a: h.string(), b: h.int() }));
    const objs = Array.from({ length: 100 }, (_, i) => ({ a: `item_${i}`, b: i }));

    let definePropertyCalls = 0;
    let objectEntriesCalls = 0;
    let arrayJoinCalls = 0;

    const origDefine = Object.defineProperty;
    const origEntries = Object.entries;
    const origJoin = Array.prototype.join;

    await withSpies(
      [
        spyProperty(Object, "defineProperty", ((target: object, key: PropertyKey, desc: PropertyDescriptor) => {
          definePropertyCalls += 1;

          return origDefine(target, key, desc);
        }) as typeof Object.defineProperty),
        spyProperty(Object, "entries", ((target: object) => {
          objectEntriesCalls += 1;

          return origEntries(target);
        }) as typeof Object.entries),
        spyProperty(Array.prototype, "join", function (this: unknown[], sep?: string): string {
          arrayJoinCalls += 1;

          return origJoin.call(this, sep);
        }),
      ],
      () => {
        const res1 = encodeSchemaBytes(mapSchema, maps);
        const res2 = encodeSchemaBytes(objSchema, objs);

        assert.ok(res1.ok);
        assert.ok(res2.ok);
      },
    );

    assert.equal(
      definePropertyCalls,
      0,
      `expected 0 Object.defineProperty calls on map encode, observed ${definePropertyCalls}`,
    );
    assert.equal(
      objectEntriesCalls,
      0,
      `expected 0 Object.entries calls on object encode, observed ${objectEntriesCalls}`,
    );
    assert.equal(
      arrayJoinCalls,
      0,
      `expected 0 parts.join calls on encode, observed ${arrayJoinCalls}`,
    );
  });

  test("WireEncoder.finish avoids copying a 1-chunk buffer and reuses empty buffer for 0 chunks", () => {
    const payload = new Uint8Array(65_536);

    payload.fill(0x61);

    const enc1 = new WireEncoder();

    enc1.slot(payload);

    const call1 = enc1.finish({ op: "send_task" });

    const enc0a = new WireEncoder();
    const call0a = enc0a.finish({ op: "read_task_state" });
    const enc0b = new WireEncoder();
    const call0b = enc0b.finish({ op: "read_task_state" });

    assert.strictEqual(
      call1.values,
      payload,
      `expected WireEncoder.finish to return single 65536-byte chunk without copy (same reference), observed a new Uint8Array copy (${call1.values.byteLength} bytes copied)`,
    );
    assert.strictEqual(
      call0a.values,
      call0b.values,
      "expected WireEncoder.finish with 0 chunks to share one EMPTY_BYTES instance, observed fresh Uint8Array(0) per call",
    );
  });

  test("WireDecoder.expectSlot returns a zero-copy subarray view instead of .slice()", () => {
    const values = new Uint8Array(65_536);

    values.fill(0x62);

    const dec = new WireDecoder(values);
    const slot = dec.expectSlot({ offset: 0, length: 65_536 }, "read_task_input.answer");

    assert.strictEqual(
      slot.buffer,
      values.buffer,
      `expected expectSlot to share backing ArrayBuffer (0 bytes copied), observed a copied ArrayBuffer (${slot.byteLength} bytes copied)`,
    );
  });

  test("app.waitOutput gives each chunk in a buffer of its own, not a view into the reply", async () => {
    const chunk = (seq: number, offset: number): WireJson => ({
      seq,
      written_at: 1_700_000_000_000_000,
      bytes_through: String(offset + 3),
      kind: "CHUNK",
      data: { kind: "decoded", bytes: { offset, length: 3 } },
    });

    const answer: WireJson = { kind: "chunks", attempt: 1, has_more: false, attempt_ended: false, chunks: [chunk(1, 0), chunk(2, 3)] };
    const values = new Uint8Array([1, 2, 3, 4, 5, 6]);
    const app = appOver({ answered: true, meta: new TextEncoder().encode(JSON.stringify({ answer })), values });
    const outcome = await app.waitOutput(TASK_RUN, { maxWait: Duration.seconds(1) });

    assert.equal(outcome.kind, "OUTPUT_READ");

    if (outcome.kind === "OUTPUT_READ") {
      assert.deepEqual(outcome.chunks.map((read) => [...read.data]), [[1, 2, 3], [4, 5, 6]]);

      for (const read of outcome.chunks) {
        assert.notEqual(read.data.buffer, values.buffer, "expected a chunk in its own buffer, observed a view into the reply");
        assert.equal(read.data.byteLength, read.data.buffer.byteLength);
      }
    }
  });

  test("a ValueCodec decodes a copy of the stored bytes, not a view into the reply", () => {
    const reply = new Uint8Array([9, 9, 0x01, 7, 8, 9, 9]);
    const seen: Uint8Array[] = [];

    const codec = {
      encode: (data: Uint8Array): Uint8Array => data,
      decode: (data: Uint8Array): Uint8Array => {
        seen.push(data);

        return new TextEncoder().encode("1");
      },
    };

    const unwrapped = unwrapStoredValueBytes(reply.subarray(2, 6), codec, "ERROR_DATA", { kind: "WORKFLOW_RUN" } as never);
    const [given] = seen;

    assert.equal(unwrapped.ok, true);
    assert.equal(seen.length, 1);
    assert.ok(given !== undefined);
    assert.deepEqual([...given], [7, 8, 9]);
    assert.notEqual(given.buffer, reply.buffer, "expected the codec to get its own buffer, observed a view into the reply");
  });

  test("durableBody calls inv.context.metadata() once per wake-up (not twice)", async () => {
    const queue = Queue("v5_queue", { priority: 1 });

    const flow = defineDurableFunction({
      name: "v5_flow",
      version: 1,
      input: h.string(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      queue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(1),
    });

    const definitions = Definitions({
      workflows: [implement(flow, (_ctx, text) => Promise.resolve(ok(text.length)))],
    });

    const addon = getAddon();
    let settledAnswer: unknown;

    await withSpies(
      [
        spyProperty(addon, "takeCallback", () => ({ kind: "value", value: "settled" })),
        spyProperty(addon, "settleCallbackReturned", (_id, value) => {
          settledAnswer = value;

          return { kind: "value", value: "settled" };
        }),
        spyProperty(addon, "settleCallbackThrew", (_id, name, message) => {
          throw new Error(`durableBody threw: ${name}: ${message}`);
        }),
      ],
      async () => {
        const callbacks = createHostCallbacks(definitions, { kind: "OFF" });

        const durableBody = callbacks.durableBody;

        assert.ok(durableBody !== null && durableBody !== undefined);

        const bigInput = new TextEncoder().encode(JSON.stringify("x".repeat(65_536)));
        const originJson = JSON.stringify({ kind: "SENT_BY_CALLER" });
        let metadataCalls = 0;

        const fakeContext: NativeCoreDurableContext = {
          metadata: () => {
            metadataCalls += 1;

            return {
              kind: "value",
              value: {
                input: bigInput,
                originJson,
                rootOriginJson: originJson,
              },
            };
          },
          dispatchWire: () => Promise.reject(new Error("unexpected dispatchWire")),
          newSegment: () => {
            throw new Error("unexpected newSegment");
          },
          segmentStepsLeft: () => {
            throw new Error("unexpected segmentStepsLeft");
          },
        };

        const inv: NativeDurableInvocation = {
          workflowName: "v5_flow",
          version: 1,
          context: fakeContext,
          place: {
            occupant: { kind: "wakeUp", workflowRunId: "0192f6b0-0000-7000-8000-0000000000b1" },
            runWorkToken: null,
          },
        };

        durableBody(1n, inv);

        // Wait for async durableBody callback to settle.
        for (let tick = 0; tick < 50 && settledAnswer === undefined; tick += 1) {
          await new Promise<void>((resolve) => setImmediate(resolve));
        }

        assert.ok(settledAnswer !== undefined, "durableBody did not settle");
        assert.equal(
          metadataCalls,
          1,
          `expected 1 CoreDurableContext.metadata() call per wake-up, observed ${metadataCalls}`,
        );
      },
    );
  });

  test("a SHARED_THREAD seat pool posts the run input with no transfer list: the input of the core cannot be transferred", async () => {
    const worker = new TransferRecordingWorker();
    const starter: SeatWorkerStarter = () => worker.asHandle();

    const runner = createSeatRunner(() => DUMMY_TARGET, {
      startWorker: starter,
      endChild: () => undefined,
    });

    const bigInput = new Uint8Array(65_536);

    bigInput.fill(0x63);

    const inv = {
      taskName: "hold",
      input: bigInput,
      attempt: {
        metadata: () => ({
          kind: "value",
          value: {
            taskRunId: "0192f6b0-0000-7000-8000-0000000000a1",
            taskName: "hold",
            attempt: 1,
            operationKey: "k",
            fencingToken: 1n,
            workerId: 1,
          },
        }),
        stopRequest: () => ({ kind: "value", value: null }),
        waitStopRequest: () => new Promise<never>(() => undefined),
        endStopWait: () => ({ kind: "value", value: undefined }),
        runWire: () => Promise.reject(new Error("unexpected runWire")),
        enterEndPath: () => Promise.resolve({ kind: "value", value: "ENTERED" }),
        endPathStep: () => ({ kind: "value", value: undefined }),
      },
      place: {
        occupant: { kind: "taskRun", taskRunId: "0192f6b0-0000-7000-8000-0000000000a1" },
        runWorkToken: null,
      },
    } as unknown as NativeTaskInvocation;

    const runPromise = runner.run(inv);

    worker.say({ kind: "ready", seatIndex: 0 });
    await new Promise<void>((resolve) => setImmediate(resolve));

    const runPost = worker.posts.find((p) => p.message["kind"] === "run");

    assert.ok(runPost !== undefined, "expected a run post to the seat worker");

    const transferList = runPost.transferList;

    worker.say({ kind: "result", jobId: runPost.message["jobId"], answer: { kind: "OK", output: new Uint8Array([49]) } });
    await runPromise;
    await runner.close();

    assert.equal(
      transferList,
      undefined,
      "expected the run to be posted with no transfer list (Node and Bun refuse to transfer an external buffer of the core), observed one",
    );
  });

  test("decodeEncodedValue does not run pure-JS UTF-8 byte loops before native TextDecoder", () => {
    class CountingBytes extends Uint8Array {
      lengthReads = 0;

      override get length(): number {
        this.lengthReads += 1;

        return super.length;
      }
    }

    const bytes = new CountingBytes(1024);

    bytes.fill(0x41);

    const decoded = decodeEncodedValue(bytes);

    assert.ok(decoded.ok);
    assert.equal(decoded.value.sizeBytes, 1024);
    assert.equal(
      bytes.lengthReads,
      0,
      `expected 0 pure-JS bytes.length loop reads on valid UTF-8 (1 native TextDecoder pass), observed ${bytes.lengthReads} reads (2 full JS scans of 1024 bytes)`,
    );
  });

  test("h.bytes() base64Text, readBase64 and readBase64Trusted avoid double byte copies", async () => {
    const raw = new Uint8Array(65_536);

    raw.fill(0x5a);

    const origBufferFrom = Buffer.from;
    let copyingBufferFromCalls = 0;
    const decodedBuffers: Buffer[] = [];

    let b64 = "";
    let decoded: readonly (Uint8Array | null)[] = [];

    await withSpies(
      [
        spyProperty(Buffer, "from", ((...args: unknown[]) => {
          if (args.length === 1 && args[0] instanceof Uint8Array) {
            copyingBufferFromCalls += 1;
          }

          const out = (origBufferFrom as (...a: unknown[]) => Buffer)(...args);

          if (args.length === 2 && args[1] === "base64") {
            decodedBuffers.push(out);
          }

          return out;
        }) as typeof Buffer.from),
      ],
      () => {
        b64 = base64Text(raw);
        decoded = [readBase64(b64), readBase64Trusted(b64)];
      },
    );

    assert.equal(
      copyingBufferFromCalls,
      0,
      `encode: expected 0 copying Buffer.from(uint8Array) calls, observed ${copyingBufferFromCalls}`,
    );
    assert.equal(decodedBuffers.length, 2);

    for (const [index, reader] of ["readBase64", "readBase64Trusted"].entries()) {
      assert.equal(decoded[index]?.byteLength, 65_536);
      assert.strictEqual(
        decoded[index]?.buffer,
        decodedBuffers[index]?.buffer,
        `decode: expected ${reader} to reuse standalone 65536-byte decoded ArrayBuffer (0 extra copies), observed a second ArrayBuffer copy`,
      );
    }
  });

  test("the bytes of a short base64 text share their memory with no other buffer", () => {
    for (const read of [readBase64, readBase64Trusted]) {
      const bytes = read("AQID");

      assert.deepEqual(bytes, new Uint8Array([1, 2, 3]));
      assert.equal(bytes?.buffer.byteLength, 3);
    }
  });

  test("events.ts readList does not call TextEncoder.encode solely to check byte length", async () => {
    const incidentNotice = [
      "FeedNotice",
      [
        "ChildProcessIncident",
        1,
        "2023-11-14T22:13:20Z",
        "SHARED_ASYNC",
        "OS_SIGNAL",
        1,
        ["Present", 9],
        1,
        [
          "Groups",
          [
            [
              "TaskRuns",
              "sample_task",
              1,
              0,
              ["0192f6b0-0000-7000-8000-0000000000a1"],
            ],
          ],
        ],
      ],
    ] as const;

    let encodeCalls = 0;
    const origEncode = TextEncoder.prototype.encode;

    await withSpies(
      [
        spyProperty(TextEncoder.prototype, "encode", (function (this: TextEncoder, input?: string): Uint8Array {
          encodeCalls += 1;

          return origEncode.call(this, input);
        }) as unknown as typeof TextEncoder.prototype.encode),
      ],
      () => {
        const decoded = decodeEvent(incidentNotice);

        assert.equal(decoded.tag, "FeedNotice");
      },
    );

    assert.equal(
      encodeCalls,
      0,
      `expected 0 TextEncoder.encode calls during decodeEvent(ChildProcessIncident), observed ${encodeCalls}`,
    );
  });

  test("caller_tx BYTEA_ARRAY param conversion avoids regex String.prototype.replace per item", async () => {
    const items = Array.from({ length: 200 }, (_, i) => {
      const buf = new Uint8Array(32);

      buf.fill(i & 0xff);

      return buf;
    });

    let replaceCalls = 0;
    const origReplace = String.prototype.replace;

    await withSpies(
      [
        spyProperty(String.prototype, "replace", function (this: string, search: unknown, replacement: unknown): string {
          replaceCalls += 1;

          return (origReplace as (this: string, s: unknown, r: unknown) => string).call(this, search, replacement);
        } as typeof String.prototype.replace),
      ],
      () => {
        const formatted = convertNativeCallerParam({ kind: "BYTEA_ARRAY", bytesArray: items });

        assert.equal(typeof formatted, "string");
      },
    );

    assert.equal(
      replaceCalls,
      0,
      `expected 0 String.prototype.replace calls for 200 hex BYTEA_ARRAY items, observed ${replaceCalls}`,
    );
  });
});
