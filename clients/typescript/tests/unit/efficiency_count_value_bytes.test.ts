// Exact-count proof tests for Tier 1 (per value byte) catalog finds: TS-V1..V8, TS-V10, TS-V11.
// Each test asserts the target post-fix count so that it FAILS on the unfixed program branch today,
// reporting the exact observed waste count.

import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { fileURLToPath } from "node:url";
import { Worker } from "node:worker_threads";

import { decodeEvent } from "../../horsies/src/_catalog/events.ts";
import { WireDecoder, WireEncoder } from "../../horsies/src/_catalog/wire_common.ts";
import { createHostCallbacks } from "../../horsies/src/engine/app.ts";
import { getAddon } from "../../horsies/src/engine/bridge.ts";
import type { NativeCoreDurableContext, NativeDurableInvocation, NativeTaskInvocation } from "../../horsies/src/engine/bridge.ts";
import { convertNativeCallerParam } from "../../horsies/src/engine/caller_tx.ts";
import { decodeEncodedValue, decodeSchemaBytes, encodeSchemaBytes } from "../../horsies/src/engine/schema.ts";
import type { SeatTarget } from "../../horsies/src/engine/seat_marker.ts";
import { createSeatRunner } from "../../horsies/src/engine/seat_pool.ts";
import type { SeatWorkerHandle, SeatWorkerStarter } from "../../horsies/src/engine/seat_pool.ts";
import { base64Text, readBase64 } from "../../horsies/src/engine/value_kinds.ts";
import {
  Definitions,
  Duration,
  Queue,
  Retention,
  defineDurableFunction,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import { TransferRecordingWorker, spyProperty, withSpies } from "../support/efficiency_count_helpers.ts";

const TRANSFER_FIXTURE = fileURLToPath(new URL("../support/seat_worker_transfer_fixture.ts", import.meta.url));
const DUMMY_TARGET: SeatTarget = { kind: "PROGRAM_SCRIPT", scriptPath: "/nonexistent/horsies/seat/program.ts" };

describe("Tier 1: per value byte count tests", () => {
  test("TS-V1: encodeSchemaBytes avoids Object.defineProperty on maps, Object.entries on objects, and parts.join", async () => {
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
      `TS-V1: expected 0 Object.defineProperty calls on map encode, observed ${definePropertyCalls}`,
    );
    assert.equal(
      objectEntriesCalls,
      0,
      `TS-V1: expected 0 Object.entries calls on object encode, observed ${objectEntriesCalls}`,
    );
    assert.equal(
      arrayJoinCalls,
      0,
      `TS-V1: expected 0 parts.join calls on encode, observed ${arrayJoinCalls}`,
    );
  });

  test("TS-V2: decodeSchemaBytes avoids per-string JSON.parse and Object.defineProperty per property", async () => {
    const schema = h.array(h.object({ a: h.string(), b: h.string(), c: h.int() }));
    const payload = Array.from({ length: 100 }, (_, i) => ({ a: `alpha_${i}`, b: `beta_${i}`, c: i }));
    const bytes = new TextEncoder().encode(JSON.stringify(payload));

    let jsonParseCalls = 0;
    let definePropertySchemaCalls = 0;
    let definePropertyJsonCalls = 0;

    const origParse = JSON.parse;
    const origDefine = Object.defineProperty;

    await withSpies(
      [
        spyProperty(JSON, "parse", ((text: string, reviver?: (this: unknown, k: string, v: unknown) => unknown) => {
          jsonParseCalls += 1;

          return origParse(text, reviver);
        }) as typeof JSON.parse),
        spyProperty(Object, "defineProperty", ((target: object, key: PropertyKey, desc: PropertyDescriptor) => {
          definePropertySchemaCalls += 1;

          return origDefine(target, key, desc);
        }) as typeof Object.defineProperty),
      ],
      () => {
        const decoded = decodeSchemaBytes(schema, bytes);

        assert.ok(decoded.ok);
        assert.equal(decoded.value.length, 100);
      },
    );

    await withSpies(
      [
        spyProperty(Object, "defineProperty", ((target: object, key: PropertyKey, desc: PropertyDescriptor) => {
          definePropertyJsonCalls += 1;

          return origDefine(target, key, desc);
        }) as typeof Object.defineProperty),
      ],
      () => {
        const decoded = decodeSchemaBytes(h.json(), bytes);

        assert.ok(decoded.ok);
      },
    );

    assert.ok(
      jsonParseCalls <= 1,
      `TS-V2: expected <= 1 JSON.parse call for 100 objects, observed ${jsonParseCalls}`,
    );
    assert.equal(
      definePropertySchemaCalls,
      0,
      `TS-V2: expected 0 Object.defineProperty calls on schema decode, observed ${definePropertySchemaCalls}`,
    );
    assert.equal(
      definePropertyJsonCalls,
      0,
      `TS-V2: expected 0 Object.defineProperty calls on h.json() decode, observed ${definePropertyJsonCalls}`,
    );
  });

  test("TS-V3: WireEncoder.finish avoids copying a 1-chunk buffer and reuses empty buffer for 0 chunks", () => {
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
      `TS-V3: expected WireEncoder.finish to return single 65536-byte chunk without copy (same reference), observed a new Uint8Array copy (${call1.values.byteLength} bytes copied)`,
    );
    assert.strictEqual(
      call0a.values,
      call0b.values,
      "TS-V3: expected WireEncoder.finish with 0 chunks to share one EMPTY_BYTES instance, observed fresh Uint8Array(0) per call",
    );
  });

  test("TS-V4: WireDecoder.expectSlot returns a zero-copy subarray view instead of .slice()", () => {
    const values = new Uint8Array(65_536);

    values.fill(0x62);

    const dec = new WireDecoder(values);
    const slot = dec.expectSlot({ offset: 0, length: 65_536 }, "read_task_input.answer");

    assert.strictEqual(
      slot.buffer,
      values.buffer,
      `TS-V4: expected expectSlot to share backing ArrayBuffer (0 bytes copied), observed a copied ArrayBuffer (${slot.byteLength} bytes copied)`,
    );
  });

  test("TS-V5: durableBody calls inv.context.metadata() once per wake-up (not twice)", async () => {
    const queue = Queue("v5_queue", { priority: 1 });

    const flow = defineDurableFunction({
      name: "v5_flow",
      version: 1,
      input: h.string(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      queue,
      deadline: Duration.minutes(5),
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
          `TS-V5: expected 1 CoreDurableContext.metadata() call per wake-up, observed ${metadataCalls}`,
        );
      },
    );
  });

  test("TS-V6: SHARED_THREAD seat pool and seat worker pass transferList to postMessage", async () => {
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

    const transferredInput =
      runPost.transferList !== undefined && runPost.transferList.includes(bigInput.buffer);

    worker.say({ kind: "result", jobId: runPost.message["jobId"], answer: { kind: "OK", output: new Uint8Array([49]) } });
    await runPromise;
    await runner.close();

    // Also verify the worker side (`seat_worker.ts`) via a real worker_threads fixture.
    let workerObservedTransfer: boolean | undefined;

    const realRunner = createSeatRunner(() => DUMMY_TARGET, {
      startWorker: (_target, init) => {
        const real = new Worker(TRANSFER_FIXTURE, {
          workerData: init.workerData,
          ...(init.preload === undefined ? {} : { preload: [...init.preload] }),
        });

        real.on("message", (msg: Record<string, unknown>) => {
          if (msg["kind"] === "result") {
            workerObservedTransfer = Boolean(msg["__observedTransfer"]);
          }
        });

        return real as unknown as SeatWorkerHandle;
      },
      endChild: () => undefined,
    });

    const echoInput = new TextEncoder().encode(JSON.stringify("z".repeat(4096)));

    const echoInv = {
      ...inv,
      taskName: "echo_big",
      input: echoInput,
    } as unknown as NativeTaskInvocation;

    await realRunner.run(echoInv);
    await realRunner.close();

    assert.equal(
      transferredInput,
      true,
      "TS-V6 (seat_pool): expected postMessage transferList to include 65536-byte input.buffer, observed transferList undefined (full copy)",
    );
    assert.equal(
      workerObservedTransfer,
      true,
      "TS-V6 (seat_worker): expected seat_worker postMessage transferList to include output.buffer, observed no transferList (full copy)",
    );
  });

  test("TS-V7: decodeEncodedValue does not run pure-JS UTF-8 byte loops before native TextDecoder", () => {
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
      `TS-V7: expected 0 pure-JS bytes.length loop reads on valid UTF-8 (1 native TextDecoder pass), observed ${bytes.lengthReads} reads (2 full JS scans of 1024 bytes)`,
    );
  });

  test("TS-V8: h.bytes() base64Text and readBase64 avoid double byte copies", async () => {
    const raw = new Uint8Array(65_536);

    raw.fill(0x5a);

    const origBufferFrom = Buffer.from;
    let copyingBufferFromCalls = 0;
    let lastDecodedBuf: Buffer | undefined;

    let b64 = "";
    let decoded: Uint8Array | null = null;

    await withSpies(
      [
        spyProperty(Buffer, "from", ((...args: unknown[]) => {
          if (args.length === 1 && args[0] instanceof Uint8Array) {
            copyingBufferFromCalls += 1;
          }

          const out = (origBufferFrom as (...a: unknown[]) => Buffer)(...args);

          if (args.length === 2 && args[1] === "base64") {
            lastDecodedBuf = out;
          }

          return out;
        }) as typeof Buffer.from),
      ],
      () => {
        b64 = base64Text(raw);
        decoded = readBase64(b64);
      },
    );

    assert.ok(decoded !== null);
    assert.equal((decoded as Uint8Array).byteLength, 65_536);
    assert.equal(
      copyingBufferFromCalls,
      0,
      `TS-V8 (encode): expected 0 copying Buffer.from(uint8Array) calls, observed ${copyingBufferFromCalls}`,
    );
    assert.ok(lastDecodedBuf !== undefined);
    assert.strictEqual(
      (decoded as Uint8Array).buffer,
      lastDecodedBuf.buffer,
      `TS-V8 (decode): expected readBase64 to reuse standalone 65536-byte decoded ArrayBuffer (0 extra copies), observed a second ArrayBuffer copy`,
    );
  });

  test("TS-V10: events.ts readList does not call TextEncoder.encode solely to check byte length", async () => {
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
      `TS-V10: expected 0 TextEncoder.encode calls during decodeEvent(ChildProcessIncident), observed ${encodeCalls}`,
    );
  });

  test("TS-V11: caller_tx BYTEA_ARRAY param conversion avoids regex String.prototype.replace per item", async () => {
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
      `TS-V11: expected 0 String.prototype.replace calls for 200 hex BYTEA_ARRAY items, observed ${replaceCalls}`,
    );
  });
});
