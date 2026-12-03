// The end path of a returned result and the loop watch: the brackets that the codec, the body adapter and the settle
// put around the encode, the read-back and the copy of the result text, and the user callbacks inside them.
//
// Two fakes. `RecordingScope` and `RecordingMarks` record the order of the brackets. `SpanModel` follows the span
// stack of the core's `HostLoop` on a clock that a test moves: it gives the time that the block measure charges, so a
// busy wait is a move of the clock inside a callback or inside the settle. The semantics of the core's stack are
// pinned by the core's own tests (`event_loop.rs`).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { NO_BODY_OBSERVER } from "../../../horsies/src/child/body-observer.ts";
import { loopMarksOf, type LoopNative } from "../../../horsies/src/child/loop-marks.ts";
import { RunTable } from "../../../horsies/src/child/run-table.ts";
import { type ChildServe, settleRun } from "../../../horsies/src/child/serve.ts";
import { StateValues } from "../../../horsies/src/child/state.ts";
import { decodeValue } from "../../../horsies/src/codec/reader.ts";
import { encodeWithReadBack } from "../../../horsies/src/codec/read-back.ts";
import { jsonTextCheckedByCore } from "../../../horsies/src/codec/json-text.ts";
import { measuredUserCode, type UserCodeScope, withUserCodeScope } from "../../../horsies/src/codec/user-code.ts";
import { encodeValue } from "../../../horsies/src/codec/writer.ts";
import { type IsolateEvents, startSeatPool } from "../../../horsies/src/seats/pool.ts";
import { SEAT_PROTOCOL_VERSION } from "../../../horsies/src/seats/protocol.ts";
import { implementationOf, implementationParts } from "../../../horsies/src/contract/implementation.ts";
import { defineTask } from "../../../horsies/src/contract/public.ts";
import { h } from "../../../horsies/src/wire/builders.ts";
import { checkedKind, conversionKind, INT_KIND } from "../../../horsies/src/wire/kinds.ts";
import { err, ok } from "../../../horsies/src/wire/result.ts";
import { kindOf } from "../../../horsies/src/wire/wire-type.ts";
import { TASK_ID } from "../app/support.ts";
import { settled, TEST_SEAT_BOUNDS, testPoolSize, UNREAD_MEMORY } from "../seats/support.ts";
import { FakeChildNative } from "./child-native.ts";
import { adapterRun, FakeRunNative, RecordingMarks } from "./support.ts";

/** The block limit of the core (`LOOP_BLOCK_LIMIT`): a charge of this many milliseconds is a `loop_blocked`. */
const LOOP_BLOCK_LIMIT_MS = 5000;

/** A scope that records its brackets and the calls that run inside them, in order. */
class RecordingScope implements UserCodeScope {
  readonly events: string[] = [];

  measured<T>(call: () => T): T {
    this.events.push("enter");

    try {
      return call();
    } finally {
      this.events.push("leave");
    }
  }
}

/**
 * The span stack of the core's `HostLoop` on a clock that the test moves. `charged` is what the block measure counts
 * since the last turn: the time outside the excluded spans. A call that the core refuses throws.
 */
class SpanModel implements LoopNative {
  nowMs = 0;
  #excludedMs = 0;
  readonly #open: { mode: "excluded" | "measured"; startMs: number }[] = [];

  /** Move the clock: code runs for `milliseconds`. */
  busy(milliseconds: number): void {
    this.nowMs += milliseconds;
  }

  get charged(): number {
    const top = this.#open.at(-1);
    const openExcluded = top?.mode === "excluded" ? this.nowMs - top.startMs : 0;

    return this.nowMs - this.#excludedMs - openExcluded;
  }

  get depth(): number {
    return this.#open.length;
  }

  #enter(mode: "excluded" | "measured"): void {
    this.#close();
    this.#open.push({ mode, startMs: this.nowMs });
  }

  #leave(mode: "excluded" | "measured"): void {
    const top = this.#open.at(-1);

    assert.equal(top?.mode, mode, `a leave of ${mode} with the innermost span ${String(top?.mode)}`);
    this.#close();
    this.#open.pop();

    const below = this.#open.at(-1);

    if (below !== undefined) {
      below.startMs = this.nowMs;
    }
  }

  #close(): void {
    const top = this.#open.at(-1);

    if (top?.mode === "excluded") {
      this.#excludedMs += this.nowMs - top.startMs;
    }
  }

  loopTurned(): void {
    assert.equal(this.#open.length, 0, "a turn with an open span");
    this.#excludedMs = 0;
  }

  endPathEnter(): void {
    this.#enter("excluded");
  }

  endPathLeave(): void {
    this.#leave("excluded");
  }

  userCodeEnter(): void {
    this.#enter("measured");
  }

  userCodeLeave(): void {
    this.#leave("measured");
  }

  loopHold(): void {
    return undefined;
  }

  loopRelease(): void {
    return undefined;
  }
}

describe("the user-code bracket of the codec", () => {
  test("a conversion's encode callback runs inside the bracket", () => {
    const scope = new RecordingScope();

    const kind = conversionKind(INT_KIND, (stored) => ok(stored), (value) => {
      scope.events.push("encode");

      return ok(value);
    });

    assert.deepEqual(withUserCodeScope(scope, () => encodeValue(kind, 4)), ok("4"));
    assert.deepEqual(scope.events, ["enter", "encode", "leave"]);
  });

  test("a check's callback runs inside the bracket, after the inner kind is written", () => {
    const scope = new RecordingScope();

    const kind = checkedKind(INT_KIND, () => {
      scope.events.push("check");

      return ok(true);
    });

    assert.deepEqual(withUserCodeScope(scope, () => encodeValue(kind, 4)), ok("4"));
    assert.deepEqual(scope.events, ["enter", "check", "leave"]);
  });

  test("a computed default that a check view fills runs inside the bracket, before the check", () => {
    const scope = new RecordingScope();

    const wire = h.object({
      id: h.int().default(() => {
        scope.events.push("compute");

        return 1;
      }),
    });

    const kind = checkedKind(kindOf(wire), () => {
      scope.events.push("check");

      return ok(true);
    });

    assert.deepEqual(withUserCodeScope(scope, () => encodeValue(kind, {})), ok("{}"));
    assert.deepEqual(scope.events, ["enter", "compute", "leave", "enter", "check", "leave"]);
  });

  test("a conversion's decode callback runs inside the bracket, in both forms", () => {
    const scope = new RecordingScope();

    const kind = conversionKind(INT_KIND, (stored) => {
      scope.events.push("decode");

      return ok(stored);
    }, (value) => ok(value));

    assert.equal(withUserCodeScope(scope, () => decodeValue(kind, jsonTextCheckedByCore("4"), "worker")).ok, true);
    assert.equal(withUserCodeScope(scope, () => decodeValue(kind, jsonTextCheckedByCore("4"), "stored")).ok, true);
    assert.deepEqual(scope.events, ["enter", "decode", "leave", "enter", "decode", "leave"]);
  });

  test("a check on a read runs inside the bracket in the worker form only", () => {
    const scope = new RecordingScope();

    const kind = checkedKind(INT_KIND, () => {
      scope.events.push("check");

      return ok(true);
    });

    assert.equal(withUserCodeScope(scope, () => decodeValue(kind, jsonTextCheckedByCore("4"), "stored")).ok, true);
    assert.deepEqual(scope.events, []);
    assert.equal(withUserCodeScope(scope, () => decodeValue(kind, jsonTextCheckedByCore("4"), "worker")).ok, true);
    assert.deepEqual(scope.events, ["enter", "check", "leave"]);
  });

  test("a computed default of a worker-form read runs inside the bracket", () => {
    const scope = new RecordingScope();

    const wire = h.object({
      id: h.int().default(() => {
        scope.events.push("compute");

        return 1;
      }),
    });

    assert.equal(withUserCodeScope(scope, () => decodeValue(kindOf(wire), jsonTextCheckedByCore("{}"), "worker")).ok, true);
    assert.deepEqual(scope.events, ["enter", "compute", "leave"]);
  });

  test("outside an end path a callback runs with no bracket", () => {
    const scope = new RecordingScope();

    const kind = conversionKind(INT_KIND, (stored) => ok(stored), (value) => {
      scope.events.push("encode");

      return ok(value);
    });

    assert.deepEqual(encodeValue(kind, 4), ok("4"));
    assert.deepEqual(scope.events, ["encode"]);
  });

  test("a callback that calls the codec brackets its own callbacks inside its bracket", () => {
    const scope = new RecordingScope();

    const inner = conversionKind(INT_KIND, (stored) => ok(stored), (value) => {
      scope.events.push("inner");

      return ok(value);
    });

    const outer = conversionKind(INT_KIND, (stored) => ok(stored), (value) => {
      scope.events.push("outer");
      assert.equal(encodeValue(inner, 1).ok, true);

      return ok(value);
    });

    assert.equal(withUserCodeScope(scope, () => encodeValue(outer, 4)).ok, true);
    assert.deepEqual(scope.events, ["enter", "outer", "enter", "inner", "leave", "leave"]);
  });

  test("the scope is gone after the work, also when the work throws", () => {
    const scope = new RecordingScope();

    assert.throws(() => withUserCodeScope(scope, () => measuredUserCode(() => {
      throw new Error("planned");
    })), /planned/u);
    assert.deepEqual(scope.events, ["enter", "leave"]);
    assert.equal(measuredUserCode(() => 5), 5);
    assert.deepEqual(scope.events, ["enter", "leave"]);
  });
});

describe("the end path of a body", () => {
  const double = defineTask({ name: "double", input: { n: h.int() }, output: h.int() });
  const failing = defineTask({ name: "failing", input: {}, output: h.int(), errorCodes: ["NOPE"] });

  test("the encode and the read-back of a returned value are one end path", async () => {
    const run = await adapterRun(implementationParts(implementationOf(double, ({ n }, { ok: value }) => value(n * 2), [])), '{"n":2}');

    assert.deepEqual(run.outcome, { kind: "value", json: "4" });
    assert.deepEqual(run.marks.spans, ["endPathEnter", "endPathLeave"]);
  });

  test("the read of the returned object stays outside the end path", async () => {
    const marks = new RecordingMarks();

    const returned = {
      get ok(): boolean {
        marks.spans.push("getter");

        return true;
      },
      value: 1,
    };

    // SAFETY: the body returns an object that reads as `ok(1)` without the constructor: the adapter reads the shape.
    const run = await adapterRun(implementationParts(implementationOf(double, () => returned as never, [])), '{"n":2}', undefined, marks);

    assert.deepEqual(run.outcome, { kind: "value", json: "1" });
    assert.deepEqual(marks.spans, ["getter", "endPathEnter", "endPathLeave"]);
  });

  test("an err outcome is in the end path too: its data is encoded there", async () => {
    const run = await adapterRun(
      implementationParts(implementationOf(failing, (_input, { err: fail }) => fail({ code: "NOPE", data: { a: 1 } }), [])),
      "{}",
    );

    assert.equal(run.outcome.kind, "error");
    assert.deepEqual(run.marks.spans, ["endPathEnter", "endPathLeave"]);
  });

  test("the read of the data of an err stays outside the end path; the encode of the data runs inside it", async () => {
    const marks = new RecordingMarks();

    const returned = {
      ok: false,
      error: {
        code: "NOPE",
        get data(): unknown {
          marks.spans.push("dataGetter");

          return {
            get nested(): number {
              marks.spans.push("encodeReadsData");

              return 1;
            },
          };
        },
      },
    };

    // SAFETY: the body returns an object that reads as `err({ code, data })` without the constructor: the adapter reads the shape.
    const run = await adapterRun(implementationParts(implementationOf(failing, () => returned as never, [])), "{}", undefined, marks);

    assert.equal(run.outcome.kind, "error");
    assert.deepEqual(marks.spans.slice(0, 2), ["dataGetter", "endPathEnter"]);
    assert.equal(marks.spans.at(-1), "endPathLeave");
    assert.deepEqual(new Set(marks.spans.slice(2, -1)), new Set(["encodeReadsData"]));
  });

  test("a body that throws has no end path", async () => {
    const run = await adapterRun(
      implementationParts(implementationOf(double, () => {
        throw new Error("planned");
      }, [])),
      '{"n":2}',
    );

    assert.equal(run.outcome.kind, "error");
    assert.deepEqual(run.marks.spans, []);
  });
});

describe("the end path on the span stack of the core", () => {
  /** A child's serve for the settle, on the marks of `native`. */
  function serveOn(native: FakeChildNative, model: SpanModel): ChildServe {
    const marks = loopMarksOf(model);

    return {
      implementations: new Map(),
      table: new RunTable(new FakeRunNative(), marks, new StateValues([])),
      observer: NO_BODY_OBSERVER,
      native,
      marks,
      reportDefect: (defect) => {
        throw defect;
      },
    };
  }

  test("a settle that copies the text for 6 s is not charged to the task", () => {
    const model = new SpanModel();
    const native = new FakeChildNative();

    native.onSettleValue = () => {
      model.busy(6000);
    };

    settleRun(serveOn(native, model), 5n, "double", { kind: "value", json: jsonTextCheckedByCore("1") });
    assert.equal(model.depth, 0);
    assert.equal(model.charged, 0);
    assert.ok(model.charged < LOOP_BLOCK_LIMIT_MS);
  });

  test("a settle of a 64 MiB text goes through the same bracket", () => {
    const model = new SpanModel();
    const native = new FakeChildNative();
    const seen: number[] = [];

    native.onSettleValue = (json) => {
      seen.push(json.length);
      model.busy(6000);
    };

    settleRun(serveOn(native, model), 5n, "big", {
      kind: "value",
      json: jsonTextCheckedByCore(`"${"x".repeat(64 * 1024 * 1024)}"`),
    });
    assert.deepEqual(seen, [64 * 1024 * 1024 + 2]);
    assert.equal(model.charged, 0);
  });

  test("a piece that a seat isolate posts to the pool is copied into the core inside the end path", async () => {
    const model = new SpanModel();
    const native = new FakeChildNative();
    const serve = serveOn(native, model);
    const sent: IsolateEvents[] = [];

    native.onAppend = () => {
      model.busy(6000);
    };

    // The calls of the pool are the ones of the child's host: the append is bracketed on the marks of the serve.
    const started = startSeatPool(testPoolSize(1), {
      endPath: {
        latch: () => native.bodyReturned(),
        append: (runKey, piece) => serve.marks.endPath(() => native.appendResultBytes(runKey, piece)),
        work: (runKey, units) => native.endPathWork(runKey, units),
        turn: async () => undefined,
      },
      start: (_marker, events) => {
        sent.push(events);

        return { kind: "started", isolate: { post: () => undefined } };
      },
      memory: UNREAD_MEMORY,
      bounds: () => TEST_SEAT_BOUNDS,
      clock: () => 0,
      now: () => Temporal.Instant.from("2026-11-26T10:00:00Z"),
      timer: () => () => undefined,
      settle: (runKey, taskName, outcome) => {
        settleRun(serve, runKey, taskName, outcome);
      },
      isolateEnded: () => undefined,
      serve: () => Promise.reject(new Error("no operation in this test")),
      endChild: () => undefined,
      writeLine: () => undefined,
      spanNotMade: () => undefined,
      reportDefect: (defect) => {
        throw defect;
      },
    });

    const events = sent[0] ?? assert.fail("the pool started no isolate");

    events.message({ kind: "ready", protocol: SEAT_PROTOCOL_VERSION, seatIndex: 0 });
    await started.booted;
    started.pool.run({
      kind: "runBody",
      runKey: 9n,
      taskName: "crunch",
      inputJson: '{"n":1}',
      taskId: TASK_ID,
      attempt: 1,
      maxRetries: 0,
      facts: { kind: "notRecorded" },
    });
    events.message({ kind: "piece", protocol: SEAT_PROTOCOL_VERSION, runKey: 9n, bytes: new TextEncoder().encode("1").buffer });
    await settled();
    assert.deepEqual(native.appended, [[9n, "1"]]);
    assert.equal(model.depth, 0);
    assert.equal(model.charged, 0);
  });

  test("a conversion that runs for 6 s in the end path is charged at each call", () => {
    const model = new SpanModel();
    const marks = loopMarksOf(model);
    let conversionCalls = 0;

    const kind = conversionKind(INT_KIND, (stored) => ok(stored), (value) => {
      conversionCalls += 1;
      model.busy(6000);

      return ok(value);
    });

    assert.equal(marks.endPath(() => encodeWithReadBack(kind, 4)).ok, true);
    assert.equal(model.depth, 0);
    // The read-back encodes the value, decodes it, and encodes the read value again.
    assert.equal(conversionCalls, 2);
    assert.equal(model.charged, 6000 * conversionCalls);
    assert.ok(model.charged >= LOOP_BLOCK_LIMIT_MS);
  });

  test("the time around a callback in the end path is not charged", () => {
    const model = new SpanModel();
    const marks = loopMarksOf(model);

    const kind = conversionKind(INT_KIND, (stored) => ok(stored), (value) => {
      model.busy(1000);

      return ok(value);
    });

    marks.endPath(() => {
      model.busy(4000);
      assert.equal(encodeValue(kind, 4).ok, true);
      model.busy(4000);
    });
    assert.equal(model.charged, 1000);
  });

  test("a callback that calls the codec stays charged at every depth", () => {
    const model = new SpanModel();
    const marks = loopMarksOf(model);

    const inner = conversionKind(INT_KIND, (stored) => ok(stored), (value) => {
      model.busy(2000);

      return ok(value);
    });

    const outer = conversionKind(INT_KIND, (stored) => ok(stored), (value) => {
      model.busy(1000);
      assert.equal(encodeValue(inner, 1).ok, true);
      model.busy(3000);

      return ok(value);
    });

    assert.equal(marks.endPath(() => encodeValue(outer, 4)).ok, true);
    assert.equal(model.charged, 6000);
  });

  test("a throw in the end path closes its bracket", () => {
    const model = new SpanModel();
    const marks = loopMarksOf(model);

    assert.throws(() => marks.endPath(() => {
      throw new Error("planned");
    }), /planned/u);
    assert.equal(model.depth, 0);
  });

  test("a check that refuses closes the bracket of its callback", () => {
    const model = new SpanModel();
    const marks = loopMarksOf(model);
    const kind = checkedKind(INT_KIND, () => err({ issues: [] }));

    assert.equal(marks.endPath(() => encodeValue(kind, 4)).ok, false);
    assert.equal(model.depth, 0);
  });
});
