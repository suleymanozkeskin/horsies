// The end path of a shared async run in slices: the latch, the bracket of each slice, the stop check, the work count,
// the pieces of the result that go to the core, the over-bound ending and the turn of the loop between two slices.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { z } from "zod";

import {
  addonEndPathPort,
  type EndPathAppend,
  type EndPathHost,
  type EndPathLatch,
  type EndPathPort,
  type EndPathProgress,
  loopTurn,
  walkInSlices,
} from "../../../horsies/src/child/end-path.ts";
import type { LoopMarks } from "../../../horsies/src/child/run-table.ts";
import { END_SLICE_BYTES } from "../../../horsies/src/codec/end-path-bounds.ts";
import { implementationOf, implementationParts } from "../../../horsies/src/contract/implementation.ts";
import { defineTask } from "../../../horsies/src/contract/public.ts";
import { h } from "../../../horsies/src/wire/builders.ts";
import { ok } from "../../../horsies/src/wire/result.ts";
import { checkedKind, conversionKind, STRING_KIND } from "../../../horsies/src/wire/kinds.ts";
import { kindOf } from "../../../horsies/src/wire/wire-type.ts";
import { FakeChildNative } from "./child-native.ts";
import { adapterRun, errorParts, RecordingMarks } from "./support.ts";

/** A port that records its calls and answers as a test sets. */
class FakePort implements EndPathPort {
  latchAnswer: EndPathLatch = { kind: "latched" };
  /** The pieces that the core took, in order. A test of a huge text turns `keepPieces` off and reads the counts. */
  readonly pieces: string[] = [];
  keepPieces = true;
  pieceCount = 0;
  pieceBytes = 0;
  largestPieceBytes = 0;
  illFormedPieces = 0;
  /** The most bytes the core takes; a piece past it answers `overBound`. */
  bound = Number.POSITIVE_INFINITY;
  overBound = false;
  /** The answer of the n-th work call (1-based); `continue` for the others. */
  stopAtWork = 0;
  stopCause: "OPERATOR" | "CLAIM_LOST" = "OPERATOR";
  readonly works: number[] = [];
  turns = 0;
  /** Runs at each turn. */
  onTurn: () => void = () => undefined;

  latch(): EndPathLatch {
    return this.latchAnswer;
  }

  append(piece: string): EndPathAppend {
    const bytes = Buffer.byteLength(piece, "utf8");

    if (this.overBound || this.pieceBytes + bytes > this.bound) {
      this.overBound = true;

      return { kind: "overBound" };
    }

    this.pieceCount += 1;
    this.pieceBytes += bytes;
    this.largestPieceBytes = Math.max(this.largestPieceBytes, bytes);
    this.illFormedPieces += piece.isWellFormed() ? 0 : 1;

    if (this.keepPieces) {
      this.pieces.push(piece);
    }

    return { kind: "appended" };
  }

  work(units: number): EndPathProgress {
    this.works.push(units);

    return this.works.length === this.stopAtWork ? { kind: "stopped", cause: this.stopCause } : { kind: "continue" };
  }

  async turn(): Promise<void> {
    this.turns += 1;
    this.onTurn();
    await Promise.resolve();
  }
}

const sliced = (port: EndPathPort): EndPathHost => ({ kind: "sliced", port });

const listTask = defineTask({ name: "list_task", input: {}, output: h.array(h.int()) });
const textTask = defineTask({ name: "text_task", input: {}, output: h.string() });
const failing = defineTask({ name: "failing", input: {}, output: h.int(), errorCodes: ["NOPE"] });

function listBody(items: number[], after?: () => void) {
  return implementationParts(
    implementationOf(listTask, (_input, { ok: value }) => {
      after?.();

      return value(items);
    }, []),
  );
}

const ints = (count: number): number[] => Array.from({ length: count }, (_, index) => index);

describe("the latch", () => {
  test("a latched run writes its result in slices: the same text, one work call per slice", async () => {
    const port = new FakePort();
    const run = await adapterRun(listBody(ints(25_000)), "{}", undefined, undefined, sliced(port));

    assert.deepEqual(run.outcome, { kind: "blocks" });
    assert.equal(port.pieces.join(""), JSON.stringify(ints(25_000)));
    assert.equal(port.works.length, 3);
    assert.equal(port.turns, 2);
  });

  test("a run whose latch lost does not walk: no work call, no turn, no callback of the kind", async () => {
    const port = new FakePort();
    port.latchAnswer = { kind: "alreadyStopped", cause: "DEADLINE" };
    const run = await adapterRun(listBody(ints(5)), "{}", undefined, undefined, sliced(port));

    assert.deepEqual(port.works, []);
    assert.equal(port.turns, 0);
    assert.equal(errorParts(run.outcome).code.kind, "builtIn");
    assert.deepEqual(run.observation.ends, [{ kind: "timedOut" }]);
  });

  test("a stop that came first ends the run with its cause: operator and lost claim", async () => {
    for (const [cause, end] of [["OPERATOR", { kind: "cancelled" }], ["CLAIM_LOST", { kind: "claimLost" }]] as const) {
      const port = new FakePort();

      port.latchAnswer = { kind: "alreadyStopped", cause };
      const run = await adapterRun(listBody(ints(5)), "{}", undefined, undefined, sliced(port));

      assert.deepEqual(run.observation.ends, [end]);
    }
  });

  test("an err result latches and encodes its data in one bracket", async () => {
    const port = new FakePort();

    const body = implementationParts(implementationOf(failing, (_input, { err: fail }) => fail({ code: "NOPE", data: { a: 1 } }), []));
    const run = await adapterRun(body, "{}", undefined, undefined, sliced(port));

    assert.equal(run.outcome.kind, "error");
    assert.deepEqual(run.marks.spans, ["endPathEnter", "endPathLeave"]);
  });
});

describe("the stop rule", () => {
  test("a stop at the second slice ends the walk: no more slices, an end of its cause", async () => {
    const port = new FakePort();

    port.stopAtWork = 2;
    const run = await adapterRun(listBody(ints(45_000)), "{}", undefined, undefined, sliced(port));

    assert.equal(port.works.length, 2);
    assert.deepEqual(run.observation.ends, [{ kind: "cancelled" }]);
    assert.equal(run.outcome.kind, "error");
  });

  test("a lost claim ends the walk with the claim-lost end", async () => {
    const port = new FakePort();

    port.stopAtWork = 1;
    port.stopCause = "CLAIM_LOST";
    const run = await adapterRun(listBody(ints(45_000)), "{}", undefined, undefined, sliced(port));

    assert.deepEqual(run.observation.ends, [{ kind: "claimLost" }]);
  });

  test("a deadline after the return keeps the result: the port answers continue", async () => {
    const port = new FakePort();
    const run = await adapterRun(listBody(ints(30_000)), "{}", "DEADLINE", undefined, sliced(port));

    assert.equal(run.outcome.kind, "blocks");
  });
});

describe("a result that changes during the end path", () => {
  test("a leftover promise that pushes to the returned array gives WORKER_SERIALIZATION_ERROR", async () => {
    const port = new FakePort();
    const items = ints(25_000);

    port.onTurn = () => {
      items.push(1);
    };

    const run = await adapterRun(listBody(items), "{}", undefined, undefined, sliced(port));
    const parts = errorParts(run.outcome);

    assert.deepEqual(parts.code, { kind: "builtIn", code: "WORKER_SERIALIZATION_ERROR" });
    assert(parts.message.kind === "text" && parts.message.text.includes("changed while horsies encoded it"));
  });
});

describe("the bound of the result", () => {
  test("a result that the core keeps out ends the walk early, and this package builds no error", async () => {
    const port = new FakePort();

    port.bound = 100;
    const body = implementationParts(implementationOf(textTask, (_input, { ok: value }) => value("x".repeat(3 * END_SLICE_BYTES)), []));
    const run = await adapterRun(body, "{}", undefined, undefined, sliced(port));

    // The core ends the run with its own error: the outcome names the over-bound ending, and the run settles with its
    // blocks.
    assert.deepEqual(run.outcome, { kind: "overBound" });
    assert.deepEqual(run.observation.ends, [{ kind: "failed", code: "WORKER_SERIALIZATION_ERROR" }]);
    assert(port.overBound);
    // The first slice ended at its refused piece: the core took only the opening quote (the piece before the first chunk
    // of the string), the later slices of the string were not written, and no work call went after it.
    assert.deepEqual(port.pieces, ['"']);
    assert.deepEqual(port.works, []);
  });

  test("a result inside the bound is kept", async () => {
    const port = new FakePort();

    port.bound = 502;
    const body = implementationParts(implementationOf(textTask, (_input, { ok: value }) => value("x".repeat(500)), []));
    const run = await adapterRun(body, "{}", undefined, undefined, sliced(port));

    assert.deepEqual(run.outcome, { kind: "blocks" });
    assert.equal(port.pieces.join(""), `"${"x".repeat(500)}"`);
    assert(!port.overBound);
  });
});

describe("the pieces that go to the core", () => {
  /**
   * The text `"x` and then 150 million emoji: 300 MiB of characters. Each emoji is a surrogate pair at an odd
   * offset, so the edge of a chunk of END_SLICE_BYTES characters falls between the two halves of a pair, and so does
   * the edge of a piece that the byte bound shrinks.
   */
  test("a 300 MiB string goes to the core in pieces of at most END_SLICE_BYTES bytes with no pair cut", async () => {
    const emoji = 157_286_400;
    const value = `x${"\u{1F600}".repeat(emoji)}`;
    const port = new FakePort();

    port.keepPieces = false;
    // A defect that wrote without end would grow without end: the port stops it far past the text.
    port.bound = 4 * emoji + 3 * END_SLICE_BYTES;

    const end = await walkInSlices({ marks: new RecordingMarks(), port, kind: kindOf(h.string()), value });

    assert.equal(end.kind, "written");
    assert.equal(port.pieceBytes, 2 + 1 + 4 * emoji);
    assert(port.largestPieceBytes <= END_SLICE_BYTES, `largest piece ${String(port.largestPieceBytes)} bytes`);
    assert.equal(port.illFormedPieces, 0, "a piece cut a surrogate pair");
    assert(port.pieceCount >= 300, `pieces ${String(port.pieceCount)}`);
  });
});

describe("a unit with a long read-back", () => {
  test("a root checked unit of more than one slice adds work in each pass and yields between passes", async () => {
    const port = new FakePort();
    const big = "z".repeat(3 * END_SLICE_BYTES);
    const kind = checkedKind(kindOf(h.string()), () => ok(true));
    const marks = new RecordingMarks();
    const end = await walkInSlices({ marks, port, kind, value: big });

    assert.equal(end.kind, "written");
    assert(port.works.length >= 6, `work calls ${String(port.works.length)}`);
    assert(port.works.every((work) => work > 0));
    assert(port.works.reduce((sum, work) => sum + work, 0) >= 6 * big.length, "each pass of the unit adds its work");
    assert.deepEqual(marks.spans.filter((span) => span === "endPathEnter").length, port.works.length);
  });
});

describe("the brackets and the turns", () => {
  /** Marks that count the open brackets, and fail a turn that finds one open. */
  function countingMarks(): { readonly marks: LoopMarks; readonly open: () => number } {
    let open = 0;
    const base = new RecordingMarks();

    return {
      open: () => open,
      marks: {
        hold: (taskId) => base.hold(taskId),
        restore: (holder) => {
          base.restore(holder);
        },
        endPath: <T>(work: () => T): T => {
          open += 1;

          try {
            return base.endPath(work);
          } finally {
            open -= 1;
          }
        },
      },
    };
  }

  test("no bracket is open at any of 1,000 turns", async () => {
    const port = new FakePort();
    const { marks, open } = countingMarks();
    const openAtTurn: number[] = [];

    port.onTurn = () => {
      openAtTurn.push(open());
    };

    const kind = kindOf(h.array(h.bigint()));
    const value = Array.from({ length: 200 * 1000 + 1 }, (_, index) => BigInt(index));
    const end = await walkInSlices({ marks, port, kind, value });

    assert.equal(end.kind, "written");
    assert(openAtTurn.length >= 1000, `turns ${String(openAtTurn.length)}`);
    assert(openAtTurn.every((count) => count === 0));
  });

  test("a timer runs between every two slices: the real turn gives the loop a macrotask", async () => {
    const port = new FakePort();
    let ticks = 0;

    const timer = setInterval(() => {
      ticks += 1;
    }, 1);

    port.turn = loopTurn;

    const end = await walkInSlices({
      marks: new RecordingMarks(),
      port,
      kind: kindOf(h.array(h.int())),
      value: ints(3_000_000),
    });

    clearInterval(timer);
    assert.equal(end.kind, "written");
    assert(ticks > 0);
  });

  test("a user callback of the kind that throws closes the bracket and rejects the walk", async () => {
    const port = new FakePort();

    const kind = conversionKind(STRING_KIND, (stored) => ok(stored), () => {
      throw new Error("planned");
    });

    const { marks, open } = countingMarks();

    await assert.rejects(walkInSlices({ marks, port, kind, value: "a" }), /planned/u);
    assert.equal(open(), 0);
  });
});

describe("a failure after the first slice", () => {
  const throwingAt = (length: number, index: number): number[] => {
    const items = ints(length);

    Object.defineProperty(items, index, {
      get: () => {
        throw new Error("planned getter");
      },
    });

    return items;
  };

  test("a getter that throws at the second slice ends the run with its error and leaves no bracket open", async () => {
    const port = new FakePort();
    const run = await adapterRun(listBody(throwingAt(25_000, 15_000)), "{}", undefined, undefined, sliced(port));
    const parts = errorParts(run.outcome);

    assert.deepEqual(parts.code, { kind: "builtIn", code: "UNHANDLED_EXCEPTION" });
    assert.equal(port.works.length, 1);
    assert.equal(port.turns, 1);
    assert.deepEqual(run.marks.spans.filter((span) => span === "endPathEnter").length, run.marks.spans.filter((span) => span === "endPathLeave").length);
    assert.deepEqual(run.observation.ends, [{ kind: "failed", code: "UNHANDLED_EXCEPTION" }]);
  });

  test("a checked callback that throws at the second slice ends the run with its error", async () => {
    const port = new FakePort();
    let calls = 0;

    const task = defineTask({
      name: "checked_list",
      input: {},
      output: z.array(
        z.number().int().refine(() => {
          calls += 1;

          if (calls === 3_000) {
            throw new Error("planned check");
          }

          return true;
        }),
      ),
    });

    const body = implementationParts(implementationOf(task, (_input, { ok: value }) => value(ints(1_000)), []));
    const run = await adapterRun(body, "{}", undefined, undefined, sliced(port));

    assert.deepEqual(errorParts(run.outcome).code, { kind: "builtIn", code: "UNHANDLED_EXCEPTION" });
    assert(port.works.length >= 1, `work calls ${String(port.works.length)}`);
    assert.equal(run.marks.spans.filter((span) => span === "endPathEnter").length, run.marks.spans.filter((span) => span === "endPathLeave").length);
    assert.deepEqual(run.observation.ends, [{ kind: "failed", code: "UNHANDLED_EXCEPTION" }]);
  });

  test("a refusal in a slice that the core stopped is the stop, not the refusal", async () => {
    const port = new FakePort();

    port.stopAtWork = 2;
    const value: unknown[] = ints(15_000);

    value[12_000] = 1.5;
    const end = await walkInSlices({ marks: new RecordingMarks(), port, kind: kindOf(h.array(h.int())), value });

    assert.deepEqual(end, { kind: "stopped", cause: "OPERATOR" });
    assert.equal(port.works.length, 2);
  });

  test("a refusal that no stop met stays the refusal", async () => {
    const port = new FakePort();
    const value: unknown[] = ints(15_000);

    value[12_000] = 1.5;
    const end = await walkInSlices({ marks: new RecordingMarks(), port, kind: kindOf(h.array(h.int())), value });

    assert.equal(end.kind, "refused");
  });
});

describe("the port on the addon", () => {
  test("it maps the latch answers and counts one work call per slice", () => {
    const native = new FakeChildNative();
    const port = addonEndPathPort(native, 7n, () => Promise.resolve());

    assert.deepEqual(port.latch(), { kind: "latched" });
    native.latch = { kind: "alreadyStopped", cause: "OPERATOR" };
    assert.deepEqual(port.latch(), { kind: "alreadyStopped", cause: "OPERATOR" });
    native.latch = { kind: "unknownRun" };
    assert.throws(() => port.latch(), /does not know a run/u);
    assert.deepEqual(port.work(5), { kind: "continue" });
    native.step = { kind: "stopped", cause: "CLAIM_LOST" };
    assert.deepEqual(port.work(6), { kind: "stopped", cause: "CLAIM_LOST" });
    assert.deepEqual(native.works, [5, 6]);
  });

  test("it maps the answers of the append of a piece, and an answer of a latched run that is not a piece is a defect", () => {
    const native = new FakeChildNative();
    const port = addonEndPathPort(native, 7n, () => Promise.resolve());

    assert.deepEqual(port.append("[1,"), { kind: "appended" });
    assert.deepEqual(native.appended, [[7n, "[1,"]]);
    native.append = "overBound";
    assert.deepEqual(port.append("2]"), { kind: "overBound" });
    native.append = "notLatched";
    assert.throws(() => port.append("3"), /notLatched/u);
    native.append = "unknownRun";
    assert.throws(() => port.append("4"), /unknownRun/u);
  });

  test("the fake native keeps the bytes of a piece and checks the UTF-8 of the whole text at the settle", () => {
    const native = new FakeChildNative();
    const euro = new TextEncoder().encode("\u20ac");

    // A 3-byte character cut after its first byte, and after its second.
    native.appendResultBytes(7n, euro.slice(0, 1));
    native.appendResultBytes(7n, euro.slice(1, 2));
    native.appendResultBytes(7n, euro.slice(2));
    native.settleBodyBlocks(7n);
    assert.deepEqual(native.values, [[7n, "\u20ac"]]);

    native.appendResultBytes(8n, euro.slice(0, 2));
    assert.throws(() => native.settleBodyBlocks(8n), /encoded data was not valid/u);
  });
});
