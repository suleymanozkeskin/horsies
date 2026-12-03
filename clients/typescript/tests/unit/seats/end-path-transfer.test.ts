// The end path of a run in a seat isolate: the latch through the main thread, the pieces of the result text by
// transfer, the pieces in transit, the work posts and the stop check.
//
// Two harnesses. `Stub` is the main thread of one `SeatEndPath` (level of the walk). `Pair` joins a real seat isolate
// (`serveSeat` on a fake port) and a real seat pool (`startSeatPool` on fake core calls) in one thread: each post of the
// isolate goes to the pool through `structuredClone` with its transfer list, as a worker port does. The gap test runs
// real worker threads (`pool-thread` fixtures).

import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { fileURLToPath } from "node:url";
import { getHeapStatistics, serialize } from "node:v8";

import { type EndPathHost, type EndPathTransferPort, walkTransferred } from "../../../horsies/src/child/end-path.ts";
import { END_SLICE_BYTES } from "../../../horsies/src/codec/end-path-bounds.ts";
import { implementationOf, implementationParts } from "../../../horsies/src/contract/implementation.ts";
import { defineTask } from "../../../horsies/src/contract/public.ts";
import { seatResourceLimits, workerIsolates } from "../../../horsies/src/seats/node-isolates.ts";
import { END_WORK_POST_GAP_MS, SeatEndPath } from "../../../horsies/src/seats/end-path-transfer.ts";
import { serveSeat } from "../../../horsies/src/seats/isolate.ts";
import { type IsolateEvents, type SeatPool, type SeatRunPost, startSeatPool } from "../../../horsies/src/seats/pool.ts";
import {
  END_PIECES_IN_FLIGHT,
  END_PROGRESS_INTERVAL_MS,
  type SeatLatchAnswer,
  type SeatOutcome,
  type SeatToMain,
} from "../../../horsies/src/seats/protocol.ts";
import { ClientDefect, type CoreDefect } from "../../../horsies/src/thrown-errors.ts";
import { checkedKind } from "../../../horsies/src/wire/kinds.ts";
import { h } from "../../../horsies/src/wire/builders.ts";
import { ok } from "../../../horsies/src/wire/result.ts";
import { kindOf } from "../../../horsies/src/wire/wire-type.ts";
import { TASK_ID } from "../app/support.ts";
import { adapterRun, errorParts } from "../child/support.ts";
import {
  contextOf,
  FakeEndPathCalls,
  type FakeIsolatePort,
  fakeChannel,
  FakeSeatEvents,
  checkedPage,
  fetchPage,
  seatApp,
  reportPage,
  settled,
  TEST_SEAT_BOUNDS,
  testPoolSize,
  UNREAD_MEMORY,
} from "./support.ts";

const MIB = 1024 * 1024;

const decoder = new TextDecoder("utf-8", { ignoreBOM: true });

/** Wait until `done` holds, at most `boundMs`. */
async function until(done: () => boolean, boundMs: number, what: string): Promise<void> {
  const deadline = Date.now() + boundMs;

  while (!done()) {
    if (Date.now() > deadline) {
      assert.fail(`${what} did not happen within ${String(boundMs)} ms`);
    }

    await new Promise<void>((resolve) => {
      setTimeout(resolve, 5);
    });
  }
}

// ---- Level of the walk: the main thread of one `SeatEndPath` --------------------------------------------------------

const listTask = defineTask({ name: "list_task", input: {}, output: h.array(h.int()) });
const textTask = defineTask({ name: "text_task", input: {}, output: h.string() });

const ints = (count: number): number[] => Array.from({ length: count }, (_, index) => index);

function listBody(items: number[]) {
  return implementationParts(implementationOf(listTask, (_input, { ok: value }) => value(items), []));
}

function textBody(text: string) {
  return implementationParts(implementationOf(textTask, (_input, { ok: value }) => value(text), []));
}

/** The main thread of one run's end path: it records the posts and answers as a test sets. */
class Stub {
  readonly posts: SeatToMain[] = [];
  readonly pieces: string[] = [];
  readonly workUnits: number[] = [];
  readonly workTimes: number[] = [];
  readonly path: SeatEndPath;
  latchAnswer: SeatLatchAnswer = { kind: "latched" };
  /** The latch answer waits for `answerLatch`. */
  holdLatch = false;
  /** Each piece is acknowledged at once; else the test calls `ack`. */
  autoAck = true;
  inFlight = 0;
  mostInFlight = 0;
  now = 0;
  /** What each turn adds to the clock. */
  turnMs = 0;
  turns = 0;
  stop: "OPERATOR" | "CLAIM_LOST" | undefined = undefined;
  /** Runs at each turn. */
  onTurn: () => void = () => undefined;

  constructor() {
    this.path = new SeatEndPath(1n, {
      post: (message, transfer) => {
        this.#took(message, transfer);
      },
      clock: () => this.now,
      turn: async () => {
        this.turns += 1;
        this.now += this.turnMs;
        this.onTurn();
        await Promise.resolve();
      },
      stopCause: () => this.stop,
    });
  }

  host(): EndPathHost {
    return { kind: "transferred", port: this.path };
  }

  answerLatch(): void {
    this.path.latchAnswer(this.latchAnswer);
  }

  ack(answer: "appended" | "overBound" = "appended"): void {
    this.inFlight -= 1;
    this.path.pieceAck(answer);
  }

  #took(message: SeatToMain, transfer: readonly ArrayBuffer[]): void {
    this.posts.push(message);

    switch (message.kind) {
      case "latch":
        if (!this.holdLatch) {
          queueMicrotask(() => {
            this.answerLatch();
          });
        }

        return;
      case "piece":
        assert.deepEqual(transfer, [message.bytes], "a piece moves its own buffer");
        this.pieces.push(decoder.decode(message.bytes));
        this.inFlight += 1;
        this.mostInFlight = Math.max(this.mostInFlight, this.inFlight);

        if (this.autoAck) {
          queueMicrotask(() => {
            this.ack();
          });
        }

        return;
      case "work":
        this.workUnits.push(message.units);
        this.workTimes.push(this.now);

        return;
      case "bootFailed":
      case "defect":
      case "flushed":
      case "log":
      case "op":
      case "ready":
      case "result":
      case "spanNotMade":
        return;
    }
  }
}

describe("the isolate's side of the end path", () => {
  test("the isolate asks for the latch and posts nothing else until the answer comes", async () => {
    const stub = new Stub();

    stub.holdLatch = true;

    const run = adapterRun(listBody(ints(25_000)), "{}", undefined, undefined, stub.host());

    await settled();
    assert.deepEqual(stub.posts.map((post) => post.kind), ["latch"]);
    stub.answerLatch();

    const done = await run;

    assert.deepEqual(done.outcome, { kind: "blocks" });
    assert.equal(stub.pieces.join(""), JSON.stringify(ints(25_000)));
    assert.equal(stub.posts[0]?.kind, "latch");
  });

  test("a latch that a stop won: no encode, no piece, no work; the run ends with the stop's cause", async () => {
    const stub = new Stub();

    stub.latchAnswer = { kind: "alreadyStopped", cause: "OPERATOR" };

    let reads = 0;

    const body = implementationParts(
      implementationOf(listTask, (_input, { ok: value }) => {
        const items = ints(25_000);

        Object.defineProperty(items, 0, { get: () => ((reads += 1), 0) });

        return value(items);
      }, []),
    );

    const run = await adapterRun(body, "{}", undefined, undefined, stub.host());

    assert.deepEqual(stub.posts.map((post) => post.kind), ["latch"]);
    assert.equal(reads, 0, "the value was read after a lost latch");
    assert.equal(errorParts(run.outcome).code.kind, "builtIn");
    assert.deepEqual(run.observation.ends, [{ kind: "cancelled" }]);
  });

  test("at most END_PIECES_IN_FLIGHT pieces are in transit; the next goes after an acknowledgement", async () => {
    const stub = new Stub();

    stub.autoAck = false;

    const run = adapterRun(textBody("x".repeat(5 * END_SLICE_BYTES)), "{}", undefined, undefined, stub.host());

    await settled();
    assert.equal(stub.pieces.length, END_PIECES_IN_FLIGHT);
    await settled();
    assert.equal(stub.pieces.length, END_PIECES_IN_FLIGHT, "a piece went with none acknowledged");
    stub.ack();
    await settled();
    assert.equal(stub.pieces.length, END_PIECES_IN_FLIGHT + 1);

    let finished = false;

    void run.then(() => {
      finished = true;
    });

    for (let step = 0; step < 20 && !finished; step += 1) {
      if (stub.inFlight > 0) {
        stub.ack();
      }

      await settled();
    }

    const done = await run;

    assert.deepEqual(done.outcome, { kind: "blocks" });
    assert.equal(stub.mostInFlight, END_PIECES_IN_FLIGHT);
    assert.equal(stub.pieces.join("").length, 5 * END_SLICE_BYTES + 2);
  });

  test("the result follows the last acknowledgement: a run with a piece in transit does not end", async () => {
    const stub = new Stub();

    stub.autoAck = false;

    let ended = false;
    const run = adapterRun(listBody(ints(5)), "{}", undefined, undefined, stub.host());

    void run.then(() => {
      ended = true;
    });
    await settled();
    assert.equal(stub.pieces.length, 1);
    assert.equal(ended, false);
    stub.ack();
    await run;
    assert.equal(ended, true);
  });

  test("a piece that the core kept out ends the walk: nothing more goes, and the run settles with its blocks", async () => {
    const stub = new Stub();

    stub.autoAck = false;

    const run = adapterRun(textBody("x".repeat(6 * END_SLICE_BYTES)), "{}", undefined, undefined, stub.host());

    await settled();
    stub.ack("overBound");
    await settled();

    const sent = stub.pieces.length;

    stub.ack();
    await settled();
    // The adapter ends the run `overBound`; the seat gives it to the main thread as `blocks`, which the core settles.
    assert.deepEqual((await run).outcome, { kind: "overBound" });
    assert.ok(sent <= END_PIECES_IN_FLIGHT + 1, `pieces after the over-bound answer: ${String(sent)}`);
    assert.ok(stub.pieces.length < 6, "the walk went on after the core kept a piece out");
  });

  test("a stop that the run's signal shows ends the walk at the next slice, and the run ends with the stop's cause", async () => {
    const stub = new Stub();

    stub.onTurn = () => {
      stub.stop = "OPERATOR";
    };

    const run = await adapterRun(listBody(ints(45_000)), "{}", undefined, undefined, stub.host());

    assert.equal(stub.turns, 1);
    assert.deepEqual(run.observation.ends, [{ kind: "cancelled" }]);
    assert.equal(errorParts(run.outcome).code.kind, "builtIn");
  });

  test("a stop that the main thread reports with workAck ends the walk too", async () => {
    const stub = new Stub();

    stub.onTurn = () => {
      stub.path.workAck({ kind: "stopped", cause: "CLAIM_LOST" });
    };

    const run = await adapterRun(listBody(ints(45_000)), "{}", undefined, undefined, stub.host());

    assert.deepEqual(run.observation.ends, [{ kind: "claimLost" }]);
  });

  test("work posts: at most twice per END_PROGRESS_INTERVAL, each with the work since the last post", async () => {
    const stub = new Stub();

    stub.turnMs = 300;

    const run = await adapterRun(listBody(ints(45_000)), "{}", undefined, undefined, stub.host());

    assert.deepEqual(run.outcome, { kind: "blocks" });
    assert.equal(stub.turns, 4);
    assert.deepEqual(stub.workTimes, [0, 600, 1200]);
    assert.ok(stub.workUnits.every((units) => units > 0));
    assert.equal(END_WORK_POST_GAP_MS * 2, END_PROGRESS_INTERVAL_MS);

    for (const [index, time] of stub.workTimes.entries()) {
      const inWindow = stub.workTimes.filter((other) => other >= time && other < time + END_PROGRESS_INTERVAL_MS).length;

      assert.ok(inWindow <= 2, `posts in the interval from ${String(time)}: ${String(inWindow)} (post ${String(index)})`);
    }
  });

  test("a long unit keeps the work growing: each pass of a checked root unit adds work that a later post carries", async () => {
    const stub = new Stub();

    stub.turnMs = 400;

    const big = "z".repeat(3 * END_SLICE_BYTES);
    const kind = checkedKind(kindOf(h.string()), () => ok(true));
    const end = await walkTransferred({ port: stub.path, kind, value: big });

    assert.equal(end.kind, "written");
    assert.ok(stub.workUnits.length >= 3, `work posts ${String(stub.workUnits.length)}`);
    assert.ok(stub.workUnits.every((units) => units > 0));
    assert.ok(stub.workUnits.reduce((sum, units) => sum + units, 0) >= 2 * big.length, "each pass of the unit adds its work");

    for (const time of stub.workTimes) {
      const inWindow = stub.workTimes.filter((other) => other >= time && other < time + END_PROGRESS_INTERVAL_MS).length;

      assert.ok(inWindow <= 2, `posts in the interval from ${String(time)}: ${String(inWindow)}`);
    }
  });
});

// ---- Level of the pair: a real isolate and a real pool in one thread ------------------------------------------------

const RUN_KEY = 7n;

/** The size of a post without its buffer: a string of the result text in a post would show here. */
function postSize(message: SeatToMain): number {
  // SAFETY: only a `piece` has `bytes`; the cast reads that member off the union to leave it out.
  const { bytes: _moved, ...rest } = message as SeatToMain & { readonly bytes?: ArrayBuffer };

  return serialize(rest).byteLength;
}

/** A seat isolate and the seat pool of the main thread, joined by `structuredClone` with the transfer list. */
class Pair {
  readonly endPath = new FakeEndPathCalls();
  readonly settles: [bigint, string, SeatOutcome][] = [];
  readonly defects: CoreDefect[] = [];
  readonly sent: { readonly message: SeatToMain; readonly transfer: readonly ArrayBuffer[]; readonly detached: boolean }[] = [];
  readonly port: FakeIsolatePort;
  #events: IsolateEvents | undefined;
  pool: SeatPool | undefined;

  constructor(taskText: () => string) {
    const app = seatApp();

    app.implement(fetchPage, (_input, { ok: value }) => value(taskText()));
    app.implement(reportPage, (_input, { ok: value }) => value(this.report()));
    app.implement(checkedPage, (_input, { ok: value }) => value({ a: "x".repeat(END_SLICE_BYTES + 100), b: "b" }));

    const { channel, port } = fakeChannel(0, 1, "manual");

    this.port = port;
    port.tap = (message, transfer) => {
      const events = this.#events ?? assert.fail("the pool started no isolate");
      const before = transfer.map((buffer) => buffer.byteLength);
      const moved = structuredClone(message, { transfer: [...transfer] });

      this.sent.push({ message, transfer, detached: transfer.every((buffer, index) => buffer.byteLength === 0 && (before[index] ?? 0) > 0) });
      events.message(moved);
    };

    const started = startSeatPool(testPoolSize(1), {
      endPath: this.endPath,
      start: (_marker, events) => {
        this.#events = events;

        return { kind: "started", isolate: { post: (message) => port.deliver(message) } };
      },
      memory: UNREAD_MEMORY,
      bounds: () => TEST_SEAT_BOUNDS,
      clock: () => 0,
      now: () => Temporal.Now.instant(),
      timer: () => () => undefined,
      settle: (runKey, taskName, outcome) => {
        this.settles.push([runKey, taskName, outcome]);
      },
      isolateEnded: () => undefined,
      serve: () => Promise.reject(new Error("no operation in this test")),
      endChild: () => undefined,
      writeLine: () => undefined,
      spanNotMade: () => undefined,
      reportDefect: (defect) => this.defects.push(defect),
    });

    this.pool = started.pool;
    void serveSeat(contextOf(app), channel, new FakeSeatEvents().deps());
    this.booted = started.booted;
  }

  readonly booted: Promise<void>;

  /** What the body of `reportPage` returns; a test sets it. */
  report: () => { readonly a: string; readonly b: string } = () => ({ a: "a", b: "b" });

  run(runKey: bigint = RUN_KEY, taskName: string = "fetch_page"): void {
    const post: SeatRunPost = {
      kind: "runBody",
      runKey,
      taskName,
      inputJson: '{"url":"u"}',
      taskId: TASK_ID,
      attempt: 1,
      maxRetries: 0,
      facts: { kind: "notRecorded" },
    };

    (this.pool ?? assert.fail("no pool")).run(post);
  }

  async finished(boundMs: number): Promise<SeatOutcome> {
    return await this.finishedRun(RUN_KEY, boundMs);
  }

  /** The outcome of the settle of `runKey`; a held turn of the main thread is released while the run waits. */
  async finishedRun(runKey: bigint, boundMs: number): Promise<SeatOutcome> {
    const settledOf = () => this.settles.find(([key]) => key === runKey);

    await until(
      () => {
        this.endPath.releaseTurn();

        return settledOf() !== undefined || this.defects.length > 0;
      },
      boundMs,
      "the settle of the run",
    );
    assert.deepEqual(this.defects.map((defect) => defect.message), []);

    return (settledOf() ?? assert.fail("the run did not settle"))[2];
  }
}

describe("a seat isolate and the seat pool, one thread", () => {
  test("a 64 MiB result goes to the core in pieces of at most END_SLICE_BYTES bytes, and the run settles with its blocks", async () => {
    const text = "x".repeat(64 * MIB);
    const pair = new Pair(() => text);

    await pair.booted;
    pair.endPath.onAppend = (piece) => {
      assert.ok(Buffer.byteLength(piece, "utf8") <= END_SLICE_BYTES);
    };

    pair.run();

    assert.deepEqual(await pair.finished(120_000), { kind: "blocks" });

    const appended = pair.endPath.appended;

    assert.ok(appended.length >= 64, `pieces ${String(appended.length)}`);
    assert.equal(appended.reduce((sum, [, piece]) => sum + piece.length, 0), 64 * MIB + 2);
    // The sink closes the piece of the opening quote before the first chunk of the string.
    assert.equal(`${appended[0]?.[1] ?? ""}${appended[1]?.[1] ?? ""}`.startsWith('"x'), true);
    assert.equal(appended.at(-1)?.[1].endsWith('"'), true);
    assert.deepEqual(pair.endPath.latches, [RUN_KEY]);
  });

  test("the result text crosses as moved buffers: no post holds a string of the text, and each piece empties its sender's buffer", async () => {
    const pair = new Pair(() => "y".repeat(3 * MIB));

    await pair.booted;
    pair.run();
    await pair.finished(30_000);

    const pieces = pair.sent.filter((entry) => entry.message.kind === "piece");

    assert.ok(pieces.length >= 3);
    assert.ok(pieces.every((entry) => entry.detached), "a piece was copied, not moved");
    assert.ok(pieces.every((entry) => entry.message.kind === "piece" && entry.transfer[0] === entry.message.bytes));
    assert.ok(pair.sent.every((entry) => postSize(entry.message) < 1024), "a post holds a long string");
  });

  test("the latch is asked at the core's gate: a deadline after the return keeps the result", async () => {
    const text = "d".repeat(4 * MIB);
    const pair = new Pair(() => text);

    await pair.booted;

    let cancelled = false;

    pair.endPath.onAppend = () => {
      if (!cancelled) {
        cancelled = true;
        pair.pool?.cancel(RUN_KEY, "DEADLINE");
      }
    };

    pair.run();

    assert.deepEqual(await pair.finished(30_000), { kind: "blocks" });
    assert.equal(cancelled, true);
    assert.equal(pair.endPath.textOf(RUN_KEY).length, 4 * MIB + 2);
  });

  test("the latch lost: the isolate does not encode, and the run settles with the cancelled task error", async () => {
    let reads = 0;

    const pair = new Pair(() => {
      reads += 1;

      return "l".repeat(2 * MIB);
    });

    await pair.booted;
    pair.endPath.latchAnswer = { kind: "alreadyStopped", cause: "OPERATOR" };
    pair.run();

    const outcome = await pair.finished(30_000);

    assert.equal(outcome.kind, "error");
    assert.equal(outcome.kind === "error" ? outcome.parts.code.code : "", "TASK_CANCELLED");
    assert.equal(reads, 1, "the body ran once");
    assert.deepEqual(pair.port.postsOf("piece"), []);
    assert.deepEqual(pair.port.postsOf("work"), []);
    assert.deepEqual(pair.endPath.appended, []);
  });

  test("a cancel during the end path stops the isolate's walk: pieces stop, and the run settles with the cancelled task error", async () => {
    const pair = new Pair(() => "c".repeat(64 * MIB));

    await pair.booted;

    let cancelled = false;

    pair.endPath.onAppend = () => {
      if (!cancelled) {
        cancelled = true;
        pair.pool?.cancel(RUN_KEY, "OPERATOR");
      }
    };

    pair.run();

    const outcome = await pair.finished(60_000);

    assert.equal(outcome.kind === "error" ? outcome.parts.code.code : "", "TASK_CANCELLED");
    assert.ok(pair.endPath.appended.length < 64, `pieces after a cancel: ${String(pair.endPath.appended.length)}`);
  });

  test("at most END_PIECES_IN_FLIGHT pieces are in transit between the isolate and the pool", async () => {
    const pair = new Pair(() => "t".repeat(6 * MIB));

    await pair.booted;
    pair.endPath.holdTurns = true;
    pair.run();
    await until(() => pair.port.postsOf("piece").length >= END_PIECES_IN_FLIGHT, 30_000, "the first pieces");
    await settled();
    assert.equal(pair.port.postsOf("piece").length, END_PIECES_IN_FLIGHT);

    let mostInTransit = 0;

    for (let step = 0; step < 40 && pair.settles.length === 0; step += 1) {
      const acked = pair.sent.length === 0 ? 0 : pair.endPath.appended.length;

      mostInTransit = Math.max(mostInTransit, pair.port.postsOf("piece").length - acked);
      pair.endPath.releaseTurn();
      await settled();
    }

    assert.ok(mostInTransit <= END_PIECES_IN_FLIGHT, `most in transit ${String(mostInTransit)}`);
    assert.deepEqual(await pair.finished(30_000), { kind: "blocks" });
    assert.equal(pair.endPath.textOf(RUN_KEY).length, 6 * MIB + 2);
  });
});

describe("a user throw in the middle of the walk, at the pair level", () => {
  const SECOND_RUN = 8n;

  /** The run settles as an unhandled exception, with no defect on either side; the seat then serves a second run. */
  async function assertSettlesAsUnhandled(pair: Pair, expectedCause: RegExp): Promise<void> {
    const outcome = await pair.finished(30_000);

    assert.equal(outcome.kind, "error");
    assert.equal(outcome.kind === "error" ? outcome.parts.code.code : "", "UNHANDLED_EXCEPTION");
    assert.match(outcome.kind === "error" ? JSON.stringify(outcome.parts.message) : "", expectedCause);
    assert.deepEqual(pair.defects.map((defect) => defect.message), []);
    assert.equal(pair.endPath.latches.length, 1);

    pair.run(SECOND_RUN, "fetch_page");

    assert.deepEqual(await pair.finishedRun(SECOND_RUN, 30_000), { kind: "blocks" });
    assert.deepEqual(pair.defects.map((defect) => defect.message), []);
  }

  for (const holdTurns of [true, false]) {
    test(`a getter that throws after a first slice of pieces: the run settles UNHANDLED_EXCEPTION, no defect, the seat serves the next run (holdTurns ${String(holdTurns)})`, async () => {
      const pair = new Pair(() => "second run");

      pair.report = () => ({
        a: "x".repeat(END_SLICE_BYTES + 100),
        get b(): string {
          throw new Error("getter boom");
        },
      });
      await pair.booted;
      pair.endPath.holdTurns = holdTurns;
      pair.run(RUN_KEY, "report_page");
      await assertSettlesAsUnhandled(pair, /getter boom/u);
      assert.ok(pair.port.postsOf("piece").length >= 1, "a piece was in transit when the getter threw");
    });
  }

  for (const holdTurns of [true, false]) {
    test(`a check of the result kind that throws after a first slice of pieces: the same outcome (holdTurns ${String(holdTurns)})`, async () => {
      const pair = new Pair(() => "second run");

      await pair.booted;
      pair.endPath.holdTurns = holdTurns;
      pair.run(RUN_KEY, "checked_page");
      await assertSettlesAsUnhandled(pair, /check boom/u);
      assert.ok(pair.port.postsOf("piece").length >= 1, "a piece was in transit when the check threw");
    });
  }
});

describe("walkTransferred waits for the pieces in transit on every exit", () => {
  const kind = kindOf(h.object({ a: h.string(), b: h.string() }));

  const value = {
    a: "x".repeat(END_SLICE_BYTES + 100),
    get b(): string {
      throw new Error("planned throw");
    },
  };

  test("a throw of the user: the pieces in transit are acknowledged before the walk rejects with the user's error", async () => {
    const stub = new Stub();

    stub.autoAck = false;

    let rejected = false;

    const walking = walkTransferred({ port: stub.path, kind, value }).catch((thrown: Error) => {
      rejected = true;

      return thrown;
    });

    await until(() => stub.inFlight > 0, 5_000, "a piece in transit");
    await settled();
    assert.equal(rejected, false, "the walk rejected with a piece in transit");

    while (stub.inFlight > 0) {
      stub.ack();
      await settled();
    }

    const thrown = await walking;

    assert.ok(thrown instanceof Error && /planned throw/u.test(thrown.message), String(thrown));
  });

  test("a defect of the wait after a user throw wins, and its text names the user's error", async () => {
    const port: EndPathTransferPort = {
      latch: () => Promise.resolve({ kind: "latched" }),
      send: () => Promise.resolve({ kind: "appended" }),
      work: () => ({ kind: "continue" }),
      turn: () => Promise.resolve(),
      drain: () => Promise.reject(new ClientDefect({ subject: "probe", rule: "the wait broke" })),
    };

    const thrown = await walkTransferred({ port, kind, value }).catch((caught: Error) => caught);

    assert.ok(thrown instanceof ClientDefect, String(thrown));
    assert.match(thrown.message, /the wait broke/u);
    assert.match(thrown.message, /planned throw/u);
  });

  test("a defect of the port during the walk leaves at once, with no wait", async () => {
    let drains = 0;

    const port: EndPathTransferPort = {
      latch: () => Promise.resolve({ kind: "latched" }),
      send: () => Promise.reject(new ClientDefect({ subject: "probe", rule: "the send broke" })),
      work: () => ({ kind: "continue" }),
      turn: () => Promise.resolve(),
      drain: () => {
        drains += 1;

        return Promise.resolve({ kind: "appended" });
      },
    };

    await assert.rejects(walkTransferred({ port, kind, value }), /the send broke/u);
    assert.equal(drains, 0);
  });
});

// ---- Level of the worker threads: the order of the main thread's appends ------------------------------------------------

const ENTRY: string = fileURLToPath(new URL("fixtures/seat-entry.ts", import.meta.url));

/** The core's copy of a piece, modelled at 2 ns for each byte and at least 2 ms: the main thread is held that long, so a timer of 0 ms is due after it. */
function coreCopy(bytes: number): void {
  const until = performance.now() + Math.max(2, bytes / 500_000);

  while (performance.now() < until) {
    // The copy of the core holds the main thread: nothing else runs here.
  }
}

/** What the main thread did, in order: a call of `appendResultBytes` with its size, a callback of the test's timer, a piece in, an acknowledgement out. */
type MainEvent =
  | { readonly kind: "append"; readonly bytes: number }
  | { readonly kind: "tick" }
  | { readonly kind: "pieceIn" }
  | { readonly kind: "ackOut" };

describe("the main thread while a seat sends a 64 MiB result", () => {
  test("each append to the core is its own macrotask: a timer runs between two appends, each append is at most END_SLICE_BYTES, and at most END_PIECES_IN_FLIGHT pieces are in transit", async () => {
    const outcomes = new Map<bigint, SeatOutcome>();
    const defects: CoreDefect[] = [];
    const events: MainEvent[] = [];
    const endPath = new FakeEndPathCalls();

    // The test's timer: each append schedules one callback. It runs before the next append only if that append is in a later macrotask.
    endPath.onAppend = (text) => {
      events.push({ kind: "append", bytes: Buffer.byteLength(text, "utf8") });
      setTimeout(() => {
        events.push({ kind: "tick" });
      }, 0);
      coreCopy(text.length);
    };

    const start = workerIsolates(ENTRY, seatResourceLimits(getHeapStatistics().heap_size_limit));

    const started = startSeatPool(testPoolSize(1), {
      endPath,
      start: (marker, isolateEvents) => {
        const begun = start(marker, {
          ...isolateEvents,
          message: (message) => {
            if ("kind" in message && message.kind === "piece") {
              events.push({ kind: "pieceIn" });
            }

            isolateEvents.message(message);
          },
        });

        if (begun.kind === "notStarted") {
          return begun;
        }

        return {
          kind: "started",
          isolate: {
            post: (message) => {
              if (message.kind === "pieceAck") {
                events.push({ kind: "ackOut" });
              }

              begun.isolate.post(message);
            },
          },
        };
      },
      memory: UNREAD_MEMORY,
      bounds: () => TEST_SEAT_BOUNDS,
      clock: () => performance.now(),
      now: () => Temporal.Now.instant(),
      timer: (milliseconds, callback) => {
        const timer = setTimeout(callback, milliseconds);

        timer.unref();

        return () => {
          clearTimeout(timer);
        };
      },
      settle: (runKey, _taskName, outcome) => {
        outcomes.set(runKey, outcome);
      },
      isolateEnded: () => undefined,
      serve: () => Promise.reject(new Error("no operation in this test")),
      endChild: () => undefined,
      writeLine: () => undefined,
      spanNotMade: () => undefined,
      reportDefect: (defect) => defects.push(defect),
    });

    await started.booted;
    started.pool.run({
      kind: "runBody",
      runKey: 1n,
      taskName: "big_text",
      inputJson: "{}",
      taskId: TASK_ID,
      attempt: 1,
      maxRetries: 0,
      facts: { kind: "notRecorded" },
    });
    await until(() => outcomes.has(1n) || defects.length > 0, 120_000, "the settle of the 64 MiB run");
    await settled();
    assert.deepEqual(defects.map((defect) => defect.message), []);
    assert.deepEqual(outcomes.get(1n), { kind: "blocks" });
    assert.equal(endPath.textOf(1n).length, 64 * MIB + 2);

    const appends = events.filter((event) => event.kind === "append");

    assert.ok(appends.length >= 64, `appends: ${String(appends.length)}`);
    assert.ok(appends.every((event) => event.bytes <= END_SLICE_BYTES), "an append is over END_SLICE_BYTES");

    // Between two appends there is a callback of the test's timer: the appends are in different macrotasks.
    let ticksSinceAppend = 0;
    let sawAppend = false;

    for (const event of events) {
      if (event.kind === "tick") {
        ticksSinceAppend += 1;
      } else if (event.kind === "append") {
        assert.ok(!sawAppend || ticksSinceAppend > 0, "two appends with no timer callback between them");
        sawAppend = true;
        ticksSinceAppend = 0;
      }
    }

    // Pieces in transit, as the main thread sees them: pieces in, minus acknowledgements out.
    let inTransit = 0;
    let most = 0;

    for (const event of events) {
      if (event.kind === "pieceIn") {
        inTransit += 1;
      } else if (event.kind === "ackOut") {
        inTransit -= 1;
      }

      most = Math.max(most, inTransit);
    }

    assert.ok(most <= END_PIECES_IN_FLIGHT, `most pieces in transit: ${String(most)}`);
    assert.equal(inTransit, 0);
  });
});
