// The seat pool of a child, with seat workers that the test plays itself: a seat worker that does not start answers that
// its seat did not start, and a ready one that is lost ends the child (as a lost seat, or as a defect of the seat
// protocol) instead of answering as a body that threw; a call of an ended job never reaches the next job; the end of
// the host ends the runs and the stop polls; the seat target is read when the first worker starts.

import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { describe, test } from "node:test";
import { fileURLToPath } from "node:url";
import { Worker } from "node:worker_threads";

import type { NativeTaskInvocation } from "../../perennial/src/engine/bridge.ts";
import { Definitions, Duration, Retention, Retry, defineTask, h, implement, ok } from "../../perennial/src/index.ts";
import { declaresThreadTasks } from "../../perennial/src/engine/child_host.ts";
import {
  checkSeatSetup,
  createSeatRunner,
  type SeatProcessFacts,
  type SeatWorkerHandle,
  type SeatWorkerStarter,
} from "../../perennial/src/engine/seat_pool.ts";
import { SEAT_PROTOCOL_VERSION, type SeatTarget } from "../../perennial/src/engine/seat_marker.ts";

/** The entry of a real seat worker thread that serves the task `hold` (`tests/support/seat_worker_fixture.ts`). */
const SEAT_WORKER_FIXTURE = fileURLToPath(new URL("../support/seat_worker_fixture.ts", import.meta.url));

const TARGET: SeatTarget = { kind: "PROGRAM_SCRIPT", scriptPath: "/nonexistent/perennial/seat/program.ts" };

/** A seat worker that the test plays: it records what the pool posts, and the test emits what a worker would send. */
class PlayedWorker extends EventEmitter {
  readonly posted: Record<string, unknown>[] = [];
  terminated = false;

  postMessage(message: Record<string, unknown>): void {
    this.posted.push(message);
  }

  terminate(): Promise<number> {
    this.terminated = true;

    return Promise.resolve(0);
  }

  unref(): void {}

  asHandle(): SeatWorkerHandle {
    return this as unknown as SeatWorkerHandle;
  }

  say(message: Record<string, unknown>): void {
    this.emit("message", { protocol: SEAT_PROTOCOL_VERSION, ...message });
  }
}

/** A played seat worker whose post of a run throws, as the post of a value that cannot be copied does. */
class RefusingWorker extends PlayedWorker {
  override postMessage(message: Record<string, unknown>): void {
    if (message["kind"] === "run") {
      throw new Error("the input does not clone");
    }

    super.postMessage(message);
  }
}

interface CountedRun {
  readonly inv: NativeTaskInvocation;
  readonly stopPolls: () => number;
  readonly stopWaits: () => number;
  readonly stopWaitEnds: () => number;
  readonly wireCalls: () => number;
  /** How often the bridge was told that the body returned. */
  readonly returns: () => number;
  /** Delivers a stop request to the waiting `waitStopRequest()` promise. */
  readonly triggerStop: (cause: string, requestedAtUs: bigint) => void;
}

/** What `attempt.metadata()` does in a played run: it answers, throws, or answers with a thrown envelope. */
type MetadataBehaviour = "ANSWERS" | "ANSWERS_ATTEMPT_FACTS" | "THROWS" | "ANSWERS_THROWN_ENVELOPE";

function metadataOf(behaviour: MetadataBehaviour): () => unknown {
  switch (behaviour) {
    case "ANSWERS":
      return () => ({ kind: "value", value: {} });
    case "ANSWERS_ATTEMPT_FACTS":
      // The facts that a real seat worker reads to make the attempt of its body.
      return () => ({
        kind: "value",
        value: { taskRunId: "00000000-0000-0000-0000-000000000001", taskName: "hold", attempt: 1, operationKey: "k", fencingToken: 1n, workerId: 1 },
      });

    case "THROWS":
      return () => {
        throw new Error("the bridge metadata call failed");
      };

    case "ANSWERS_THROWN_ENVELOPE":
      return () => ({
        kind: "thrown",
        thrown: { code: "CLIENT_DEFECT", subject: "CoreAttempt.metadata", rule: "the metadata envelope is thrown" },
      });
    default:
      return behaviour satisfies never;
  }
}

/** The stored input of a task whose input is `h.none()`: a fresh array for each invocation, as the core gives one. */
function noneInput(): Uint8Array {
  return new TextEncoder().encode("null");
}

/** What the bridge answers to the return of a body. */
type EndPathOf = () => unknown;

const ENTERED: EndPathOf = () => ({ kind: "value", value: "ENTERED" });

function countedRun(
  taskName: string,
  metadata: MetadataBehaviour = "ANSWERS",
  input: Uint8Array = new Uint8Array(),
  endPath: EndPathOf = ENTERED,
): CountedRun {
  let stopPolls = 0;
  let stopWaits = 0;
  let stopWaitEnds = 0;
  let wireCalls = 0;
  let returns = 0;
  let currentStop: { readonly cause: string; readonly requestedAtUs: bigint } | null = null;
  let resolveWait: ((envelope: { readonly kind: "value"; readonly value: "STOP_REQUESTED" | "BODY_ENDED" }) => void) | undefined;

  const inv = {
    taskName,
    input,
    attempt: {
      metadata: metadataOf(metadata),
      stopRequest: () => {
        stopPolls += 1;

        return { kind: "value", value: currentStop };
      },
      waitStopRequest: () => {
        stopWaits += 1;

        if (currentStop !== null) {
          return Promise.resolve({ kind: "value", value: "STOP_REQUESTED" as const });
        }

        return new Promise((resolve) => {
          resolveWait = resolve;
        });
      },
      endStopWait: () => {
        stopWaitEnds += 1;
        resolveWait?.({ kind: "value", value: "BODY_ENDED" });
        resolveWait = undefined;

        return { kind: "value", value: undefined };
      },
      runWire: () => {
        wireCalls += 1;

        return Promise.resolve({ kind: "value", value: {} });
      },
      enterEndPath: () => {
        returns += 1;

        return endPath();
      },
    },
  } as unknown as NativeTaskInvocation;

  return {
    inv,
    stopPolls: () => stopPolls,
    stopWaits: () => stopWaits,
    stopWaitEnds: () => stopWaitEnds,
    wireCalls: () => wireCalls,
    returns: () => returns,
    triggerStop: (cause: string, requestedAtUs: bigint) => {
      currentStop = { cause, requestedAtUs };
      resolveWait?.({ kind: "value", value: "STOP_REQUESTED" });
      resolveWait = undefined;
    },
  };
}

function playedPool(): { readonly workers: PlayedWorker[]; readonly start: SeatWorkerStarter } {
  const workers: PlayedWorker[] = [];

  return {
    workers,
    start: () => {
      const worker = new PlayedWorker();

      workers.push(worker);

      return worker.asHandle();
    },
  };
}

const tick = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

describe("the seat runner", () => {
  test("reads no target before the first run", () => {
    let reads = 0;
    const played = playedPool();

    const runner = createSeatRunner(
      () => {
        reads += 1;

        return TARGET;
      },
      { startWorker: played.start },
    );

    runner.close();
    assert.equal(reads, 0);
    assert.equal(played.workers.length, 0);
  });

  // Before, each of these ended the child, so a run alone in a fresh child was blamed as a crash, and no body had run.
  test("answers that the seat did not start, and ends no child, when the target cannot be named", async () => {
    const ended: string[] = [];
    const played = playedPool();

    const runner = createSeatRunner(
      () => {
        throw new Error("the child has no script argument");
      },
      { endChild: (message) => ended.push(message), endChildAtDefect: (message) => ended.push(message), startWorker: played.start },
    );

    const answer = await runner.run(countedRun("work").inv);

    assert.deepEqual(ended, []);
    assert.equal(answer.kind, "SEAT_NOT_STARTED");
    assert.match(answer.message ?? "", /did not start: Error: the child has no script argument/u);
  });

  test("answers that the seat did not start, and ends no child, when a seat worker thread cannot start", async () => {
    const ended: string[] = [];

    const runner = createSeatRunner(() => TARGET, {
      endChild: (message) => ended.push(message),
      endChildAtDefect: (message) => ended.push(message),
      startWorker: () => {
        throw new Error("the thread limit of the process is reached");
      },
    });

    const answer = await runner.run(countedRun("work").inv);

    assert.equal(answer.kind, "SEAT_NOT_STARTED");
    assert.equal(answer.message, "the seat worker did not start: Error: the thread limit of the process is reached");
    assert.deepEqual(ended, []);
  });

  test("ends the child before it answers when a worker ends while it holds a run", async () => {
    const order: string[] = [];
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { endChild: (message) => order.push(`end: ${message}`), startWorker: played.start });
    const answering = runner.run(countedRun("work").inv).then((answer) => order.push(`answer: ${answer.kind}`));
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.emit("exit", 9);
    await answering;

    assert.deepEqual(order, ["end: the seat worker ended with exit code 9", "answer: CHILD_PROCESS_ENDED"]);
    assert.equal(worker.terminated, true);
  });

  test("answers that the seat did not start, and ends no child, when a worker fails before it is ready", async () => {
    const ended: string[] = [];
    const played = playedPool();

    const runner = createSeatRunner(() => TARGET, {
      endChild: (message) => ended.push(message),
      endChildAtDefect: (message) => ended.push(message),
      startWorker: played.start,
    });

    const answering = runner.run(countedRun("work").inv);

    played.workers[0]?.emit("error", new Error("the program threw"));

    const answer = await answering;

    assert.equal(answer.kind, "SEAT_NOT_STARTED");
    assert.equal(answer.message, "the seat worker failed: Error: the program threw");
    assert.deepEqual(ended, []);
  });

  test("ends the child as a seat defect, and not as a lost seat, when a ready worker sends an unreadable message", async () => {
    const order: string[] = [];
    const played = playedPool();

    const runner = createSeatRunner(() => TARGET, {
      endChild: (message) => order.push(`lost: ${message}`),
      endChildAtDefect: (message) => order.push(`defect: ${message}`),
      startWorker: played.start,
    });

    const answering = runner.run(countedRun("work").inv).then((answer) => order.push(`answer: ${answer.kind}`));
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.emit("messageerror", new Error("the value does not clone"));
    await answering;

    assert.deepEqual(order, ["defect: the seat worker sent an unreadable message: Error: the value does not clone", "answer: CLIENT_DEFECT"]);
  });

  test("lets an idle worker end without ending the child", async () => {
    const ended: string[] = [];
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { endChild: (message) => ended.push(message), startWorker: played.start });
    const answering = runner.run(countedRun("work").inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.say({ kind: "result", jobId: 1, answer: { kind: "OK" } });
    assert.equal((await answering).kind, "OK");
    worker.emit("exit", 1);
    assert.deepEqual(ended, []);

    // The next run starts a new worker.
    void runner.run(countedRun("work").inv);
    assert.equal(played.workers.length, 2);
    runner.close();
  });

  test("refuses a wire call of an ended job and never gives it to the next job", async () => {
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { startWorker: played.start });
    const first = countedRun("first");
    const second = countedRun("second");
    const firstAnswer = runner.run(first.inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.say({ kind: "result", jobId: 1, answer: { kind: "OK" } });
    await firstAnswer;

    const secondAnswer = runner.run(second.inv);

    assert.equal(played.workers.length, 1, "the worker is reused");

    // The first body calls the core after its job ended.
    worker.say({ kind: "wire", jobId: 1, id: 7, meta: new Uint8Array([1]), values: new Uint8Array([2]) });
    await tick(20);

    assert.equal(second.wireCalls(), 0, "a call of the first job reached the second job");
    assert.equal(first.wireCalls(), 0);
    assert.deepEqual(
      worker.posted.filter((message) => message["kind"] === "wireError").map((message) => [message["jobId"], message["id"]]),
      [[1, 7]],
    );

    // A call of the current job is served and answered with its job id.
    worker.say({ kind: "wire", jobId: 2, id: 8, meta: new Uint8Array([1]), values: new Uint8Array([2]) });
    await tick(20);
    assert.equal(second.wireCalls(), 1);
    assert.deepEqual(
      worker.posted.filter((message) => message["kind"] === "wireReply").map((message) => [message["jobId"], message["id"]]),
      [[2, 8]],
    );

    worker.say({ kind: "result", jobId: 2, answer: { kind: "OK" } });
    assert.equal((await secondAnswer).kind, "OK");
    runner.close();
  });

  test("asks the core when a body returned, and gives the seat the answer", async () => {
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { startWorker: played.start });
    const run = countedRun("work", "ANSWERS", new Uint8Array(), () => ({ kind: "value", value: "ALREADY_STOPPED" }));
    const answering = runner.run(run.inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.say({ kind: "bodyReturned", jobId: 1 });
    await tick(0);

    assert.equal(run.returns(), 1);
    assert.deepEqual(worker.posted.at(-1), { kind: "endPath", protocol: SEAT_PROTOCOL_VERSION, jobId: 1, envelope: { kind: "value", value: "ALREADY_STOPPED" } });

    worker.say({ kind: "result", jobId: 1, answer: { kind: "STOP_REQUESTED" } });
    assert.equal((await answering).kind, "STOP_REQUESTED");
    runner.close();
  });

  test("gives the seat the defect of a question to the core that failed", async () => {
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { startWorker: played.start });

    const failed: EndPathOf = () => {
      throw new Error("planned");
    };

    const answering = runner.run(countedRun("work", "ANSWERS", new Uint8Array(), failed).inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.say({ kind: "bodyReturned", jobId: 1 });
    await tick(0);

    assert.deepEqual(worker.posted.at(-1), {
      kind: "endPath",
      protocol: SEAT_PROTOCOL_VERSION,
      jobId: 1,
      envelope: { kind: "thrown", thrown: { code: "CLIENT_DEFECT", subject: "CoreAttempt.enterEndPath", rule: "Error: planned" } },
    });
    runner.close();
    assert.equal((await answering).kind, "CHILD_PROCESS_ENDED");
  });

  test("does not ask the core for the return of a body whose run ended", async () => {
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { startWorker: played.start });
    const first = countedRun("first");
    const second = countedRun("second");
    const firstAnswer = runner.run(first.inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.say({ kind: "result", jobId: 1, answer: { kind: "OK" } });
    await firstAnswer;

    const secondAnswer = runner.run(second.inv);

    worker.say({ kind: "bodyReturned", jobId: 1 });
    await tick(0);

    assert.deepEqual([first.returns(), second.returns()], [0, 0]);
    assert.equal(worker.posted.some((message) => message["kind"] === "endPath"), false);
    runner.close();
    assert.equal((await secondAnswer).kind, "CHILD_PROCESS_ENDED");
  });

  for (const behaviour of ["THROWS", "ANSWERS_THROWN_ENVELOPE"] as const) {
    test(`ends the child as a seat defect, and not the body, when the metadata of the attempt fails (${behaviour}), on a new worker`, async () => {
      const order: string[] = [];
      const played = playedPool();

      const runner = createSeatRunner(() => TARGET, {
        endChild: (message) => order.push(`lost: ${message}`),
        endChildAtDefect: (message) => order.push(`end: ${message}`),
        startWorker: played.start,
      });

      const run = countedRun("work", behaviour);
      const answering = runner.run(run.inv).then((answer) => order.push(`answer: ${answer.kind}`));
      const worker = played.workers[0];

      assert.ok(worker !== undefined);
      worker.say({ kind: "ready", seatIndex: 0 });
      await answering;

      assert.equal(order.length, 2, JSON.stringify(order));
      assert.match(order[0] ?? "", /^end: the metadata of the attempt failed: /u);
      assert.equal(order[1], "answer: CLIENT_DEFECT");
      assert.equal(worker.terminated, true);
      assert.deepEqual(worker.posted, [], "a run whose metadata failed reached the seat worker");

      const pollsAtEnd = run.stopPolls();

      await tick(30);
      assert.equal(run.stopPolls(), pollsAtEnd, "the stop poll ran after the run ended");
    });

    test(`ends the child as a seat defect, and not the body, when the metadata of the attempt fails (${behaviour}), on a reused worker`, async () => {
      const order: string[] = [];
      const played = playedPool();

      const runner = createSeatRunner(() => TARGET, {
        endChild: (message) => order.push(`lost: ${message}`),
        endChildAtDefect: (message) => order.push(`end: ${message}`),
        startWorker: played.start,
      });

      const first = runner.run(countedRun("first").inv);
      const worker = played.workers[0];

      assert.ok(worker !== undefined);
      worker.say({ kind: "ready", seatIndex: 0 });
      worker.say({ kind: "result", jobId: 1, answer: { kind: "OK" } });
      assert.equal((await first).kind, "OK");

      const second = await runner.run(countedRun("second", behaviour).inv);

      assert.equal(second.kind, "CLIENT_DEFECT");
      assert.equal(order.length, 1, JSON.stringify(order));
      assert.match(order[0] ?? "", /^end: the metadata of the attempt failed: /u);
      assert.equal(worker.terminated, true);
      assert.deepEqual(
        worker.posted.filter((message) => message["kind"] === "run").map((message) => message["jobId"]),
        [1],
        "the second run reached the seat worker",
      );
    });
  }

  test("ends its runs and ends the stop wait when the host ends", async () => {
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { startWorker: played.start });
    const run = countedRun("work");
    const answering = runner.run(run.inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    await tick(20);
    assert.equal(run.stopPolls(), 1, "the initial stop check runs once without periodic polling");
    assert.equal(run.stopWaits(), 1, "the stop wait is registered once for the running body");
    assert.equal(run.stopWaitEnds(), 0);

    runner.close();

    assert.equal((await answering).kind, "CHILD_PROCESS_ENDED");
    assert.equal(worker.terminated, true);
    assert.equal(run.stopWaitEnds(), 1, "ending the host ends the stop wait");
    assert.equal(run.stopPolls(), 1, "no stop poll ran after the host ended");
    assert.equal((await runner.run(countedRun("later").inv)).kind, "NOT_STARTED");
    assert.equal(played.workers.length, 1);
  });

  test("delivers a stop request through waitStopRequest without polling", async () => {
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { startWorker: played.start });
    const run = countedRun("work");
    const answering = runner.run(run.inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    assert.equal(run.stopWaits(), 1);

    run.triggerStop("OPERATOR", 123_456n);
    await tick(0);

    assert.equal(
      worker.posted.some((message) => message["kind"] === "stopRequested" && message["jobId"] === 1),
      true,
      "the seat worker is notified immediately when waitStopRequest resolves with STOP_REQUESTED",
    );

    worker.say({ kind: "result", jobId: 1, answer: { kind: "STOP_REQUESTED" } });
    assert.equal((await answering).kind, "STOP_REQUESTED");
    assert.equal(run.stopWaitEnds(), 1);
    runner.close();
  });
});

type FixtureMode = "HOLD" | "RETURN" | "RETURN_THEN_FAIL_RESULT_POST";

/** The longest wait of a test for the pool to end the child after a defect of a real seat worker. A bound of the test:
 * a worker that ends itself is seen within milliseconds, a swallowed defect is never seen. */
const END_CHILD_BOUND_MS = 2_000;

/** The longest wait of a test for a seat worker to say `ready`. A bound of the test: the start takes seconds when many
 * test files load the addon at once. */
const WORKER_START_BOUND_MS = 30_000;

interface RealSeat {
  readonly runner: ReturnType<typeof createSeatRunner>;
  readonly workers: Worker[];
  /** The workers that have sent their `ready` message: the pool gives them their run after it. */
  readonly ready: Worker[];
  readonly ended: string[];
}

/** A pool whose seat workers are real threads that run the fixture; `ended` collects what the pool gives to `endChild`. */
function realSeatPool(mode: FixtureMode): RealSeat {
  const workers: Worker[] = [];
  const ready: Worker[] = [];
  const ended: string[] = [];

  const runner = createSeatRunner(() => TARGET, {
    endChild: (message) => ended.push(message),
    startWorker: (_entry, init) => {
      // The preload of the pool (Bun: the dev addon of the test run) goes to the worker as in a real child.
      const worker = new Worker(SEAT_WORKER_FIXTURE, {
        workerData: { ...init.workerData, fixtureMode: mode },
        ...(init.preload === undefined ? {} : { preload: [...init.preload] }),
      });

      workers.push(worker);
      worker.on("message", (message: { readonly kind?: unknown }) => {
        if (message.kind === "ready") {
          ready.push(worker);
        }
      });

      return worker;
    },
  });

  return { runner, workers, ready, ended };
}

/** The first seat worker of a pool that has been given a run, once it has said `ready`: the worker loads its module
 * first, which takes seconds when many test files load the addon at once. A bound of the test: a worker that is never
 * ready is a failure. */
async function readyWorkerOf(seat: RealSeat): Promise<Worker> {
  const deadline = Date.now() + WORKER_START_BOUND_MS;

  while (seat.ready[0] === undefined && Date.now() < deadline) {
    await tick(10);
  }

  const worker = seat.ready[0];

  assert.ok(worker !== undefined, "the seat worker never said ready");

  return worker;
}

/** The worker of `readyWorkerOf`, once the pool has had time to post the run to it: a message that a test posts earlier
 * is its first run. */
async function busyWorkerOf(seat: RealSeat): Promise<Worker> {
  const worker = await readyWorkerOf(seat);

  await tick(300);

  return worker;
}

async function untilEnded(ended: readonly string[]): Promise<void> {
  const deadline = Date.now() + END_CHILD_BOUND_MS;

  while (ended.length === 0 && Date.now() < deadline) {
    await tick(10);
  }
}

describe("the return of a body in a real seat worker", () => {
  for (const [first, answer] of [
    ["ENTERED", { kind: "OK", output: new TextEncoder().encode("1") }],
    ["ALREADY_STOPPED", { kind: "STOP_REQUESTED" }],
  ] as const) {
    test(`gives ${answer.kind} when the core answers ${first}`, async () => {
      const seat = realSeatPool("RETURN");
      const run = countedRun("hold", "ANSWERS_ATTEMPT_FACTS", noneInput(), () => ({ kind: "value", value: first }));

      assert.deepEqual(await seat.runner.run(run.inv), answer);
      assert.equal(run.returns(), 1);
      assert.deepEqual(seat.ended, []);
      seat.runner.close();
    });
  }
});

describe("a defect of the protocol code of a real seat worker", () => {
  test("a message outside the protocol ends the seat worker, and the pool ends the child", async () => {
    const seat = realSeatPool("HOLD");
    const answering = seat.runner.run(countedRun("hold", "ANSWERS_ATTEMPT_FACTS", noneInput()).inv);

    const worker = await busyWorkerOf(seat);

    worker.postMessage({ kind: "not-a-message" });
    await untilEnded(seat.ended);

    assert.equal(seat.ended.length, 1, `the pool did not end the child: ${JSON.stringify(seat.ended)}`);
    assert.match(seat.ended[0] ?? "", /the seat worker ended with exit code 4/u);
    assert.equal((await answering).kind, "CHILD_PROCESS_ENDED");
    seat.runner.close();
  });

  test("a run posted to a busy seat ends the seat worker, and the pool ends the child", async () => {
    const seat = realSeatPool("HOLD");
    const answering = seat.runner.run(countedRun("hold", "ANSWERS_ATTEMPT_FACTS", noneInput()).inv);

    const worker = await busyWorkerOf(seat);

    worker.postMessage({
      kind: "run",
      protocol: SEAT_PROTOCOL_VERSION,
      jobId: 99,
      taskName: "hold",
      input: new Uint8Array(),
      metadata: { kind: "value", value: {} },
    });
    await untilEnded(seat.ended);

    assert.equal(seat.ended.length, 1, `the pool did not end the child: ${JSON.stringify(seat.ended)}`);
    assert.match(seat.ended[0] ?? "", /the seat worker ended with exit code 4/u);
    assert.equal((await answering).kind, "CHILD_PROCESS_ENDED");
    seat.runner.close();
  });

  test("a result post that throws ends the seat worker, and the pool ends the child", async () => {
    const seat = realSeatPool("RETURN_THEN_FAIL_RESULT_POST");
    const answering = seat.runner.run(countedRun("hold", "ANSWERS_ATTEMPT_FACTS", noneInput()).inv);

    await readyWorkerOf(seat);
    await untilEnded(seat.ended);

    assert.equal(seat.ended.length, 1, `the pool did not end the child: ${JSON.stringify(seat.ended)}`);
    assert.match(seat.ended[0] ?? "", /the seat worker ended with exit code 4/u);
    assert.equal((await answering).kind, "CHILD_PROCESS_ENDED");
    seat.runner.close();
  });
});

const NODE_FACTS: SeatProcessFacts = { isBun: false, execArgv: ["--preload", "ignored.ts"], bunOptions: "-r ignored.ts" };

function bunFacts(execArgv: readonly string[], bunOptions: string | undefined): SeatProcessFacts {
  return { isBun: true, execArgv, bunOptions };
}

describe("the seat setup that a child checks once", () => {
  test("is the target, and on Node no preload file", () => {
    assert.deepEqual(checkSeatSetup(() => TARGET, NODE_FACTS), { kind: "READY", setup: { target: TARGET, preloads: [] } });
  });

  test("is the target and the preload files of the flags and of BUN_OPTIONS on Bun", () => {
    assert.deepEqual(checkSeatSetup(() => TARGET, bunFacts(["-r", "a.ts"], "--import=b.ts")), {
      kind: "READY",
      setup: { target: TARGET, preloads: ["a.ts", "b.ts"] },
    });
  });

  test("is refused, with its cause, when the target cannot be named", () => {
    const check = checkSeatSetup(() => {
      throw new Error("the child has no script argument");
    }, NODE_FACTS);

    assert.deepEqual(check, { kind: "REFUSED", message: "Error: the child has no script argument" });
  });

  test("is refused, with its cause, when BUN_OPTIONS has a quote that is not closed", () => {
    const check = checkSeatSetup(() => TARGET, bunFacts([], "--preload 'a.ts"));

    assert.equal(check.kind, "REFUSED");
    assert.match(check.kind === "REFUSED" ? check.message : "", /quote that is not closed/u);
  });

  test("is not read from BUN_OPTIONS on Node", () => {
    assert.equal(checkSeatSetup(() => TARGET, { isBun: false, execArgv: [], bunOptions: "--preload 'a.ts" }).kind, "READY");
  });
});

describe("an app that declares thread tasks", () => {
  const OPTIONS = { timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(1) } as const;
  const thread = defineTask({ name: "on_thread", input: h.none(), output: h.int(), execution: "SHARED_THREAD", ...OPTIONS });
  const asyncTask = defineTask({ name: "on_loop", input: h.none(), output: h.int(), execution: "SHARED_ASYNC", ...OPTIONS });

  test("is read from the execution mode of its tasks", () => {
    assert.equal(declaresThreadTasks(Definitions({ tasks: [implement(asyncTask, async () => ok(1))] })), false);
    assert.equal(
      declaresThreadTasks(Definitions({ tasks: [implement(asyncTask, async () => ok(1)), implement(thread, async () => ok(1))] })),
      true,
    );
  });
});

describe("the note that a body began in the child", () => {
  test("comes when the run is posted to its seat", async () => {
    let noted = 0;
    const played = playedPool();

    const runner = createSeatRunner(() => TARGET, {
      noteABodyBegan: () => {
        noted += 1;
      },
      startWorker: played.start,
    });

    const answering = runner.run(countedRun("work").inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    assert.equal(noted, 0, "no body begins before its seat is ready");
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.say({ kind: "result", jobId: 1, answer: { kind: "OK" } });
    assert.equal((await answering).kind, "OK");
    assert.equal(noted, 1);
    runner.close();
  });

  // Before, the note came before the post, so a fresh child whose first post was refused ended with 80 and blamed its run.
  test("does not come when the post of the run is refused, and the child ends at a seat defect", async () => {
    let noted = 0;
    const defects: string[] = [];
    const workers: RefusingWorker[] = [];

    const runner = createSeatRunner(() => TARGET, {
      endChildAtDefect: (message) => defects.push(message),
      noteABodyBegan: () => {
        noted += 1;
      },
      startWorker: () => {
        const worker = new RefusingWorker();

        workers.push(worker);

        return worker.asHandle();
      },
    });

    const answering = runner.run(countedRun("work").inv);
    const worker = workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    assert.equal((await answering).kind, "CLIENT_DEFECT");
    assert.equal(noted, 0);
    assert.deepEqual(defects, ["a message to the seat worker failed: Error: the input does not clone"]);
    runner.close();
  });
});
