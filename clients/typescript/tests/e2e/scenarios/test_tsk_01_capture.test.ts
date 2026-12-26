// Scenario TSK-01 (tasks): payment capture on two workers: exponential retries that recover, exhaust, end at once and
// stop at a deadline; output chunks and published values across attempts; fencing tokens; a start-by deadline that passes
// behind a queue cap; a begun attempt that outlives its deadline; a wait that times out. The scenarios run the isolated,
// shared_async and shared_thread modes.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import { comparable } from "./helpers_feed.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { ALL_MODES, type Mode } from "./programs/common.ts";
import {
  EVERY_ATTEMPT_START_BY,
  CAPPED_ATTEMPTS,
  CAPPED_JITTER_ATTEMPTS,
  CAPPED_MAX_DELAY,
  FIRST_ATTEMPT_START_BY,
  HOLD_GATE,
  JITTER_PERCENT,
  JITTER_RETRY_BASE,
  OUTLIVES_START_BY,
  PROGRESS,
  RETRY_ATTEMPTS,
  RETRY_BASE,
  STREAM_GATE,
  chunkText,
  program,
  type CaptureError,
  type CaptureIn,
  type Captured,
  type Program,
} from "./programs/capture.ts";

const MODES: readonly Mode[] = ALL_MODES;
const STEP_BOUND = harness.STEP_BOUND;
const TWO_STEPS = H.Duration.milliseconds(2 * harness.durationMs(STEP_BOUND));

const CASES = ["recovers", "exhausts", "not_listed", "blocked", "outlives"] as const;

type CaptureCase = (typeof CASES)[number];

type CaptureRun = H.TaskRunRef<CaptureIn, Captured, CaptureError>;

// The specification of TSK-01, written from the scenario: attempts by case, and the published text.
const ATTEMPTS: Readonly<Record<CaptureCase, number>> = {
  recovers: 3,
  exhausts: 4,
  not_listed: 1,
  blocked: 1,
  outlives: 1,
};

const PUBLISHED: Readonly<Record<CaptureCase, string>> = {
  recovers: "3<2<1<none",
  exhausts: "4<3<2<1<none",
  not_listed: "1<none",
  blocked: "1<none",
  outlives: "1<none",
};

const BUSY_CODE = "TSK01_GATEWAY_BUSY";

/** Exponential backoff: the delay before attempt n is `base * 2^(n-2)` (jitter 0, below the maximum delay). */
function delayBefore(attemptNumber: number): H.Duration {
  return H.Duration.microseconds(RETRY_BASE.microseconds * 2 ** (attemptNumber - 2));
}

async function checkAttempts(
  app: H.Horsies,
  run: CaptureRun,
  caseName: CaptureCase,
  busyAttempts: number,
): Promise<void> {
  // Each superseded attempt carries its declared code, and each retry waited its backoff.
  const facts = await invariants.attempts(app, run);

  // guarantee: R1
  assert.equal(facts.length, ATTEMPTS[caseName], `${caseName}: ${String(facts.length)} attempts: ${JSON.stringify(facts)}`);
  // guarantee: R3
  assert.ok(facts.every((attempt) => attempt.kind === "ENDED"), JSON.stringify(facts));
  // The body reads the fencing token twice in each attempt and raises if the two reads differ; no attempt may end
  // with the UNHANDLED_EXCEPTION that such a mismatch would cause.
  // guarantee: R4
  assert.ok(
    !facts.some(
      (attempt) =>
        attempt.kind === "ENDED"
        && attempt.end.kind === "ATTEMPT_ENDED_BY_HORSIES"
        && attempt.end.code === "UNHANDLED_EXCEPTION",
    ),
    `${caseName}: an attempt ended with an unhandled exception: ${JSON.stringify(facts)}`,
  );

  for (let index = 0; index < busyAttempts; index += 1) {
    const attempt: H.AttemptFacts | undefined = facts[index];

    // guarantee: C11
    assert.ok(attempt !== undefined && attempt.kind === "ENDED", JSON.stringify(attempt));

    if (attempt !== undefined && attempt.kind === "ENDED") {
      // guarantee: C12
      assert.equal(attempt.end.kind, "ATTEMPT_FAILED", JSON.stringify({ caseName, number: index + 1, attempt }));
      // guarantee: C13
      assert.equal(
        attempt.end.kind === "ATTEMPT_FAILED" ? attempt.end.error.code : undefined,
        BUSY_CODE,
        JSON.stringify({ caseName, number: index + 1, attempt }),
      );
    }
  }

  for (let number = 2; number <= facts.length; number += 1) {
    const previous: H.AttemptFacts | undefined = facts[number - 2];
    const current: H.AttemptFacts | undefined = facts[number - 1];

    // guarantee: C19
    assert.ok(previous !== undefined && previous.kind === "ENDED", JSON.stringify(previous));
    // guarantee: T01p
    assert.ok(current !== undefined && current.kind === "ENDED", JSON.stringify(current));

    if (previous !== undefined && current !== undefined && previous.kind === "ENDED" && current.kind === "ENDED") {
      const waitedMs: number = current.claimedAt.toDate().getTime() - previous.end.endedAt.toDate().getTime();

      // guarantee: T02p
      assert.ok(
        waitedMs >= harness.durationMs(delayBefore(number)),
        `${caseName}: attempt ${String(number)} began ${String(waitedMs)} ms after attempt ${String(number - 1)}`,
      );
    }
  }

  const last = facts[facts.length - 1];

  // guarantee: E19p
  assert.ok(last !== undefined && last.kind === "ENDED", JSON.stringify(last));

  if (last !== undefined && last.kind === "ENDED" && caseName === "not_listed") {
    // guarantee: E7
    assert.equal(last.end.kind, "ATTEMPT_FAILED", JSON.stringify({ caseName, last }));
    // guarantee: C3
    assert.equal(
      last.end.kind === "ATTEMPT_FAILED" ? last.end.error.code : undefined,
      "TSK01_CARD_DECLINED",
      JSON.stringify({ caseName, last }),
    );
  }
}

async function checkOutput(
  app: H.Horsies,
  run: CaptureRun,
  lastAttempt: number,
  end: H.RunEndKind,
): Promise<void> {
  // Chunk numbers start at 1 in each attempt; a position of an earlier attempt starts the newest attempt at chunk 1.
  const expected = [1, 2].map((step) => Array.from(chunkText(lastAttempt, step)));

  const afters: (H.OutputPosition | undefined)[] = lastAttempt > 1
    ? [undefined, { attempt: 1, number: 2 }]
    : [undefined];

  for (const after of afters) {
    const read = await app.waitOutput(run, {
      ...(after === undefined ? {} : { after }),
      maxWait: STEP_BOUND,
    });

    assert.equal(read.kind, "OUTPUT_READ", JSON.stringify({ after, read }));

    if (read.kind === "OUTPUT_READ") {
      assert.equal(read.attempt, lastAttempt, JSON.stringify({ after, read }));
      assert.deepEqual(read.chunks.map((chunk) => chunk.number), [1, 2], JSON.stringify(read));
      assert.deepEqual(
        read.chunks.map((chunk) => Array.from(chunk.data)),
        expected,
        JSON.stringify(read),
      );
    }
  }

  const done = await app.waitOutput(run, {
    after: { attempt: lastAttempt, number: 2 },
    maxWait: STEP_BOUND,
  });

  assert.deepEqual(done, { kind: "OUTPUT_DONE", end }, JSON.stringify(done));
}

async function runCapture(app: H.Horsies, prog: Program, url: string): Promise<void> {
  const sendCapture = async (
    caseName: CaptureCase,
    options?: H.SendOptions,
  ): Promise<CaptureRun> => {
    const sent = await harness.whenRangeOpen(() =>
      options === undefined
        ? app.send(prog.capture, { ref: caseName, case: caseName })
        : app.send(prog.capture, { ref: caseName, case: caseName }, options)
    );

    assert.equal(sent.kind, "SENT", JSON.stringify(sent));

    if (sent.kind !== "SENT") {
      throw new Error(JSON.stringify(sent));
    }

    return sent.run;
  };

  const sendWide = async (
    caseName: CaptureCase,
    options?: H.SendOptions,
  ): Promise<CaptureRun> => {
    const sent = await harness.whenRangeOpen(() =>
      options === undefined
        ? app.send(prog.captureWide, { ref: caseName, case: caseName })
        : app.send(prog.captureWide, { ref: caseName, case: caseName }, options)
    );

    assert.equal(sent.kind, "SENT", JSON.stringify(sent));

    if (sent.kind !== "SENT") {
      throw new Error(JSON.stringify(sent));
    }

    return sent.run;
  };

  const runs: Record<CaptureCase, CaptureRun> = {
    recovers: await sendCapture("recovers"),
    exhausts: await sendCapture("exhausts"),
    not_listed: await sendCapture("not_listed"),
    blocked: await sendWide("blocked", {
      deadline: H.Deadline.everyAttempt({ startBy: EVERY_ATTEMPT_START_BY }),
    }),
    outlives: await sendCapture("outlives", {
      deadline: H.Deadline.firstAttempt({ startBy: OUTLIVES_START_BY }),
    }),
  };

  const held = await app.send(prog.hold, { ref: "open" });

  assert.equal(held.kind, "SENT", JSON.stringify(held));

  if (held.kind !== "SENT") {
    return;
  }

  // A start-by time that passes while the queue cap is held: slow_hold takes the only place of its queue.
  const slow = await app.send(prog.slowHold, { ref: "slow" });

  assert.equal(slow.kind, "SENT", JSON.stringify(slow));

  if (slow.kind !== "SENT") {
    return;
  }

  await harness.waitUntil(
    async () => ((await ledger.bodyStarts(url, "slow_hold")).length > 0 ? true : undefined),
    { bound: STEP_BOUND, what: "slow_hold holding the queue place" },
  );

  const late = await app.send(
    prog.lateCapture,
    { ref: "late" },
    { deadline: H.Deadline.firstAttempt({ startBy: FIRST_ATTEMPT_START_BY }) },
  );

  assert.equal(late.kind, "SENT", JSON.stringify(late));

  if (late.kind !== "SENT") {
    return;
  }

  // A wait that times out on an open run, then the gate opens.
  await harness.waitUntil(
    async () => ((await ledger.bodyStarts(url, "hold")).length > 0 ? true : undefined),
    { bound: STEP_BOUND, what: "the hold task standing at its gate" },
  );
  const timedOut = await app.wait(held.run, { maxWait: H.Duration.milliseconds(200) });

  assert.equal(timedOut.kind, "STILL_OPEN", JSON.stringify(timedOut));
  await ledger.openGate(url, HOLD_GATE);
  const heldEnd = await app.wait(held.run, { maxWait: STEP_BOUND });

  assert.deepEqual(heldEnd, { kind: "COMPLETED", value: { ref: "open" } }, JSON.stringify(heldEnd));

  // The ends of the capture cases, from the specification.
  const ends = new Map<CaptureCase, unknown>();

  for (const caseName of CASES) {
    ends.set(caseName, await app.wait(runs[caseName], { maxWait: TWO_STEPS }));
  }

  assert.deepEqual(
    ends.get("recovers"),
    { kind: "COMPLETED", value: { ref: "recovers", attempt: 3 } },
    JSON.stringify(ends.get("recovers")),
  );
  assert.deepEqual(ends.get("exhausts"), { kind: "TSK01_GATEWAY_BUSY", attempt: 4 }, JSON.stringify(ends.get("exhausts")));
  assert.deepEqual(
    ends.get("not_listed"),
    { kind: "TSK01_CARD_DECLINED", attempt: 1 },
    JSON.stringify(ends.get("not_listed")),
  );
  assert.deepEqual(ends.get("blocked"), { kind: "TSK01_GATEWAY_BUSY", attempt: 1 }, JSON.stringify(ends.get("blocked")));
  assert.deepEqual(
    ends.get("outlives"),
    { kind: "COMPLETED", value: { ref: "outlives", attempt: 1 } },
    JSON.stringify(ends.get("outlives")),
  );
  const lateEnd = await app.wait(late.run, { maxWait: STEP_BOUND });

  const lateValue = lateEnd as {
    readonly kind?: string;
    readonly reason?: { readonly kind?: string; readonly code?: string };
  };

  assert.equal(lateValue.kind, "NOT_COMPLETED", JSON.stringify(lateEnd));
  assert.equal(lateValue.reason?.kind, "DEADLINE_PASSED", JSON.stringify(lateValue.reason));
  assert.equal(lateValue.reason?.code, "DEADLINE_PASSED_BEFORE_ATTEMPT", JSON.stringify(lateEnd));
  const lateState = await app.state(late.run);

  assert.equal(lateState.kind, "FOUND", JSON.stringify(lateState));

  if (lateState.kind === "FOUND") {
    assert.ok(
      lateState.value.state.kind === "ENDED" && lateState.value.state.end === "DEADLINE_PASSED",
      JSON.stringify(lateState),
    );
  }

  assert.deepEqual(await invariants.attempts(app, late.run), [], "an attempt began after the deadline");
  const slowEnd = await app.wait(slow.run, { maxWait: STEP_BOUND });

  assert.deepEqual(slowEnd, { kind: "COMPLETED", value: { ref: "slow" } }, JSON.stringify(slowEnd));

  // Attempts: declared codes, backoff, output chunks and published values across attempts.
  const busy: Readonly<Record<CaptureCase, number>> = {
    recovers: 2,
    exhausts: 4,
    not_listed: 0,
    blocked: 1,
    outlives: 0,
  };

  for (const caseName of CASES) {
    await checkAttempts(app, runs[caseName], caseName, busy[caseName]);
    const published = await app.published(runs[caseName], PROGRESS);

    assert.deepEqual(
      published,
      { kind: "PUBLISHED", value: PUBLISHED[caseName] },
      `${caseName}: ${JSON.stringify(published)}`,
    );
  }

  await checkOutput(app, runs.recovers, 3, "COMPLETED");
  await checkOutput(app, runs.exhausts, 4, "FAILED");
  await checkOutput(app, runs.not_listed, 1, "FAILED");

  // State facts of an ended run.
  const state = await app.state(runs.recovers);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind === "FOUND") {
    assert.equal(state.value.state.kind, "ENDED", JSON.stringify(state.value.state));
    assert.equal(state.value.state.kind === "ENDED" ? state.value.state.end : undefined, "COMPLETED");
    assert.equal(state.value.taskName, prog.capture.name);
    assert.deepEqual(state.value.origin, { kind: "SENT_BY_CALLER" });
    assert.equal(state.value.deadline, undefined);
  }

  const blockedState = await app.state(runs.blocked);

  assert.equal(blockedState.kind, "FOUND", JSON.stringify(blockedState));
  assert.notEqual(
    blockedState.kind === "FOUND" ? blockedState.value.deadline : undefined,
    undefined,
    JSON.stringify(blockedState),
  );

  for (const caseName of ["exhausts", "not_listed", "blocked"] as const) {
    const ended = await app.state(runs[caseName]);

    assert.equal(ended.kind, "FOUND", JSON.stringify(ended));

    if (ended.kind === "FOUND") {
      assert.equal(ended.value.state.kind, "ENDED", JSON.stringify({ caseName, state: ended.value.state }));
      assert.equal(
        ended.value.state.kind === "ENDED" ? ended.value.state.end : undefined,
        "FAILED",
        JSON.stringify({ caseName, state: ended.value.state }),
      );
    }
  }

  const outlivesState = await app.state(runs.outlives);

  assert.equal(outlivesState.kind, "FOUND", JSON.stringify(outlivesState));

  if (outlivesState.kind === "FOUND") {
    assert.ok(
      outlivesState.value.state.kind === "ENDED" && outlivesState.value.state.end === "COMPLETED",
      JSON.stringify(outlivesState),
    );
  }

  const slowEndNow = await app.wait(slow.run, { maxWait: H.Duration.microseconds(0) });

  assert.deepEqual(slowEndNow, { kind: "COMPLETED", value: { ref: "slow" } }, JSON.stringify(slowEndNow));
  const holdAttempts = await invariants.attempts(app, held.run);
  const slowAttempts = await invariants.attempts(app, slow.run);

  for (const [name, attempts] of [["hold", holdAttempts], ["slow_hold", slowAttempts]] as const) {
    assert.equal(attempts.length, 1, `${name}: ${JSON.stringify(attempts)}`);
    const onlyAttempt = attempts[0];

    assert.ok(
      onlyAttempt !== undefined && onlyAttempt.kind === "ENDED" && onlyAttempt.end.kind === "ATTEMPT_COMPLETED",
      `${name}: ${JSON.stringify(onlyAttempt)}`,
    );
  }

  await helpers.checkFreshAppReads(prog.definitions, url, [
    [runs.recovers, ends.get("recovers")],
    [runs.exhausts, ends.get("exhausts")],
    [runs.not_listed, ends.get("not_listed")],
    [runs.blocked, ends.get("blocked")],
    [runs.outlives, ends.get("outlives")],
    [late.run, lateEnd],
    [held.run, { kind: "COMPLETED", value: { ref: "open" } }],
    [slow.run, slowEndNow],
  ]);

  // effects_once, bodies_bounded, history_matches_effects, no_overlap.
  await invariants.checkEffectsOnce(url, {
    capture: new Set(["recovers", "outlives"]),
    late_capture: new Set(),
  });
  const starts: Record<string, number> = {};

  for (const caseName of CASES) {
    starts[invariants.pairKey("capture", caseName)] = ATTEMPTS[caseName];
  }

  starts[invariants.pairKey("hold", "open")] = 1;
  starts[invariants.pairKey("slow_hold", "slow")] = 1;
  await invariants.checkBodyStarts(url, starts);
  await invariants.checkTokensGrow(url, "capture");
  const runsMap = new Map<string, invariants.AnyTaskRunRef>();

  for (const caseName of CASES) {
    runsMap.set(invariants.pairKey("capture", caseName), runs[caseName]);
  }

  await helpers.checkAttemptsMatchLedger(app, url, runsMap);
  await invariants.checkNoStuckRun(app);
}

describe("TSK-01 capture retries back off and stop at deadlines with output and published values across attempts", () => {
  for (const mode of MODES) {
    const name = `tsk_01_capture_retries_back_off_and_stop_at_deadlines_with_output_and_published_values_across_attempts [${mode}]`;

    const body = async (): Promise<void> => {
      await harness.withScenario("tsk01_capture", async ({ url, workers }) => {
        const prog = program(mode);

        const started = [
          workers.start(`capture:${mode}`, { name: "w1" }),
          workers.start(`capture:${mode}`, { name: "w2" }),
        ];

        await harness.openApp(prog.definitions, url, async (app) => {
          for (const worker of started) {
            await harness.servingWorkerId(app, worker.pid);
          }

          await runCapture(app, prog, url);
        });
      });
    };

    test(name, body, 240_000);
  }

  test("tsk_01_retry_delays_stay_in_the_jitter_band_and_at_the_maximum_and_a_recorded_attempt_does_not_change", async () => {
    await harness.withScenario("tsk01_delays", async ({ url, workers }) => {
      const prog = program("shared_async");
      const worker = workers.start("capture:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        const send = async (task: typeof prog.capture, ref: string): Promise<CaptureRun> => {
          const sent = await harness.whenRangeOpen(() => app.send(task, { ref, case: "exhausts" }));

          assert.equal(sent.kind, "SENT", JSON.stringify(sent));

          if (sent.kind !== "SENT") {
            throw new Error(JSON.stringify(sent));
          }

          return sent.run;
        };

        const capped = await send(prog.captureCapped, "capped");
        const runs = [capped];

        for (let n = 0; n < 6; n += 1) {
          runs.push(await send(prog.captureJitter, `jitter-${String(n)}`));
          runs.push(await send(prog.captureCappedJitter, `capped-jitter-${String(n)}`));
        }

        const firstTwo = await harness.waitUntil(
          async () => {
            const ended = (await invariants.attempts(app, capped)).filter((attempt) => attempt.kind === "ENDED");

            return ended.length >= 2 ? ended.slice(0, 2) : undefined;
          },
          { bound: STEP_BOUND, what: "two ended attempts of the capped run" },
        );

        for (const run of runs) {
          await helpers.waitForEnd(app, run, { bound: TWO_STEPS });
        }

        const final = await invariants.attempts(app, capped);

        assert.equal(final.length, CAPPED_ATTEMPTS, JSON.stringify(final));
        // The later attempts and the end of the run left the two recorded attempts as they were.
        // guarantee: R3
        assert.deepEqual(comparable(final.slice(0, 2)), comparable(firstTwo), "recorded attempts after later retries");

        const delays = await ledger.retryDelays(url);
        const cappedDelays = delays.filter((run) => run.length === CAPPED_ATTEMPTS - 1);
        const jitterDelays = delays.filter((run) => run.length === RETRY_ATTEMPTS - 1);
        const cappedJitterDelays = delays.filter((run) => run.length === CAPPED_JITTER_ATTEMPTS - 1);

        assert.ok(
          cappedDelays.length === 1 && jitterDelays.length === 6 && cappedJitterDelays.length === 6,
          JSON.stringify(delays),
        );
        const maximum = harness.durationMs(CAPPED_MAX_DELAY) / 1_000;
        const base = harness.durationMs(RETRY_BASE) / 1_000;

        // guarantee: R4
        assert.deepEqual(
          cappedDelays[0],
          Array.from({ length: CAPPED_ATTEMPTS - 1 }, (_, n) => Math.min(base * 2 ** n, maximum)),
          "retry delays at the maximum",
        );
        const share = JITTER_PERCENT / 100;
        const jitterBase = harness.durationMs(JITTER_RETRY_BASE) / 1_000;
        const ratios = jitterDelays.flatMap((run) => run.map((seconds, n) => seconds / (jitterBase * 2 ** n)));

        // guarantee: R4
        assert.ok(ratios.every((ratio) => ratio >= 1 - share && ratio <= 1 + share), JSON.stringify(ratios));
        // 18 uniform draws over a band of width 1.0 lie within 0.1 of each other with a chance below 1 in 10**15.
        // guarantee: R4
        assert.ok(Math.max(...ratios) - Math.min(...ratios) > 0.1, `spread of the retry jitter: ${JSON.stringify(ratios)}`);
        // The maximum limits the delay with its jitter. From the second retry on, the delay before the jitter is the
        // maximum: each delay lies in the part of the band that is not above the maximum.
        const atMaximum = cappedJitterDelays.flatMap((run) => run.slice(1));

        // guarantee: R4
        assert.ok(
          atMaximum.every((seconds) => seconds >= (1 - share) * maximum && seconds <= maximum),
          JSON.stringify(atMaximum),
        );
        // The delays at the maximum still spread: 24 uniform draws over a band of 1 s lie within 0.1 s of each other with
        // a chance below 1 in 10**20.
        // guarantee: R4
        assert.ok(Math.max(...atMaximum) - Math.min(...atMaximum) > 0.1, `spread at the maximum: ${JSON.stringify(atMaximum)}`);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 240_000);

  for (const mode of MODES) {
    test(`tsk_01_an_output_chunk_can_be_read_while_its_attempt_still_runs [${mode}]`, async () => {
      await harness.withScenario(`tsk01_live_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`capture:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const sent = await harness.whenRangeOpen(() => app.send(prog.stream, { ref: "stream" }));

          assert.equal(sent.kind, "SENT", JSON.stringify(sent));

          if (sent.kind !== "SENT") {
            return;
          }

          await harness.waitUntil(
            async () => ((await ledger.bodyStarts(url, "stream")).length > 0 ? true : undefined),
            { bound: STEP_BOUND, what: "the stream body at its gate after chunk 1" },
          );
          const read = await app.waitOutput(sent.run, { maxWait: STEP_BOUND });

          // guarantee: E19p
          assert.ok(read.kind === "OUTPUT_READ" && read.chunks.length === 1, `output chunk of a running attempt: ${JSON.stringify(read)}`);
          const state = await app.state(sent.run);

          assert.ok(state.kind === "FOUND" && state.value.state.kind === "OPEN", JSON.stringify(state));
          await ledger.openGate(url, STREAM_GATE);
          const end = await helpers.waitForEnd(app, sent.run, { bound: STEP_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: { ref: "stream" } }, JSON.stringify(end));
          const rest = await app.waitOutput(sent.run, { after: { attempt: 1, number: 1 }, maxWait: STEP_BOUND });

          assert.ok(rest.kind === "OUTPUT_READ" && rest.chunks.length === 1, JSON.stringify(rest));
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});
