// The definitions of the live tests of bodies that go on after a stop of their attempt. Each body writes one line per
// fact into the file that its input names.

import { appendFileSync } from "node:fs";

import { defineDurableFunction, Definitions, defineTask, Duration, h, implement, ok, Retention, Retry, RunDeadline } from "../../perennial/src/index.ts";

const SHARED = { execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(1), retention: Retention.days(1) } as const;
const ONCE_MORE = { maxAttempts: 2, delay: Duration.seconds(1), on: ["TASK_TIMEOUT", "TASK_STUCK"] } as const;

/** Its first attempt works for 20 s and never looks at its stop request. Its second attempt returns at once. */
export const NEVER_STOPS = defineTask({ name: "never_stops", input: h.string(), output: h.int(), ...SHARED, timeout: Duration.seconds(2), retry: Retry.fixed(ONCE_MORE) });

/** Its first attempt works for 5 s, past its timeout and its grace, and leaves a timer of 3 s. */
export const STOPS_LATE = defineTask({ name: "stops_late", input: h.string(), output: h.int(), ...SHARED, timeout: Duration.seconds(2), retry: Retry.fixed(ONCE_MORE) });

/** The same body as an inline step: its first attempt works for 6 s. */
export const NEVER_STOPS_INLINE = defineTask({ name: "never_stops_inline", input: h.string(), output: h.int(), ...SHARED, timeout: Duration.seconds(2), retry: Retry.fixed(ONCE_MORE) });

/** It works for 20 s, inside its timeout, and never looks at its stop request. */
export const IGNORES_ITS_CANCEL = defineTask({ name: "ignores_its_cancel", input: h.string(), output: h.none(), ...SHARED, timeout: Duration.seconds(60), retry: Retry.none() });

/** A quiet run in the same child process: it keeps that process alive for `milliseconds`. */
export const NEIGHBOUR = defineTask({ name: "quiet_neighbour", input: h.object({ file: h.string(), milliseconds: h.int() }), output: h.none(), ...SHARED, timeout: Duration.seconds(60), retry: Retry.none() });

/** It holds the event loop of its child process for 4 s, below the limit of 5 s of a blocked loop. */
export const HOLDS_THE_LOOP = defineTask({ name: "holds_the_loop", input: h.string(), output: h.none(), ...SHARED, timeout: Duration.seconds(30), retry: Retry.none() });

/** It is cancelled, and its grace passes, while another body holds the event loop. */
export const STARTS_LATE = defineTask({ name: "starts_late", input: h.string(), output: h.none(), ...SHARED, timeout: Duration.seconds(1), cancelGrace: Duration.milliseconds(500), retry: Retry.none() });

export const RUNS_INLINE = defineDurableFunction({ name: "runs_the_inline_step", version: 1, input: h.string(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), retention: Retention.days(1) });

function write(file: string, line: string): void {
  appendFileSync(file, `${line}\n`);
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, milliseconds);
  });
}

/** Works in short steps, and writes a line after each. */
async function work(file: string, milliseconds: number): Promise<void> {
  const until = Date.now() + milliseconds;

  while (Date.now() < until) {
    await sleep(100);
    write(file, "attempt 1 works");
  }
}

function holdTheLoop(milliseconds: number): void {
  const until = performance.now() + milliseconds;

  while (performance.now() < until) {
    // The program under test holds the event loop of its child process on purpose.
  }
}

export const DEFINITIONS = Definitions({
  tasks: [
    implement(NEVER_STOPS, async (attempt, file) => {
      write(file, `attempt ${String(attempt.number)} starts`);

      if (attempt.number === 1) {
        await work(file, 20_000);
      }

      return ok(attempt.number);
    }),
    implement(STOPS_LATE, async (attempt, file) => {
      write(file, `attempt ${String(attempt.number)} starts`);

      if (attempt.number === 1) {
        await work(file, 5_000);
        setTimeout(() => {
          write(file, "a timer of attempt 1 runs");
        }, 3_000);
      }

      return ok(attempt.number);
    }),
    implement(NEVER_STOPS_INLINE, async (attempt, file) => {
      write(file, `attempt ${String(attempt.number)} starts`);

      if (attempt.number === 1) {
        await work(file, 6_000);
      }

      return ok(attempt.number);
    }),
    implement(IGNORES_ITS_CANCEL, async (_attempt, file) => {
      write(file, "attempt 1 starts");
      await work(file, 20_000);

      return ok(null);
    }),
    implement(NEIGHBOUR, async (_attempt, { file, milliseconds }) => {
      write(file, "the neighbour starts");
      await sleep(milliseconds);

      return ok(null);
    }),
    implement(HOLDS_THE_LOOP, async (_attempt, file) => {
      write(file, "the loop is held");
      holdTheLoop(4_000);

      return ok(null);
    }),
    implement(STARTS_LATE, async (_attempt, file) => {
      write(file, "the late body starts");

      return ok(null);
    }),
  ],
  workflows: [
    implement(RUNS_INLINE, async (ctx, file) => {
      const end = await ctx.runInlineStep(NEVER_STOPS_INLINE, file);

      return ok(end.kind === "COMPLETED" ? end.value : 0);
    }),
  ],
});
