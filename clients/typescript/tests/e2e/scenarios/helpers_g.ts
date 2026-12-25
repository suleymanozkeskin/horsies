// Shared reads of the scenarios that use schedules and overlapping intervals (the Python `helpers_g.py` parts that
// LIM-02, QUE-01, SCH-01 and SCH-02 call).

import assert from "node:assert/strict";

import * as H from "../../../horsies/src/index.ts";

import { STEP_BOUND, durationMs, waitUntil } from "./harness.ts";
import * as invariants from "./invariants.ts";
import { microsOf, type Micros } from "./time.ts";
import { Instant, isInstant } from "../../../horsies/src/engine/value_kinds.ts";

export type TimePoint = H.Instant | Micros;

function microsAt(value: TimePoint): Micros {
  return typeof value === "number" ? value : microsOf(value);
}

export function maxOverlap(intervals: readonly (readonly [TimePoint, TimePoint])[]): number {
  // The largest number of intervals that hold one instant. An interval that ends at an instant frees it for one that
  // begins at that instant: at equal times the end (-1) sorts before the start (+1).
  const points: [number, number][] = [];

  for (const [begin, end] of intervals) {
    points.push([microsAt(begin), 1]);
    points.push([microsAt(end), -1]);
  }

  points.sort((left, right) => (left[0] === right[0] ? left[1] - right[1] : left[0] - right[0]));
  let held = 0;
  let most = 0;

  for (const [, change] of points) {
    held += change;
    most = Math.max(most, held);
  }

  return most;
}

export const ONLY_ID_RANGE_CLOSED: ReadonlySet<string> = new Set(["ID_RANGE_CLOSED"]);
/** A fire time that the scheduler meets before the worker opens the id range of a new database is refused
 * `ID_RANGE_CLOSED` and stays refused. */

export async function historyOf(app: H.Horsies, name: string): Promise<H.Fire[]> {
  const entries: H.Fire[] = [];
  let after: H.PageCursor | undefined;

  for (let page = 0; page < invariants.PAGE_BOUND; page += 1) {
    const found = await app.schedules.fires(name, {
      pageSize: invariants.PAGE_SIZE,
      ...(after === undefined ? {} : { after }),
    });

    if (found.kind !== "FOUND") {
      throw new Error(`fires of ${name}: ${JSON.stringify(found)}`);
    }

    entries.push(...found.value.items);
    after = found.value.nextPage;

    if (after === undefined) {
      return [...entries].sort((left, right) => microsOf(left.fireTime) - microsOf(right.fireTime));
    }
  }

  throw new Error(`${name}: more than ${String(invariants.PAGE_BOUND)} pages of fires`);
}

export async function firesOf(
  app: H.Horsies,
  name: string,
  options: { readonly allowed?: ReadonlySet<string> } = {},
): Promise<H.FiredRun[]> {
  const allowed = options.allowed ?? ONLY_ID_RANGE_CLOSED;
  const entries = await historyOf(app, name);

  for (const entry of entries) {
    if (entry.kind === "FIRE_REFUSED") {
      assert.ok(allowed.has(entry.code), `${name}: ${JSON.stringify(entry)}`);
    }
  }

  return entries.filter((entry): entry is H.FiredRun => entry.kind === "FIRED_RUN");
}

export async function databaseTime(app: H.Horsies): Promise<H.Instant> {
  const read = await app.ops.databaseTime();

  assert.equal(read.kind, "FOUND", JSON.stringify(read));

  if (read.kind !== "FOUND") {
    throw new Error(JSON.stringify(read));
  }

  return read.value;
}

export async function passDatabaseTime(app: H.Horsies, span: H.Duration, what: string): Promise<H.Instant> {
  const until = microsOf(await databaseTime(app)) + durationMs(span) * 1_000;
  const bound = H.Duration.milliseconds(durationMs(span) + durationMs(STEP_BOUND));

  return await waitUntil(
    async () => {
      const now = await databaseTime(app);

      return microsOf(now) >= until ? now : undefined;
    },
    { bound, what },
  );
}

export async function waitFires(
  app: H.Horsies,
  name: string,
  count: number,
  options: { readonly allowed?: ReadonlySet<string> } = {},
): Promise<H.FiredRun[]> {
  try {
    return await waitUntil(
      async () => {
        const fires = await firesOf(app, name, options);

        return fires.length >= count ? fires : undefined;
      },
      { bound: STEP_BOUND, what: `${String(count)} fires of ${name}` },
    );
  } catch (error) {
    const state = await app.schedules.state(name);

    throw new Error(
      `${error instanceof Error ? error.message : String(error)}: ${JSON.stringify(await firesOf(app, name))}; state ${JSON.stringify(state)}`,
      { cause: error },
    );
  }
}

/** One text for a fire time, so that both sides of a key comparison use this one form. */
export function datetimeKey(value: Date | H.Instant): string {
  return (isInstant(value) ? value : Instant.fromDate(value)).toJSON();
}

export async function checkCatchUp(
  app: H.Horsies,
  target: { ref(id: H.WorkflowRunId): invariants.AnyWorkflowRunRef },
  firesAfter: readonly H.FiredRun[],
  lastBefore: H.Instant,
  step: H.Duration,
  catchUp: number,
  options: { readonly subject: string },
): Promise<void> {
  const { subject } = options;

  assert.ok(
    firesAfter.length >= catchUp,
    `${subject}: ${String(firesAfter.length)} fires after ${lastBefore.toJSON()}, catch-up ${String(catchUp)}`,
  );
  const madeAt: H.Instant[] = [];

  for (const fire of firesAfter) {
    const state = await app.state(target.ref(fire.run as H.WorkflowRunId));

    assert.equal(state.kind, "FOUND", JSON.stringify(state));

    if (state.kind !== "FOUND") {
      throw new Error(JSON.stringify(state));
    }

    madeAt.push(state.value.startedAt);
  }

  const stepMs = durationMs(step);
  const stepMicros = stepMs * 1_000;
  const firstAt = madeAt[0];

  assert.ok(firstAt !== undefined, `${subject}: no fires after ${lastBefore.toJSON()}`);
  const firstMicros = microsOf(firstAt);
  const madeMicros = madeAt.map((at) => microsOf(at));
  // A regular fire can follow within milliseconds of one step, so the due time tells the two apart, not the gap.
  const block = firesAfter.filter((fire) => microsOf(fire.fireTime) <= firstMicros);

  assert.equal(
    block.length,
    catchUp,
    `${subject}: ${String(block.length)} fires due at the first pass, catch-up ${String(catchUp)}: ${JSON.stringify(firesAfter)}`,
  );
  const lastOfBlockMicros = madeMicros[block.length - 1];

  assert.ok(
    lastOfBlockMicros !== undefined && lastOfBlockMicros - firstMicros < stepMicros / 2,
    `${subject}: the catch-up fires were not made in one pass: ${JSON.stringify(madeAt)}`,
  );
  const times = block.map((fire) => fire.fireTime);

  for (let index = 1; index < times.length; index += 1) {
    const later = times[index];
    const earlier = times[index - 1];

    assert.ok(later !== undefined && earlier !== undefined, `${subject}: missing fire time`);
    assert.equal(
      microsOf(later) - microsOf(earlier),
      stepMicros,
      `${subject}: the catch-up fire times ${JSON.stringify(times)} are not consecutive by ${String(stepMs / 1000)} s`,
    );
  }

  // The block holds the newest missed fire times: the first regular fire is one step after it.
  const regular = firesAfter[block.length];
  const newestTime = times[times.length - 1];

  assert.ok(regular !== undefined && newestTime !== undefined, `${subject}: no regular fire follows the block`);
  // guarantee: SC9
  assert.equal(microsOf(regular.fireTime) - microsOf(newestTime), stepMicros, `${subject}: gap after the catch-up block`);

  const firstTime = times[0];

  assert.ok(firstTime !== undefined, `${subject}: no first catch-up fire`);
  const missedBeforeBlock = Math.floor((microsOf(firstTime) - microsOf(lastBefore)) / stepMicros) - 1;

  assert.ok(
    missedBeforeBlock >= 1,
    `${subject}: the first catch-up fire ${firstTime.toDate().toISOString()} follows ${lastBefore.toJSON()}: nothing skipped`,
  );
  // Oldest first: the first run that the catch-up makes records the skipped count, so it is the oldest fire.
  // guarantee: SC9
  assert.equal(
    block[0]?.skippedBefore,
    missedBeforeBlock,
    `${subject}: skippedBefore ${String(block[0]?.skippedBefore)}, the ${String(missedBeforeBlock)} due fire times older than ${firstTime.toDate().toISOString()}`,
  );

  for (const fire of block.slice(1)) {
    assert.equal(fire.skippedBefore, 0, `${subject}: ${JSON.stringify(fire)}`);
  }
}
