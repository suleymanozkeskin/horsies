// Reads of every page of a run, and the invariant checks of the catalog.
//
// Each check reads public surfaces (the app's reads) and the ledger, and raises AssertionError naming the subject and
// the difference. Expected values come from the scenario's own specification, never from the reads under test.

import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";

import { WakeUpEndCode as WakeUpEndCodeValues } from "../../../horsies/src/_catalog/catalog.ts";
import * as H from "../../../horsies/src/index.ts";

import * as ledger from "./ledger.ts";

export const PAGE_SIZE = 1_000;
/** The largest page of a read (the API bound); a scenario's runs have far fewer events or steps. */

export const PAGE_BOUND = 100;
/** The most pages that one read follows: 100,000 items, far above any scenario; more is a defect of the read. */

export const FEED_END_BOUND = H.Duration.seconds(30);
export const FEED_END_BOUND_MS = FEED_END_BOUND.microseconds / 1000;
/** How long the feed read waits for the end event of a run whose end is already readable through `app.wait`: the end
 * event is written in the end transaction, so only a loaded machine can delay the read. */

export const FEED_READ_WAIT = H.Duration.seconds(1);
/** One read of the feed waits this long for events: the end event is already committed when this check runs. */

const ZERO_WAIT = H.Duration.microseconds(0);

export interface HistoryEntry {
  readonly at: Date;
  readonly event: H.WorkflowRunEvent;
}

export type AnyTaskRunRef = H.TaskRunRef<any, any, any>;

export type AnyWorkflowRunRef = H.DurableRunRef<any, any, any> | H.GraphRunRef<any, any>;

export type AnyGraphRunRef = H.GraphRunRef<any, any>;

export type AnyDurableRunRef = H.DurableRunRef<any, any, any>;

export type AnyTaskDefinition = H.TaskDefinition<any, any, any>;

export type AnyWorkflowDefinition =
  | H.DurableFunctionDefinition<any, any, any>
  | H.GraphDefinition<any, any>;

export interface WaitLike {
  readonly kind: string;
  readonly reason?: unknown;
  readonly state?: unknown;
  readonly value?: unknown;
}

export async function waitWorkflow(
  app: H.Horsies,
  run: AnyWorkflowRunRef | AnyTaskRunRef,
  maxWait: H.Duration,
): Promise<WaitLike> {
  const call = app.wait as unknown as (
    run: AnyWorkflowRunRef | AnyTaskRunRef,
    options: { readonly maxWait: H.Duration },
  ) => Promise<WaitLike>;

  return await call.call(app, run, { maxWait });
}

function idText(id: { toText(): string }): string {
  return id.toText();
}

function idRuntimeKind(id: { toText(): string }): string {
  const kind = (id as { readonly kind?: unknown }).kind;

  if (typeof kind === "string") {
    return kind;
  }

  const workerNumber = (id as { readonly _workerNumber?: unknown })._workerNumber;

  if (typeof workerNumber === "number") {
    return `WORKER_ID:${String(workerNumber)}`;
  }

  const text = id.toText();

  return `TEXT_ID:${text.split("_")[0] ?? ""}`;
}

export function isSameId(left: { toText(): string }, right: { toText(): string }): boolean {
  return idRuntimeKind(left) === idRuntimeKind(right) && idText(left) === idText(right);
}

/** Compare two ID lists as unordered sets of typed IDs (sorted by canonical text only to align pairs). */
export function assertSameIds(
  actual: readonly { toText(): string }[],
  expected: readonly { toText(): string }[],
  subject: string,
): void {
  assert.equal(actual.length, expected.length, `${subject}: ${String(actual.length)} ids, expected ${String(expected.length)}`);
  const orderedActual = [...actual].sort((left, right) => left.toText().localeCompare(right.toText()));
  const orderedExpected = [...expected].sort((left, right) => left.toText().localeCompare(right.toText()));

  for (let index = 0; index < orderedActual.length; index += 1) {
    const left = orderedActual[index];
    const right = orderedExpected[index];

    assert.ok(
      left !== undefined && right !== undefined && isSameId(left, right),
      `${subject}: id ${JSON.stringify(left?.toText())} is not the typed id ${JSON.stringify(right?.toText())}`,
    );
  }
}

/** Whether two ID lists hold the same typed IDs, each matched once, in any order. */
export function sameIdSet(left: Iterable<{ toText(): string }>, right: Iterable<{ toText(): string }>): boolean {
  const first = [...left];
  const second = [...right];

  if (first.length !== second.length) {
    return false;
  }

  const used = new Set<number>();

  for (const item of first) {
    const index = second.findIndex((other, position) => !used.has(position) && isSameId(item, other));

    if (index < 0) {
      return false;
    }

    used.add(index);
  }

  return true;
}

/** The key of a pair of texts (a body and its key, an effect and its key) as a map key that cannot collide. */
export function pairKey(first: string, second: string): string {
  return JSON.stringify([first, second]);
}

/** Read a pair key made by `pairKey`; a key that is not a pair of texts is a defect of the caller. */
export function decodePairKey(key: string): readonly [string, string] {
  const parsed: unknown = JSON.parse(key);

  assert.ok(
    Array.isArray(parsed) && parsed.length === 2 && typeof parsed[0] === "string" && typeof parsed[1] === "string",
    `not a pair key: ${JSON.stringify(key)}`,
  );

  return [parsed[0] as string, parsed[1] as string];
}

function timeOf(value: unknown, subject: string): Date {
  assert.ok(value instanceof Date && !Number.isNaN(value.getTime()), `${subject}: expected a valid Date, got ${String(value)}`);

  return value;
}

function millis(value: Date): number {
  return value.getTime();
}

function sorted(values: Iterable<string>): string[] {
  return [...values].sort();
}

function sortedNumber(values: Iterable<number>): number[] {
  return [...values].sort((left, right) => left - right);
}

export async function history(app: H.Horsies, run: AnyWorkflowRunRef): Promise<HistoryEntry[]> {
  const events: HistoryEntry[] = [];
  let after: H.PageCursor | undefined;

  for (let page = 0; page < PAGE_BOUND; page += 1) {
    const found = await app.history(run, {
      pageSize: PAGE_SIZE,
      ...(after === undefined ? {} : { after }),
    });

    assert.equal(found.kind, "FOUND", `history of ${idText(run.id)}: ${JSON.stringify(found)}`);

    if (found.kind !== "FOUND") {
      throw new Error(`history of ${idText(run.id)}: ${JSON.stringify(found)}`);
    }

    events.push(...found.value.items);
    after = found.value.nextPage;

    if (after === undefined) {
      return events;
    }
  }

  assert.fail(`history of ${idText(run.id)}: more than ${String(PAGE_BOUND)} pages`);
}

export async function steps(app: H.Horsies, run: AnyWorkflowRunRef): Promise<H.StepFacts[]> {
  const facts: H.StepFacts[] = [];
  let after: H.PageCursor | undefined;

  for (let page = 0; page < PAGE_BOUND; page += 1) {
    const found = await app.steps(run as AnyGraphRunRef, {
      pageSize: PAGE_SIZE,
      ...(after === undefined ? {} : { after }),
    });

    if (found.kind === "NOT_READ" && (found.reason as { readonly kind: string }).kind === "GRAPH_NOT_BUILT_YET") {
      return [];
    }

    assert.equal(found.kind, "FOUND", `steps of ${idText(run.id)}: ${JSON.stringify(found)}`);

    if (found.kind !== "FOUND") {
      throw new Error(`steps of ${idText(run.id)}: ${JSON.stringify(found)}`);
    }

    facts.push(...found.value.items);
    after = found.value.nextPage;

    if (after === undefined) {
      return facts;
    }
  }

  assert.fail(`steps of ${idText(run.id)}: more than ${String(PAGE_BOUND)} pages`);
}

export async function attempts(app: H.Horsies, run: AnyTaskRunRef): Promise<H.AttemptFacts[]> {
  const found = await app.attempts(run);

  assert.equal(found.kind, "FOUND", `attempts of ${idText(run.id)}: ${JSON.stringify(found)}`);

  if (found.kind !== "FOUND") {
    throw new Error(`attempts of ${idText(run.id)}: ${JSON.stringify(found)}`);
  }

  return [...found.value];
}

export function eventsOf<K extends H.WorkflowRunEvent["kind"]>(
  events: readonly HistoryEntry[],
  kind: K,
): Extract<H.WorkflowRunEvent, { readonly kind: K }>[] {
  return events
    .map((entry) => entry.event)
    .filter((event): event is Extract<H.WorkflowRunEvent, { readonly kind: K }> => event.kind === kind);
}

export async function stepRunId(
  app: H.Horsies,
  run: AnyWorkflowRunRef,
  step: number | string,
  definition: unknown,
): Promise<H.TaskRunId | H.WorkflowRunId | undefined> {
  const readStep = app.step as unknown as (
    run: AnyWorkflowRunRef,
    step: number | string,
    definition: unknown,
  ) => Promise<{ readonly kind: string; readonly value?: { readonly facts: H.StepFacts } }>;

  const found = await readStep(run, step, definition);

  if (found.kind !== "FOUND" || found.value === undefined) {
    return undefined;
  }

  const facts = found.value.facts;

  if ("run" in facts) {
    return facts.run.kind === "RUN" ? facts.run.run : undefined;
  }

  return undefined;
}

// --- Invariants

export async function checkEffectsOnce(
  url: string,
  expected: Readonly<Record<string, ReadonlySet<string>>>,
): Promise<void> {
  const applied = new Map<string, Set<string>>();

  for (const effect of await ledger.effects(url)) {
    const keys = applied.get(effect.effect) ?? new Set<string>();

    keys.add(effect.key);
    applied.set(effect.effect, keys);
  }

  const wanted = new Map<string, Set<string>>();

  for (const [effect, keys] of Object.entries(expected)) {
    if (keys.size > 0) {
      wanted.set(effect, new Set(keys));
    }
  }

  assert.deepEqual(
    sorted([...applied.keys()]),
    sorted([...wanted.keys()]),
    `effects: applied ${JSON.stringify(Object.fromEntries(applied))}, expected ${JSON.stringify(Object.fromEntries(wanted))}`,
  );

  for (const [effect, keys] of wanted) {
    assert.deepEqual(
      sorted(applied.get(effect) ?? []),
      sorted(keys),
      `effects: applied ${JSON.stringify(Object.fromEntries(applied))}, expected ${JSON.stringify(Object.fromEntries(wanted))}`,
    );
  }

  const repeats = await ledger.repeats(url);

  assert.deepEqual(repeats, [], `effects applied a second time: ${JSON.stringify(repeats)}`);
}

/** One expected body-start count, as a list item (the record form keys the same count by `pairKey(body, key)`). */
export interface ExpectedBodyStart {
  readonly body: string;
  readonly key: string;
  readonly count: number;
}

function bodyStartRecord(expected: readonly ExpectedBodyStart[]): Record<string, number> {
  const wanted: Record<string, number> = {};

  for (const item of expected) {
    const label = pairKey(item.body, item.key);

    assert.ok(!(label in wanted), `two expected counts for ${item.body} ${item.key}`);
    wanted[label] = item.count;
  }

  return wanted;
}

export async function checkBodyStarts(
  url: string,
  expectedStarts: Readonly<Record<string, number>> | readonly ExpectedBodyStart[],
): Promise<void> {
  const expected = Array.isArray(expectedStarts)
    ? bodyStartRecord(expectedStarts as readonly ExpectedBodyStart[])
    : expectedStarts as Readonly<Record<string, number>>;

  const counted = new Map<string, number>();

  for (const start of await ledger.bodyStarts(url)) {
    const label = pairKey(start.body, start.key);

    counted.set(label, (counted.get(label) ?? 0) + 1);
  }

  assert.deepEqual(
    Object.fromEntries([...counted.entries()].sort(([left], [right]) => left.localeCompare(right))),
    Object.fromEntries(Object.entries(expected).sort(([left], [right]) => left.localeCompare(right))),
    `body starts: ${JSON.stringify(Object.fromEntries(counted))}, expected ${JSON.stringify(expected)}`,
  );
}

export async function checkTokensGrow(
  url: string,
  body: string,
  options: {
    readonly attempts?: readonly (readonly H.AttemptFacts[])[];
    readonly attemptsByKey?: Readonly<Record<string, readonly H.AttemptFacts[]>>;
  } = {},
): Promise<void> {
  const byKey = new Map<string, ledger.BodyStart[]>();

  for (const start of await ledger.bodyStarts(url, body)) {
    const list = byKey.get(start.key) ?? [];

    list.push(start);
    byKey.set(start.key, list);
  }

  for (const [key, starts] of byKey) {
    const ordered = [...starts].sort((left, right) => left.attempt - right.attempt);
    const tokens = ordered.map((start) => start.fencingToken);

    assert.deepEqual(tokens, [...new Set(tokens)].sort((left, right) => left - right), `${body} ${key}: fencing tokens ${JSON.stringify(tokens)} do not strictly grow`);

    const attemptsSeen = ordered.map((start) => start.attempt);

    assert.deepEqual(
      attemptsSeen,
      [...new Set(attemptsSeen)].sort((left, right) => left - right),
      `${body} ${key}: body starts ${JSON.stringify(attemptsSeen)} repeat an attempt`,
    );

    for (let index = 0; index + 1 < ordered.length; index += 1) {
      const earlier = ordered[index];
      const later = ordered[index + 1];

      if (earlier === undefined || later === undefined) {
        continue;
      }

      assert.ok(
        millis(earlier.startedAt) <= millis(later.startedAt),
        `${body} ${key}: attempt ${String(later.attempt)} body started at ${later.startedAt.toISOString()}, before attempt ${String(earlier.attempt)} body at ${earlier.startedAt.toISOString()}`,
      );
    }
  }

  for (const facts of options.attempts ?? []) {
    checkAttemptSequence(facts, { subject: `${body} attempts` });
  }

  for (const [key, facts] of Object.entries(options.attemptsByKey ?? {})) {
    checkAttemptSequence(facts, { subject: `${body} ${key} attempts` });
    const starts = byKey.get(key);

    if (starts !== undefined) {
      checkAttemptStarts(starts, facts, { subject: `${body} ${key}` });
    }
  }
}

export const LOSS_ATTEMPT_CODES: ReadonlySet<H.BuiltInCode | H.DeadlineCause> = new Set<H.BuiltInCode | H.DeadlineCause>([
  "ATTEMPT_LOST_WITH_WORKER",
  "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
  "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS",
  "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED",
  "ATTEMPT_LOST_AT_WORKER_SHUTDOWN",
  "ATTEMPT_LOST_SEAT_LEASE_EXPIRED",
  "ATTEMPT_LOST_SEAT_DEFECT",
  "NEIGHBOUR_BLOCKED_LOOP",
  "NEIGHBOUR_STUCK",
]);
/** The attempt end codes that a process loss ended; the process of such an attempt is gone when its end is written. */

export function checkAttemptStarts(
  starts: readonly ledger.BodyStart[],
  facts: readonly H.AttemptFacts[],
  options: { readonly subject: string },
): void {
  const { subject } = options;
  const ordered = [...starts].sort((left, right) => left.attempt - right.attempt);
  const numbers = new Set(facts.map((attempt) => attempt.number));

  for (const start of ordered) {
    assert.ok(
      numbers.has(start.attempt),
      `${subject}: body start attempt ${String(start.attempt)} is not an attempt of the run: ${JSON.stringify(facts)}`,
    );
  }

  const byAttempt = new Map(ordered.map((start) => [start.attempt, start]));

  for (let index = 0; index + 1 < facts.length; index += 1) {
    const previous = facts[index];
    const current = facts[index + 1];

    if (previous === undefined || current === undefined) {
      continue;
    }

    if (previous.kind !== "ENDED" || previous.number === current.number) {
      continue;
    }

    const previousEnd = timeOf(previous.end.endedAt, `${subject}: attempt ${String(previous.number)} endedAt`);
    const currentClaimed = timeOf(current.claimedAt, `${subject}: attempt ${String(current.number)} claimedAt`);

    assert.ok(
      millis(currentClaimed) >= millis(previousEnd),
      `${subject}: attempt ${String(current.number)} was claimed at ${currentClaimed.toISOString()}, `
        + `before attempt ${String(previous.number)} ended at ${previousEnd.toISOString()}`,
    );
    const previousStart = byAttempt.get(previous.number);
    const currentStart = byAttempt.get(current.number);

    if (previousStart === undefined || currentStart === undefined) {
      continue;
    }

    assert.ok(
      millis(currentStart.startedAt) >= millis(previousEnd),
      `${subject}: attempt ${String(current.number)} body started at ${currentStart.startedAt.toISOString()}, `
        + `before attempt ${String(previous.number)} ended at ${previousEnd.toISOString()}`,
    );

    const loss = previous.end.kind === "ATTEMPT_ENDED_BY_HORSIES"
      && LOSS_ATTEMPT_CODES.has(previous.end.code)
      && (previous.end.endedBy === "RECOVERY" || previous.end.endedBy === "WORKER");

    if (loss) {
      assert.notEqual(
        currentStart.pid,
        previousStart.pid,
        `${subject}: attempt ${String(current.number)} body ran in process ${String(currentStart.pid)}, `
          + `the process of the lost attempt ${String(previous.number)} (${String(previousStart.pid)}) was not gone`,
      );
    }
  }
}

export async function checkNoStuckRun(app: H.Horsies): Promise<void> {
  const live = await app.ops.listRuns(H.RunFilter.liveTaskRuns(), { pageSize: PAGE_SIZE });

  assert.equal(live.kind, "FOUND", JSON.stringify(live));

  if (live.kind !== "FOUND") {
    throw new Error(JSON.stringify(live));
  }

  assert.equal(live.value.items.length, 0, `task runs still claimed or running: ${JSON.stringify(live.value.items)}`);

  for (const code of ["ACTIVE", "ENDING", "PAUSED", "QUARANTINED"] as const) {
    const found = await app.ops.listRuns(H.RunFilter.workflowRuns({ state: code }), { pageSize: PAGE_SIZE });

    assert.equal(found.kind, "FOUND", JSON.stringify(found));

    if (found.kind !== "FOUND") {
      throw new Error(JSON.stringify(found));
    }

    assert.equal(found.value.items.length, 0, `workflow runs still ${code}: ${JSON.stringify(found.value.items)}`);
  }

  const waiting = await app.ops.listRuns(H.RunFilter.taskRuns({ state: "WAITING" }), { pageSize: PAGE_SIZE });

  assert.equal(waiting.kind, "FOUND", JSON.stringify(waiting));

  if (waiting.kind !== "FOUND") {
    throw new Error(JSON.stringify(waiting));
  }

  assert.equal(waiting.value.items.length, 0, `task runs still waiting: ${JSON.stringify(waiting.value.items)}`);
}

export const SignalResolution = {
  CONSUMED: "CONSUMED",
  NOT_CONSUMED_AT_END: "NOT_CONSUMED_AT_END",
} as const;

export type SignalResolution = (typeof SignalResolution)[keyof typeof SignalResolution];
/** How one accepted signal resolves: consumed by a wait, or left in the buffer at the end. */

type ExpectedSignal = readonly [H.SignalDelivery, SignalResolution];

export async function checkSignalsOnce(
  app: H.Horsies,
  run: AnyWorkflowRunRef,
  expected: readonly ExpectedSignal[],
): Promise<void> {
  const events = await history(app, run);
  const acceptedEvents = eventsOf(events, "SIGNAL_ACCEPTED_EVENT");
  const accepted = acceptedEvents.map((event) => event.delivery);
  const expectedDeliveries = expected.map(([delivery]) => delivery);

  assert.deepEqual(
    accepted,
    expectedDeliveries,
    `${idText(run.id)}: accepted ${JSON.stringify(accepted)}, expected ${JSON.stringify(expectedDeliveries)}`,
  );

  const expectedConsumed = new Map<string, number>();
  const expectedLeft = new Map<string, number>();

  for (let index = 0; index < expected.length; index += 1) {
    const item = expected[index];
    const event = acceptedEvents[index];

    if (item === undefined || event === undefined) {
      continue;
    }

    const resolution = item[1];

    switch (resolution) {
      case SignalResolution.CONSUMED:
        expectedConsumed.set(event.signal, (expectedConsumed.get(event.signal) ?? 0) + 1);
        break;
      case SignalResolution.NOT_CONSUMED_AT_END:
        expectedLeft.set(event.signal, (expectedLeft.get(event.signal) ?? 0) + 1);
        break;
    }
  }

  const acceptedByName = new Map<string, number>();
  const consumedByName = new Map<string, number>();
  const leftByName = new Map<string, number>();
  const consumed: Extract<H.WorkflowRunEvent, { readonly kind: "SIGNAL_CONSUMED_EVENT" }>[] = [];

  for (const entry of events) {
    const event = entry.event;

    switch (event.kind) {
      case "SIGNAL_ACCEPTED_EVENT":
        acceptedByName.set(event.signal, (acceptedByName.get(event.signal) ?? 0) + 1);
        break;
      case "SIGNAL_CONSUMED_EVENT": {
        const acceptedCount = acceptedByName.get(event.signal) ?? 0;
        const consumedCount = consumedByName.get(event.signal) ?? 0;
        const leftCount = leftByName.get(event.signal) ?? 0;

        assert.ok(
          acceptedCount > consumedCount + leftCount,
          `${idText(run.id)}: SignalConsumed for signal ${JSON.stringify(event.signal)} has no earlier accepted signal: ${JSON.stringify(event)}`,
        );
        consumedByName.set(event.signal, consumedCount + 1);
        consumed.push(event);
        break;
      }

      case "SIGNAL_NOT_CONSUMED_AT_END_EVENT": {
        const acceptedCount = acceptedByName.get(event.signal) ?? 0;
        const consumedCount = consumedByName.get(event.signal) ?? 0;
        const leftCount = leftByName.get(event.signal) ?? 0;

        assert.ok(
          acceptedCount > consumedCount + leftCount,
          `${idText(run.id)}: SignalNotConsumedAtEnd for signal ${JSON.stringify(event.signal)} has no earlier accepted signal: ${JSON.stringify(event)}`,
        );
        leftByName.set(event.signal, leftCount + 1);
        break;
      }

      case "CHILD_STEP_RELEASED_EVENT":
      case "COMMAND_APPLIED_EVENT":
      case "DUPLICATE_INBOX_ITEM_DROPPED_EVENT":
      case "END_HOOK_NOT_STARTED_EVENT":
      case "END_REQUESTED_EVENT":
      case "STEP_RECORDED_EVENT":
      case "VERSION_MOVE_REFUSED_EVENT":
      case "VERSION_MOVED_EVENT":
      case "WAKE_UP_ENDED_EVENT":
      case "WORKFLOW_RUN_ENDED_EVENT":
      case "WORKFLOW_RUN_QUARANTINED_EVENT":
      case "WORKFLOW_RUN_STARTED_EVENT":
      case "WORKFLOW_RUN_STATE_CHANGED_EVENT":
        break;
    }
  }

  assert.deepEqual(
    sortedCounts(consumedByName),
    sortedCounts(expectedConsumed),
    `${idText(run.id)}: consumed ${countsText(consumedByName)}, expected ${countsText(expectedConsumed)}`,
  );
  assert.deepEqual(
    sortedCounts(leftByName),
    sortedCounts(expectedLeft),
    `${idText(run.id)}: left at end ${countsText(leftByName)}, expected ${countsText(expectedLeft)}`,
  );

  for (const [name, count] of acceptedByName) {
    const resolved = (consumedByName.get(name) ?? 0) + (leftByName.get(name) ?? 0);

    assert.equal(
      resolved,
      count,
      `${idText(run.id)}: ${String(count)} accepted ${JSON.stringify(name)} signals, ${String(resolved)} resolved`,
    );
  }

  const steps = consumed.map((event) => event.step);

  assert.equal(new Set(steps).size, consumed.length, `${idText(run.id)}: one step consumed two signals: ${JSON.stringify(consumed)}`);
}

function sortedCounts(counts: ReadonlyMap<string, number>): Record<string, number> {
  return Object.fromEntries([...counts.entries()].sort(([left], [right]) => left.localeCompare(right)));
}

function countsText(counts: ReadonlyMap<string, number>): string {
  return JSON.stringify(sortedCounts(counts));
}

export async function endEvent(app: H.Horsies, run: AnyWorkflowRunRef): Promise<H.WorkflowRunEndedEvent> {
  const ends = eventsOf(await history(app, run), "WORKFLOW_RUN_ENDED_EVENT");

  assert.equal(ends.length, 1, `${idText(run.id)}: ${String(ends.length)} end events`);

  const first = ends[0];

  if (first === undefined) {
    throw new Error(`${idText(run.id)}: no end event`);
  }

  return first;
}

export async function feedEndEvent(app: H.Horsies, run: AnyWorkflowRunRef): Promise<H.WorkflowRunEndedEvent> {
  const reader = `oc1-feed-${randomUUID().replaceAll("-", "")}`;

  const registered = await app.feed.register(reader, {
    start: "OLDEST",
    maxLag: H.Duration.minutes(5),
  });

  let position: H.FeedPosition;

  if (registered.kind === "READER_REGISTERED" || registered.kind === "READER_ALREADY_REGISTERED") {
    position = registered.position;
  } else {
    assert.fail(`${idText(run.id)}: feed reader ${reader} not registered: ${JSON.stringify(registered)}`);
  }

  try {
    const deadline = performance.now() + FEED_END_BOUND_MS;

    for (;;) {
      const read = await app.feed.read(reader, { after: position, maxWait: FEED_READ_WAIT });

      if (read.kind === "FEED_WINDOW") {
        position = read.lastPosition;

        const ends = read.events
          .map((item) => item.event)
          .filter(
            (event): event is H.WorkflowRunEndedEvent =>
              event.kind === "WORKFLOW_RUN_ENDED_EVENT" && isSameId(event.run, run.id),
          );

        if (ends.length > 1) {
          assert.fail(`${idText(run.id)}: ${String(ends.length)} end events in the feed: ${JSON.stringify(ends)}`);
        }

        const found = ends[0];

        if (found !== undefined) {
          return found;
        }
      } else if (read.kind === "FEED_EMPTY") {
        position = read.position;
      } else {
        assert.fail(`${idText(run.id)}: feed read failed: ${JSON.stringify(read)}`);
      }

      if (performance.now() >= deadline) {
        assert.fail(`${idText(run.id)}: no end event in the feed within ${String(FEED_END_BOUND_MS / 1000)} s`);
      }
    }
  } finally {
    const removed = await app.feed.unregister(reader);

    assert.ok(
      removed.kind === "READER_REMOVED" || removed.kind === "READER_ALREADY_ABSENT",
      `feed reader ${reader} not unregistered: ${JSON.stringify(removed)}`,
    );
  }
}

export async function checkFeedEnd(
  app: H.Horsies,
  run: AnyWorkflowRunRef,
  historyEnd: H.WorkflowRunEndedEvent,
): Promise<void> {
  const feedEnd = await feedEndEvent(app, run);

  assert.deepEqual(
    feedEnd.ended,
    historyEnd.ended,
    `${idText(run.id)}: feed end ${JSON.stringify(feedEnd.ended)}, history end ${JSON.stringify(historyEnd.ended)}`,
  );
}

export const GRAPH_STEP_END_STATES: ReadonlySet<H.StepStateCode> = new Set([
  "SUCCEEDED",
  "FAILED",
  "SKIPPED",
  "CANCELLED",
  "RELEASED",
]);
/** StepRecorded states that end a graph node step. */

export async function checkGraphEndOrder(app: H.Horsies, run: AnyGraphRunRef): Promise<void> {
  const events = await history(app, run);

  const ends = events.filter(
    (entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT" && isSameId(entry.event.run, run.id),
  );

  assert.equal(ends.length, 1, `${idText(run.id)}: ${String(ends.length)} end events`);

  const endEntry = ends[0];

  if (endEntry === undefined) {
    throw new Error(`${idText(run.id)}: no end event`);
  }

  const endAt = endEntry.at;

  const stepEvents = events.filter(
    (entry): entry is HistoryEntry & { readonly event: H.StepRecordedEvent } =>
      entry.event.kind === "STEP_RECORDED_EVENT" && isSameId(entry.event.run, run.id),
  );

  for (const step of await steps(app, run)) {
    const subject = `${idText(run.id)} node ${String(step.number)} (${step.node ?? ""})`;
    const open = step.state === "PENDING" || step.state === "READY" || step.state === "STARTED";

    assert.ok(!open, `${subject} is open at the run end: ${JSON.stringify(step)}`);

    const terminalTimes = stepEvents
      .filter((entry) => entry.event.step === step.number && GRAPH_STEP_END_STATES.has(entry.event.state))
      .map((entry) => entry.at);

    if (terminalTimes.length > 0) {
      const latest = Math.max(...terminalTimes.map((at) => millis(at)));

      assert.ok(
        latest <= millis(endAt),
        `${subject} step ended at ${new Date(latest).toISOString()}, after the run end at ${endAt.toISOString()}`,
      );
    }

    if (step.state === "RELEASED") {
      assert.ok(
        millis(step.releasedAt) <= millis(endAt),
        `${subject} released at ${step.releasedAt.toISOString()}, after the run end at ${endAt.toISOString()}`,
      );
    } else if (step.state === "ENDED") {
      if (step.kind === "TASK") {
        if (step.run.kind === "RUN") {
          const facts = await attempts(app, H.TaskRunRef.ofId(step.run.run as H.TaskRunId));

          for (const attempt of facts) {
            const began = (attempt as { readonly beganAt?: Date | undefined }).beganAt;

            if (began !== undefined) {
              const at = timeOf(began, `${subject} attempt ${String(attempt.number)} beganAt`);

              assert.ok(
                millis(at) <= millis(endAt),
                `${subject} attempt ${String(attempt.number)} began at ${at.toISOString()}, after the run end at ${endAt.toISOString()}`,
              );
            }
          }

          const last = facts[facts.length - 1];

          if (last !== undefined) {
            assert.equal(last.kind, "ENDED", `${subject}: last attempt is not ended at the run end: ${JSON.stringify(last)}`);

            if (last.kind === "ENDED") {
              assert.ok(
                millis(last.end.endedAt) <= millis(endAt),
                `${subject}: last attempt ended at ${last.end.endedAt.toISOString()}, after the run end at ${endAt.toISOString()}`,
              );
            }
          }
        }
      } else {
        assert.ok(terminalTimes.length > 0, `${subject}: no step end event in the history for ended step ${JSON.stringify(step)}`);
      }
    } else if (step.state === "SKIPPED") {
      if (step.kind !== "TASK") {
        assert.ok(terminalTimes.length > 0, `${subject}: no skipped step event in the history for step ${JSON.stringify(step)}`);
      }
    } else {
      assert.fail(`${subject}: unexpected step facts ${JSON.stringify(step)}`);
    }
  }
}

export async function checkWorkflowEnd(
  app: H.Horsies,
  run: AnyWorkflowRunRef,
  end: H.RunEndKind,
  outcome: unknown,
): Promise<void> {
  const waited = await waitWorkflow(app, run, ZERO_WAIT);

  assert.deepEqual(waited, outcome, `${idText(run.id)}: wait read ${JSON.stringify(waited)}, expected ${JSON.stringify(outcome)}`);

  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind !== "FOUND") {
    throw new Error(JSON.stringify(state));
  }

  assert.ok(
    state.value.state.kind === "ENDED" && state.value.state.end === end,
    `${idText(run.id)}: state ${JSON.stringify(state.value.state)}, expected ${end}`,
  );

  const event = await endEvent(app, run);

  assert.equal(event.ended.end, end, `${idText(run.id)}: end event ${JSON.stringify(event)}, expected ${end}`);
  await checkFeedEnd(app, run, event);

  if (run.form === "GRAPH") {
    await checkGraphEndOrder(app, run);
  }
}

export function checkAttemptSequence(
  facts: readonly H.AttemptFacts[],
  options: { readonly subject: string },
): void {
  if (facts.length === 0) {
    return;
  }

  const { subject } = options;
  let previousEnd: Date | undefined;
  let previousNumber: number | undefined;
  let previousWorker: H.WorkerId | undefined;
  let previousRecoveryLoss = false;

  for (const attempt of facts) {
    const number = attempt.number;

    assert.equal(Number.isInteger(number), true, `${subject}: attempt without a number: ${JSON.stringify(attempt)}`);

    if (previousNumber !== undefined) {
      assert.ok(number >= previousNumber, `${subject}: attempt ${String(number)} follows attempt ${String(previousNumber)}`);
    }

    previousNumber = number;
    const claimed = timeOf(attempt.claimedAt, `${subject}: attempt ${String(number)} claimedAt`);
    const began = (attempt as { readonly beganAt?: Date | undefined }).beganAt;
    let ended: Date;

    if (attempt.kind === "ENDED") {
      ended = timeOf(attempt.end.endedAt, `${subject}: attempt ${String(number)} endedAt`);
    } else if (attempt.kind === "RELEASED_AT_DRAIN") {
      ended = timeOf(attempt.releasedAt, `${subject}: attempt ${String(number)} releasedAt`);
    } else {
      assert.fail(`${subject}: attempt ${String(number)} is not ended: ${JSON.stringify(attempt)}`);
    }

    assert.ok(
      millis(claimed) <= millis(ended),
      `${subject}: attempt ${String(number)} ended at ${ended.toISOString()}, before its claim at ${claimed.toISOString()}`,
    );

    if (began !== undefined) {
      const beganAt = timeOf(began, `${subject}: attempt ${String(number)} beganAt`);

      assert.ok(
        millis(claimed) <= millis(beganAt),
        `${subject}: attempt ${String(number)} began at ${beganAt.toISOString()}, before its claim at ${claimed.toISOString()}`,
      );
      assert.ok(
        millis(beganAt) <= millis(ended),
        `${subject}: attempt ${String(number)} ended at ${ended.toISOString()}, before it began at ${beganAt.toISOString()}`,
      );
    }

    if (previousEnd !== undefined) {
      assert.ok(
        millis(claimed) >= millis(previousEnd),
        `${subject}: attempt ${String(number)} claimed at ${claimed.toISOString()}, before attempt ${String(number - 1)} ended at ${previousEnd.toISOString()}`,
      );

      if (began !== undefined) {
        assert.ok(
          millis(began) >= millis(previousEnd),
          `${subject}: attempt ${String(number)} began at ${began.toISOString()}, before attempt ${String(number - 1)} ended at ${previousEnd.toISOString()}`,
        );
      }

      if (previousRecoveryLoss && previousWorker !== undefined) {
        assert.ok(
          !isSameId(attempt.worker, previousWorker),
          `${subject}: attempt ${String(number)} ran on worker ${idText(attempt.worker)}, the worker of the lost attempt ${String(number - 1)} was not gone`,
        );
      }
    }

    previousEnd = ended;
    previousWorker = attempt.worker;
    previousRecoveryLoss = attempt.kind === "ENDED"
      && attempt.end.kind === "ATTEMPT_ENDED_BY_HORSIES"
      && attempt.end.endedBy === "RECOVERY";
  }
}

export function checkLostThenRetried(
  facts: readonly H.AttemptFacts[],
  options: { readonly worker: H.WorkerId; readonly subject: string; readonly lastCompleted?: boolean },
): number {
  const { worker, subject } = options;
  const lastCompleted = options.lastCompleted ?? true;

  assert.ok(facts.length > 0, `${subject}: no attempts`);
  checkAttemptSequence(facts, { subject });

  let lost = 0;
  const earlier = facts.slice(0, -1);

  for (const attempt of earlier) {
    assert.equal(attempt.kind, "ENDED", `${subject}: an earlier attempt is not ended: ${JSON.stringify(attempt)}`);

    if (attempt.kind !== "ENDED") {
      continue;
    }

    const end = attempt.end;

    if (end.kind === "ATTEMPT_ENDED_BY_HORSIES" && end.code === "ATTEMPT_LOST_WITH_WORKER") {
      assert.equal(end.endedBy, "RECOVERY", `${subject}: loss not ended by recovery: ${JSON.stringify(attempt)}`);
      assert.ok(isSameId(attempt.worker, worker), `${subject}: loss on ${idText(attempt.worker)}, the killed worker is ${idText(worker)}`);
      lost += 1;
    }
  }

  const last = facts[facts.length - 1];

  assert.ok(last !== undefined, `${subject}: no last attempt`);
  assert.equal(last.kind, "ENDED", `${subject}: the last attempt is not ended: ${JSON.stringify(last)}`);

  if (last.kind === "ENDED") {
    assert.ok(
      !(last.end.kind === "ATTEMPT_ENDED_BY_HORSIES" && last.end.code === "ATTEMPT_LOST_WITH_WORKER"),
      `${subject}: the last attempt is a loss: ${JSON.stringify(last)}`,
    );

    if (lastCompleted) {
      assert.equal(last.end.kind, "ATTEMPT_COMPLETED", `${subject}: the last attempt did not complete: ${JSON.stringify(last)}`);
    } else {
      assert.notEqual(
        last.end.kind,
        "ATTEMPT_COMPLETED",
        `${subject}: the last attempt completed, expected a failure end: ${JSON.stringify(last)}`,
      );
    }
  }

  return lost;
}

export const NON_LOSS_WAKE_UP_ENDS: ReadonlySet<H.WakeUpEndCode> = new Set([
  "SUSPENDED",
  "RE_ARMED",
  "YIELDED",
  "WORKFLOW_RUN_ENDED",
  "QUARANTINED_WORKFLOW_RUN",
  "NEW_SEGMENT",
  "WORKER_SHUTDOWN_DRAIN_BOUND",
]);
/** Wake-up ends that are normal progress, not a fault or a loss. */

const ALL_WAKE_UP_END_CODES: readonly H.WakeUpEndCode[] = Object.values(WakeUpEndCodeValues);

export const WAKE_UP_LOSS_CODES: ReadonlySet<H.WakeUpEndCode> = new Set(
  ALL_WAKE_UP_END_CODES.filter((code) => !NON_LOSS_WAKE_UP_ENDS.has(code)),
);
/** The wake-up end codes that are loss or fault codes; a kill may end a wake-up only with the expected code. */

export function attemptCodeForWakeUp(code: H.WakeUpEndCode): H.BuiltInCode | undefined {
  switch (code) {
    case "WORKER_LOST":
      return "ATTEMPT_LOST_WITH_WORKER";
    case "LOST_WITH_SHARED_CHILD_PROCESS":
      return "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS";
    case "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS":
      return "ATTEMPT_CRASHED_ITS_CHILD_PROCESS";
    case "KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP":
      return "NEIGHBOUR_BLOCKED_LOOP";
    case "BLOCKED_SHARED_EVENT_LOOP":
      return "TASK_BLOCKED_EVENT_LOOP";
    case "STUCK_CHILD_KILLED":
      return "NEIGHBOUR_STUCK";
    case "LOST_IN_REUSED_CHILD_PROCESS":
      return "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED";
    // The other ends lose no attempt of an inline step with the wake-up (Python `attempt_code_for_wake_up`: None).
    case "END_NOT_RECORDED":
    case "KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT":
    case "NEW_SEGMENT":
    case "QUARANTINED_WORKFLOW_RUN":
    case "RE_ARMED":
    case "SEAT_DEFECT":
    case "SEAT_OCCUPANT_LEASE_EXPIRED":
    case "SUSPENDED":
    case "TIME_LIMIT_ALONE_IN_OWN_CODE":
    case "TIME_LIMIT_IN_DATABASE_CALL":
    case "TIME_LIMIT_ON_SHARED_SEAT":
    case "WORKER_SHUTDOWN_DRAIN_BOUND":
    case "WORKFLOW_RUN_ENDED":
    case "YIELDED":
      return undefined;
    default: {
      const unreachable: never = code;

      throw new Error(`a wake-up end code that the client does not name: ${String(unreachable)}`);
    }
  }
}

export async function checkLostWakeUps(
  app: H.Horsies,
  run: AnyWorkflowRunRef,
  worker: H.WorkerId,
  options: {
    readonly expectedCode?: H.WakeUpEndCode;
    readonly attempts?: readonly (readonly H.AttemptFacts[])[];
    readonly requireLoss?: boolean;
  } = {},
): Promise<number> {
  const expectedCode = options.expectedCode ?? "WORKER_LOST";
  const expectedAttemptCode = attemptCodeForWakeUp(expectedCode);
  let lostWakeUps = 0;

  for (const event of eventsOf(await history(app, run), "WAKE_UP_ENDED_EVENT")) {
    if (WAKE_UP_LOSS_CODES.has(event.endedHow)) {
      assert.equal(
        event.endedHow,
        expectedCode,
        `${idText(run.id)}: wake-up ended ${event.endedHow}, expected ${expectedCode}: ${JSON.stringify(event)}`,
      );
      assert.ok(
        isSameId(event.worker, worker),
        `${idText(run.id)}: wake-up lost on ${idText(event.worker)}, the killed worker is ${idText(worker)}`,
      );
      const began = timeOf(event.beganAt, `${idText(run.id)} wake-up beganAt`);
      const ended = timeOf(event.endedAt, `${idText(run.id)} wake-up endedAt`);

      assert.ok(millis(began) <= millis(ended), `${idText(run.id)}: wake-up ended before it began: ${JSON.stringify(event)}`);
      lostWakeUps += 1;
    }
  }

  let lostAttempts = 0;

  for (const facts of options.attempts ?? []) {
    for (const attempt of facts) {
      if (
        attempt.kind === "ENDED"
        && attempt.end.kind === "ATTEMPT_ENDED_BY_HORSIES"
        && attempt.end.code === expectedAttemptCode
      ) {
        assert.ok(
          isSameId(attempt.worker, worker),
          `${idText(run.id)}: attempt loss on ${idText(attempt.worker)}, the killed worker is ${idText(worker)}`,
        );
        lostAttempts += 1;
      }
    }
  }

  if (options.requireLoss !== false) {
    assert.ok(
      lostWakeUps + lostAttempts >= 1,
      `${idText(run.id)}: no lost attempt or wake-up with ${expectedCode} on worker ${idText(worker)}`,
    );
  }

  return lostWakeUps;
}

function typedValueEqual(left: unknown, right: unknown): boolean {
  if (left instanceof Date || right instanceof Date) {
    return left instanceof Date && right instanceof Date && left.getTime() === right.getTime();
  }

  const leftId = left !== null && typeof left === "object" && typeof (left as { toText?: unknown }).toText === "function";
  const rightId = right !== null && typeof right === "object" && typeof (right as { toText?: unknown }).toText === "function";

  if (leftId || rightId) {
    return leftId
      && rightId
      && isSameId(left as { toText(): string }, right as { toText(): string });
  }

  if (Array.isArray(left) || Array.isArray(right)) {
    return Array.isArray(left)
      && Array.isArray(right)
      && left.length === right.length
      && left.every((item, index) => typedValueEqual(item, right[index]));
  }

  if (left !== null && typeof left === "object" && right !== null && typeof right === "object") {
    const leftRecord = left as Record<string, unknown>;
    const rightRecord = right as Record<string, unknown>;

    const keys = new Set([
      ...Object.keys(leftRecord).filter((key) => leftRecord[key] !== undefined),
      ...Object.keys(rightRecord).filter((key) => rightRecord[key] !== undefined),
    ]);

    for (const key of keys) {
      if (!typedValueEqual(leftRecord[key], rightRecord[key])) {
        return false;
      }
    }

    return true;
  }

  return Object.is(left, right);
}

export async function checkOrigin(
  app: H.Horsies,
  run: AnyWorkflowRunRef | AnyTaskRunRef,
  origin: H.Origin,
): Promise<void> {
  const stateRead = app.state as unknown as (
    run: AnyWorkflowRunRef | AnyTaskRunRef,
  ) => Promise<{ readonly kind: string; readonly value?: { readonly origin: H.Origin } }>;

  const state = await stateRead.call(app, run);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));
  assert.notEqual(state.value, undefined, JSON.stringify(state));
  assert.ok(
    typedValueEqual(state.value?.origin, origin),
    `${idText(run.id)}: origin ${JSON.stringify(state.value?.origin)}, expected ${JSON.stringify(origin)}`,
  );
}

export async function checkEndReads(
  app: H.Horsies,
  run: AnyWorkflowRunRef | AnyTaskRunRef,
  end: H.RunEndKind,
  matches: (outcome: unknown) => boolean,
  options: { readonly subject: string },
): Promise<unknown> {
  const waited = await waitWorkflow(app, run, ZERO_WAIT);

  assert.ok(matches(waited), `${options.subject}: wait read ${JSON.stringify(waited)}`);

  const readState = app.state as unknown as (
    run: AnyWorkflowRunRef | AnyTaskRunRef,
  ) => Promise<{
    readonly kind: string;
    readonly value?: { readonly state: { readonly kind: string; readonly end?: H.RunEndKind | undefined } };
  }>;

  const state = await readState.call(app, run);

  assert.equal(state.kind, "FOUND", `${options.subject}: ${JSON.stringify(state)}`);

  if (state.kind !== "FOUND") {
    throw new Error(`${options.subject}: ${JSON.stringify(state)}`);
  }

  const status = state.value?.state;

  assert.ok(
    status !== undefined && status.kind === "ENDED" && status.end === end,
    `${options.subject}: state ${JSON.stringify(state.value?.state)}, expected ${end}`,
  );

  if ("form" in run) {
    const event = await endEvent(app, run);

    assert.equal(event.ended.end, end, `${options.subject}: end event ${JSON.stringify(event)}, expected ${end}`);
    await checkFeedEnd(app, run, event);

    if (run.form === "GRAPH") {
      await checkGraphEndOrder(app, run);
    }
  }

  return waited;
}

export async function checkEffectsOnceAfterCrash(
  url: string,
  expected: Readonly<Record<string, ReadonlySet<string>>>,
  options: { readonly lostByLabel: ReadonlyMap<string, ReadonlySet<number>> },
): Promise<number> {
  const applied = new Map<string, Set<string>>();
  const first = new Map<string, ledger.Effect>();

  for (const effect of await ledger.effects(url)) {
    const keys = applied.get(effect.effect) ?? new Set<string>();

    keys.add(effect.key);
    applied.set(effect.effect, keys);
    first.set(pairKey(effect.effect, effect.key), effect);
  }

  const wanted = new Map<string, Set<string>>();

  for (const [effect, keys] of Object.entries(expected)) {
    if (keys.size > 0) {
      wanted.set(effect, new Set(keys));
    }
  }

  assert.deepEqual(
    sorted([...applied.keys()]),
    sorted([...wanted.keys()]),
    `effects: applied ${JSON.stringify(Object.fromEntries(applied))}, expected ${JSON.stringify(Object.fromEntries(wanted))}`,
  );

  for (const [effect, keys] of wanted) {
    assert.deepEqual(
      sorted(applied.get(effect) ?? []),
      sorted(keys),
      `effects: applied ${JSON.stringify(Object.fromEntries(applied))}, expected ${JSON.stringify(Object.fromEntries(wanted))}`,
    );
  }

  const repeats = await ledger.repeats(url);
  const repeatedInAttempt = new Set<string>();

  for (const repeat of repeats) {
    const original = first.get(pairKey(repeat.effect, repeat.key));

    assert.ok(original !== undefined, `${repeat.effect} ${repeat.key}: repeat without a first apply`);

    const label = pairKey(repeat.effect, repeat.key);
    const lost = options.lostByLabel.get(label) ?? new Set<number>();

    assert.equal(
      repeat.operationKey,
      original.operationKey,
      `${repeat.effect} ${repeat.key} applied by another step: ${JSON.stringify(repeat)}`,
    );
    assert.ok(
      repeat.attempt > original.attempt,
      `${repeat.effect} ${repeat.key}: repeat of attempt ${String(repeat.attempt)} before ${String(original.attempt)}`,
    );
    assert.ok(
      lost.has(repeat.attempt - 1),
      `${repeat.effect} ${repeat.key}: repeat in attempt ${String(repeat.attempt)} does not follow a lost attempt of ${label}; lost attempts: ${JSON.stringify(sortedNumber(lost))}`,
    );
    assert.equal(
      original.attempt,
      repeat.attempt - 1,
      `${repeat.effect} ${repeat.key}: repeat in attempt ${String(repeat.attempt)}, first apply in attempt ${String(original.attempt)}`,
    );

    const seen = JSON.stringify([repeat.effect, repeat.key, repeat.attempt]);

    assert.ok(!repeatedInAttempt.has(seen), `${repeat.effect} ${repeat.key}: two repeats in attempt ${String(repeat.attempt)}`);
    repeatedInAttempt.add(seen);
  }

  return repeats.length;
}

export async function checkBodyStartsAfterCrash(
  url: string,
  normal: Readonly<Record<string, number>>,
  options: {
    readonly lostByLabel: ReadonlyMap<string, ReadonlySet<number>>;
    readonly mayStartFewer?: ReadonlySet<string>;
    /** Bodies whose ledger rows carry one fixed attempt number (a database step body has no attempt facts). */
    readonly fixedAttemptBodies?: ReadonlySet<string>;
  },
): Promise<number> {
  const starts = await ledger.bodyStarts(url);
  const counted = new Map<string, number>();

  for (const start of starts) {
    const label = pairKey(start.body, start.key);

    counted.set(label, (counted.get(label) ?? 0) + 1);
  }

  assert.deepEqual(
    sorted([...counted.keys()]),
    sorted(Object.keys(normal)),
    `body starts: ${JSON.stringify(Object.fromEntries(counted))}, expected keys ${JSON.stringify(sorted(Object.keys(normal)))}`,
  );

  let extra = 0;

  for (const [label, count] of Object.entries(normal)) {
    const [body, name] = decodePairKey(label);
    const lost = options.lostByLabel.get(label) ?? new Set<number>();
    const startsHere = starts.filter((start) => start.body === body && start.key === name);
    const attempts = startsHere.map((start) => start.attempt);

    const fixedAttempt = options.fixedAttemptBodies?.has(body) === true;

    if (!fixedAttempt) {
      assert.equal(
        new Set(attempts).size,
        attempts.length,
        `${label}: body started twice in one attempt: ${JSON.stringify(startsHere)}`,
      );
    }

    const lowest = options.mayStartFewer?.has(label) === true ? count - 1 : count;
    const actual = counted.get(label) ?? 0;

    assert.ok(actual >= lowest, `${label}: ${String(actual)} starts, at least ${String(lowest)} expected`);

    if (actual > count && fixedAttempt) {
      extra += actual - count;
    } else if (actual > count) {
      const explained = sortedNumber([...lost].filter((number) => attempts.includes(number)));

      assert.equal(
        actual - count,
        explained.length,
        `${label}: ${String(actual)} starts, ${String(actual - count)} extra without a lost body attempt: starts ${JSON.stringify(startsHere)}, lost attempts ${JSON.stringify(sortedNumber(lost))}`,
      );
      extra += actual - count;
    }

    if (!fixedAttempt) {
      for (const lostNumber of sortedNumber(lost)) {
        if (attempts.includes(lostNumber)) {
          assert.ok(
            attempts.includes(lostNumber + 1),
            `${label}: attempt ${String(lostNumber)} started its body and was lost, but attempt ${String(lostNumber + 1)} has no body start: ${JSON.stringify(startsHere)}`,
          );
        }
      }
    }
  }

  return extra;
}

export async function checkWorkflowNotCompleted(
  app: H.Horsies,
  run: AnyWorkflowRunRef,
  end: H.RunEndKind,
  reasonKind: string,
  code: string,
): Promise<void> {
  const waited = await waitWorkflow(app, run, ZERO_WAIT);

  assert.equal(waited.kind, "NOT_COMPLETED", `${idText(run.id)}: wait read ${JSON.stringify(waited)}, expected NotCompleted`);

  if (waited.kind !== "NOT_COMPLETED") {
    throw new Error(`${idText(run.id)}: wait read ${JSON.stringify(waited)}`);
  }

  const reason = waited.reason as unknown as { readonly kind: string; readonly code?: string };

  assert.equal(reason.kind, reasonKind, `${idText(run.id)}: reason ${JSON.stringify(waited.reason)}, expected ${reasonKind}`);
  assert.equal(reason.code, code, `${idText(run.id)}: reason code ${String(reason.code)}, expected ${code}`);

  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind !== "FOUND") {
    throw new Error(JSON.stringify(state));
  }

  assert.ok(
    state.value.state.kind === "ENDED" && state.value.state.end === end,
    `${idText(run.id)}: state ${JSON.stringify(state.value.state)}, expected ${end}`,
  );

  const event = await endEvent(app, run);

  assert.equal(event.ended.end, end, `${idText(run.id)}: end event ${JSON.stringify(event)}, expected ${end}`);
  await checkFeedEnd(app, run, event);

  if (run.form === "GRAPH") {
    await checkGraphEndOrder(app, run);
  }
}

export async function stateCauses(app: H.Horsies, run: AnyWorkflowRunRef): Promise<H.StateChangeCause[]> {
  return eventsOf(await history(app, run), "WORKFLOW_RUN_STATE_CHANGED_EVENT")
    .filter((event) => isSameId(event.run, run.id))
    .map((event) => event.cause);
}

export async function stepWasCompleted(
  app: H.Horsies,
  run: AnyWorkflowRunRef,
  step: number | string,
  definition: unknown,
): Promise<boolean> {
  const readStep = app.step as unknown as (
    run: AnyWorkflowRunRef,
    step: number | string,
    definition: unknown,
  ) => Promise<{ readonly kind: string; readonly value?: { readonly outcome?: { readonly kind: string } } }>;

  const found = await readStep(run, step, definition);

  assert.equal(found.kind, "FOUND", `${idText(run.id)} step ${String(step)}: ${JSON.stringify(found)}`);
  assert.notEqual(found.value, undefined, `${idText(run.id)} step ${String(step)}: a FOUND read has no value: ${JSON.stringify(found)}`);
  assert.notEqual(
    found.value?.outcome,
    undefined,
    `${idText(run.id)} step ${String(step)}: a FOUND read has no outcome: ${JSON.stringify(found)}`,
  );

  return found.value?.outcome?.kind === "COMPLETED";
}

export async function checkCompletedIffEffect(
  app: H.Horsies,
  url: string,
  run: AnyWorkflowRunRef,
  step: number | string,
  definition: unknown,
  options: { readonly effect: string; readonly key: string },
): Promise<void> {
  const completed = await stepWasCompleted(app, run, step, definition);

  const applied = (await ledger.effects(url)).some(
    (effect) => effect.effect === options.effect && effect.key === options.key,
  );

  assert.equal(
    completed,
    applied,
    `${idText(run.id)} step ${String(step)}: completed=${String(completed)} but effect ${options.effect}/${options.key} applied=${String(applied)}`,
  );
}
