// Scenario OBS-01: an operations console reads one composed program through a feed reader that stops and resumes,
// two notice handlers, every list filter, and ids that no run has.
// The fulfilment order o3 reads its child graph's EndJoinNotMet reason and ends FAILED PACK_FAILED (regression tests:
// test_ts_bug_child_graph_end_join.test.ts and test_ts_bug_returned_failed_outcome.test.ts).

import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { test } from "bun:test";
import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";
import { getAddon, unwrapSync } from "../../../perennial/src/engine/bridge.ts";

import * as helpersH from "./helpers_h.ts";
import { unknownTaskRunRef, unknownWorkflowRunRef } from "./helpers_unknown_runs.ts";
import * as harness from "./harness.ts";
import { feedSince, watchFeed } from "./helpers_feed.ts";
import { databaseTime } from "./helpers_g.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { NOTICES_VARIABLE, eventTypeName } from "./programs/console.ts";
import {
  Approved,
  PACK_GATE,
  PACK_FAILED,
  program,
  uniform,
  type Batch,
  type BatchReport,
  type Order,
  type OrderError,
  type PackItemIn,
  type Shipment,
} from "./programs/fulfilment.ts";
import { MoveGo, program as versionRefusalProgram } from "./programs/version_refusal.ts";
import { isInstant } from "../../../perennial/src/engine/value_kinds.ts";
import { microsOf } from "./time.ts";

const PLAN = uniform("shared_async");
const END_BOUND = H.Duration.seconds(90);
const READER_LAG = H.Duration.minutes(10);

/** The `maxLag` of the registered readers: far above the scenario (the API minimum is one minute). */
const FEED_WAIT = H.Duration.milliseconds(500);
const EXTRA_ORDER: Order = { orderId: "o4", items: ["x", "y"], damagedItem: "y" };
const PAGE = 7;
const PAGES_BEFORE_STOP = 3;
const ENDED_EVENTS = new Set(["TaskRunEndedEvent", "WorkflowRunEndedEvent"]);

const BATCH: Batch = {
  batchId: "b1:batch",
  orders: [
    { orderId: "o1", items: ["a", "b", "c"], damagedItem: undefined },
    { orderId: "o2", items: ["d", "e"], damagedItem: undefined },
    { orderId: "o3", items: ["f", "g", "h"], damagedItem: "g" },
  ],
};

function expectedReport(batch: Batch): BatchReport {
  const shipped = batch.orders.filter((order) => order.damagedItem === undefined).map((order) => order.orderId);

  const failed = batch.orders
    .filter((order) => order.damagedItem !== undefined)
    .map((order) => [order.orderId, PACK_FAILED] as const);

  return { batchId: batch.batchId, shipped, failed };
}

function expectedEffects(batch: Batch): Record<string, Set<string>> {
  const sound = batch.orders.filter((order) => order.damagedItem === undefined);

  return {
    price: new Set([batch.batchId]),
    reserve: new Set(batch.orders.map((order) => order.orderId)),
    pack: new Set(batch.orders.flatMap((order) => order.items.filter((item) => item !== order.damagedItem).map((item) => `${order.orderId}:${item}`))),
    seal: new Set(sound.map((order) => order.orderId)),
    ship: new Set(sound.map((order) => order.orderId)),
    summary: new Set([batch.batchId]),
  };
}

async function orderRuns(
  app: H.Perennial,
  prog: ReturnType<typeof program>,
  root: H.GraphRunRef<Batch, BatchReport>,
): Promise<Map<string, H.DurableRunRef<{ readonly order: Order; readonly prices: { readonly batchId: string; readonly unitCents: number } }, Shipment, OrderError>>> {
  const found = new Map<string, H.DurableRunRef<{ readonly order: Order; readonly prices: { readonly batchId: string; readonly unitCents: number } }, Shipment, OrderError>>();

  for (const order of BATCH.orders) {
    const node = `order_${order.orderId}`;

    const runId = await helpersH.waitUntil(
      async () => await invariants.stepRunId(app, root, node, prog.fulfilOrder),
      { bound: helpersH.STEP_BOUND, what: `the run of node ${node}` },
    );

    found.set(order.orderId, prog.fulfilOrder.ref(runId as H.WorkflowRunId));
  }

  return found;
}

async function signalOrder(
  app: H.Perennial,
  run: H.DurableRunRef<{ readonly order: Order; readonly prices: { readonly batchId: string; readonly unitCents: number } }, Shipment, OrderError>,
  orderId: string,
): Promise<void> {
  const sent = await app.signal(run, Approved, { approver: "ops:approver" }, { matchKey: orderId });

  // guarantee: O1
  assert.equal(sent.kind, "SIGNALED", `signal to ${orderId}: ${JSON.stringify(sent)}`);
}

async function waitOpen(app: H.Perennial, run: H.DurableRunRef<any, any, any>): Promise<boolean> {
  return (await invariants.steps(app, run)).some(
    (step) =>
      step.kind === "WAIT_FOR_FIRST" &&
      (step.state === "PENDING" || step.state === "READY" || step.state === "STARTED"),
  );
}

async function packTaskRuns(
  app: H.Perennial,
  prog: ReturnType<typeof program>,
  orders: ReadonlyMap<string, H.DurableRunRef<any, any, any>>,
): Promise<Map<string, H.TaskRunRef<any, any, any>>> {
  const runs = new Map<string, H.TaskRunRef<any, any, any>>();

  for (const order of BATCH.orders) {
    const orderRun = helpersH.must(orders.get(order.orderId), `missing order run ${order.orderId}`);
    const graphId = await invariants.stepRunId(app, orderRun, 2, prog.packOrder);

    // guarantee: O2
    assert.ok(graphId !== undefined, `${order.orderId} made no child graph`);

    if (graphId === undefined) {
      throw new Error(`${order.orderId} made no child graph`);
    }

    const graph = prog.packOrder.ref(graphId as H.WorkflowRunId);

    for (const item of order.items) {
      const taskId = await invariants.stepRunId(app, graph, `pack_${item}`, prog.packItem);

      // guarantee: O3
      assert.ok(taskId !== undefined, `pack_${item} of ${order.orderId} made no run`);

      if (taskId === undefined) {
        throw new Error(`pack_${item} of ${order.orderId} made no run`);
      }

      runs.set(`${order.orderId}:${item}`, prog.packItem.ref(taskId as H.TaskRunId));
    }
  }

  return runs;
}

async function readAll(app: H.Perennial, name: string, after: H.FeedPosition): Promise<H.EventAtPosition<H.FeedEvent>[]> {
  const events: H.EventAtPosition<H.FeedEvent>[] = [];
  let position = after;

  for (;;) {
    const window = await app.feed.acknowledgeAndRead(name, { acknowledgeTo: position, maxWait: FEED_WAIT });

    if (window.kind === "FEED_EMPTY") {
      return events;
    }

    // guarantee: E11p
    assert.equal(window.kind, "FEED_WINDOW", JSON.stringify(window));

    if (window.kind !== "FEED_WINDOW") {
      throw new Error(JSON.stringify(window));
    }

    events.push(...window.events);
    position = window.lastPosition;
  }
}

async function readInPages(app: H.Perennial, name: string, start: H.FeedPosition): Promise<H.EventAtPosition<H.FeedEvent>[]> {
  const events: H.EventAtPosition<H.FeedEvent>[] = [];
  let position = start;
  let pages = 0;

  for (;;) {
    const window = await app.feed.acknowledgeAndRead(name, { acknowledgeTo: position, maxWait: FEED_WAIT });

    if (window.kind === "FEED_EMPTY") {
      return events;
    }

    // guarantee: E13
    assert.equal(window.kind, "FEED_WINDOW", JSON.stringify(window));

    if (window.kind !== "FEED_WINDOW") {
      throw new Error(JSON.stringify(window));
    }

    const page = [...window.events].slice(0, PAGE);

    // guarantee: E01p
    assert.ok(page.length > 0, "a feed window had no events");
    events.push(...page);
    position = helpersH.must(page[page.length - 1], "missing last event of a feed page").position;
    pages += 1;

    if (pages === PAGES_BEFORE_STOP) {
      const saved = position.toText();
      const parsed = H.FeedPosition.parse(saved);

      // guarantee: E10
      assert.equal(parsed.kind, "OK", JSON.stringify(parsed));

      if (parsed.kind !== "OK") {
        throw new Error(JSON.stringify(parsed));
      }

      position = parsed.value;
      assert.equal(position.toText(), saved);
    }
  }
}

function hasToText(value: unknown): value is { toText(): string } {
  return value !== null && typeof value === "object" && typeof (value as { readonly toText?: unknown }).toText === "function";
}

function assertFeedValueEqual(left: unknown, right: unknown, where: string): void {
  if (isInstant(left) || isInstant(right)) {
    assert.ok(isInstant(left) && isInstant(right), `${where}: one side is no Instant`);
    assert.equal(left.epochMicroseconds, right.epochMicroseconds, where);

    return;
  }

  if (hasToText(left) || hasToText(right)) {
    assert.ok(hasToText(left) && hasToText(right), `${where}: id differs from a non-id value`);

    if (!hasToText(left) || !hasToText(right)) {
      return;
    }

    assert.equal(Object.getPrototypeOf(left), Object.getPrototypeOf(right), `${where}: id type differs`);
    assert.equal(left.toText(), right.toText(), where);

    return;
  }

  if (Array.isArray(left) || Array.isArray(right)) {
    assert.ok(Array.isArray(left) && Array.isArray(right), `${where}: array differs from a non-array value`);

    if (!Array.isArray(left) || !Array.isArray(right)) {
      return;
    }

    assert.equal(left.length, right.length, `${where}: array length differs`);

    for (let index = 0; index < left.length; index += 1) {
      assertFeedValueEqual(left[index], right[index], `${where}[${String(index)}]`);
    }

    return;
  }

  if (left !== null && typeof left === "object" || right !== null && typeof right === "object") {
    assert.ok(
      left !== null && typeof left === "object" && right !== null && typeof right === "object",
      `${where}: object differs from a non-object value`,
    );

    if (left === null || typeof left !== "object" || right === null || typeof right !== "object") {
      return;
    }

    assert.equal(Object.getPrototypeOf(left), Object.getPrototypeOf(right), `${where}: object type differs`);
    const leftKeys = Object.keys(left).sort();
    const rightKeys = Object.keys(right).sort();

    assert.deepEqual(leftKeys, rightKeys, `${where}: fields differ`);

    for (const key of leftKeys) {
      assertFeedValueEqual(
        (left as Record<string, unknown>)[key],
        (right as Record<string, unknown>)[key],
        `${where}.${key}`,
      );
    }

    return;
  }

  assert.ok(Object.is(left, right), `${where}: value ${String(left)} differs from ${String(right)}`);
}

function eventContainsNeedle(value: unknown, needles: readonly string[]): boolean {
  if (typeof value === "string") {
    return needles.some((needle) => value.includes(needle));
  }

  if (typeof value === "bigint") {
    return needles.some((needle) => value.toString().includes(needle));
  }

  if (value === null || typeof value !== "object" || isInstant(value)) {
    return false;
  }

  if (hasToText(value)) {
    return false;
  }

  if (Array.isArray(value)) {
    return value.some((item) => eventContainsNeedle(item, needles));
  }

  return Object.keys(value).some((key) =>
    eventContainsNeedle((value as Record<string, unknown>)[key], needles)
  );
}

function positionsDense(events: readonly H.EventAtPosition<H.FeedEvent>[]): void {
  const groups = new Map<string, { readonly kind: string; readonly index: number }[]>();
  const addon = getAddon();

  for (const item of events) {
    const parsed = unwrapSync("parseFeedPosition", () => addon.parseFeedPosition(item.position.toText()));

    assert.equal(parsed.ok, true, `unreadable feed position ${item.position.toText()}`);
    assert.ok(typeof parsed.kind === "string", `feed position without kind: ${item.position.toText()}`);
    assert.ok(parsed.group !== null && parsed.group !== undefined, `feed position without group: ${item.position.toText()}`);
    assert.ok(parsed.index !== null && parsed.index !== undefined, `feed position without index: ${item.position.toText()}`);
    const group = String(parsed.group);
    const list = groups.get(group) ?? [];

    list.push({ kind: parsed.kind ?? "", index: parsed.index ?? -1 });
    groups.set(group, list);
  }

  const groupNumbers = [...groups.keys()].map((value) => Number(value)).sort((left, right) => left - right);

  assert.deepEqual(groupNumbers, Array.from({ length: groups.size }, (_, index) => index + 1));

  for (const [group, positions] of groups) {
    const kinds = positions.map((position) => position.kind);
    const last = kinds[kinds.length - 1];

    assert.equal(last, "END_OF_GROUP", `group ${group}: ${JSON.stringify(kinds)}`);
    assert.ok(kinds.slice(0, -1).every((kind) => kind === "EVENT"), `group ${group}: ${JSON.stringify(kinds)}`);
    assert.deepEqual(
      positions.slice(0, -1).map((position) => position.index),
      Array.from({ length: positions.length - 1 }, (_, index) => index),
      `group ${group}`,
    );
  }
}

function oneStartAndOneEndPerRun(events: readonly H.EventAtPosition<H.FeedEvent>[]): Set<string> {
  const starts = new Map<string, number>();
  const ends = new Map<string, number>();

  for (const [index, item] of events.entries()) {
    const event = item.event as { readonly kind: string; readonly runId?: { toText(): string } };
    const run = event.runId;

    if (event.kind === "TASK_RUN_SENT_EVENT" || event.kind === "WORKFLOW_RUN_STARTED_EVENT") {
      assert.ok(run !== undefined, `start event without run: ${JSON.stringify(event)}`);
      const key = `${event.kind.startsWith("TASK_") ? "task" : "workflow"}:${helpersH.must(run, "start event without run").toText()}`;

      assert.ok(!starts.has(key), `${key} started twice`);
      starts.set(key, index);
    } else if (event.kind === "TASK_RUN_ENDED_EVENT" || event.kind === "WORKFLOW_RUN_ENDED_EVENT") {
      assert.ok(run !== undefined, `end event without run: ${JSON.stringify(event)}`);
      const key = `${event.kind.startsWith("TASK_") ? "task" : "workflow"}:${helpersH.must(run, "end event without run").toText()}`;

      assert.ok(!ends.has(key), `${key} ended twice`);
      ends.set(key, index);
    }
  }

  assert.deepEqual([...starts.keys()].sort(), [...ends.keys()].sort());

  for (const [key, startAt] of starts) {
    const endAt = helpersH.must(ends.get(key), `missing end of ${key}`);

    assert.ok(startAt < endAt, `${key} ended before it started in the feed`);
  }

  return new Set(starts.keys());
}

/** Each event carries the database time at which it happened: inside the two clock reads around the program, and no run
 * ends before it starts. */
function checkEventTimes(events: readonly H.EventAtPosition<H.FeedEvent>[], earliest: H.Instant, latest: H.Instant): void {
  const started = new Map<string, H.Instant>();

  for (const item of events) {
    const event = item.event;

    // guarantee: O1
    assert.ok(microsOf(earliest) <= microsOf(item.at) && microsOf(item.at) <= microsOf(latest), `${event.kind} at ${item.at.toJSON()}, outside ${earliest.toJSON()} to ${latest.toJSON()}`);

    if (event.kind === "TASK_RUN_SENT_EVENT" || event.kind === "WORKFLOW_RUN_STARTED_EVENT") {
      started.set(event.runId.toText(), item.at);
    }

    if (event.kind === "TASK_RUN_ENDED_EVENT" || event.kind === "WORKFLOW_RUN_ENDED_EVENT") {
      const startedAt = helpersH.must(started.get(event.runId.toText()), `no start of ${event.runId.toText()}`);

      // guarantee: O1
      assert.ok(microsOf(startedAt) <= microsOf(item.at), `${event.runId.toText()} ended at ${item.at.toJSON()}, before its start at ${startedAt.toJSON()}`);
    }
  }
}

/** How many events each run has among the events of one kind. */
function eventsPerRun<K extends "SIGNAL_ACCEPTED_EVENT" | "SIGNAL_CONSUMED_EVENT" | "WAKE_UP_ENDED_EVENT">(
  events: readonly H.EventAtPosition<H.FeedEvent>[],
  kind: K,
): Map<string, number> {
  const counted = new Map<string, number>();

  for (const item of events) {
    const event = item.event;

    if (event.kind === kind && "runId" in event) {
      counted.set(event.runId.toText(), (counted.get(event.runId.toText()) ?? 0) + 1);
    }
  }

  return counted;
}

/** The UUID of a workflow run id in its text form, as the database columns hold it. */
function uuidOfRun(text: string): string {
  const addon = getAddon();
  const parsed = unwrapSync("parseWorkflowRunId", () => addon.parseWorkflowRunId(text));

  return helpersH.must(parsed.value ?? undefined, `no UUID in ${text}`);
}

/** The task runs of the sent events, in feed order. */
function sentRuns(events: readonly H.EventAtPosition<H.FeedEvent>[]): string[] {
  return events.flatMap((item) => (item.event.kind === "TASK_RUN_SENT_EVENT" ? [item.event.runId.toText()] : []));
}

/** Read window by window after `after` until a window holds the sent event of `run`. Gives the events up to that event,
 * and the position of that event. */
async function readToSentEvent(
  app: H.Perennial,
  name: string,
  after: H.FeedPosition,
  run: H.TaskRunId,
): Promise<{ readonly seen: H.EventAtPosition<H.FeedEvent>[]; readonly position: H.FeedPosition }> {
  const seen: H.EventAtPosition<H.FeedEvent>[] = [];
  const deadline = (await databaseTime(app)).toDate().getTime() + harness.durationMs(END_BOUND);
  let position = after;

  while ((await databaseTime(app)).toDate().getTime() < deadline) {
    const window = await app.feed.acknowledgeAndRead(name, { acknowledgeTo: position, maxWait: FEED_WAIT });

    if (window.kind === "FEED_EMPTY") {
      continue;
    }

    assert.equal(window.kind, "FEED_WINDOW", JSON.stringify(window));

    if (window.kind !== "FEED_WINDOW") {
      throw new Error(JSON.stringify(window));
    }

    for (const item of window.events) {
      seen.push(item);

      if (item.event.kind === "TASK_RUN_SENT_EVENT" && invariants.isSameId(item.event.runId, run)) {
        return { seen, position: item.position };
      }
    }

    position = window.lastPosition;
  }

  assert.fail(`no sent event of ${run.toText()} within the bound: ${JSON.stringify(seen.map((item) => item.event.kind))}`);
}

function noticeCounts(noticesPath: string): Map<string, number> {
  const counted = new Map<string, number>();

  for (const line of readFileSync(noticesPath, "utf8").split("\n")) {
    if (line.length === 0) {
      continue;
    }

    const separator = line.indexOf(" ");
    const kind = separator < 0 ? line : line.slice(0, separator);
    const run = separator < 0 ? "-" : line.slice(separator + 1);

    if (run !== "-") {
      const key = `${kind}\u0000${run}`;

      counted.set(key, (counted.get(key) ?? 0) + 1);
    }
  }

  return counted;
}

test("obs_01_a_console_reads_the_feed_across_a_stop_the_notices_the_filters_and_absent_ids", async () => {
  await harness.withScenario("obs01_console", async ({ url, workers }) => {
    const prog = program(PLAN);
    const noticesPath = path.join(workers.logFolder, "notices.txt");

    writeFileSync(noticesPath, "", "utf8");
    workers.start("console:shared_async", { name: "w1", env: { [NOTICES_VARIABLE]: noticesPath } });

    await harness.openApp(prog.definitions, url, async (app) => {
      const worker = helpersH.must(workers.started[0], "missing worker");
      await helpersH.liveWorkerId(app, worker.pid);

      const starts = new Map<string, H.FeedPosition>();

      for (const name of ["paged", "whole"]) {
        const registered = await app.feed.register(name, { start: "NOW", maxLag: READER_LAG });

        assert.equal(registered.kind, "READER_REGISTERED", JSON.stringify(registered));

        if (registered.kind !== "READER_REGISTERED") {
          throw new Error(JSON.stringify(registered));
        }

        starts.set(name, registered.position);
      }

      const beforeStart = await databaseTime(app);
      const root = await helpersH.startWorkflow(app, prog.fulfilBatch, BATCH);
      const orders = await orderRuns(app, prog, root);

      await signalOrder(app, helpersH.must(orders.get("o2"), "missing o2"), "o2");
      // Every pack body stands at the gate, so each pack task run that started is live until the gate opens.
      await helpersH.waitBodyKeys(url, "pack", ["o2:d", "o2:e"]);
      const livePacks: H.RunSummary[][] = [];

      for (const filter of [H.RunFilter.openTaskRuns({ states: ["CLAIMED", "RUNNING", "CANCELLING"] }), H.RunFilter.openTaskRuns({ task: prog.packItem, states: ["CLAIMED", "RUNNING", "CANCELLING"] })]) {
        const found = await app.ops.listRuns(filter, { pageSize: invariants.PAGE_SIZE });

        assert.equal(found.kind, "FOUND", JSON.stringify(found));

        if (found.kind !== "FOUND") {
          throw new Error(JSON.stringify(found));
        }

        livePacks.push([...found.value.items]);
      }

      const other = await app.ops.listRuns(H.RunFilter.openTaskRuns({ task: "cmp01_seal_box", states: ["CLAIMED", "RUNNING", "CANCELLING"] }), { pageSize: invariants.PAGE_SIZE });

      // guarantee: E01p
      assert.ok(other.kind === "FOUND" && other.value.items.length === 0, `live task run list: ${JSON.stringify(other)}`);
      await ledger.openGate(url, PACK_GATE);
      await helpersH.waitUntil(
        async () => ((await waitOpen(app, helpersH.must(orders.get("o1"), "missing o1"))) ? true : undefined),
        { bound: END_BOUND, what: "o1 waiting for its approval" },
      );
      await signalOrder(app, helpersH.must(orders.get("o1"), "missing o1"), "o1");
      const end = await helpersH.waitForEnd(app, root, { bound: END_BOUND });

      assert.deepEqual(end, { kind: "COMPLETED", value: expectedReport(BATCH) }, JSON.stringify(end));
      await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
      const packs = await packTaskRuns(app, prog, orders);
      const afterEnd = await databaseTime(app);
      const packIds = new Set([...packs.values()].map((run) => run.id.toText()));

      for (const listedLive of livePacks) {
        const live = new Set(listedLive.map((row) => row.runId.toText()));
        const gated = ["o2:d", "o2:e"].map((key) => helpersH.must(packs.get(key), `missing pack ${key}`).id.toText());

        // guarantee: E01p
        assert.ok(gated.every((id) => live.has(id)) && [...live].every((id) => packIds.has(id)), `live task run list: ${JSON.stringify([...live])}`);
      }

      // The feed: a reader that takes pages of seven events, stops after a saved position, and resumes from the saved
      // text reads the same events at the same positions as a reader that reads the whole feed at once.
      const whole = await readAll(app, "whole", helpersH.must(starts.get("whole"), "missing whole start"));
      const paged = await readInPages(app, "paged", helpersH.must(starts.get("paged"), "missing paged start"));

      assert.equal(paged.length, whole.length, "the paged reader differs from the whole read in event count");

      for (let index = 0; index < whole.length; index += 1) {
        const pagedItem = helpersH.must(paged[index], `missing paged event ${String(index)}`);
        const wholeItem = helpersH.must(whole[index], `missing whole event ${String(index)}`);

        assert.equal(pagedItem.position.toText(), wholeItem.position.toText(), `position ${String(index)}`);
        assert.ok(isInstant(pagedItem.at) && isInstant(wholeItem.at), `at ${String(index)}: date differs`);
        assert.equal(pagedItem.at.toDate().getTime(), wholeItem.at.toDate().getTime(), `at ${String(index)}`);
        assertFeedValueEqual(pagedItem.event, wholeItem.event, `event ${String(index)}`);
      }

      positionsDense(whole);
      const runsInFeed = oneStartAndOneEndPerRun(whole);

      checkEventTimes(whole, beforeStart, afterEnd);

      assert.equal(runsInFeed.size, 7 + 17, `${String(runsInFeed.size)} runs in the feed`);

      const forbiddenPayloadFields: ReadonlySet<string> = new Set([
        "input",
        "output",
        "payload",
        "value",
        "text",
        "data",
        "error_data",
        "errorData",
        "result",
        "args",
        "details",
      ]);

      let eventsWithoutPayload = 0;

      for (const item of whole) {
        assert.ok(
          !eventContainsNeedle(item.event, ["b1:batch", "ops:approver"]),
          `an event carries a payload at ${item.position.toText()}: ${JSON.stringify(item.event)}`,
        );
        const names = new Set(Object.keys(item.event));
        const forbidden = [...names].filter((name) => forbiddenPayloadFields.has(name));

        assert.deepEqual(forbidden, [], `an event carries payload fields: ${JSON.stringify([...names])}`);
        eventsWithoutPayload += 1;
      }

      assert.equal(eventsWithoutPayload, whole.length);
      const priceRun = helpersH.must(await invariants.stepRunId(app, root, "price", prog.priceBatch), "the price node made no run");

      const superseded = whole.flatMap((item) =>
        item.event.kind === "ATTEMPT_SUPERSEDED_EVENT" ? [[item.event.runId.toText(), item.event.attempt]] : []
      );

      // The price body fails its first attempt by construction and succeeds on the second.
      // guarantee: E11p
      assert.deepEqual(superseded, [[priceRun.toText(), 1]], `feed superseded attempts: ${JSON.stringify(superseded)}`);
      const approved = new Map(["o1", "o2"].map((orderId) => [helpersH.must(orders.get(orderId), `missing ${orderId}`).id.toText(), 1]));
      const accepted = eventsPerRun(whole, "SIGNAL_ACCEPTED_EVENT");
      const consumed = eventsPerRun(whole, "SIGNAL_CONSUMED_EVENT");

      // The test sends one approval to o1 and one to o2, and none to o3.
      // guarantee: E11p
      assert.deepEqual(accepted, approved, `feed accepted signals: ${JSON.stringify([...accepted])}`);
      // guarantee: E11p
      assert.deepEqual(consumed, approved, `feed consumed signals: ${JSON.stringify([...consumed])}`);
      assert.deepEqual(whole.filter((item) => item.event.kind === "SIGNAL_NOT_CONSUMED_AT_END_EVENT"), []);
      const wakeUpRows = new Map<string, number>();
      const connection = new Client({ connectionString: url });

      await connection.connect();

      try {
        const counted = await connection.query<{ readonly run: string; readonly count: string }>(
          "SELECT workflow_run_id::text AS run, count(*) AS count FROM perennial.perennial_workflow_run_wake_ups GROUP BY workflow_run_id",
        );

        for (const row of counted.rows) {
          wakeUpRows.set(row.run, Number(row.count));
        }
      } finally {
        await connection.end();
      }

      const wakeUpEvents = new Map(
        [...eventsPerRun(whole, "WAKE_UP_ENDED_EVENT")].map(([text, count]) => [uuidOfRun(text), count]),
      );

      // The wake-up table is not the feed: each wake-up of each run has its event.
      // guarantee: E11p
      assert.deepEqual(wakeUpEvents, wakeUpRows, `feed ended wake-ups: ${JSON.stringify([[...wakeUpEvents], [...wakeUpRows]])}`);
      const positions = whole.map((item) => item.position.toText());

      assert.equal(new Set(positions).size, positions.length, "two feed events share one position");

      // Notices: the handler that raises did not stop the handler that records, and the worker went on. Each run that
      // the worker ended has its ended event in the notices, and no notice is an event that the feed lacks.
      const feedEvents = new Map<string, number>();

      for (const item of whole) {
        const event = item.event as { readonly kind: H.FeedEvent["kind"]; readonly runId?: { toText(): string } };

        if (event.runId !== undefined) {
          const key = `${eventTypeName(event.kind)}\u0000${event.runId.toText()}`;

          feedEvents.set(key, (feedEvents.get(key) ?? 0) + 1);
        }
      }

      const endedInFeed = new Set(
        [...feedEvents.keys()].filter((key) => ENDED_EVENTS.has(key.split("\u0000")[0] ?? "")),
      );

      await helpersH.waitUntil(
        async () => {
          const noticed = noticeCounts(noticesPath);

          const endedNoticed = new Set(
            [...noticed.keys()].filter((key) => ENDED_EVENTS.has(key.split("\u0000")[0] ?? "")),
          );

          return endedNoticed.size === endedInFeed.size && [...endedNoticed].every((key) => endedInFeed.has(key))
            ? true
            : undefined;
        },
        { bound: END_BOUND, what: "the ended events of every run in the notices" },
      );

      const noticed = noticeCounts(noticesPath);

      for (const [key, count] of noticed) {
        assert.ok(count <= (feedEvents.get(key) ?? 0), `notices that the feed does not hold: ${key} (${String(count)})`);
      }

      // Two more runs that the caller makes: a task that fails with its declared error, and an order that fails
      // PACK_FAILED. Both are top-level runs; the failed runs of the batch are children and steps.
      const betweenTheGroups = await databaseTime(app);
      const sent = await app.send(prog.packItem, { orderId: "t1", item: "z", damaged: true } satisfies PackItemIn);

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      if (sent.kind !== "SENT") {
        throw new Error(JSON.stringify(sent));
      }

      const topTask = sent.run;

      const topOrder = await helpersH.startWorkflow(app, prog.fulfilOrder, {
        order: EXTRA_ORDER,
        prices: { batchId: "b1:batch", unitCents: 100 },
      });

      assert.deepEqual(await helpersH.waitForEnd(app, topTask, { bound: END_BOUND }), { kind: "ITEM_DAMAGED", item: "z" });
      assert.deepEqual(await helpersH.waitForEnd(app, topOrder, { bound: END_BOUND }), { kind: PACK_FAILED, orderId: EXTRA_ORDER.orderId });
      const topGraphId = await invariants.stepRunId(app, topOrder, 2, prog.packOrder);

      assert.ok(topGraphId !== undefined, "top order made no child graph");

      if (topGraphId === undefined) {
        throw new Error("top order made no child graph");
      }

      const topGraph = prog.packOrder.ref(topGraphId as H.WorkflowRunId);

      // list_runs: every filter, from the scenario's own runs.
      const packGraphs = new Map<string, H.GraphRunRef<any, any>>();

      for (const orderId of orders.keys()) {
        const order = helpersH.must(orders.get(orderId), `missing order ${orderId}`);
        const graphId = await invariants.stepRunId(app, order, 2, prog.packOrder);

        assert.ok(graphId !== undefined, `order ${orderId} made no child graph`);

        if (graphId === undefined) {
          throw new Error(`order ${orderId} made no child graph`);
        }

        packGraphs.set(orderId, prog.packOrder.ref(graphId as H.WorkflowRunId));
      }

      const workflowIds: H.WorkflowRunId[] = [
        root.id,
        ...[...orders.values()].map((run) => run.id),
        ...[...packGraphs.values()].map((run) => run.id),
        topOrder.id,
        topGraph.id,
      ];

      const damaged = helpersH.must(packs.get("o3:g"), "missing damaged pack o3:g");

      const endedTaskRuns = new Set(
        whole.flatMap((item) => (item.event.kind === "TASK_RUN_ENDED_EVENT" ? [item.event.runId.toText()] : [])),
      );

      for (const workflowRun of [root, ...orders.values(), ...packGraphs.values()]) {
        const recorded = new Set(
          whole.flatMap((item) =>
            item.event.kind === "STEP_RECORDED_EVENT" && invariants.isSameId(item.event.runId, workflowRun.id) &&
              invariants.GRAPH_STEP_END_STATES.has(item.event.state)
              ? [item.event.step]
              : []
          ),
        );

        const steps = (await invariants.steps(app, workflowRun))
          .filter((step) => step.state !== "PENDING" && step.state !== "READY" && step.state !== "STARTED");

        // The end of a task step that made a task run is the end of that run. Each other step has its step event.
        const taskRuns = new Map(steps.flatMap((step) =>
          step.kind === "TASK" && step.state === "ENDED" && step.run.kind === "RUN"
            ? [[step.number, step.run.runId.toText()] as const]
            : []
        ));

        const otherSteps = new Set(steps.map((step) => step.number).filter((number) => !taskRuns.has(number)));

        // guarantee: E11p
        assert.deepEqual([...taskRuns.values()].filter((run) => !endedTaskRuns.has(run)), [], `feed task run ends: ${workflowRun.id.toText()}`);
        // guarantee: E11p
        assert.deepEqual(recorded, otherSteps, `feed recorded steps: ${workflowRun.id.toText()}: ${JSON.stringify([[...recorded], [...otherSteps]])}`);
      }

      const listed = async (filter: H.RunFilter, pageSize: number = invariants.PAGE_SIZE): Promise<H.RunSummary[]> => {
        const rows: H.RunSummary[] = [];
        let after: H.PageCursor | undefined;

        for (let page = 0; page < invariants.PAGE_BOUND; page += 1) {
          const found = await app.ops.listRuns(filter, {
            pageSize,
            ...(after === undefined ? {} : { after }),
          });

          assert.equal(found.kind, "FOUND", JSON.stringify(found));

          if (found.kind !== "FOUND") {
            throw new Error(JSON.stringify(found));
          }

          rows.push(...found.value.items);
          after = found.value.nextPage;

          if (after === undefined) {
            return rows;
          }
        }

        assert.fail("more pages than the bound");
      };

      const workflowIdOf = (row: H.RunSummary): H.WorkflowRunId => {
        assert.equal(row.kind, "WORKFLOW", JSON.stringify(row));

        if (row.kind !== "WORKFLOW") {
          throw new Error(JSON.stringify(row));
        }

        return row.runId;
      };

      const taskIdOf = (row: H.RunSummary): H.TaskRunId => {
        assert.equal(row.kind, "TASK", JSON.stringify(row));

        if (row.kind !== "TASK") {
          throw new Error(JSON.stringify(row));
        }

        return row.runId;
      };

      const every = await listed(H.RunFilter.endedWorkflowRuns({ children: "INCLUDED" }), 2);

      assert.equal(every.length, workflowIds.length, JSON.stringify(every));
      assert.ok(
        helpersH.sameIdSet(every.map(workflowIdOf), workflowIds),
        JSON.stringify(every.map((row) => row.runId.toText())),
      );

      const byEnd = new Map<H.RunEndKind, H.WorkflowRunId[]>([
        ["COMPLETED", [root.id, helpersH.must(orders.get("o1"), "missing o1").id, helpersH.must(orders.get("o2"), "missing o2").id, helpersH.must(packGraphs.get("o1"), "missing o1 graph").id, helpersH.must(packGraphs.get("o2"), "missing o2 graph").id]],
        ["FAILED", [helpersH.must(orders.get("o3"), "missing o3").id, helpersH.must(packGraphs.get("o3"), "missing o3 graph").id, topOrder.id, topGraph.id]],
        ["CANCELLED", []],
      ]);

      for (const [kind, expected] of byEnd) {
        const rows = await listed(H.RunFilter.endedWorkflowRuns({ children: "INCLUDED", ends: [kind] }));

        assert.ok(helpersH.sameIdSet(rows.map(workflowIdOf), expected), `${kind}: ${JSON.stringify(rows)}`);
      }

      assert.deepEqual(await listed(H.RunFilter.openWorkflowRuns()), []);

      for (const [definition, expected] of [
        [prog.fulfilOrder, [...[...orders.values()].map((run) => run.id), topOrder.id]],
        [prog.packOrder, [...[...packGraphs.values()].map((run) => run.id), topGraph.id]],
        [prog.fulfilBatch, [root.id]],
      ] as const) {
        const rows = await listed(H.RunFilter.endedWorkflowRuns({ children: "INCLUDED", workflow: definition as invariants.AnyWorkflowDefinition }));

        assert.ok(helpersH.sameIdSet(rows.map(workflowIdOf), expected), JSON.stringify(rows));
      }

      // The not-completed lists hold the runs that an operator can rerun: top-level runs. A failed child run and a failed
      // step task are not in them, and they are in the lists by end.
      assert.ok(helpersH.sameIdSet((await listed(H.RunFilter.endedWorkflowRuns({ children: "LEFT_OUT", ends: H.NOT_COMPLETED_ENDS }))).map(workflowIdOf), [topOrder.id]));
      assert.ok(helpersH.sameIdSet((await listed(H.RunFilter.endedTaskRuns({ ends: H.NOT_COMPLETED_ENDS }))).map(taskIdOf), [topTask.id]));
      assert.ok(helpersH.sameIdSet((await listed(H.RunFilter.endedTaskRuns({ ends: H.NOT_COMPLETED_ENDS, task: prog.packItem }))).map(taskIdOf), [topTask.id]));
      assert.deepEqual(await listed(H.RunFilter.endedTaskRuns({ ends: H.NOT_COMPLETED_ENDS, task: "cmp01_seal_box" })), []);
      assert.ok(!(await listed(H.RunFilter.endedTaskRuns({ ends: H.NOT_COMPLETED_ENDS }))).map(taskIdOf).some((id) => invariants.isSameId(id, damaged.id)));
      assert.ok(helpersH.sameIdSet((await listed(H.RunFilter.endedTaskRuns({ ends: H.NOT_COMPLETED_ENDS }))).map(taskIdOf), [topTask.id]));
      assert.deepEqual(await listed(H.RunFilter.openTaskRuns()), []);
      assert.deepEqual(await listed(H.RunFilter.quarantinedWorkflowRuns()), []);
      assert.ok(helpersH.sameIdSet((await listed(H.RunFilter.childrenOf(root))).map(workflowIdOf), [...orders.values()].map((run) => run.id)));
      assert.ok(helpersH.sameIdSet((await listed(H.RunFilter.childrenOf(helpersH.must(orders.get("o1"), "missing o1")))).map(workflowIdOf), [helpersH.must(packGraphs.get("o1"), "missing o1 graph").id]));
      assert.deepEqual(await listed(H.RunFilter.childrenOf(helpersH.must(packGraphs.get("o1"), "missing o1 graph"))), []);

      // steps_of lists the task runs of the steps, in step order: the nodes `price` and `report` of the batch (its other
      // nodes are child runs), the three packs of o3 (its seal was skipped), and the reserve and the ship of o1.
      const stepsOfRoot = await listed(H.RunFilter.stepsOf(root));

      assert.deepEqual(stepsOfRoot.map((row) => row.name), ["cmp01_price_batch", "cmp01_summarize"], JSON.stringify(stepsOfRoot));
      const stepsOfO3Graph = await listed(H.RunFilter.stepsOf(helpersH.must(packGraphs.get("o3"), "missing o3 graph")));

      assert.ok(
        helpersH.sameIdSet(
          stepsOfO3Graph.map(taskIdOf),
          ["f", "g", "h"].map((item) => helpersH.must(packs.get(`o3:${item}`), `missing pack o3:${item}`).id),
        ),
        JSON.stringify(stepsOfO3Graph),
      );

      const stepsOfO1 = await listed(H.RunFilter.stepsOf(helpersH.must(orders.get("o1"), "missing o1")));

      assert.deepEqual(stepsOfO1.map((row) => row.name), ["cmp01_reserve_stock", "cmp01_ship_order"], JSON.stringify(stepsOfO1));
      assert.deepEqual(await listed(H.RunFilter.rerunsOf(root)), []);
      // `before` cuts at a database time between the batch and the two runs that the caller made after it.
      const older = (await listed(H.RunFilter.endedWorkflowRuns({ children: "INCLUDED", before: betweenTheGroups }))).map(workflowIdOf);
      const batchIds = workflowIds.filter((id) => !invariants.isSameId(id, topOrder.id) && !invariants.isSameId(id, topGraph.id));

      // guarantee: E01p
      assert.ok(helpersH.sameIdSet(older, batchIds), `run list before a time: ${JSON.stringify(older.map((id) => id.toText()))}`);
      // guarantee: E01p
      assert.deepEqual(await listed(H.RunFilter.endedTaskRuns({ ends: H.NOT_COMPLETED_ENDS, before: betweenTheGroups })), [], "run list before a time");
      const later = await databaseTime(app);

      // guarantee: E01p
      assert.ok(helpersH.sameIdSet((await listed(H.RunFilter.endedWorkflowRuns({ children: "INCLUDED", before: later }))).map(workflowIdOf), workflowIds), "run list before a time");
      // guarantee: E01p
      assert.ok(helpersH.sameIdSet((await listed(H.RunFilter.endedTaskRuns({ ends: H.NOT_COMPLETED_ENDS, before: later }))).map(taskIdOf), [topTask.id]), "run list before a time");

      // Ids that no run has: every read answers RunNotFound, never a retry.
      const absentGraph = unknownWorkflowRunRef();
      const absentTask = unknownTaskRunRef();
      const reads = new Map<string, unknown>();

      reads.set("graph state", await app.state(absentGraph));
      reads.set("graph steps", await app.steps(absentGraph, { pageSize: 3 }));
      reads.set("graph step", await app.step(absentGraph, "first", prog.priceBatch));
      reads.set("graph history", await app.history(absentGraph, { pageSize: 3 }));
      reads.set("graph input", await app.input(absentGraph));
      reads.set("graph wait", await app.wait(absentGraph, { maxWait: H.Duration.seconds(1) }));
      reads.set("workflow run of id", await app.workflowRun(absentGraph.id));
      reads.set("task state", await app.state(absentTask));
      reads.set("task attempts", await app.attempts(absentTask));
      reads.set("task input", await app.input(absentTask));
      reads.set("task wait", await app.wait(absentTask, { maxWait: H.Duration.seconds(1) }));

      for (const [name, outcome] of reads) {
        const value = outcome as { readonly kind?: string; readonly reason?: { readonly kind?: string; readonly retry?: string } };

        assert.equal(value.kind, "NOT_READ", `${name}: ${JSON.stringify(outcome)}`);
        assert.equal(value.reason?.kind, "RUN_NOT_FOUND", `${name}: ${JSON.stringify(outcome)}`);
        assert.equal(value.reason?.retry, "NEVER", name);
      }

      // The readers go away: the first removal removes, the second finds none, and a read of a removed reader is refused.
      for (const name of ["paged", "whole"]) {
        const removed = await app.feed.unregister(name);

        assert.equal(removed.kind, "READER_REMOVED", `${name}: ${JSON.stringify(removed)}`);
        const again = await app.feed.unregister(name);

        assert.equal(again.kind, "READER_ALREADY_ABSENT", `${name}: ${JSON.stringify(again)}`);

        const gone = await app.feed.acknowledgeAndRead(name, {
          acknowledgeTo: helpersH.must(starts.get(name), `missing ${name} start`),
          maxWait: FEED_WAIT,
        });

        assert.equal(gone.kind, "NOT_READ", `${name}: ${JSON.stringify(gone)}`);

        if (gone.kind === "NOT_READ") {
          assert.equal(gone.reason.kind, "FEED_READER_NOT_REGISTERED", `${name}: ${JSON.stringify(gone)}`);
        }
      }

      // outcome_everywhere (the program) and the effects of the program, once each.
      const effects = expectedEffects(BATCH);

      effects["reserve"]?.add(EXTRA_ORDER.orderId);
      effects["pack"]?.add(`${EXTRA_ORDER.orderId}:x`);
      await invariants.checkEffectsOnce(url, effects);
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("obs_01_a_reader_never_skips_an_event_that_commits_after_a_later_one", async () => {
  await harness.withScenario("obs01_commit_order", async ({ url, workers }) => {
    const prog = program(PLAN);
    const noticesPath = path.join(workers.logFolder, "notices.txt");

    writeFileSync(noticesPath, "", "utf8");
    workers.start("console:shared_async", { name: "w1", env: { [NOTICES_VARIABLE]: noticesPath } });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.waitForWorkers(app, 1);

      // A send in a caller transaction does not open a partition range. This run opens it.
      const warmSent = await harness.whenRangeOpen(async () =>
        app.send(prog.packItem, { orderId: "f0", item: "w", damaged: false })
      );

      assert.equal(warmSent.kind, "SENT", JSON.stringify(warmSent));

      if (warmSent.kind !== "SENT") {
        throw new Error(JSON.stringify(warmSent));
      }

      const warm = warmSent.run;
      const registered = await app.feed.register("order", { start: "NOW", maxLag: READER_LAG });

      assert.equal(registered.kind, "READER_REGISTERED", JSON.stringify(registered));

      if (registered.kind !== "READER_REGISTERED") {
        throw new Error(JSON.stringify(registered));
      }

      const start = registered.position;
      const connection = new Client({ connectionString: url });

      await connection.connect();

      const inside = await (async () => {
        try {
          return await app.inTransaction(connection, async (tx) => {
            // The scenario database ends a session that idles in a transaction (pg.ts); this one does so on purpose.
            await connection.query("SET LOCAL idle_in_transaction_session_timeout = '0'");
            // The first send writes its feed row in this transaction, which stays open.
            const first = await tx.now.send(prog.packItem, { orderId: "f1", item: "a", damaged: false });

            assert.equal(first.kind, "SENT_ON_COMMIT", JSON.stringify(first));

            if (first.kind !== "SENT_ON_COMMIT") {
              throw new Error(JSON.stringify(first));
            }

            const pending = await connection.query<{ readonly count: string }>(
              "SELECT count(*) AS count FROM perennial.perennial_feed_pending WHERE xact_id = pg_current_xact_id()::text::bigint",
            );

            // The precondition: the open transaction has written its feed row.
            assert.ok(Number(pending.rows[0]?.count) >= 1, JSON.stringify(pending.rows));

            // The second send writes its row later and commits at once.
            const second = await harness.whenRangeOpen(async () =>
              await app.send(prog.packItem, { orderId: "f2", item: "b", damaged: false })
            );

            assert.equal(second.kind, "SENT", JSON.stringify(second));

            if (second.kind !== "SENT") {
              throw new Error(JSON.stringify(second));
            }

            const read = await readToSentEvent(app, "order", start, second.run.id);

            // guarantee: O2
            assert.ok(!sentRuns(read.seen).includes(first.run.id.toText()), "the reader saw a send that was not committed");

            return { first: first.run, second: second.run, afterSecond: read.position };
          });
        } finally {
          await connection.end();
        }
      })();

      assert.equal(inside.kind, "COMMITTED", JSON.stringify(inside));

      if (inside.kind !== "COMMITTED") {
        throw new Error(JSON.stringify(inside));
      }

      const { first, second, afterSecond } = inside.value;
      // The transaction is committed. The reader goes on from its position after the second send.
      const later = await readToSentEvent(app, "order", afterSecond, first.id);

      // guarantee: O2
      assert.ok(sentRuns(later.seen).includes(first.id.toText()), "the reader never got the send that committed after its position");
      const whole = await readAll(app, "order", start);
      const order = sentRuns(whole).filter((run) => run === first.id.toText() || run === second.id.toText());

      // guarantee: O2
      assert.deepEqual(order, [second.id.toText(), first.id.toText()], `feed order of the two sends: ${JSON.stringify(order)}`);
      await ledger.openGate(url, PACK_GATE);

      for (const run of [warm, first, second]) {
        const end = await helpersH.waitForEnd(app, run, { bound: END_BOUND });

        assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
      }

      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("obs_01_the_feed_holds_a_refused_version_move", async () => {
  await harness.withScenario("obs01_refused_move", async ({ url, workers }) => {
    const prog = versionRefusalProgram();
    const worker = workers.start("version_refusal:shared_async", { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const feedStart = await watchFeed(app, "refused_move");
      const run = await helpersH.startWorkflow(app, prog.versionOne, { label: "m1" });

      await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", { what: "the run waiting for its signal" });
      const moved = await app.moveToVersion(run, { version: 2, reason: "a version with another first step" });

      assert.equal(moved.kind, "VERSION_MOVE_RECORDED", JSON.stringify(moved));
      const sent = await app.signal(run, MoveGo, { label: "m1" }, { matchKey: "m1" });

      assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
      const end = await helpersH.waitForEnd(app, run, { bound: END_BOUND });

      assert.deepEqual(end, { kind: "COMPLETED", value: { label: "m1" } }, JSON.stringify(end));

      const fed = await feedSince(app, "refused_move", feedStart);
      const applied = fed.flatMap((event) => (event.kind === "COMMAND_APPLIED_EVENT" ? [event.runId.toText()] : []));

      // The move is a command that changes no state: it has its own event.
      // guarantee: E11p
      assert.deepEqual(applied, [run.id.toText()], `feed applied commands: ${JSON.stringify(applied)}`);

      const refused = fed.flatMap((event) =>
        event.kind === "VERSION_MOVE_REFUSED_EVENT" ? [[event.runId.toText(), event.version]] : []
      );

      // guarantee: E11p
      assert.deepEqual(refused, [[run.id.toText(), 2]], `feed refused version moves: ${JSON.stringify(refused)}`);
      await invariants.checkNoStuckRun(app);
    });
  });
}, 180_000);

test("obs_01_the_feed_holds_the_end_of_a_skipped_task_node", async () => {
  await harness.withScenario("obs01_skipped_node", async ({ url, workers }) => {
    const prog = program(PLAN);
    const notices = path.join(workers.logFolder, "notices.txt");

    writeFileSync(notices, "");
    const worker = workers.start("console:shared_async", { name: "w1", env: { [NOTICES_VARIABLE]: notices } });

    await harness.openApp(prog.definitions, url, async (app) => {
      await helpersH.liveWorkerId(app, worker.pid);
      const feedStart = await watchFeed(app, "skipped_node");

      await ledger.openGate(url, PACK_GATE);
      // The damaged item fails its node, so the node that seals the box never runs.
      const run = await helpersH.startWorkflow(app, prog.packOrder, { orderId: "s1", items: ["a", "b"], damagedItem: "b" });
      const end = await helpersH.waitForEnd(app, run, { bound: END_BOUND });

      assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));

      const skipped = (await invariants.steps(app, run))
        .filter((step) => step.state === "SKIPPED")
        .map((step) => step.number);

      assert.equal(skipped.length, 1, JSON.stringify(skipped));
      const fed = await feedSince(app, "skipped_node", feedStart);

      const recorded = fed.flatMap((event) =>
        event.kind === "STEP_RECORDED_EVENT" && invariants.isSameId(event.runId, run.id)
          ? [[event.step, event.state]]
          : []
      );

      // A skipped node made no task run, so only a step event can tell its end.
      // guarantee: E11p
      assert.deepEqual(recorded, [[skipped[0], "SKIPPED"]], `feed end of the skipped node: ${JSON.stringify(recorded)}`);
      await invariants.checkNoStuckRun(app);
    });
  });
}, 120_000);
