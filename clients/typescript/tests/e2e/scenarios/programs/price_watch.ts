// Scenario DUR-04: price watch.
//
// Durable function `price_watch(sku)` records the time (`ctx.now`), an id (`ctx.new_id`) and a band (`ctx.record`; the
// recorded function gives another band at each call, and the body writes each call to the ledger), publishes `WATCH` 1,
// sends the task `quote_feed` (it publishes `QUOTE` 1, 2, 3; 2 and 3 after the gate `quote_go_<n>`),
// waits for each change of `QUOTE` (`ChangeOf.published`, with the token of the one before), starts the durable `peer`
// (a 2 s sleep) and waits for its state and then its end, runs the inline step `persist` with the recorded values (it
// stands at the gate `persist`; a lost try is repeated by the body), and publishes `WATCH` 2.
//
// A run of `price_watch` with `oversize=True` publishes a value over the cluster's stored-value limit instead.

import { randomInt } from "node:crypto";

import {
  ChangeOf,
  Duration,
  Instant,
  Retry,
  defineDurableFunction,
  definePublishedValue,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type ChangeToken,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type TaskDefinition,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  sharedExecutionOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

/** The bands are `BAND_BASE` and the `BAND_COUNT` - 1 numbers above it: two calls of the recorded function give the
 * same band once in a million times. */
export const BAND_BASE = 100;
export const BAND_COUNT = 1_000_000;

/** The ledger facts of a call of the recorded function: it runs in the durable body, not in an attempt. */
const RECORDED_CALL: ledger.AttemptFacts = { operationKey: "recorded-function", attempt: 0, fencingToken: 0 };

/** The recorded function of the band: another band at each call, so a replay that calls it again, instead of reading
 * the record, gives the body another band. */
function computeBand(): number {
  return BAND_BASE + randomInt(BAND_COUNT);
}

/** The ledger key of a call of the recorded function: the sku and the band that the call gave. */
export function bandKey(sku: string, band: number): string {
  return `${sku}|${String(band)}`;
}

export const QUOTE_COUNT = 3;
export const PEER_SLEEP = Duration.seconds(2);
export const WAIT_WINDOW = Duration.minutes(10);

/** The until bound of every change wait: far above the scenario's run time, so only a change ends a wait. */
export const PERSIST_GATE = "persist";
export const INLINE_GATED_TIMEOUT = Duration.seconds(45);

/** The timeout of the inline step that waits at a gate: below the 60 s wake-up time limit (a configuration rule), far
 * above the seconds that the harness takes to place a kill. */
export const PERSIST_TRIES = 2;

/** The tries of `persist` that the body makes: the scenario kills one worker, which loses one try. */
export const STORED_VALUE_LIMIT_BYTES = 64 * 1024;

/** The stored-value limit that the workers register for the cluster. */
export const OVERSIZE_CHARS = STORED_VALUE_LIMIT_BYTES + 1_024;

/** Characters (one byte each) of the published value of the oversize run: over the limit. */
export const ISOLATED_PROCESSES = 3;
export const SEATS_PER_SHARED_PROCESS = 6;

export const WATCH = definePublishedValue({ name: "dur04_watch", value: h.int() });
export const QUOTE = definePublishedValue({ name: "dur04_quote", value: h.int() });
export const BULK = definePublishedValue({ name: "dur04_bulk", value: h.string() });

/** The gate that the feed waits at before it publishes quote `number` (2 and 3). */
export function quoteGate(number: number): string {
  return `quote_go_${String(number)}`;
}

export interface WatchIn {
  readonly sku: string;
  readonly oversize: boolean;
}

export interface QuoteIn {
  readonly sku: string;
}

export interface QuotesDone {
  readonly sku: string;
}

export interface PeerIn {
  readonly sku: string;
}

export interface PeerOut {
  readonly sku: string;
}

export interface PersistIn {
  readonly sku: string;
  readonly t0: Instant;
  readonly ref: string;
  readonly band: number;
}

export interface Persisted {
  readonly sku: string;
}

export interface Watch {
  readonly sku: string;
  readonly t0: Instant;
  readonly ref: string;
  readonly band: number;
  readonly quotes: readonly number[];
  readonly peer: PeerOut;
}

/** The ledger key that names the values one try of `persist` received. `t0` keeps the microseconds of the recorded
 * time (`ctx.now()` gives an `Instant`), as Python's `datetime` does. */
export function argsKey(value: PersistIn): string {
  return `${value.t0.toJSON()}|${value.ref}|${String(value.band)}`;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly priceWatch: DurableFunctionDefinition<WatchIn, Watch, never>;
  readonly peer: DurableFunctionDefinition<PeerIn, PeerOut, never>;
  readonly quoteFeed: TaskDefinition<QuoteIn, QuotesDone, never>;
  readonly persist: TaskDefinition<PersistIn, Persisted, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const sharedExecution = sharedExecutionOf(mode);

  const quoteFeed = defineTask({
    name: "dur04_quote_feed",
    input: h.object({ sku: h.string() }),
    output: h.object({ sku: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    published: [QUOTE],
  });

  const persist = defineTask({
    name: "dur04_persist",
    input: h.object({ sku: h.string(), t0: h.instant(), ref: h.string(), band: h.int() }),
    output: h.object({ sku: h.string() }),
    execution: sharedExecution,
    timeout: INLINE_GATED_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const peer = defineDurableFunction({
    name: "dur04_peer",
    version: 1,
    input: h.object({ sku: h.string() }),
    output: h.object({ sku: h.string() }),
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
  });

  const priceWatch = defineDurableFunction({
    name: "dur04_price_watch",
    version: 1,
    input: h.object({ sku: h.string(), oversize: h.bool() }),
    output: h.object({
      sku: h.string(),
      t0: h.instant(),
      ref: h.string(),
      band: h.int(),
      quotes: h.array(h.int()),
      peer: h.object({ sku: h.string() }),
    }),
    execution,
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
    published: [WATCH, BULK],
    otherTargets: [quoteFeed, peer],
  });

  const quoteFeedBody = implement(quoteFeed, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    for (let number = 1; number <= QUOTE_COUNT; number += 1) {
      if (number > 1) {
        const closed = await ledger.waitGate(quoteGate(number));

        if (closed !== undefined) {
          throw new Error(`quote_feed ${value.sku}: the gate ${closed.gate} was never opened`);
        }
      }

      await attempt.publish(QUOTE, number);
      await ledger.recordStart("quotes", `${value.sku}-${String(number)}`, facts);
      await ledger.applyEffect("quotes", `${value.sku}-${String(number)}`, facts);
    }

    return ok({ sku: value.sku });
  });

  const persistBody = implement(persist, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("persist_args", argsKey(value), facts);
    await ledger.recordStart("persist", value.sku, facts);
    const closed = await ledger.waitGate(PERSIST_GATE);

    if (closed !== undefined) {
      throw new Error(`persist ${value.sku}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("persist", value.sku, facts);

    return ok({ sku: value.sku });
  });

  const peerBody = implement(peer, async (ctx, value) => {
    await ctx.sleep(PEER_SLEEP);

    return ok({ sku: value.sku });
  });

  const priceWatchBody = implement(priceWatch, async (ctx, value) => {
    const t0 = await ctx.now();
    const ref = await ctx.newId();
    const computed: number[] = [];

    const recorded = await ctx.record(h.int(), () => {
      const band = computeBand();

      computed.push(band);

      return band;
    });

    if (recorded.kind !== "OK") {
      throw new Error(`record refused: ${JSON.stringify(recorded)}`);
    }

    const band = recorded.value;

    // The test's instrument: the calls of the recorded function in this wake-up. (The body of an app does no I/O.)
    for (const given of computed) {
      await ledger.recordStart("band", bandKey(value.sku, given), RECORDED_CALL);
    }

    await ctx.publish(WATCH, 1);

    if (value.oversize) {
      await ctx.publish(BULK, "x".repeat(OVERSIZE_CHARS));

      return ok({
        sku: value.sku,
        t0,
        ref,
        band,
        quotes: [],
        peer: { sku: value.sku },
      });
    }

    const sent = await ctx.send(quoteFeed, { sku: value.sku });

    if (sent.kind !== "SENT") {
      throw new Error(`send refused: ${JSON.stringify(sent)}`);
    }

    const feed = sent.run;
    const quotes: number[] = [];
    let token: ChangeToken | undefined;

    for (let index = 0; index < QUOTE_COUNT; index += 1) {
      const change = await ctx.waitFirst([ChangeOf.published(feed, QUOTE, token)], { until: WAIT_WINDOW });

      if (change.kind !== "FIRST" || change.value.kind !== "SEEN" || typeof change.value.value !== "number") {
        throw new Error(`quote change wait gave ${JSON.stringify(change)}`);
      }

      quotes.push(change.value.value);
      token = change.value.token;
    }

    const started = await ctx.start(peer, { sku: value.sku });

    if (started.kind !== "STARTED") {
      throw new Error(`start refused: ${JSON.stringify(started)}`);
    }

    const peerRun = started.run;
    const stateWait = await ctx.waitFirst([ChangeOf.state(peerRun)], { until: WAIT_WINDOW });

    if (stateWait.kind !== "FIRST" || stateWait.value.kind !== "SEEN") {
      throw new Error(`state wait gave ${JSON.stringify(stateWait)}`);
    }

    const endWait = await ctx.waitFirst([ChangeOf.end(peerRun)], { until: WAIT_WINDOW });

    if (endWait.kind !== "FIRST") {
      throw new Error(`end wait gave ${JSON.stringify(endWait)}`);
    }

    if (endWait.value.kind === "NOT_COMPLETED") {
      return endWait.value;
    }

    if (endWait.value.kind !== "COMPLETED") {
      throw new Error(`end wait gave ${JSON.stringify(endWait)}`);
    }

    const peerOut = endWait.value.value as PeerOut;
    const persistInput: PersistIn = { sku: value.sku, t0, ref, band };
    let outcome = await ctx.runInlineStep(persist, persistInput);

    for (let attempt = 0; attempt < PERSIST_TRIES - 1; attempt += 1) {
      if (outcome.kind === "COMPLETED") {
        break;
      }

      if (outcome.kind === "NOT_COMPLETED") {
        outcome = await ctx.runInlineStep(persist, persistInput);
      }
    }

    if (outcome.kind === "COMPLETED") {
      await ctx.publish(WATCH, 2);

      return ok({
        sku: value.sku,
        t0,
        ref,
        band,
        quotes,
        peer: peerOut,
      });
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return outcome;
    }

    throw new Error(`persist ended ${JSON.stringify(outcome)}`);
  });

  const definitions = scenarioDefinitions({
    tasks: [quoteFeedBody, persistBody],
    workflows: [priceWatchBody, peerBody],
    cluster: { storedValueLimitBytes: STORED_VALUE_LIMIT_BYTES },
  });

  const result: Program = {
    mode,
    definitions,
    priceWatch,
    peer,
    quoteFeed,
    persist,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return {
    isolated: ISOLATED_PROCESSES,
    sharedSeats: SEATS_PER_SHARED_PROCESS,
  };
}

export function workerName(mode: Mode): string {
  return `dur04-${mode}`;
}
