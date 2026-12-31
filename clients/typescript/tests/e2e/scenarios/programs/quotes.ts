// Scenario SIG-04: quote negotiation, replies to signals.

import {
  ChangeOf,
  Duration,
  Once,
  Retry,
  defineDurableFunction,
  defineError,
  defineSignal,
  err,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
  StoredValueLimit,
} from "../../../../perennial/src/index.ts";

import {
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  executionOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { gatedTask, type Done, type Label } from "./gated.ts";

export const QUOTE_WINDOW = Duration.minutes(10);
export const QUOTE_BUFFER = 2;
export const STORED_VALUE_LIMIT_BYTES = 64 * 1024;
export const CENTS_PER_LETTER = 100;
export const SELLER_DEADLINE = Duration.minutes(30);

export type Plan = "normal" | "held" | "ends_unasked";

export interface SellerIn {
  readonly item: string;
  readonly plan: Plan;
}

export interface Offer {
  readonly item: string;
  readonly cents: number;
}

export interface Sold {
  readonly item: string;
}

export const NoOffer = defineError("NO_OFFER", h.object({ item: h.string() }));

export const Quote = defineSignal({
  name: "sig04_quote",
  payload: h.object({ item: h.string() }),
  reply: h.object({ item: h.string(), cents: h.int() }),
  bufferLimit: QUOTE_BUFFER,
});

export function offerFor(item: string): Offer {
  return { item, cents: CENTS_PER_LETTER * item.length };
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly seller: DurableFunctionDefinition<SellerIn, Sold, never>;
  readonly buyer: DurableFunctionDefinition<Label, Offer, ReturnType<typeof NoOffer>>;
  readonly buyerOrStart: DurableFunctionDefinition<Label, Offer, ReturnType<typeof NoOffer>>;
  readonly price: TaskDefinition<Label, Done, never>;
  readonly hold: TaskDefinition<Label, Done, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const price = gatedTask("sig04_price", "price", mode, {
    retry: Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: [...LOSS_CODES] }),
  });

  const hold = gatedTask("sig04_hold", "hold", mode);

  const seller = defineDurableFunction({
    name: "sig04_seller",
    version: 1,
    input: h.object({ item: h.string(), plan: h.enumOf(["normal", "held", "ends_unasked"]) }),
    output: h.object({ item: h.string() }),
    execution,
    deadline: RunDeadline.after(SELLER_DEADLINE),
    retention: RETENTION,
    signals: [Quote],
  });

  const buyer = defineDurableFunction({
    name: "sig04_buyer",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ item: h.string(), cents: h.int() }),
    errors: [NoOffer],
    execution,
    deadline: RunDeadline.after(SELLER_DEADLINE),
    retention: RETENTION,
    otherTargets: [seller],
  });

  const buyerOrStart = defineDurableFunction({
    name: "sig04_buyer_or_start",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ item: h.string(), cents: h.int() }),
    errors: [NoOffer],
    execution,
    deadline: RunDeadline.after(SELLER_DEADLINE),
    retention: RETENTION,
    otherTargets: [seller],
  });

  const sellerBody = implement(seller, async (ctx, value) => {
    const item: Label = { label: value.item };

    if (value.plan !== "normal") {
      const held = await ctx.runStep(hold.definition, item);

      if (held.kind === "NOT_COMPLETED") {
        return held;
      }

      if (held.kind !== "COMPLETED") {
        throw new Error(`hold ended ${JSON.stringify(held)}`);
      }
    }

    if (value.plan === "ends_unasked") {
      return ok({ item: value.item });
    }

    const first = await ctx.wait(Quote.arrival(), { until: QUOTE_WINDOW });

    if (first.kind === "TIME_REACHED") {
      return ok({ item: value.item });
    }

    if (first.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`first quote wait ended ${JSON.stringify(first)}`);
    }

    const priced = await ctx.runStep(price.definition, item);

    if (priced.kind === "COMPLETED") {
      await ctx.reply(first, offerFor(value.item));
    } else if (priced.kind === "NOT_COMPLETED") {
      return priced;
    } else {
      throw new Error(`price ended ${JSON.stringify(priced)}`);
    }

    const second = await ctx.wait(Quote.arrival(), { until: QUOTE_WINDOW });

    if (second.kind === "SIGNAL_RECEIVED" || second.kind === "TIME_REACHED") {
      return ok({ item: value.item });
    }

    throw new Error(`second quote wait ended ${JSON.stringify(second)}`);
  });

  const buyerBody = implement(buyer, async (ctx, value) => {
    const started = await ctx.start(seller, { item: value.label, plan: "normal" });

    if (started.kind !== "STARTED") {
      return started;
    }

    const sent = await ctx.signal(started.run, Quote, { item: value.label });

    if (sent.kind !== "SIGNALED") {
      return sent;
    }

    const reply = await ctx.wait(ChangeOf.reply(sent.sent), { until: QUOTE_WINDOW });

    if (reply.kind === "REPLIED") {
      return ok(reply.value as Offer);
    }

    return err(NoOffer({ item: value.label }));
  });

  const buyerOrStartBody = implement(buyerOrStart, async (ctx, value) => {
    const started = await ctx.signalOrStart(
      seller,
      { item: value.label, plan: "normal" },
      Quote,
      { item: value.label },
      { key: Once.forever(`sig04-${value.label}`) },
    );

    if (started.kind !== "STARTED_WITH_SIGNAL" && started.kind !== "SIGNALED_OPEN_RUN") {
      return err(NoOffer({ item: value.label }));
    }

    const reply = await ctx.wait(ChangeOf.reply(started.sent), { until: QUOTE_WINDOW });

    if (reply.kind === "REPLIED") {
      return ok(reply.value as Offer);
    }

    return err(NoOffer({ item: value.label }));
  });

  const definitions = scenarioDefinitions({
    tasks: [price.body, hold.body],
    workflows: [sellerBody, buyerBody, buyerOrStartBody],
    cluster: { storedValueLimit: StoredValueLimit.atMostBytes(STORED_VALUE_LIMIT_BYTES) },
  });

  const result: Program = {
    mode,
    definitions,
    seller,
    buyer,
    buyerOrStart,
    price: price.definition,
    hold: hold.definition,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: 6, sharedSeats: 8 };
}

export function workerName(mode: Mode): string {
  return `sig04-${mode}`;
}
