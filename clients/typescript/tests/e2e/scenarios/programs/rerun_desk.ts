// Scenario TXN-03: the payout desk, a keyed task rerun through the outbox relay of an app database.
//
// The task `pay_out(PayoutIn)` refuses with its declared error `PayoutRefused` on its first start for a payout ref and
// pays on every later start (the ledger counts the starts). Each body writes the text of its origin into the ledger
// effect `origin`, so the scenario reads how the relay made the run.
//
// The worker reads the app database URL from `PERENNIAL_APP_DATABASE_URL`; its relay of the `payouts` app database polls
// every 200 ms.

import {
  Duration,
  Retry,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  type AppDatabase,
  type Attempt,
  type Definitions as DefinitionsType,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";
import { originText } from "./digest.ts";

export const PAYOUTS_DATABASE = "payouts";
export const APP_DATABASE_URL_VARIABLE = "PERENNIAL_APP_DATABASE_URL";
export const POLL_EVERY = Duration.milliseconds(200);
/** The poll interval of the relay of the `payouts` app database. */

export const REFUSED_STARTS = 1;
/** The number of starts of one payout ref that end in `PayoutRefused`: the source run refuses, every later run pays. */

export const PayoutRefused = defineError("PAYOUT_REFUSED", h.object({ ref: h.string() }));

export interface PayoutIn {
  readonly ref: string;
}

export interface Paid {
  readonly ref: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly payOut: TaskDefinition<PayoutIn, Paid, ReturnType<typeof PayoutRefused>>;
}

function ledgerDatabaseUrl(): string {
  const url = process.env[ledger.DATABASE_URL_VARIABLE];

  if (url === undefined || url.length === 0) {
    throw new Error(`rerun_desk: ${ledger.DATABASE_URL_VARIABLE} is not set in this process`);
  }

  return url;
}

async function startsBefore(ref: string): Promise<number> {
  const starts = await ledger.bodyStarts(ledgerDatabaseUrl(), "pay_out");

  return starts.filter((start) => start.key === ref).length;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const payOut = defineTask({
    name: "txn03_pay_out",
    input: h.object({ ref: h.string() }),
    output: h.object({ ref: h.string() }),
    errors: [PayoutRefused],
    execution: executionOf("shared_async"),
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const body = implement(payOut, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const before = await startsBefore(value.ref);

    await ledger.recordStart("pay_out", value.ref, facts);
    await ledger.applyEffect("origin", `${value.ref}:${String(before)}:${originText(attempt.origin)}`, facts);

    if (before < REFUSED_STARTS) {
      return err(PayoutRefused({ ref: value.ref }));
    }

    await ledger.applyEffect("payout", value.ref, facts);

    return ok({ ref: value.ref });
  });

  cached = { definitions: scenarioDefinitions({ tasks: [body] }), payOut };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { sharedSeats: 4 };
}

export function workerName(_mode: Mode): string {
  return "txn03-poll";
}

/** The `payouts` app database when its URL is in `PERENNIAL_APP_DATABASE_URL`. */
export function appDatabasesOfEnv(): readonly AppDatabase[] {
  const url = process.env[APP_DATABASE_URL_VARIABLE];

  if (url === undefined || url.length === 0) {
    return [];
  }

  return [{ name: PAYOUTS_DATABASE, url, relayWake: { kind: "POLL", every: POLL_EVERY } }];
}
