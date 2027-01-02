// Scenario TXN-02: the storefront on its own database, relayed by poll and by LISTEN.
//
// The definitions: the durable function `checkout` runs the step `checkout_step` and returns `Done`; the durable
// function `cart_session` waits for one `GoSignal` of its cart and returns its note; the task `email` records the
// effect `email`. Every body writes its ledger effect under the cart id.
//
// `program()` builds the definitions once. The worker reads the app database URL from `PERENNIAL_APP_DATABASE_URL` and
// the relay wake from `PERENNIAL_E2E_STOREFRONT_WAKE`: `poll`, `listen` (on the database URL) or `listen_on_session_url`
// (on the URL in `PERENNIAL_APP_DATABASE_SESSION_URL`).

import {
  Duration,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type AppDatabase,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type RelayWake,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const SALES_DATABASE = "sales";
export const SESSION_WINDOW = Duration.minutes(5);
export const APP_DATABASE_URL_VARIABLE = "PERENNIAL_APP_DATABASE_URL";
export const WAKE_VARIABLE = "PERENNIAL_E2E_STOREFRONT_WAKE";
export const SESSION_URL_VARIABLE = "PERENNIAL_APP_DATABASE_SESSION_URL";
export const POLL_EVERY = Duration.milliseconds(200);
/** The poll interval of the `sales` app database relay of a worker that polls. */

export interface CartRef {
  readonly cartId: string;
}

export interface Done {
  readonly effect: string;
  readonly cartId: string;
}

export const GoSignal = defineSignal({
  name: "txn02_go",
  payload: h.object({ note: h.string() }),
  bufferLimit: 2,
  matchKey: "REQUIRED",
});

export interface Program {
  readonly definitions: DefinitionsType;
  readonly checkout: DurableFunctionDefinition<CartRef, Done, never>;
  readonly cartSession: DurableFunctionDefinition<CartRef, string, never>;
  readonly checkoutStep: TaskDefinition<CartRef, Done, never>;
  readonly email: TaskDefinition<CartRef, Done, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const checkoutStep = defineTask({
    name: "txn02_checkout_step",
    input: h.object({ cartId: h.string() }),
    output: h.object({ effect: h.string(), cartId: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const email = defineTask({
    name: "txn02_email",
    input: h.object({ cartId: h.string() }),
    output: h.object({ effect: h.string(), cartId: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const checkout = defineDurableFunction({
    name: "txn02_checkout",
    version: 1,
    input: h.object({ cartId: h.string() }),
    output: h.object({ effect: h.string(), cartId: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const cartSession = defineDurableFunction({
    name: "txn02_cart_session",
    version: 1,
    input: h.object({ cartId: h.string() }),
    output: h.string(),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [GoSignal],
  });

  const checkoutStepBody = implement(checkoutStep, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("checkout_step", value.cartId, facts);
    await ledger.applyEffect("checkout", value.cartId, facts);

    return ok({ effect: "checkout", cartId: value.cartId });
  });

  const emailBody = implement(email, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("email", value.cartId, facts);
    await ledger.applyEffect("email", value.cartId, facts);

    return ok({ effect: "email", cartId: value.cartId });
  });

  const checkoutBody = implement(checkout, async (ctx, value) => {
    const done = await ctx.runStep(checkoutStep, value);

    if (done.kind === "COMPLETED") {
      return ok(done.value);
    }

    if (done.kind === "NOT_COMPLETED") {
      return done;
    }

    throw new Error(`checkout: the step ended ${JSON.stringify(done)}`);
  });

  const cartSessionBody = implement(cartSession, async (ctx, value) => {
    const waited = await ctx.wait(GoSignal.arrival({ matchKey: value.cartId }), {
      until: SESSION_WINDOW,
    });

    if (waited.kind === "TIME_REACHED") {
      throw new Error(`${value.cartId}: no GoSignal within the bound`);
    }

    if (waited.kind !== "SIGNAL_RECEIVED") {
      throw new Error(`${value.cartId}: unexpected GoSignal wait ${JSON.stringify(waited)}`);
    }

    return ok(waited.payload.note);
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [checkoutStepBody, emailBody],
      workflows: [checkoutBody, cartSessionBody],
    }),
    checkout,
    cartSession,
    checkoutStep,
    email,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { sharedSeats: 4 };
}

/** The relay wake that `PERENNIAL_E2E_STOREFRONT_WAKE` names; a worker with no wake name polls. */
function relayWakeOfEnv(): RelayWake {
  switch (process.env[WAKE_VARIABLE]) {
    case "listen":
      return { kind: "LISTEN_ON_DATABASE_URL" };
    case "listen_on_session_url": {
      const url = process.env[SESSION_URL_VARIABLE];

      if (url === undefined || url.length === 0) {
        throw new Error(`${SESSION_URL_VARIABLE} is not set in this process`);
      }

      return { kind: "LISTEN_ON_SESSION_URL", url };
    }

    case undefined:
    default:
      return { kind: "POLL", every: POLL_EVERY };
  }
}

export function workerName(_mode: Mode): string {
  switch (relayWakeOfEnv().kind) {
    case "LISTEN_ON_DATABASE_URL":
      return "txn02-listen";
    case "LISTEN_ON_SESSION_URL":
      return "txn02-listen-session";
    case "POLL":
      return "txn02-poll";
  }
}

/** The `sales` app database when its URL is in `PERENNIAL_APP_DATABASE_URL`. */
export function appDatabasesOfEnv(): readonly AppDatabase[] {
  const url = process.env[APP_DATABASE_URL_VARIABLE];

  if (url === undefined || url.length === 0) {
    return [];
  }

  return [
    {
      name: SALES_DATABASE,
      url,
      relayWake: relayWakeOfEnv(),
    },
  ];
}
