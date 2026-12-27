import {
  Definitions,
  Duration,
  Horsies,
  Once,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  WorkflowRunId,
  check,
  defineDurableFunction,
  defineError,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  Instant,
  ok,
} from "horsies";
import type {
  Err,
  InvalidCall,
  NewSegment,
  NewSegmentWithOpenSteps,
  Reason,
  RecordedValueInvalid,
  SignalOrStartOutcome as HorsiesSignalOrStartOutcome,
  TaskResult,
  TaskRunState,
  WorkflowContext,
  WorkflowResult,
  WorkflowRunState,
  RunRefOf,
} from "horsies";
import type { BillingGatewayClient, TaxServiceClient } from "./clients.js";

/** The state of a run as text: its state code (the kind of a paused or ended run), and the end of an ended run. */
function stateText(status: TaskRunState | WorkflowRunState): string {
  switch (status.kind) {
    case "OPEN":
    case "QUARANTINED":
      return status.code;
    case "PAUSED":
    case "QUARANTINED_WHILE_PAUSED":
      return status.kind;
    case "ENDED":
      return `ENDED (${status.end})`;
    default:
      return status satisfies never;
  }
}
import {
  addHours,
  addOneMonthUtc,
  assertNever,
  computeTotalCents,
  customerSubscriptionKey,
  formatBillingMonth,
  initialSubscriptionInput,
  pickEarlierDate,
  type CustomerRunLookup,
  type PlanChangedEvent,
  type SignalOrStartOutcome,
  type SignupEvent,
  type SubscriptionStateInput,
} from "./domain.js";

const SEGMENT_ROLLOVER_MARGIN = 20;
const FIVE_YEARS_DAYS = 365 * 5;
// A keyed call whose reply was lost is called again with the same key and dedup key; they make that safe.
const SAME_CALL_ATTEMPTS = 3;

export const billingQueue = Queue("subscription_billing", { priority: 20 });

// Distinct retention classes per record lifecycle: 7 years for billing, 90 days for tax polls.
const billingRetention = Retention.days(2_555);
const taxPollRetention = Retention.days(90);

export const CardDeclined = defineError(
  "CARD_DECLINED",
  h.object({ reason: h.string() }),
);

export const GatewayUnavailable = defineError(
  "GATEWAY_UNAVAILABLE",
  h.object({ detail: h.string() }),
);

export const TaxServiceUnavailable = defineError(
  "TAX_SERVICE_UNAVAILABLE",
  h.object({ detail: h.string() }),
);

type ChargeError = h.infer<typeof CardDeclined> | h.infer<typeof GatewayUnavailable>;
type TaxError = h.infer<typeof TaxServiceUnavailable>;

export const signupSignal = defineSignal({
  name: "signup",
  payload: h.object({
    planId: h.string(),
    priceCents: h.int(),
    taxRegion: h.string(),
  }),
  bufferLimit: 10,
});

export const planChangedSignal = defineSignal({
  name: "plan_changed",
  payload: h.object({
    newPlanId: h.string(),
    newPriceCents: h.int(),
    effectiveAt: h.instant(),
  }),
  bufferLimit: 100,
});

export const cancelSubscriptionSignal = defineSignal({
  name: "cancel_subscription",
  payload: h.object({ reason: h.string() }),
  bufferLimit: 10,
});

const chargeInputSchema = h.object({
  customerId: h.string(),
  planId: h.string(),
  billingMonth: h.string(),
  amountCents: h.int(),
});

const chargeOutputSchema = h.object({
  invoiceId: h.string(),
  chargedAt: h.instant(),
});
type ChargeReceipt = h.infer<typeof chargeOutputSchema>;

const chargeRetry = Retry.exponential({
  maxAttempts: 6,
  base: Duration.seconds(10),
  maxDelay: Duration.minutes(15),
  jitterPct: 20,
  on: [GatewayUnavailable, "TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const chargeMonthlyTask = defineTask({
  name: "charge_monthly_subscription",
  input: chargeInputSchema,
  output: chargeOutputSchema,
  errors: [CardDeclined, GatewayUnavailable],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(30),
  queue: billingQueue,
  retry: chargeRetry,
  retention: billingRetention,
});

const taxCheckInputSchema = h.object({
  taxRegion: h.string(),
  currentRuleVersion: h.string(),
});

const taxCheckOutputSchema = h.object({
  ruleChanged: h.bool(),
  ruleVersion: h.string(),
  rateBps: h.int(),
});
type TaxCheck = h.infer<typeof taxCheckOutputSchema>;

const taxRetry = Retry.exponential({
  maxAttempts: 4,
  base: Duration.seconds(5),
  maxDelay: Duration.minutes(2),
  jitterPct: 20,
  on: [TaxServiceUnavailable, "TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const checkTaxRuleTask = defineTask({
  name: "check_tax_rule",
  input: taxCheckInputSchema,
  output: taxCheckOutputSchema,
  errors: [TaxServiceUnavailable],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(20),
  queue: billingQueue,
  retry: taxRetry,
  retention: taxPollRetention,
});

const subscriptionStateSchema = h.object({
  customerId: h.string(),
  activePlanId: h.optional(h.string()),
  priceCents: h.int(),
  taxRegion: h.string(),
  taxRuleVersion: h.string(),
  taxRateBps: h.int(),
  awaitingTaxRuleChange: h.bool(),
  lastChargedMonth: h.optional(h.string()),
  nextChargeAt: h.optional(h.instant()),
  nextTaxCheckAt: h.optional(h.instant()),
});

const subscriptionEndSchema = h.object({
  customerId: h.string(),
  endReason: h.string(),
  lastChargedMonth: h.optional(h.string()),
});
type SubscriptionEnd = h.infer<typeof subscriptionEndSchema>;

export const customerSubscription = defineDurableFunction({
  name: "customer_subscription",
  version: 1,
  input: subscriptionStateSchema,
  output: subscriptionEndSchema,
  execution: "SHARED_ASYNC",
  // Runs open longer than 5 years end DEADLINE_PASSED automatically.
  deadline: Duration.days(FIVE_YEARS_DAYS),
  queue: billingQueue,
  retention: billingRetention,
  signals: [signupSignal, planChangedSignal, cancelSubscriptionSignal],
  maxStepsPerSegment: 500,
  otherTargets: [chargeMonthlyTask, checkTaxRuleTask],
});

type SubscriptionRun = RunRefOf<typeof customerSubscription>;

type SubscriptionStateWire = h.infer<typeof subscriptionStateSchema>;

/** The stored state: each time as an `Instant`. */
function stateForInput(state: SubscriptionStateInput): SubscriptionStateWire {
  return {
    ...state,
    nextChargeAt: state.nextChargeAt === undefined ? undefined : Instant.fromDate(state.nextChargeAt),
    nextTaxCheckAt: state.nextTaxCheckAt === undefined ? undefined : Instant.fromDate(state.nextTaxCheckAt),
  };
}

/** The state of the body: each time as a `Date`, for the date arithmetic of the body. */
function stateOfInput(input: SubscriptionStateWire): SubscriptionStateInput {
  return {
    ...input,
    nextChargeAt: input.nextChargeAt?.toDate(),
    nextTaxCheckAt: input.nextTaxCheckAt?.toDate(),
  };
}

/** Goes on in a fresh segment with the same run id, with `state` as its input. */
function rollOverSegment(
  ctx: WorkflowContext,
  state: SubscriptionStateInput,
): NewSegment | Err<NewSegmentWithOpenSteps> | Err<InvalidCall<RecordedValueInvalid>> {
  const segment = ctx.newSegment(customerSubscription, stateForInput(state));
  return segment.kind === "OK" ? segment.value : segment;
}

export function buildBillingDefinitions(
  gateway: BillingGatewayClient,
  taxService: TaxServiceClient,
): Definitions {
  const chargeImpl = implement(
    chargeMonthlyTask,
    async (attempt, input): Promise<TaskResult<ChargeReceipt, ChargeError>> => {
      const res = await gateway.chargeMonthly(
        input.customerId,
        input.planId,
        input.billingMonth,
        input.amountCents,
        attempt.operationKey,
      );
      switch (res.kind) {
        case "CHARGED":
          return ok({ invoiceId: res.invoiceId, chargedAt: Instant.fromDate(res.chargedAt) });
        case "CARD_DECLINED":
          return err(CardDeclined({ reason: res.reason }));
        case "GATEWAY_UNAVAILABLE":
          return err(GatewayUnavailable({ detail: res.detail }));
        default:
          return assertNever(res);
      }
    },
  );

  const taxImpl = implement(
    checkTaxRuleTask,
    async (_attempt, input): Promise<TaskResult<TaxCheck, TaxError>> => {
      const res = await taxService.checkTaxRule(input.taxRegion, input.currentRuleVersion);
      switch (res.kind) {
        case "CHECKED":
          return ok({
            ruleChanged: res.ruleChanged,
            ruleVersion: res.ruleVersion,
            rateBps: res.rateBps,
          });
        case "TAX_SERVICE_UNAVAILABLE":
          return err(TaxServiceUnavailable({ detail: res.detail }));
        default:
          return assertNever(res);
      }
    },
  );

  const subscriptionImpl = implement(
    customerSubscription,
    async (ctx, input): Promise<WorkflowResult<SubscriptionEnd>> => {
      let state: SubscriptionStateInput = stateOfInput(input);

      for (;;) {
        // Roll over into a fresh segment with the same WorkflowRunId before hitting segment limit.
        if (ctx.segmentStepsLeft() < SEGMENT_ROLLOVER_MARGIN) {
          return rollOverSegment(ctx, state);
        }

        const now = (await ctx.now()).toDate();

        if (
          state.activePlanId !== undefined &&
          state.nextChargeAt !== undefined &&
          now.getTime() >= state.nextChargeAt.getTime()
        ) {
          const billingMonth = formatBillingMonth(state.nextChargeAt);
          if (state.lastChargedMonth !== billingMonth) {
            const amountCents = computeTotalCents(state.priceCents, state.taxRateBps);
            const chargeRes = await ctx.runStep(chargeMonthlyTask, {
              customerId: state.customerId,
              planId: state.activePlanId,
              billingMonth,
              amountCents,
            });
            switch (chargeRes.kind) {
              case "COMPLETED":
                state = {
                  ...state,
                  lastChargedMonth: billingMonth,
                  nextChargeAt: addOneMonthUtc(state.nextChargeAt),
                };
                break;
              case "CARD_DECLINED":
                return ok({
                  customerId: state.customerId,
                  endReason: `CARD_DECLINED: ${chargeRes.reason}`,
                  lastChargedMonth: state.lastChargedMonth,
                });
              case "GATEWAY_UNAVAILABLE":
              case "NOT_COMPLETED":
                // Retry on next day's wake-up without double-charging (lastChargedMonth unchanged).
                state = { ...state, nextChargeAt: addHours(now, 24) };
                break;
              default:
                return assertNever(chargeRes);
            }
          } else {
            state = { ...state, nextChargeAt: addOneMonthUtc(state.nextChargeAt) };
          }
        }

        if (
          state.awaitingTaxRuleChange &&
          state.nextTaxCheckAt !== undefined &&
          now.getTime() >= state.nextTaxCheckAt.getTime()
        ) {
          const taxRes = await ctx.runStep(checkTaxRuleTask, {
            taxRegion: state.taxRegion,
            currentRuleVersion: state.taxRuleVersion,
          });
          switch (taxRes.kind) {
            case "COMPLETED":
              if (taxRes.value.ruleChanged) {
                state = {
                  ...state,
                  taxRuleVersion: taxRes.value.ruleVersion,
                  taxRateBps: taxRes.value.rateBps,
                  awaitingTaxRuleChange: false,
                  nextTaxCheckAt: undefined,
                };
              } else {
                state = { ...state, nextTaxCheckAt: addHours(now, 12) };
              }
              break;
            case "TAX_SERVICE_UNAVAILABLE":
            case "NOT_COMPLETED":
              state = { ...state, nextTaxCheckAt: addHours(now, 12) };
              break;
            default:
              return assertNever(taxRes);
          }
        }

        if (ctx.segmentStepsLeft() < SEGMENT_ROLLOVER_MARGIN) {
          return rollOverSegment(ctx, state);
        }

        const fallbackWake = addHours(now, 24 * 7);
        const waitUntil = pickEarlierDate(state.nextChargeAt, state.nextTaxCheckAt, fallbackWake);
        const event = await ctx.waitFirst(
          {
            signup: signupSignal.arrival(),
            planChanged: planChangedSignal.arrival(),
            cancelSubscription: cancelSubscriptionSignal.arrival(),
          },
          { until: waitUntil },
        );

        if (event.kind === "TIME_REACHED") {
          continue;
        }

        switch (event.member) {
          case "signup": {
            const signup = event.answer;
            const p = signup.payload;
            state = {
              ...state,
              activePlanId: state.activePlanId ?? p.planId,
              priceCents: state.activePlanId === undefined ? p.priceCents : state.priceCents,
              taxRegion: p.taxRegion,
              nextChargeAt: state.nextChargeAt ?? signup.sentAt.toDate(),
              nextTaxCheckAt: state.nextTaxCheckAt ?? signup.sentAt.toDate(),
            };
            break;
          }
          case "planChanged": {
            const changed = event.answer;
            const p = changed.payload;
            state = {
              ...state,
              activePlanId: p.newPlanId,
              priceCents: p.newPriceCents,
              nextChargeAt: state.nextChargeAt ?? p.effectiveAt.toDate(),
              nextTaxCheckAt: state.nextTaxCheckAt ?? changed.sentAt.toDate(),
            };
            break;
          }
          case "cancelSubscription":
            return ok({
              customerId: state.customerId,
              endReason: `CANCELLED_BY_CUSTOMER: ${event.answer.payload.reason}`,
              lastChargedMonth: state.lastChargedMonth,
            });
          default:
            return assertNever(event);
        }
      }
    },
  );

  return Definitions({
    tasks: [chargeImpl, taxImpl],
    workflows: [subscriptionImpl],
  });
}

export function createBillingApp(
  databaseUrl: string,
  gateway: BillingGatewayClient,
  taxService: TaxServiceClient,
): Horsies {
  const defs = buildBillingDefinitions(gateway, taxService);
  const checked = check(defs);
  if (checked.kind !== "OK") {
    throw new Error(`Invalid billing config: ${checked.error.problems[0].code}`);
  }

  const created = Horsies.create(defs, {
    database: { url: databaseUrl },
    worker: {
      name: "subscription-billing-worker",
      sharedAsync: { count: 2, seatsPerProcess: 16, maxDrainTime: Duration.seconds(30) },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });
  if (created.kind !== "OK") {
    throw new Error(`Invalid worker config: ${created.error.problems[0].code}`);
  }
  return created.value;
}

function formatReason(reason: Reason): string {
  return `${reason.kind}:${reason.code} (${reason.retry}) - ${reason.detail}`;
}

type CustomerSignalOrStart = HorsiesSignalOrStartOutcome<SubscriptionRun>;

/** Calls again with the same keys when the reply was lost, at most `SAME_CALL_ATTEMPTS` times. */
async function callUntilKnown(call: () => Promise<CustomerSignalOrStart>): Promise<CustomerSignalOrStart> {
  let outcome = await call();
  for (let attempt = 1; attempt < SAME_CALL_ATTEMPTS && outcome.kind === "MAYBE_SIGNALED_OR_STARTED"; attempt += 1) {
    outcome = await call();
  }
  return outcome;
}

function toDelivery(res: CustomerSignalOrStart): SignalOrStartOutcome {
  switch (res.kind) {
    case "SIGNALED_OPEN_RUN":
      return {
        kind: "DELIVERED",
        runId: res.run.id.toText(),
        startedNewRun: false,
        delivery: res.sent.delivery,
      };
    case "STARTED_WITH_SIGNAL":
      return {
        kind: "DELIVERED",
        runId: res.run.id.toText(),
        startedNewRun: true,
        delivery: res.sent.delivery,
      };
    case "KEY_CONFLICT":
      return { kind: "REFUSED", reason: `KEY_CONFLICT: the key names run ${res.run.id.toText()}` };
    case "NOT_SIGNALED_OR_STARTED":
    case "MAYBE_SIGNALED_OR_STARTED":
      return { kind: "REFUSED", reason: formatReason(res.reason) };
    default:
      return assertNever(res);
  }
}

export async function deliverCustomerSignup(
  app: Horsies,
  customerId: string,
  payload: SignupEvent,
  dedupKey: string,
): Promise<SignalOrStartOutcome> {
  const key = Once(customerSubscriptionKey(customerId), { keep: Duration.days(30) });
  const res = await callUntilKnown(() =>
    app.signalOrStart(customerSubscription, stateForInput(initialSubscriptionInput(customerId)), signupSignal, payload, {
      key,
      dedupKey,
    }),
  );
  return toDelivery(res);
}

export async function deliverPlanChanged(
  app: Horsies,
  customerId: string,
  payload: PlanChangedEvent,
  dedupKey: string,
): Promise<SignalOrStartOutcome> {
  const key = Once(customerSubscriptionKey(customerId), { keep: Duration.days(30) });
  const res = await callUntilKnown(() =>
    app.signalOrStart(customerSubscription, stateForInput(initialSubscriptionInput(customerId)), planChangedSignal, { ...payload, effectiveAt: Instant.fromDate(payload.effectiveAt) }, {
      key,
      dedupKey,
    }),
  );
  return toDelivery(res);
}

/** The lookup of a run by its ref. `runNotFound` says what the run's absence means for the caller. */
async function lookupRunById(
  app: Horsies,
  ref: SubscriptionRun,
  runNotFound: (reason: Reason) => CustomerRunLookup,
): Promise<CustomerRunLookup> {
  const runId = ref.id.toText();
  const stateRes = await app.state(ref);
  switch (stateRes.kind) {
    case "FOUND":
      if (stateRes.value.state.kind === "ENDED") {
        return { kind: "ENDED", runId, end: stateRes.value.state.end };
      }
      return {
        kind: "OPEN",
        runId,
        state: stateText(stateRes.value.state),
        deadline: stateRes.value.deadline,
      };
    case "NOT_READ":
      switch (stateRes.reason.kind) {
        case "RUN_DROPPED_BY_RETENTION":
        case "RUN_DROPPED_OUTSIDE_RETENTION":
          return { kind: "NO_LONGER_KEPT", runId };
        case "RUN_NOT_FOUND":
          return runNotFound(stateRes.reason);
        default:
          return { kind: "ERROR", reason: formatReason(stateRes.reason) };
      }
    default:
      return assertNever(stateRes);
  }
}

export async function lookupCustomerSubscription(
  app: Horsies,
  customerId: string,
  lastKnownRunId?: string,
): Promise<CustomerRunLookup> {
  const keyRes = await app.runForKey(customerSubscription, customerSubscriptionKey(customerId));
  switch (keyRes.kind) {
    case "FOUND":
      return lookupRunById(app, keyRes.value.run, (reason) => ({ kind: "ERROR", reason: formatReason(reason) }));
    case "NO_RUN_FOR_KEY": {
      if (lastKnownRunId !== undefined) {
        const parsed = WorkflowRunId.parse(lastKnownRunId);
        if (parsed.kind !== "OK") {
          return { kind: "ERROR", reason: formatReason(parsed.error) };
        }
        return lookupRunById(app, customerSubscription.ref(parsed.value), () => ({
          kind: "NO_ACTIVE_KEY_ROW",
          detail: "Run id not found",
        }));
      }
      return {
        kind: "NO_ACTIVE_KEY_ROW",
        detail: "Customer key was never used or its key row expired after the 30-day window",
      };
    }
    case "NOT_READ":
      return { kind: "ERROR", reason: formatReason(keyRes.reason) };
    default:
      return assertNever(keyRes);
  }
}
