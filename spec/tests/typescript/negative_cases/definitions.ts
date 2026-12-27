// The registry of the negative cases: the bodies of the shared definitions. Compiled, not run.

import {
  AllOf,
  Definitions,
  EndRequest,
  Duration,
  err,
  implement,
  ok,
  outcomesOf,
  type h,
  type TaskResult,
  type WorkflowResult,
} from "perennial-engine";

import {
  batch,
  charge,
  Declined,
  notify,
  onChargeEnd,
  onOrderEnd,
  order,
  Rejected,
  summarize,
  Timeout,
  type Receipt,
} from "./fixtures";

type ChargeResult = TaskResult<Receipt, h.infer<typeof Declined> | h.infer<typeof Timeout>>;
type OrderResult = WorkflowResult<Receipt, h.infer<typeof Rejected>>;

export const chargeBody = implement(charge, async (_attempt, input): Promise<ChargeResult> => {
  if (input.amountCents > 1_000) return err(Declined({ reason: "limit" }));
  if (input.amountCents === 0) return err(Timeout());
  return ok({ chargeId: `c-${input.orderId}` });
});

export const notifyBody = implement(notify, async (): Promise<TaskResult<null>> => ok(null));
/** The clean end after a stop request: the body returns the `StopRequested` that it read. */
export const stopAwareNotifyBody = implement(notify, async (attempt): Promise<TaskResult<null>> => {
  const stop = attempt.stopRequest();
  return stop.kind === "STOP_REQUESTED" ? stop : ok(null);
});

export const onOrderEndBody = implement(onOrderEnd, async (_attempt, hook): Promise<TaskResult<null>> => {
  void hook.input.orderId;
  return ok(null);
});

/** The step end hook body: a control, no refusal. */
export const onChargeEndBody = implement(onChargeEnd, async (): Promise<TaskResult<null>> => ok(null));

export const summarizeBody = implement(summarize, async (_attempt, input): Promise<TaskResult<{ good: number; bad: number }>> => {
  const good = input.outcomes.filter((outcome) => outcome.kind === "COMPLETED").length;
  return ok({ good, bad: input.outcomes.length - good });
});

export const orderBody = implement(order, async (ctx, input): Promise<OrderResult> => {
  const event = await ctx.wait(EndRequest.arrival(), { until: Duration.hours(1) });
  switch (event.kind) {
    case "END_REQUESTED":
      return event.endRunCancelled();
    case "TIME_REACHED":
      return input.amountCents > 0 ? ok({ chargeId: "c" }) : err(Rejected({ by: "finance" }));
    default:
      return event satisfies never;
  }
});

export const batchBody = implement(batch, {
  checkInputs: [{ tenantId: "check", orderIds: ["o-1", "o-2"] }],
  build(g, input) {
    const charges = input.orderIds.map((orderId, i) =>
      g.task(`charge_${i}`, charge, { orderId, tenantId: input.tenantId, amountCents: 1 }),
    );
    const [firstCharge, ...otherCharges] = charges;
    const total = g.task(
      "summarize",
      summarize,
      { outcomes: outcomesOf(charges) },
      { waitsFor: firstCharge === undefined ? undefined : AllOf([firstCharge.ended(), ...otherCharges.map((node) => node.ended())]) },
    );
    return g.end({ output: total, completesWhen: AllOf([total]) });
  },
});

export const DEFINITIONS = Definitions({
  tasks: [chargeBody, notifyBody, onOrderEndBody, summarizeBody],
  workflows: [orderBody, batchBody],
});
