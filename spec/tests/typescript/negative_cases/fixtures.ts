// Definitions that the mechanism tests and the negative cases share (API v10: flat definitions, `h.infer`, body return
// types). Compiled, not run.

import {
  Cap,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineError,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  Duration,
  EndHook,
  h,
  Patch,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  PlaceReuseDelay,
  RunDeadline,
  RunLimit,
} from "perennial-engine";

export const orderInput = h.object({ orderId: h.string(), tenantId: h.string(), amountCents: h.int() });
export type OrderInput = h.infer<typeof orderInput>;
export const receipt = h.object({ chargeId: h.string() });
export type Receipt = h.infer<typeof receipt>;
export const batchInput = h.object({ tenantId: h.string(), orderIds: h.array(h.string()) });
export type BatchInput = h.infer<typeof batchInput>;
export const summary = h.object({ good: h.int(), bad: h.int() });
export type Summary = h.infer<typeof summary>;
export const stage = h.enumOf(["NEW", "DONE"]);

export const QUEUE = Queue("orders", { priority: 1 });

export const Declined = defineError("DECLINED", h.object({ reason: h.string() }));
export const Timeout = defineError("TIMEOUT");
export const Rejected = defineError("REJECTED", h.object({ by: h.string() }));
export const Unrelated = defineError("UNRELATED", h.object({ n: h.int() }));

export const PROGRESS = definePublishedValue({ name: "progress", value: h.int() });
export const STAGE = definePublishedValue({ name: "stage", value: stage });

/** A signal with a reply type. */
export const Approval = defineSignal({
  name: "approval",
  payload: h.object({ approved: h.bool() }),
  reply: h.object({ recorded: h.bool() }),
  bufferLimit: 10,
});
/** A signal with no reply type. */
export const Ping = defineSignal({ name: "ping", payload: h.object({ at: h.int() }), bufferLimit: 1 });
/** A signal whose sends and waits each give a match key. */
export const KeyedPing = defineSignal({
  name: "keyed_ping",
  payload: h.object({ at: h.int() }),
  bufferLimit: 1,
  matchKey: "REQUIRED",
});

/** A limit that refuses a run over it. */
export const PER_TENANT = RunLimit("per_tenant", { initialMaxOpen: 1, whenFull: "REFUSE" });
/** A limit whose waiters wait, with a place reuse delay. */
export const PER_TENANT_WAIT = RunLimit("per_tenant_wait", {
  initialMaxOpen: 2,
  whenFull: "WAIT",
  placeReuseDelay: PlaceReuseDelay.fromTake(Duration.minutes(1)),
});

/** The types of `charge`, for the input schema of a hook or a node of another definition. */
export const CHARGE_SIGNATURE = { input: orderInput, output: receipt, errors: [Declined, Timeout] };
/** The types of `order`, for the input schema of its run end hook. */
export const ORDER_SIGNATURE = { input: orderInput, output: receipt, errors: [Rejected] };

export const charge = defineTask({
  name: "charge",
  input: orderInput,
  output: receipt,
  errors: [Declined, Timeout],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  queue: QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.exponential({
    maxAttempts: 3,
    base: Duration.seconds(1),
    maxDelay: Duration.minutes(1),
    jitterPct: 10,
    on: [Timeout, ...PROCESS_LOSS_CODES],
  }),
  retention: Retention.days(30),
  published: [PROGRESS],
  runLimit: PER_TENANT.perKey({ field: "tenantId" }),
});

export const notify = defineTask({
  name: "notify",
  input: orderInput,
  output: h.none(),
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  timeout: Duration.seconds(5),
  retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(1), on: PROCESS_LOSS_CODES }),
  retention: Retention.forever(),
});

export const onOrderEnd = defineTask({
  name: "on_order_end",
  input: h.runEndHookInput(ORDER_SIGNATURE),
  output: h.none(),
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  timeout: Duration.seconds(5),
  retention: Retention.days(1),
});

export const order = defineDurableFunction({
  name: "order",
  version: 1,
  input: orderInput,
  output: receipt,
  errors: [Rejected],
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  deadline: RunDeadline.after(Duration.days(7)),
  retention: Retention.days(90),
  signals: [Approval, Ping],
  published: [STAGE],
  endHooks: [EndHook.task(onOrderEnd, { startWithin: Duration.hours(1) })],
  runLimit: PER_TENANT_WAIT,
});

export const summarizeInput = h.object({ outcomes: h.array(h.nodeOutcome(charge)) });
export type SummarizeInput = h.infer<typeof summarizeInput>;

export const summarize = defineTask({
  name: "summarize",
  input: summarizeInput,
  output: summary,
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  timeout: Duration.seconds(30),
  retention: Retention.days(30),
});

export const batch = defineGraph({
  name: "batch",
  version: 1,
  input: batchInput,
  output: summary,
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(30),
  runLimit: PER_TENANT_WAIT.perKey({ field: "tenantId" }),
});

// ---------------------------------------------------------------------------------------------------------------------
// The definitions of the full surface
// ---------------------------------------------------------------------------------------------------------------------

export const CAPPED_QUEUE = Queue("capped", { priority: 50, cap: Cap.atMost(10) });
export const UNLIMITED_QUEUE = Queue("unlimited", { priority: 51, cap: Cap.UNLIMITED });
export const NEW_PRICING = Patch("new_pricing");

/** A database step task: its body writes in the Perennial step transaction (it inherits the retention of its workflow). */
export const recordOrder = defineDatabaseStepTask({
  name: "record_order",
  input: orderInput,
  output: receipt,
  timeout: Duration.seconds(5),
});

/** A step end hook task: its input is the step end of `charge`. */
export const onChargeEnd = defineTask({
  name: "on_charge_end",
  input: h.stepEndHookInput(charge),
  output: h.none(),
  execution: "ISOLATED",
  cancelGrace: Duration.seconds(5),
  onStopRequest: "LEAVE_TO_BODY",
  queue: QUEUE,
  timeout: Duration.seconds(5),
  retention: Retention.days(1),
});

/** A task on a thread seat (it takes no cancel grace). */
export const threadTask = defineTask({
  name: "thread_task",
  input: orderInput,
  output: receipt,
  execution: "SHARED_THREAD",
  queue: QUEUE,
  timeout: Duration.seconds(5),
});

/** A child durable function with a creating-run limit. */
export const refund = defineDurableFunction({
  name: "refund",
  version: 2,
  input: orderInput,
  output: receipt,
  execution: "SHARED_THREAD",
  queue: QUEUE,
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(30),
  patches: [NEW_PRICING],
  maxStepsPerSegment: 500,
  otherTargets: [charge],
  runLimit: RunLimit("per_parent", { initialMaxOpen: 3, whenFull: "WAIT" }).perCreatingRun(),
});

/** A workflow run end hook: a graph whose input is the run end of `order`. */
export const auditOrderEnd = defineGraph({
  name: "audit_order_end",
  version: 1,
  input: h.runEndHookInput(ORDER_SIGNATURE),
  output: summary,
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(7),
});

/** A graph that waits for a signal with no reply. */
export const approvalGraph = defineGraph({
  name: "approval_graph",
  version: 1,
  input: batchInput,
  output: summary,
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(7),
  signals: [Ping, KeyedPing],
  published: [PROGRESS],
  otherTargets: [order],
});

/** A durable function whose run end hook is a workflow (`auditOrderEnd` takes its run end; no hook deadline). */
export const auditedOrder = defineDurableFunction({
  name: "audited_order",
  version: 1,
  input: orderInput,
  output: receipt,
  errors: [Rejected],
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(30),
  endHooks: [EndHook.workflow(auditOrderEnd)],
});
