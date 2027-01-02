import {
  EveryAttempt,
  Definitions,
  DurableRunRef,
  Duration,
  EndHook,
  EndRequest,
  Perennial,
  Once,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  WorkflowRunId,
  check,
  defineDurableFunction,
  defineError,
  defineSignal,
  defineTask,
  err,
  h,
  ignore,
  implement,
  ok,
} from "perennial-engine";
import type { TaskResult, WorkflowContext, WorkflowResult } from "perennial-engine";
import type {
  DisputeAuditClient,
  EscrowClient,
  EvidenceImageScanner,
  SurveyClient,
} from "./clients.js";
import { assertNever } from "./domain.js";

export const disputeQueue = Queue("marketplace_disputes", { priority: 15 });
export const imageCheckQueue = Queue("dispute_image_check", { priority: 25 });

export const EscrowHoldFailed = defineError(
  "ESCROW_HOLD_FAILED",
  h.object({ detail: h.string() }),
);
type EscrowHoldError = h.infer<typeof EscrowHoldFailed>;

export const proofSubmittedSignal = defineSignal({
  name: "proof_submitted",
  payload: h.object({
    submittedBy: h.enumOf(["BUYER", "SELLER"]),
    evidenceNotes: h.string(),
    supportsBuyer: h.bool(),
  }),
  bufferLimit: 20,
});

const disputeInputSchema = h.object({
  disputeId: h.string(),
  orderId: h.string(),
  payoutRunId: h.string(),
  buyerId: h.string(),
  sellerId: h.string(),
  amountCents: h.int(),
  evidenceImageKey: h.string(),
});

const disputeOutcomeSchema = h.object({
  disputeId: h.string(),
  resolution: h.enumOf(["REFUND_BUYER", "RELEASE_SELLER"]),
  imageVerified: h.bool(),
  surveyRunId: h.optional(h.string()),
});
type DisputeResult = WorkflowResult<h.infer<typeof disputeOutcomeSchema>, EscrowHoldError>;

const disputeRetry = Retry.exponential({
  maxAttempts: 5,
  base: Duration.seconds(3),
  maxDelay: Duration.minutes(2),
  jitterPct: 20,
  on: ["TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

const holdFundsInputSchema = h.object({
  orderId: h.string(),
  amountCents: h.int(),
});

const holdFundsOutputSchema = h.object({
  holdId: h.string(),
});

export const holdFundsTask = defineTask({
  name: "hold_dispute_funds",
  input: holdFundsInputSchema,
  output: holdFundsOutputSchema,
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(20),
  queue: disputeQueue,
  retry: disputeRetry,
  retention: Retention.days(365),
});

const imageCheckInputSchema = h.object({
  imageKey: h.string(),
});

const imageCheckOutputSchema = h.object({
  verified: h.bool(),
  note: h.string(),
});

// Contained in its own child process so native/CPU image checks can never block or kill neighbours.
export const checkEvidenceImageTask = defineTask({
  name: "check_evidence_image",
  input: imageCheckInputSchema,
  output: imageCheckOutputSchema,
  execution: "ISOLATED",
  cancelGrace: Duration.seconds(10),
  onStopRequest: "KILL_AFTER_GRACE",
  timeout: Duration.seconds(30),
  queue: imageCheckQueue,
  retry: disputeRetry,
  retention: Retention.days(90),
});

const refundInputSchema = h.object({
  orderId: h.string(),
  buyerId: h.string(),
  amountCents: h.int(),
});

export const refundBuyerTask = defineTask({
  name: "refund_dispute_buyer",
  input: refundInputSchema,
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(20),
  queue: disputeQueue,
  retry: disputeRetry,
  retention: Retention.days(365),
});

const releaseInputSchema = h.object({
  orderId: h.string(),
  sellerId: h.string(),
  amountCents: h.int(),
});

export const releaseSellerTask = defineTask({
  name: "release_dispute_seller",
  input: releaseInputSchema,
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(20),
  queue: disputeQueue,
  retry: disputeRetry,
  retention: Retention.days(365),
});

const closeLedgerInputSchema = h.object({
  disputeId: h.string(),
  resolution: h.string(),
});

export const closeDisputeLedgerTask = defineTask({
  name: "close_dispute_ledger",
  input: closeLedgerInputSchema,
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(20),
  queue: disputeQueue,
  retry: disputeRetry,
  retention: Retention.days(365),
});

const surveyInputSchema = h.object({
  disputeId: h.string(),
  buyerId: h.string(),
  sellerId: h.string(),
});

export const sendSurveyTask = defineTask({
  name: "send_dispute_survey",
  input: surveyInputSchema,
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(20),
  queue: disputeQueue,
  retry: disputeRetry,
  retention: Retention.days(90),
});

export const followUpSurveyWorkflow = defineDurableFunction({
  name: "dispute_follow_up_survey",
  version: 1,
  input: surveyInputSchema,
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(14)),
  queue: disputeQueue,
  retention: Retention.days(90),
  otherTargets: [sendSurveyTask],
});

// The types of the workflow, written once: the workflow and its run end hook both take them.
const disputeTypes = {
  input: disputeInputSchema,
  output: disputeOutcomeSchema,
  errors: [EscrowHoldFailed],
} as const;

export const disputeEndAuditHook = defineTask({
  name: "dispute_end_audit_hook",
  input: h.runEndHookInput(disputeTypes),
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(30),
  queue: disputeQueue,
  retry: disputeRetry,
  retention: Retention.days(365),
});

export const marketplaceDisputeWorkflow = defineDurableFunction({
  ...disputeTypes,
  name: "marketplace_dispute",
  version: 1,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(30)),
  queue: disputeQueue,
  retention: Retention.days(365),
  signals: [proofSubmittedSignal],
  endHooks: [EndHook.task(disputeEndAuditHook, { startWithin: Duration.hours(1) })],
  otherTargets: [
    holdFundsTask,
    checkEvidenceImageTask,
    refundBuyerTask,
    releaseSellerTask,
    closeDisputeLedgerTask,
    followUpSurveyWorkflow,
  ],
});

/** The follow-up survey of a dispute is best effort: the id of its run, or `undefined` when no run was started. */
async function startFollowUpSurvey(
  ctx: WorkflowContext,
  surveyKey: Once,
  payload: { readonly disputeId: string; readonly buyerId: string; readonly sellerId: string },
): Promise<string | undefined> {
  // Recorded + keyed independent start: replay after crash never sends the survey twice.
  const started = await ctx.startKeyed(followUpSurveyWorkflow, payload, { key: surveyKey });
  switch (started.kind) {
    case "STARTED":
    case "ALREADY_STARTED":
      return started.run.id.toText();
    case "KEY_CONFLICT":
    case "NOT_STARTED":
      return undefined;
    default:
      return assertNever(started);
  }
}

export function buildDisputeDefinitions(
  escrow: EscrowClient,
  scanner: EvidenceImageScanner,
  surveys: SurveyClient,
  audit: DisputeAuditClient,
): Definitions {
  const holdImpl = implement(
    holdFundsTask,
    async (attempt, input): Promise<TaskResult<h.infer<typeof holdFundsOutputSchema>>> => {
      const holdId = await escrow.holdFunds(input.orderId, input.amountCents, attempt.operationKey);
      return ok({ holdId });
    },
  );

  const imageImpl = implement(
    checkEvidenceImageTask,
    async (attempt, input): Promise<TaskResult<h.infer<typeof imageCheckOutputSchema>>> => {
      const scan = await scanner.scanEvidenceImage(input.imageKey, attempt.operationKey);
      switch (scan.kind) {
        case "CLEAN":
          return ok({ verified: true, note: `score=${scan.authenticityScore}` });
        case "TAMPERED":
          return ok({ verified: false, note: scan.reason });
        default:
          return assertNever(scan);
      }
    },
  );

  const refundImpl = implement(refundBuyerTask, async (attempt, input): Promise<TaskResult<null>> => {
    await escrow.refundBuyer(input.orderId, input.buyerId, input.amountCents, attempt.operationKey);
    return ok(null);
  });

  const releaseImpl = implement(releaseSellerTask, async (attempt, input): Promise<TaskResult<null>> => {
    await escrow.releaseToSeller(input.orderId, input.sellerId, input.amountCents, attempt.operationKey);
    return ok(null);
  });

  const ledgerImpl = implement(closeDisputeLedgerTask, async (attempt, input): Promise<TaskResult<null>> => {
    await escrow.closeDisputeLedger(input.disputeId, input.resolution, attempt.operationKey);
    return ok(null);
  });

  const surveyTaskImpl = implement(sendSurveyTask, async (attempt, input): Promise<TaskResult<null>> => {
    await surveys.sendDisputeSurvey(input.disputeId, input.buyerId, input.sellerId, attempt.operationKey);
    return ok(null);
  });

  const surveyWorkflowImpl = implement(followUpSurveyWorkflow, async (ctx, input): Promise<WorkflowResult<null>> => {
    // A survey that was not sent is a failed run, not a success.
    const sent = await ctx.runStep(sendSurveyTask, input);
    if (sent.kind !== "COMPLETED") return sent;
    return ok(null);
  });

  const endHookImpl = implement(disputeEndAuditHook, async (attempt, hookInput): Promise<TaskResult<null>> => {
    const end = hookInput.end;
    let detail: string;
    switch (end.kind) {
      case "COMPLETED":
        detail = `resolved:${end.value.resolution}`;
        break;
      case "ESCROW_HOLD_FAILED":
        detail = `ESCROW_HOLD_FAILED:${end.detail}`;
        break;
      case "NOT_COMPLETED":
        switch (end.reason.kind) {
          case "CANCELLED":
            detail = `CANCELLED:${end.reason.code}`;
            if (end.reason.code === "END_WINDOW_PASSED") {
              // Cleanup exceeded the end-request window; finish payback so funds are not stranded.
              await escrow.refundBuyer(
                hookInput.input.orderId,
                hookInput.input.buyerId,
                hookInput.input.amountCents,
                attempt.operationKey,
              );
            }
            break;
          case "BUILT_IN_FAILURE":
            detail = `BUILT_IN_FAILURE:${end.reason.code}`;
            break;
          case "DEADLINE_PASSED":
            detail = `DEADLINE_PASSED:${end.reason.code}`;
            break;
          case "FAILED_OUTCOME_RETURNED":
            detail = `FAILED_OUTCOME_RETURNED:${end.reason.code}`;
            break;
          case "END_JOIN_NOT_MET":
            detail = `END_JOIN_NOT_MET:${end.reason.total}`;
            break;
          default:
            return assertNever(end.reason);
        }
        break;
      default:
        return assertNever(end);
    }

    await audit.recordDisputeEnd(hookInput.input.disputeId, hookInput.endKind, detail, attempt.operationKey);
    return ok(null);
  });

  const disputeWorkflowImpl = implement(marketplaceDisputeWorkflow, async (ctx, input): Promise<DisputeResult> => {
    const parsedPayout = WorkflowRunId.parse(input.payoutRunId);
    // v10 gap: a ref made from an id alone names the form of the run (`DurableRunRef.ofId` or `GraphRunRef.ofId`),
    // and the dispute input does not say which form the payout run has. This
    // program takes the payout as a durable function; a graph payout would answer `RUN_OF_ANOTHER_DEFINITION`.
    const payoutRef = parsedPayout.kind === "OK" ? DurableRunRef.ofId(parsedPayout.value) : undefined;

    // The payout run is controlled on a best-effort basis: a payout that cannot be paused, resumed or cancelled (it
    // has ended, or its id names no run) does not stop the dispute, so every outcome of these commands is dropped.
    if (payoutRef !== undefined) {
      ignore(await ctx.pause(payoutRef, { reason: `Paused for dispute ${input.disputeId}` }));
    }

    const holdRes = await ctx.runStep(holdFundsTask, {
      orderId: input.orderId,
      amountCents: input.amountCents,
    });
    switch (holdRes.kind) {
      case "COMPLETED":
        break;
      case "NOT_COMPLETED":
        switch (holdRes.reason.kind) {
          case "BUILT_IN_FAILURE":
            return err(EscrowHoldFailed({ detail: `${holdRes.reason.code}: ${holdRes.reason.detail}` }));
          case "CANCELLED":
            return err(EscrowHoldFailed({ detail: `CANCELLED:${holdRes.reason.code}` }));
          case "DEADLINE_PASSED":
            return err(EscrowHoldFailed({ detail: `DEADLINE_PASSED:${holdRes.reason.code}` }));
          case "FAILED_OUTCOME_RETURNED":
            return err(EscrowHoldFailed({ detail: `FAILED_OUTCOME_RETURNED:${holdRes.reason.code}` }));
          default:
            return assertNever(holdRes.reason);
        }
      default:
        return assertNever(holdRes);
    }

    // A check that gave no answer counts as an image that is not verified.
    const imageRes = await ctx.runStep(checkEvidenceImageTask, { imageKey: input.evidenceImageKey });
    let imageVerified: boolean;
    switch (imageRes.kind) {
      case "COMPLETED":
        imageVerified = imageRes.value.verified;
        break;
      case "NOT_COMPLETED":
        imageVerified = false;
        break;
      default:
        return assertNever(imageRes);
    }

    const event = await ctx.waitFirst(
      { proofSubmitted: proofSubmittedSignal.arrival(), endRequest: EndRequest.arrival() },
      { until: Duration.days(7) },
    );

    const surveyKey = Once(`dispute-survey:${input.disputeId}`, { keep: Duration.days(30) });
    const surveyPayload = {
      disputeId: input.disputeId,
      buyerId: input.buyerId,
      sellerId: input.sellerId,
    };

    if (event.kind === "TIME_REACHED") {
      const released = await ctx.runStep(releaseSellerTask, {
        orderId: input.orderId,
        sellerId: input.sellerId,
        amountCents: input.amountCents,
      });
      if (released.kind !== "COMPLETED") return released;
      if (payoutRef !== undefined) {
        ignore(await ctx.resume(payoutRef, { reason: `Dispute ${input.disputeId} proof window timed out` }));
      }
      const closed = await ctx.runStep(closeDisputeLedgerTask, {
        disputeId: input.disputeId,
        resolution: "RELEASE_SELLER_NO_PROOF",
      });
      if (closed.kind !== "COMPLETED") return closed;
      const surveyRunId = await startFollowUpSurvey(ctx, surveyKey, surveyPayload);
      return ok({
        disputeId: input.disputeId,
        resolution: "RELEASE_SELLER",
        imageVerified,
        surveyRunId,
      });
    }

    switch (event.member) {
      case "endRequest": {
        const endRequest = event.answer;
        const startBy = EveryAttempt(endRequest.windowEndsAt);
        // The cleanup is best effort inside the end window. A refund that did not run by then is finished by the
        // run end hook (`END_WINDOW_PASSED`), so the outcomes of the two cleanup steps are dropped.
        ignore(
          await ctx.runStep(
            refundBuyerTask,
            { orderId: input.orderId, buyerId: input.buyerId, amountCents: input.amountCents },
            { startBy },
          ),
        );
        ignore(
          await ctx.runStep(
            closeDisputeLedgerTask,
            { disputeId: input.disputeId, resolution: `END_REQUESTED:${endRequest.reason}` },
            { startBy },
          ),
        );
        if (payoutRef !== undefined) {
          ignore(
            await ctx.cancel(payoutRef, {
              runningSteps: "LET_RUNNING_STEPS_FINISH",
              reason: `Dispute ${input.disputeId} ended by support lead`,
            }),
          );
        }
        await startFollowUpSurvey(ctx, surveyKey, surveyPayload);
        return endRequest.endRunCancelled();
      }
      case "proofSubmitted": {
        const refundBuyer = event.answer.payload.supportsBuyer && imageVerified;
        const resolution: "REFUND_BUYER" | "RELEASE_SELLER" = refundBuyer ? "REFUND_BUYER" : "RELEASE_SELLER";
        if (refundBuyer) {
          const refunded = await ctx.runStep(refundBuyerTask, {
            orderId: input.orderId,
            buyerId: input.buyerId,
            amountCents: input.amountCents,
          });
          if (refunded.kind !== "COMPLETED") return refunded;
          if (payoutRef !== undefined) {
            ignore(
              await ctx.cancel(payoutRef, {
                runningSteps: "LET_RUNNING_STEPS_FINISH",
                reason: `Dispute ${input.disputeId} refunded buyer`,
              }),
            );
          }
        } else {
          const released = await ctx.runStep(releaseSellerTask, {
            orderId: input.orderId,
            sellerId: input.sellerId,
            amountCents: input.amountCents,
          });
          if (released.kind !== "COMPLETED") return released;
          if (payoutRef !== undefined) {
            ignore(await ctx.resume(payoutRef, { reason: `Dispute ${input.disputeId} resolved for seller` }));
          }
        }
        const closed = await ctx.runStep(closeDisputeLedgerTask, { disputeId: input.disputeId, resolution });
        if (closed.kind !== "COMPLETED") return closed;
        const surveyRunId = await startFollowUpSurvey(ctx, surveyKey, surveyPayload);
        return ok({ disputeId: input.disputeId, resolution, imageVerified, surveyRunId });
      }
      default:
        return assertNever(event);
    }
  });

  return Definitions({
    tasks: [holdImpl, imageImpl, refundImpl, releaseImpl, ledgerImpl, surveyTaskImpl, endHookImpl],
    workflows: [surveyWorkflowImpl, disputeWorkflowImpl],
  });
}

export function createDisputeApp(
  databaseUrl: string,
  escrow: EscrowClient,
  scanner: EvidenceImageScanner,
  surveys: SurveyClient,
  audit: DisputeAuditClient,
): Perennial {
  const defs = buildDisputeDefinitions(escrow, scanner, surveys, audit);
  const checked = check(defs);
  if (checked.kind !== "OK") {
    throw new Error(`Invalid dispute config: ${checked.error.problems[0].code}`);
  }

  const created = Perennial.create(defs, {
    database: { url: databaseUrl },
    worker: {
      name: "marketplace-dispute-worker",
      sharedAsync: { count: 2, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
      isolated: { count: 4 },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });
  if (created.kind !== "OK") {
    throw new Error(`Invalid worker config: ${created.error.problems[0].code}`);
  }
  return created.value;
}
