import {
  Definitions,
  Duration,
  Perennial,
  Once,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  RunFilter,
  WorkflowRunId,
  check,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
  Instant,
  ok,
} from "perennial-engine";
import type {
  AlreadyInTargetState,
  Applied,
  MaybeApplied,
  NotApplied,
  Reason,
  TaskResult,
  TaskRunState,
  WorkflowResult,
  WorkflowRunState,
} from "perennial-engine";
import type { DirectoryClient, EquipmentVendorClient, OnboardingMailClient } from "./clients.js";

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
  assertNever,
  type ChildRunSummary,
  type ControlOutcome,
  type HireOnboardingRequest,
  type OnboardingStateView,
  type StartOnboardingOutcome,
} from "./domain.js";

export const hrQueue = Queue("hr_onboarding", { priority: 25 });

export const DirectoryUnavailable = defineError(
  "DIRECTORY_UNAVAILABLE",
  h.object({ detail: h.string() }),
);

export const EquipmentOutOfStock = defineError(
  "EQUIPMENT_OUT_OF_STOCK",
  h.object({ item: h.string(), vendorMessage: h.string() }),
);

export const InvalidShippingAddress = defineError(
  "INVALID_SHIPPING_ADDRESS",
  h.object({ detail: h.string() }),
);

export const VendorUnavailable = defineError(
  "VENDOR_UNAVAILABLE",
  h.object({ detail: h.string() }),
);

export const AccountCreationFailed = defineError(
  "ACCOUNT_CREATION_FAILED",
  h.object({ reason: h.string() }),
);

type EquipmentError =
  | h.infer<typeof EquipmentOutOfStock>
  | h.infer<typeof InvalidShippingAddress>
  | h.infer<typeof VendorUnavailable>;

const createAccountInputSchema = h.object({
  hireId: h.string(),
  fullName: h.string(),
  email: h.string(),
  department: h.string(),
});

const createAccountOutputSchema = h.object({
  accountId: h.string(),
});

type CreateAccountOutput = h.infer<typeof createAccountOutputSchema>;

const directoryRetry = Retry.exponential({
  maxAttempts: 5,
  base: Duration.seconds(5),
  maxDelay: Duration.minutes(2),
  jitterPct: 20,
  on: [DirectoryUnavailable, "TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const createEmployeeAccounts = defineTask({
  name: "create_employee_accounts",
  input: createAccountInputSchema,
  output: createAccountOutputSchema,
  errors: [DirectoryUnavailable],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(30),
  queue: hrQueue,
  retry: directoryRetry,
  retention: Retention.days(365),
});

const equipmentInputSchema = h.object({
  hireId: h.string(),
  laptopModel: h.string(),
  shippingAddress: h.string(),
});

const equipmentOutputSchema = h.object({
  assetTag: h.string(),
  trackingNumber: h.string(),
});

type EquipmentOutput = h.infer<typeof equipmentOutputSchema>;

const vendorRetry = Retry.exponential({
  maxAttempts: 5,
  base: Duration.seconds(10),
  maxDelay: Duration.minutes(5),
  jitterPct: 20,
  on: [VendorUnavailable, "TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const orderEquipmentTask = defineTask({
  name: "order_equipment",
  input: equipmentInputSchema,
  output: equipmentOutputSchema,
  errors: [EquipmentOutOfStock, InvalidShippingAddress, VendorUnavailable],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(30),
  queue: hrQueue,
  retry: vendorRetry,
  retention: Retention.days(365),
});

const dayOneMailInputSchema = h.object({
  email: h.string(),
  fullName: h.string(),
  accountId: h.string(),
  equipmentNote: h.string(),
});

const mailRetry = Retry.exponential({
  maxAttempts: 4,
  base: Duration.seconds(5),
  maxDelay: Duration.minutes(1),
  jitterPct: 15,
  on: ["TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const sendDayOneMail = defineTask({
  name: "send_day_one_mail",
  input: dayOneMailInputSchema,
  output: h.none(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(20),
  queue: hrQueue,
  retry: mailRetry,
  retention: Retention.days(365),
});

export const provisionEquipment = defineDurableFunction({
  name: "provision_equipment",
  version: 1,
  input: equipmentInputSchema,
  output: equipmentOutputSchema,
  errors: [EquipmentOutOfStock, InvalidShippingAddress, VendorUnavailable],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(14)),
  queue: hrQueue,
  retention: Retention.days(365),
  otherTargets: [orderEquipmentTask],
});

const onboardingInputSchema = h.object({
  hireId: h.string(),
  fullName: h.string(),
  email: h.string(),
  department: h.string(),
  laptopModel: h.string(),
  shippingAddress: h.string(),
  startDate: h.instant(),
});

const onboardingOutputSchema = h.object({
  hireId: h.string(),
  accountId: h.string(),
  equipmentStatus: h.enumOf(["PROVISIONED", "FAILED"]),
  assetTag: h.optional(h.string()),
  trackingNumber: h.optional(h.string()),
  equipmentErrorCode: h.optional(h.string()),
  equipmentErrorDetail: h.optional(h.string()),
  dayOneMailSent: h.bool(),
});

type OnboardingOutput = h.infer<typeof onboardingOutputSchema>;
type OnboardingError = h.infer<typeof AccountCreationFailed>;

export const onboardHire = defineDurableFunction({
  name: "onboard_hire",
  version: 1,
  input: onboardingInputSchema,
  output: onboardingOutputSchema,
  errors: [AccountCreationFailed],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(90)),
  queue: hrQueue,
  retention: Retention.days(365),
});

export function buildOnboardingDefinitions(
  directory: DirectoryClient,
  vendor: EquipmentVendorClient,
  mail: OnboardingMailClient,
): Definitions {
  const createAccountsImpl = implement(
    createEmployeeAccounts,
    async (attempt, input): Promise<TaskResult<CreateAccountOutput, h.infer<typeof DirectoryUnavailable>>> => {
      const res = await directory.createAccounts(
        input.hireId,
        input.fullName,
        input.email,
        input.department,
        attempt.operationKey,
      );
      switch (res.kind) {
        case "CREATED":
          return ok({ accountId: res.accountId });
        case "DIRECTORY_UNAVAILABLE":
          return err(DirectoryUnavailable({ detail: res.detail }));
        default:
          return assertNever(res);
      }
    },
  );

  const orderEquipmentImpl = implement(
    orderEquipmentTask,
    async (attempt, input): Promise<TaskResult<EquipmentOutput, EquipmentError>> => {
      const res = await vendor.orderAndShip(
        input.hireId,
        input.laptopModel,
        input.shippingAddress,
        attempt.operationKey,
      );
      switch (res.kind) {
        case "SHIPPED":
          return ok({ assetTag: res.assetTag, trackingNumber: res.trackingNumber });
        case "OUT_OF_STOCK":
          return err(EquipmentOutOfStock({ item: res.item, vendorMessage: res.vendorMessage }));
        case "BAD_ADDRESS":
          return err(InvalidShippingAddress({ detail: res.detail }));
        case "VENDOR_UNAVAILABLE":
          return err(VendorUnavailable({ detail: res.detail }));
        default:
          return assertNever(res);
      }
    },
  );

  const sendMailImpl = implement(sendDayOneMail, async (attempt, input): Promise<TaskResult<null>> => {
    await mail.sendDayOneMail(
      input.email,
      input.fullName,
      input.accountId,
      input.equipmentNote,
      attempt.operationKey,
    );
    return ok(null);
  });

  const equipmentWorkflowImpl = implement(
    provisionEquipment,
    async (ctx, input): Promise<WorkflowResult<EquipmentOutput, EquipmentError>> => {
      const step = await ctx.runStep(orderEquipmentTask, input);
      switch (step.kind) {
        case "COMPLETED":
          return ok(step.value);
        case "EQUIPMENT_OUT_OF_STOCK":
          return err(EquipmentOutOfStock({ item: step.item, vendorMessage: step.vendorMessage }));
        case "INVALID_SHIPPING_ADDRESS":
          return err(InvalidShippingAddress({ detail: step.detail }));
        case "VENDOR_UNAVAILABLE":
          return err(VendorUnavailable({ detail: step.detail }));
        case "NOT_COMPLETED":
          switch (step.reason.kind) {
            case "BUILT_IN_FAILURE":
              return err(VendorUnavailable({ detail: `${step.reason.code}: ${step.reason.detail}` }));
            case "CANCELLED":
              return err(VendorUnavailable({ detail: `CANCELLED:${step.reason.code}` }));
            case "DEADLINE_PASSED":
              return err(VendorUnavailable({ detail: `DEADLINE_PASSED:${step.reason.code}` }));
            case "FAILED_OUTCOME_RETURNED":
              return err(VendorUnavailable({ detail: `FAILED_OUTCOME_RETURNED:${step.reason.code}` }));
            default:
              return step.reason satisfies never;
          }
        default:
          return assertNever(step);
      }
    },
  );

  const onboardWorkflowImpl = implement(
    onboardHire,
    async (ctx, input): Promise<WorkflowResult<OnboardingOutput, OnboardingError>> => {
      const acctRes = await ctx.runStep(createEmployeeAccounts, {
        hireId: input.hireId,
        fullName: input.fullName,
        email: input.email,
        department: input.department,
      });
      let accountId: string;
      switch (acctRes.kind) {
        case "COMPLETED":
          accountId = acctRes.value.accountId;
          break;
        case "DIRECTORY_UNAVAILABLE":
          return err(AccountCreationFailed({ reason: acctRes.detail }));
        case "NOT_COMPLETED":
          switch (acctRes.reason.kind) {
            case "BUILT_IN_FAILURE":
              return err(AccountCreationFailed({ reason: `${acctRes.reason.code}: ${acctRes.reason.detail}` }));
            case "CANCELLED":
              return err(AccountCreationFailed({ reason: `CANCELLED:${acctRes.reason.code}` }));
            case "DEADLINE_PASSED":
              return err(AccountCreationFailed({ reason: `DEADLINE_PASSED:${acctRes.reason.code}` }));
            case "FAILED_OUTCOME_RETURNED":
              return err(AccountCreationFailed({ reason: `FAILED_OUTCOME_RETURNED:${acctRes.reason.code}` }));
            default:
              return acctRes.reason satisfies never;
          }
        default:
          return assertNever(acctRes);
      }

      // Past start dates finish the wait immediately instead of failing.
      const now = (await ctx.now()).toDate();
      const startDate = input.startDate.toDate();
      if (startDate.getTime() > now.getTime()) {
        await ctx.sleep(startDate);
      }

      const equipPending = await ctx.startChild(
        provisionEquipment,
        {
          hireId: input.hireId,
          laptopModel: input.laptopModel,
          shippingAddress: input.shippingAddress,
        },
        { whenParentEnds: "CANCEL" },
      );
      const [equipEnd] = await ctx.waitAll([equipPending]);

      let equipmentStatus: "PROVISIONED" | "FAILED" = "FAILED";
      let assetTag: string | undefined = undefined;
      let trackingNumber: string | undefined = undefined;
      let equipmentErrorCode: string | undefined = undefined;
      let equipmentErrorDetail: string | undefined = undefined;
      let equipmentNote = "";

      switch (equipEnd.kind) {
        case "COMPLETED":
          equipmentStatus = "PROVISIONED";
          assetTag = equipEnd.value.assetTag;
          trackingNumber = equipEnd.value.trackingNumber;
          equipmentNote = `Laptop ${assetTag} shipped (tracking ${trackingNumber}).`;
          break;
        case "EQUIPMENT_OUT_OF_STOCK":
          equipmentErrorCode = equipEnd.kind;
          equipmentErrorDetail = `${equipEnd.item}: ${equipEnd.vendorMessage}`;
          equipmentNote = `Equipment delayed: ${equipmentErrorDetail}`;
          break;
        case "INVALID_SHIPPING_ADDRESS":
          equipmentErrorCode = equipEnd.kind;
          equipmentErrorDetail = equipEnd.detail;
          equipmentNote = `Equipment delayed (address issue): ${equipEnd.detail}`;
          break;
        case "VENDOR_UNAVAILABLE":
          equipmentErrorCode = equipEnd.kind;
          equipmentErrorDetail = equipEnd.detail;
          equipmentNote = `Equipment delayed (vendor unavailable): ${equipEnd.detail}`;
          break;
        case "NOT_COMPLETED":
          switch (equipEnd.reason.kind) {
            case "BUILT_IN_FAILURE":
              equipmentErrorCode = equipEnd.reason.code;
              equipmentErrorDetail = equipEnd.reason.detail;
              equipmentNote = `Equipment provisioning failed: ${equipEnd.reason.code}`;
              break;
            case "CANCELLED":
              equipmentErrorCode = equipEnd.reason.kind;
              equipmentErrorDetail = equipEnd.reason.code;
              equipmentNote = `Equipment provisioning cancelled: ${equipEnd.reason.code}`;
              break;
            case "DEADLINE_PASSED":
              equipmentErrorCode = equipEnd.reason.kind;
              equipmentErrorDetail = equipEnd.reason.code;
              equipmentNote = `Equipment provisioning deadline passed: ${equipEnd.reason.code}`;
              break;
            case "FAILED_OUTCOME_RETURNED":
              equipmentErrorCode = equipEnd.reason.kind;
              equipmentErrorDetail = equipEnd.reason.code;
              equipmentNote = `Equipment provisioning returned a failed outcome: ${equipEnd.reason.code}`;
              break;
            default:
              return equipEnd.reason satisfies never;
          }
          break;
        default:
          return assertNever(equipEnd);
      }

      // The mail does not decide the run: a failed mail step sets `dayOneMailSent` to false.
      const mailRes = await ctx.runStep(sendDayOneMail, {
        email: input.email,
        fullName: input.fullName,
        accountId,
        equipmentNote,
      });
      const dayOneMailSent = mailRes.kind === "COMPLETED";

      return ok({
        hireId: input.hireId,
        accountId,
        equipmentStatus,
        assetTag,
        trackingNumber,
        equipmentErrorCode,
        equipmentErrorDetail,
        dayOneMailSent,
      });
    },
  );

  return Definitions({
    tasks: [createAccountsImpl, orderEquipmentImpl, sendMailImpl],
    workflows: [equipmentWorkflowImpl, onboardWorkflowImpl],
  });
}

export function createOnboardingApp(
  databaseUrl: string,
  directory: DirectoryClient,
  vendor: EquipmentVendorClient,
  mail: OnboardingMailClient,
): Perennial {
  const defs = buildOnboardingDefinitions(directory, vendor, mail);
  const checked = check(defs);
  switch (checked.kind) {
    case "OK":
      break;
    case "ERR":
      throw new Error(`Invalid onboarding config: ${checked.error.problems[0].code}`);
    default:
      return assertNever(checked);
  }

  const created = Perennial.create(defs, {
    database: { url: databaseUrl },
    worker: {
      name: "hr-onboarding-worker",
      sharedAsync: { count: 2, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });
  switch (created.kind) {
    case "OK":
      return created.value;
    case "ERR":
      throw new Error(`Invalid worker config: ${created.error.problems[0].code}`);
    default:
      return assertNever(created);
  }
}

function formatReason(reason: Reason): string {
  return `${reason.kind}:${reason.code} (${reason.retry}) - ${reason.detail}`;
}

/** What a run command (pause, resume) gives. */
type CommandResult = Applied | AlreadyInTargetState | NotApplied | MaybeApplied;

function controlOutcomeOf(result: CommandResult): ControlOutcome {
  switch (result.kind) {
    case "APPLIED":
      return { kind: "APPLIED", appliedAt: result.appliedAt };
    case "ALREADY_IN_TARGET_STATE":
      return { kind: "ALREADY_IN_TARGET_STATE" };
    case "NOT_APPLIED":
    case "MAYBE_APPLIED":
      return { kind: "REFUSED", reason: formatReason(result.reason) };
    default:
      return assertNever(result);
  }
}

/** Runs a command; a lost reply is repaired by the same command again (a command sets a state). */
async function controlOutcomeOfCommand(command: () => Promise<CommandResult>): Promise<ControlOutcome> {
  const first = await command();
  switch (first.kind) {
    case "MAYBE_APPLIED":
      return controlOutcomeOf(await command());
    case "APPLIED":
    case "ALREADY_IN_TARGET_STATE":
    case "NOT_APPLIED":
      return controlOutcomeOf(first);
    default:
      return assertNever(first);
  }
}

function keyConflictReason(otherRunId: string): string {
  return `KEY_CONFLICT: the key names another request (run ${otherRunId})`;
}

export async function startHireOnboarding(
  app: Perennial,
  request: HireOnboardingRequest,
): Promise<StartOnboardingOutcome> {
  const key = Once(`hire-onboarding:${request.hireId}`, { keep: Duration.days(30) });
  const input = { ...request, startDate: Instant.fromDate(request.startDate) };
  const started = await app.startKeyed(onboardHire, input, { key });
  switch (started.kind) {
    case "STARTED":
      return { kind: "STARTED", runId: started.run.id.toText(), replayed: false };
    case "ALREADY_STARTED":
      return { kind: "STARTED", runId: started.run.id.toText(), replayed: true };
    case "MAYBE_KEYED_STARTED": {
      // A keyed start is repaired by the same call again.
      const again = await app.startKeyed(onboardHire, input, { key });
      switch (again.kind) {
        case "STARTED":
          return { kind: "STARTED", runId: again.run.id.toText(), replayed: false };
        case "ALREADY_STARTED":
          return { kind: "STARTED", runId: again.run.id.toText(), replayed: true };
        case "KEY_CONFLICT":
          return { kind: "REFUSED", reason: keyConflictReason(again.run.id.toText()) };
        case "NOT_STARTED":
        case "MAYBE_KEYED_STARTED":
          return { kind: "REFUSED", reason: formatReason(again.reason) };
        default:
          return assertNever(again);
      }
    }
    case "KEY_CONFLICT":
      return { kind: "REFUSED", reason: keyConflictReason(started.run.id.toText()) };
    case "NOT_STARTED":
      return { kind: "REFUSED", reason: formatReason(started.reason) };
    default:
      return assertNever(started);
  }
}

export async function pauseOnboardingRun(
  app: Perennial,
  rawRunId: string,
  reason: string,
): Promise<ControlOutcome> {
  const parsed = WorkflowRunId.parse(rawRunId);
  switch (parsed.kind) {
    case "OK":
      break;
    case "ERR":
      return { kind: "REFUSED", reason: formatReason(parsed.error) };
    default:
      return assertNever(parsed);
  }

  const ref = onboardHire.ref(parsed.value);
  return controlOutcomeOfCommand(() => app.pause(ref, { reason }));
}

export async function resumeOnboardingRun(
  app: Perennial,
  rawRunId: string,
  reason: string,
): Promise<ControlOutcome> {
  const parsed = WorkflowRunId.parse(rawRunId);
  switch (parsed.kind) {
    case "OK":
      break;
    case "ERR":
      return { kind: "REFUSED", reason: formatReason(parsed.error) };
    default:
      return assertNever(parsed);
  }

  const ref = onboardHire.ref(parsed.value);
  return controlOutcomeOfCommand(() => app.resume(ref, { reason }));
}

export async function inspectOnboardingState(
  app: Perennial,
  rawRunId: string,
): Promise<OnboardingStateView> {
  const parsed = WorkflowRunId.parse(rawRunId);
  switch (parsed.kind) {
    case "OK":
      break;
    case "ERR":
      return { kind: "ERROR", reason: formatReason(parsed.error) };
    default:
      return assertNever(parsed);
  }

  const ref = onboardHire.ref(parsed.value);
  const stateRes = await app.state(ref);
  switch (stateRes.kind) {
    case "FOUND":
      break;
    case "NOT_READ":
      return { kind: "ERROR", reason: formatReason(stateRes.reason) };
    default:
      return assertNever(stateRes);
  }

  const childrenRes = await app.ops.listRuns(RunFilter.childrenOf(ref), { pageSize: 20 });
  const children: ChildRunSummary[] = [];
  switch (childrenRes.kind) {
    case "FOUND":
      for (const item of childrenRes.value.items) {
        children.push({
          runId: item.runId.toText(),
          state: stateText(item.state),
          end: item.state.kind === "ENDED" ? item.state.end : undefined,
        });
      }
      break;
    case "NOT_READ":
      return { kind: "ERROR", reason: formatReason(childrenRes.reason) };
    default:
      return assertNever(childrenRes);
  }

  return {
    kind: "STATE",
    runId: ref.id.toText(),
    state: stateText(stateRes.value.state),
    allowedCommands: Array.from(stateRes.value.allowedCommands),
    end: stateRes.value.state.kind === "ENDED" ? stateRes.value.state.end : undefined,
    children,
  };
}
