// The user program of the scenario workers: `perennial worker` imports this module and serves the app of the locator in
// PERENNIAL_SCENARIO_APP (`<program>:<mode>`). The TypeScript scenario port supports the seat modes `isolated`,
// `shared_async` and `shared_thread`; a workflow with SHARED_THREAD wake-ups is refused by the client check.

import { configureLogging, Perennial, type AppDatabase, type Definitions, type Scheduler, type Telemetry, type Worker } from "../../../perennial/src/index.ts";

import { program as batchImportProgram, workerName as batchImportWorkerName, workerProfile as batchImportWorkerProfile } from "./programs/batch_import.ts";
import { program as intakeProgram, workerName as intakeWorkerName, workerProfile as intakeWorkerProfile } from "./programs/intake.ts";
import { OTLP_ENDPOINT_VARIABLE, program as observedFulfilmentProgram } from "./programs/observed_fulfilment.ts";
import { program as workerBatchProgram, workerName as workerBatchWorkerName, workerProfile as workerBatchWorkerProfile } from "./programs/worker_batch.ts";
import { program as workerLifecycleProgram, workerName as workerLifecycleWorkerName, workerProfile as workerLifecycleWorkerProfile } from "./programs/worker_lifecycle.ts";
import { program as workerOptionsProbeProgram, workerName as workerOptionsProbeWorkerName, workerProfile as workerOptionsProbeWorkerProfile } from "./programs/worker_options_probe.ts";
import { program as fleetProgram, workerName as fleetWorkerName, workerProfile as fleetWorkerProfile } from "./programs/fleet.ts";
import { program as invoicesProgram, workerName as invoicesWorkerName, workerProfile as invoicesWorkerProfile } from "./programs/invoices.ts";
import { program as publishNodeProgram, workerName as publishNodeWorkerName, workerProfile as publishNodeWorkerProfile } from "./programs/publish_node.ts";
import {
  WORKER_KINDS as QUEUE_CLAIMS_WORKER_KINDS,
  workerDefinitions as queueClaimsWorkerDefinitions,
  workerName as queueClaimsWorkerName,
  workerProfile as queueClaimsWorkerProfile,
} from "./programs/queue_claims.ts";
import { program as fleetChurnProgram, workerName as fleetChurnWorkerName, workerProfile as fleetChurnWorkerProfile } from "./programs/fleet_churn.ts";
import { program as parkedStepProgram, workerName as parkedStepWorkerName, workerProfile as parkedStepWorkerProfile } from "./programs/parked_step.ts";
import { mixedSurfaceWorker, program as surfaceOpsProgram } from "./programs/surface_ops.ts";
import { program as joinsProgram, workerName as joinsWorkerName, workerProfile as joinsWorkerProfile } from "./programs/joins.ts";
import { program as rerunTokensProgram, workerName as rerunTokensWorkerName, workerProfile as rerunTokensWorkerProfile } from "./programs/rerun_tokens.ts";
import { program as refundsProgram, workerName as refundsWorkerName, workerProfile as refundsWorkerProfile } from "./programs/refunds.ts";
import { program as reviewsProgram, workerName as reviewsWorkerName, workerProfile as reviewsWorkerProfile } from "./programs/reviews.ts";
import { program as mixClaimsProgram, workerName as mixClaimsWorkerName, workerProfile as mixClaimsWorkerProfile } from "./programs/claims.ts";
import { program as mixBooksProgram, workerName as mixBooksWorkerName, workerProfile as mixBooksWorkerProfile } from "./programs/books.ts";
import { program as mixStopsProgram, workerName as mixStopsWorkerName, workerProfile as mixStopsWorkerProfile } from "./programs/stops.ts";
import { program as claimsDeskProgram, workerName as claimsDeskWorkerName, workerProfile as claimsDeskWorkerProfile } from "./programs/claims_desk.ts";
import { program as settlementProgram, workerName as settlementWorkerName, workerProfile as settlementWorkerProfile } from "./programs/settlement.ts";
import { program as failuresProgram, workerName as failuresWorkerName, workerProfile as failuresWorkerProfile } from "./programs/failures.ts";
import { program as ledgerPostingProgram, worker as ledgerPostingWorker } from "./programs/ledger_posting.ts";
import { program as notificationsProgram, workerName as notificationsWorkerName, workerProfile as notificationsWorkerProfile } from "./programs/notifications.ts";
import { program as bootFaultsProgram, worker as bootFaultsWorker } from "./programs/boot_faults.ts";
import { program as longInlineProgram, worker as longInlineWorker } from "./programs/long_inline.ts";
import {
  SNAPSHOT_SEEN_DRAIN as NOISY_LONG_DRAIN,
  program as noisyProgram,
  worker as noisyWorker,
} from "./programs/noisy.ts";
import { program as oneSeatProgram, worker as oneSeatWorker } from "./programs/one_seat.ts";
import { program as renderJobsProgram, workerName as renderJobsWorkerName, workerProfile as renderJobsWorkerProfile } from "./programs/render_jobs.ts";
import { program as taskTimeoutProgram, workerName as taskTimeoutWorkerName, workerProfile as taskTimeoutWorkerProfile } from "./programs/task_timeout.ts";
import { program as topologiesProgram, worker as topologiesWorker } from "./programs/topologies.ts";

import { ONE_SEAT_PROFILE, ONE_SEAT_WORKER_NAME, program as approvalsProgram, workerName as approvalsWorkerName, workerProfile as approvalsWorkerProfile } from "./programs/approvals.ts";
import { program as auditProgram, workerName as auditWorkerName, workerProfile as auditWorkerProfile } from "./programs/audit.ts";
import { program as backOfficeProgram, workerName as backOfficeWorkerName, workerProfile as backOfficeWorkerProfile } from "./programs/back_office.ts";
import { program as campaignProgram, workerName as campaignWorkerName, workerProfile as campaignWorkerProfile } from "./programs/campaign.ts";
import { program as captureProgram, workerName as captureWorkerName, workerProfile as captureWorkerProfile } from "./programs/capture.ts";
import { program as catalogImportProgram, workerName as catalogImportWorkerName, workerProfile as catalogImportWorkerProfile } from "./programs/catalog_import.ts";
import { program as checkoutProgram, workerName as checkoutWorkerName, workerProfile as checkoutWorkerProfile } from "./programs/checkout.ts";
import { appDatabasesOfEnv as rerunDeskAppDatabases, program as rerunDeskProgram, workerName as rerunDeskWorkerName, workerProfile as rerunDeskWorkerProfile } from "./programs/rerun_desk.ts";
import { appDatabasesOfEnv as storefrontAppDatabases, program as storefrontProgram, workerName as storefrontWorkerName, workerProfile as storefrontWorkerProfile } from "./programs/storefront.ts";
import { SCHEDULER_CHECK_INTERVAL, mixedWorker, type Mode, type PortedMode, type WorkerProfileOptions } from "./programs/common.ts";
import { program as digestProgram, workerName as digestWorkerName, workerProfile as digestWorkerProfile } from "./programs/digest.ts";
import { program as dockProgram, workerName as dockWorkerName, workerProfile as dockWorkerProfile } from "./programs/dock.ts";
import { program as meterProgram, RAISED_GREEDY_SEGMENT_STEPS, workerName as meterWorkerName, workerProfile as meterWorkerProfile } from "./programs/meter.ts";
import { program as bodyGuardsProgram, workerName as bodyGuardsWorkerName, workerProfile as bodyGuardsWorkerProfile } from "./programs/body_guards.ts";
import { program as endingPoisonProgram, worker as endingPoisonWorker } from "./programs/ending_poison.ts";
import {
  BUILDS as SCHEDULE_SET_BUILDS,
  definitionsOf as scheduleSetDefinitions,
  schedulerOf as scheduleSetScheduler,
  worker as scheduleSetWorker,
} from "./programs/schedule_sets.ts";
import { program as deployRefusalsProgram, worker as deployRefusalsWorker } from "./programs/deploy_refusals.ts";
import { program as retentionProgram, worker as retentionWorker } from "./programs/retention.ts";
import { program as retentionPeriodsProgram, worker as retentionPeriodsWorker } from "./programs/retention_periods.ts";
import { oneSeatWorker as webUiOneSeatWorker, program as webUiProgram, worker as webUiWorker } from "./programs/web_ui.ts";
import { WORKER_CASES, definitionsOf as workerFactsDefinitions, workerOf as workerFactsWorker } from "./programs/worker_facts.ts";
import { program as observedBlockedProgram, profile as observedBlockedProfile, workerName as observedBlockedWorkerName } from "./programs/observed_blocked.ts";
import { program as versionRefusalProgram, profile as versionRefusalProfile, workerName as versionRefusalWorkerName } from "./programs/version_refusal.ts";
import {
  crashOneWorker as surfaceReasonsCrashOneWorker,
  drainClockWorker as surfaceReasonsDrainClockWorker,
  outboxAppDatabases as surfaceReasonsAppDatabases,
  program as surfaceReasonsProgram,
  worker as surfaceReasonsWorker,
} from "./programs/surface_reasons.ts";
import { environmentAppDatabase as surfaceCodesAppDatabase, inlineWorker as surfaceCodesInlineWorker, isolatedOneWorker as surfaceCodesIsolatedOneWorker, outboxWorker as surfaceCodesOutboxWorker, program as surfaceCodesProgram, worker as surfaceCodesWorker } from "./programs/surface_codes.ts";
import {
  METRICS_PORT_VARIABLE,
  profile as observedMetricsProfile,
  program as observedMetricsProgram,
  receiverProfile as observedMetricsReceiverProfile,
  receiverProgram as observedMetricsReceiverProgram,
  receiverWorkerName as observedMetricsReceiverWorkerName,
  workerName as observedMetricsWorkerName,
} from "./programs/observed_metrics.ts";
import {
  heldProgram as observedLogsHeldProgram,
  heldWorker as observedLogsHeldWorker,
  profile as observedLogsProfile,
  program as observedLogsProgram,
  workerName as observedLogsWorkerName,
} from "./programs/observed_logs.ts";
import { APP_DATABASE_URL_VARIABLE, appDatabase as identityAppDatabase, program as appDatabaseIdentityProgram, profile as identityProfile, workerName as identityWorkerName } from "./programs/app_database_identity.ts";
import { program as queueWakesProgram, worker as queueWakesWorker } from "./programs/queue_wakes.ts";
import { program as importsProgram, workerName as importsWorkerName, workerProfile as importsWorkerProfile } from "./programs/imports.ts";
import { program as limitsProgram, workerName as limitsWorkerName, workerProfile as limitsWorkerProfile } from "./programs/limits.ts";
import { program as meteringProgram, workerName as meteringWorkerName, workerProfile as meteringWorkerProfile } from "./programs/metering.ts";
import { program as payoutsProgram, workerName as payoutsWorkerName, workerProfile as payoutsWorkerProfile } from "./programs/payouts.ts";
import { program as pipelineProgram, workerName as pipelineWorkerName, workerProfile as pipelineWorkerProfile } from "./programs/pipeline.ts";
import { program as onboardingProgram, workerName as onboardingWorkerName, workerProfile as onboardingWorkerProfile } from "./programs/onboarding.ts";
import { program as ordersProgram, workerName as ordersWorkerName, workerProfile as ordersWorkerProfile } from "./programs/orders.ts";
import { program as priceWatchProgram, workerName as priceWatchWorkerName, workerProfile as priceWatchWorkerProfile } from "./programs/price_watch.ts";
import { program as queuesProgram, workerName as queuesWorkerName, workerProfile as queuesWorkerProfile } from "./programs/queues.ts";
import { longLingerWorker as waitBoundsLongLingerWorker, program as waitBoundsProgram, workerName as waitBoundsWorkerName, workerProfile as waitBoundsWorkerProfile } from "./programs/wait_bounds.ts";
import { program as quotesProgram, workerName as quotesWorkerName, workerProfile as quotesWorkerProfile } from "./programs/quotes.ts";
import { program as recordsProgram, workerName as recordsWorkerName, workerProfile as recordsWorkerProfile } from "./programs/records.ts";
import { program as releaseTrainProgram, workerName as releaseTrainWorkerName, workerProfile as releaseTrainWorkerProfile } from "./programs/release_train.ts";
import { program as loadPointProgram, workerName as loadPointWorkerName, workerProfile as loadPointWorkerProfile } from "./programs/load_point.ts";
import { program as racedWaitsProgram, workerName as racedWaitsWorkerName, workerProfile as racedWaitsWorkerProfile } from "./programs/raced_waits.ts";
import { program as repricingProgram, workerName as repricingWorkerName, workerProfile as repricingWorkerProfile } from "./programs/repricing.ts";
import { program as fireAtomicityProgram, workerName as fireAtomicityWorkerName, workerProfile as fireAtomicityWorkerProfile } from "./programs/sch_fire_atomicity.ts";
import { program as schedOpsProgram, workerName as schedOpsWorkerName, workerProfile as schedOpsWorkerProfile } from "./programs/sched_ops.ts";
import { program as oneKeyProgram, workerName as oneKeyWorkerName, workerProfile as oneKeyWorkerProfile } from "./programs/one_key.ts";
import { program as wholeKeyProgram, workerName as wholeKeyWorkerName, workerProfile as wholeKeyWorkerProfile } from "./programs/whole_key.ts";
import { PROFILE as signalWindowProfile, WORKER_NAME as signalWindowWorkerName, program as signalWindowProgram } from "./programs/signal_window.ts";
import { PROFILE as manyOpenStepsProfile, WORKER_NAME as manyOpenStepsWorkerName, program as manyOpenStepsProgram } from "./programs/many_open_steps.ts";
import { program as ticketsProgram, workerName as ticketsWorkerName, workerProfile as ticketsWorkerProfile } from "./programs/tickets.ts";
import { BUILD_VARIABLE as CLAIM_FLOW_BUILD_VARIABLE, program as claimFlowProgram, workerName as claimFlowWorkerName, workerProfile as claimFlowWorkerProfile } from "./programs/claim_flow.ts";
import { installNoticeHandlers } from "./programs/console.ts";
import { scenarioDatabase } from "./topology.ts";
import { BUILD_VARIABLE as DEPLOY_CHECK_BUILD_VARIABLE, PERMIT_BUILD as DEPLOY_CHECK_PERMIT_BUILD, SHARED_WORKER_BUILD as DEPLOY_CHECK_SHARED_WORKER_BUILD, URL_VARIABLE as DEPLOY_CHECK_URL_VARIABLE, program as deployCheckProgram, registrarWorker as deployCheckRegistrarWorker, sharedAsyncWorker as deployCheckSharedAsyncWorker } from "./programs/deploy_check.ts";
import { program as fulfilmentProgram, uniform as fulfilmentUniform, workerProfile as fulfilmentWorkerProfile } from "./programs/fulfilment.ts";
import { BUILD_VARIABLE as LOANS_BUILD_VARIABLE, program as loansProgram, workerName as loansWorkerName, workerProfile as loansWorkerProfile } from "./programs/loans.ts";
import { BUILD_VARIABLE as MONTHLY_REPORT_BUILD_VARIABLE, program as monthlyReportProgram, workerName as monthlyReportWorkerName, workerProfile as monthlyReportWorkerProfile } from "./programs/monthly_report.ts";
import { program as orgChartProgram, workerName as orgChartWorkerName, workerProfile as orgChartWorkerProfile } from "./programs/org_chart.ts";
import { VERSIONS_VARIABLE as PRICING_VERSIONS_VARIABLE, program as pricingProgram, workerName as pricingWorkerName, workerProfile as pricingWorkerProfile } from "./programs/pricing.ts";
import { program as drainingNodesProgram, workerName as drainingNodesWorkerName, workerProfile as drainingNodesWorkerProfile } from "./programs/draining_nodes.ts";
import { program as poisonWakeUpProgram, workerName as poisonWakeUpWorkerName, workerProfile as poisonWakeUpWorkerProfile } from "./programs/poison_wake_up.ts";
import { program as recoveryBoundProgram, workerName as recoveryBoundWorkerName, workerProfile as recoveryBoundWorkerProfile } from "./programs/recovery_bound.ts";
import { program as recoveryChainProgram, workerName as recoveryChainWorkerName, workerProfile as recoveryChainWorkerProfile } from "./programs/recovery_chain.ts";
import { program as regionSyncProgram, workerName as regionSyncWorkerName, workerProfile as regionSyncWorkerProfile } from "./programs/region_sync.ts";
import { program as faultOnSignalProgram, workerName as faultOnSignalWorkerName, workerProfile as faultOnSignalWorkerProfile } from "./programs/fault_on_signal.ts";
import { program as nestedWaitsProgram, workerName as nestedWaitsWorkerName, workerProfile as nestedWaitsWorkerProfile } from "./programs/nested_waits.ts";
import { program as siblingsProgram, workerName as siblingsWorkerName, workerProfile as siblingsWorkerProfile } from "./programs/siblings.ts";
import { program as surveyProgram, workerName as surveyWorkerName, workerProfile as surveyWorkerProfile } from "./programs/survey.ts";
import { program as rollingRestartProgram, workerName as rollingRestartWorkerName, workerProfile as rollingRestartWorkerProfile } from "./programs/rolling_restart.ts";
import { program as beginsAtOnceProgram, worker as beginsAtOnceWorker } from "./programs/begins_at_once.ts";
import { program as claimOrderProgram, worker as claimOrderWorker } from "./programs/claim_order.ts";
import { LONG_LINGER, SHORT_LINGER, program as lingerAndSuspendProgram, worker as lingerAndSuspendWorker } from "./programs/linger_and_suspend.ts";
import { program as memberPlacesProgram, worker as memberPlacesWorker } from "./programs/member_places.ts";
import { program as queuePlacesProgram, worker as queuePlacesWorker } from "./programs/queue_places.ts";
import { program as retryRouteProgram, worker as retryRouteWorker } from "./programs/retry_route.ts";
import { program as wakeUpSeatsProgram, worker as wakeUpSeatsWorker } from "./programs/wake_up_seats.ts";

interface Built {
  readonly definitions: Definitions;
  readonly worker?: Worker;
  readonly scheduler?: Scheduler;
  readonly setup?: (app: Perennial) => void;
  readonly telemetry?: Telemetry;
  readonly appDatabases?: readonly AppDatabase[];
}

function integerEnvironment(name: string): number {
  const raw = process.env[name];

  if (raw === undefined || !/^\d+$/u.test(raw)) {
    throw new Error(`${name} must be an integer, got ${JSON.stringify(raw)}`);
  }

  return Number.parseInt(raw, 10);
}

function optionalIntegerEnvironment(name: string): number | undefined {
  const raw = process.env[name];

  if (raw === undefined || raw === "") {
    return undefined;
  }

  return integerEnvironment(name);
}

function versionsEnvironment(name: string): number[] {
  const raw = process.env[name];

  if (raw === undefined) {
    throw new Error(`${name} is not set in this process`);
  }

  return raw.split(",").map((part) => Number.parseInt(part, 10));
}

function parseLocator(locator: string): { readonly name: string; readonly mode: Mode } {
  const [name, modeLabel] = locator.split(":");

  if (
    name === undefined
    || name.length === 0
    || (modeLabel !== "isolated" && modeLabel !== "shared_async" && modeLabel !== "shared_thread")
  ) {
    throw new Error(
      `PERENNIAL_SCENARIO_APP must be <program>:isolated, <program>:shared_async or <program>:shared_thread, got ${JSON.stringify(locator)}`,
    );
  }

  return { name, mode: modeLabel };
}

/** The mode of a program whose wake-ups run on it; the client has no wake-ups on thread seats. */
function portedMode(mode: Mode): PortedMode {
  if (mode === "shared_thread") {
    throw new Error("this scenario program has workflow wake-ups, which run on no thread seat");
  }

  return mode;
}

function build(locator: string): Built {
  const { name, mode } = parseLocator(locator);
  let definitions: Definitions;
  let profile: WorkerProfileOptions;
  let workerName: string;
  let scheduler: Scheduler | undefined;
  let setup: ((app: Perennial) => void) | undefined;
  let telemetry: Telemetry | undefined;
  let appDatabases: readonly AppDatabase[] | undefined;

  // The workers of the worker facts scenario are declared whole, not by a seat profile.
  const factsCase = WORKER_CASES.find((known) => name === `worker_facts_${known}`);

  if (factsCase !== undefined) {
    return { definitions: workerFactsDefinitions(factsCase), worker: workerFactsWorker(factsCase) };
  }

  // The builds of the schedule set scenario differ in their schedule set and in the scheduler option.
  const scheduleSetBuild = SCHEDULE_SET_BUILDS.find((known) => name === `schedule_sets_${known}`);

  if (scheduleSetBuild !== undefined) {
    const setScheduler = scheduleSetScheduler(scheduleSetBuild);

    return {
      definitions: scheduleSetDefinitions(scheduleSetBuild),
      worker: scheduleSetWorker(),
      ...(setScheduler === undefined ? {} : { scheduler: setScheduler }),
    };
  }

  switch (name) {
    case "worker_lifecycle": {
      const prog = workerLifecycleProgram(mode);

      definitions = prog.definitions;
      profile = workerLifecycleWorkerProfile(mode);
      workerName = workerLifecycleWorkerName(mode);
      break;
    }

    case "worker_batch": {
      const prog = workerBatchProgram(mode);

      definitions = prog.definitions;
      profile = workerBatchWorkerProfile(mode);
      workerName = workerBatchWorkerName(mode);
      break;
    }

    case "worker_options_probe": {
      const prog = workerOptionsProbeProgram();

      definitions = prog.definitions;
      profile = workerOptionsProbeWorkerProfile(mode);
      workerName = workerOptionsProbeWorkerName();
      break;
    }

    case "survey": {
      const prog = surveyProgram();

      definitions = prog.definitions;
      profile = surveyWorkerProfile(mode);
      workerName = surveyWorkerName();
      break;
    }

    case "nested_waits": {
      const prog = nestedWaitsProgram();

      definitions = prog.definitions;
      profile = nestedWaitsWorkerProfile(mode);
      workerName = nestedWaitsWorkerName();
      break;
    }

    case "siblings": {
      const prog = siblingsProgram();

      definitions = prog.definitions;
      profile = siblingsWorkerProfile(mode);
      workerName = siblingsWorkerName();
      break;
    }

    case "fault_on_signal": {
      const prog = faultOnSignalProgram();

      definitions = prog.definitions;
      profile = faultOnSignalWorkerProfile(mode);
      workerName = faultOnSignalWorkerName();
      break;
    }

    case "intake": {
      const prog = intakeProgram();

      definitions = prog.definitions;
      profile = intakeWorkerProfile(mode);
      workerName = intakeWorkerName();
      break;
    }

    case "observed_fulfilment": {
      const prog = observedFulfilmentProgram();
      const endpoint = process.env[OTLP_ENDPOINT_VARIABLE];

      definitions = prog.definitions;
      profile = fulfilmentWorkerProfile("shared_async");
      workerName = "cmp01-observed-shared_async";
      telemetry = endpoint === undefined ? {} : { otlpTraceEndpoint: endpoint };
      break;
    }

    case "batch_import": {
      const prog = batchImportProgram(mode);

      definitions = prog.definitions;
      profile = batchImportWorkerProfile(mode);
      workerName = batchImportWorkerName(mode);
      break;
    }

    case "settlement": {
      const prog = settlementProgram(mode);

      definitions = prog.definitions;
      profile = settlementWorkerProfile(mode);
      workerName = settlementWorkerName(mode);
      break;
    }

    case "limits": {
      const prog = limitsProgram(mode);

      definitions = prog.definitions;
      profile = limitsWorkerProfile(mode);
      workerName = limitsWorkerName(mode);
      break;
    }

    case "dock": {
      const prog = dockProgram(mode);

      definitions = prog.definitions;
      profile = dockWorkerProfile(mode);
      workerName = dockWorkerName(mode);
      break;
    }

    case "checkout": {
      const prog = checkoutProgram(mode);

      definitions = prog.definitions;
      profile = checkoutWorkerProfile(mode);
      workerName = checkoutWorkerName(mode);
      break;
    }

    case "back_office": {
      const prog = backOfficeProgram(mode);

      definitions = prog.definitions;
      profile = backOfficeWorkerProfile(mode);
      workerName = backOfficeWorkerName(mode);
      scheduler = { checkInterval: SCHEDULER_CHECK_INTERVAL };
      break;
    }

    case "sch_fire_atomic":
    case "sch_fire_daily": {
      const which = name === "sch_fire_atomic" ? "atomic" : "daily";

      definitions = fireAtomicityProgram(which).definitions;
      profile = fireAtomicityWorkerProfile();
      workerName = fireAtomicityWorkerName(which);
      scheduler = { checkInterval: SCHEDULER_CHECK_INTERVAL };
      break;
    }

    case "sched_ops": {
      const prog = schedOpsProgram(mode);

      definitions = prog.definitions;
      profile = schedOpsWorkerProfile(mode);
      workerName = schedOpsWorkerName(mode);
      scheduler = { checkInterval: SCHEDULER_CHECK_INTERVAL };
      break;
    }

    case "queues": {
      const prog = queuesProgram(mode);

      definitions = prog.definitions;
      profile = queuesWorkerProfile(mode, false);
      workerName = queuesWorkerName(mode, false);
      break;
    }

    case "queues_one_seat": {
      const prog = queuesProgram(mode);

      definitions = prog.definitions;
      profile = queuesWorkerProfile(mode, true);
      workerName = queuesWorkerName(mode, true);
      break;
    }

    case "capture": {
      const prog = captureProgram(mode);

      definitions = prog.definitions;
      profile = captureWorkerProfile(mode);
      workerName = captureWorkerName(mode);
      break;
    }

    case "records": {
      const prog = recordsProgram();

      definitions = prog.definitions;
      profile = recordsWorkerProfile(mode);
      workerName = recordsWorkerName(mode);
      break;
    }

    case "onboarding": {
      const prog = onboardingProgram(mode);

      definitions = prog.definitions;
      profile = onboardingWorkerProfile(mode);
      workerName = onboardingWorkerName(mode);
      break;
    }

    case "approvals": {
      const prog = approvalsProgram(mode);

      definitions = prog.definitions;
      profile = approvalsWorkerProfile(mode);
      workerName = approvalsWorkerName(mode);
      break;
    }

    case "approvals_one_seat": {
      const prog = approvalsProgram(mode);

      definitions = prog.definitions;
      profile = ONE_SEAT_PROFILE;
      workerName = ONE_SEAT_WORKER_NAME;
      break;
    }

    case "signal_window": {
      definitions = signalWindowProgram().definitions;
      profile = signalWindowProfile;
      workerName = signalWindowWorkerName;
      break;
    }

    case "many_open_steps": {
      definitions = manyOpenStepsProgram().definitions;
      profile = manyOpenStepsProfile;
      workerName = manyOpenStepsWorkerName;
      break;
    }

    case "audit": {
      const prog = auditProgram(mode);

      definitions = prog.definitions;
      profile = auditWorkerProfile(mode);
      workerName = auditWorkerName(mode);
      break;
    }

    case "campaign": {
      const prog = campaignProgram(mode);

      definitions = prog.definitions;
      profile = campaignWorkerProfile(mode);
      workerName = campaignWorkerName(mode);
      break;
    }

    case "catalog_import": {
      const prog = catalogImportProgram(mode);

      definitions = prog.definitions;
      profile = catalogImportWorkerProfile(mode);
      workerName = catalogImportWorkerName(mode);
      break;
    }

    case "tickets": {
      const prog = ticketsProgram(mode);

      definitions = prog.definitions;
      profile = ticketsWorkerProfile(mode);
      workerName = ticketsWorkerName(mode);
      break;
    }

    case "digest": {
      const prog = digestProgram(mode);

      definitions = prog.definitions;
      profile = digestWorkerProfile(mode);
      workerName = digestWorkerName(mode);
      break;
    }

    case "payouts": {
      const prog = payoutsProgram(mode);

      definitions = prog.definitions;
      profile = payoutsWorkerProfile(mode);
      workerName = payoutsWorkerName(mode);
      break;
    }

    case "pipeline": {
      const prog = pipelineProgram(mode);

      definitions = prog.definitions;
      profile = pipelineWorkerProfile(mode);
      workerName = pipelineWorkerName(mode);
      break;
    }

    case "quotes": {
      const prog = quotesProgram(mode);

      definitions = prog.definitions;
      profile = quotesWorkerProfile(mode);
      workerName = quotesWorkerName(mode);
      break;
    }

    case "imports": {
      const prog = importsProgram(mode);

      definitions = prog.definitions;
      profile = importsWorkerProfile(mode);
      workerName = importsWorkerName(mode);
      break;
    }

    case "meter": {
      const prog = meterProgram(mode);

      definitions = prog.definitions;
      profile = meterWorkerProfile(mode);
      workerName = meterWorkerName(mode);
      break;
    }

    case "meter_large": {
      const prog = meterProgram(mode, RAISED_GREEDY_SEGMENT_STEPS);

      definitions = prog.definitions;
      profile = meterWorkerProfile(mode);
      workerName = `dur05-large-${mode}`;
      break;
    }

    case "body_guards": {
      const prog = bodyGuardsProgram(mode);

      definitions = prog.definitions;
      profile = bodyGuardsWorkerProfile(mode);
      workerName = bodyGuardsWorkerName(mode);
      break;
    }

    case "ending_poison": {
      const prog = endingPoisonProgram(mode);

      return { definitions: prog.definitions, worker: endingPoisonWorker(mode) };
    }

    case "deploy_refusals_subset": {
      const prog = deployRefusalsProgram();

      return { definitions: prog.subsetDefinitions, worker: deployRefusalsWorker("ref01-subset") };
    }

    case "deploy_refusals_conflict": {
      const prog = deployRefusalsProgram();

      return { definitions: prog.conflictDefinitions, worker: deployRefusalsWorker("ref01-conflict") };
    }

    case "retention": {
      const prog = retentionProgram();

      return { definitions: prog.definitions, worker: retentionWorker() };
    }

    case "retention_periods": {
      const prog = retentionPeriodsProgram();

      return { definitions: prog.definitions, worker: retentionPeriodsWorker() };
    }

    case "surface_codes":
      return { definitions: surfaceCodesProgram().definitions, worker: surfaceCodesWorker() };

    case "surface_codes_inline":
      return { definitions: surfaceCodesProgram().definitions, worker: surfaceCodesInlineWorker() };

    case "surface_codes_cluster":
      return { definitions: surfaceCodesProgram().definitionsWithOtherClusterSettings, worker: surfaceCodesWorker("surface-codes-cluster") };

    case "surface_codes_iso_one":
      return { definitions: surfaceCodesProgram().definitions, worker: surfaceCodesIsolatedOneWorker() };

    case "surface_codes_outbox":
      return {
        definitions: surfaceCodesProgram().definitions,
        worker: surfaceCodesOutboxWorker(),
        appDatabases: [surfaceCodesAppDatabase()],
      };

    case "surface_reasons": {
      const prog = surfaceReasonsProgram();

      return {
        definitions: prog.definitions,
        worker: surfaceReasonsWorker(),
        scheduler: { checkInterval: SCHEDULER_CHECK_INTERVAL },
      };
    }

    case "surface_reasons_crash_one": {
      const prog = surfaceReasonsProgram();

      return { definitions: prog.definitions, worker: surfaceReasonsCrashOneWorker() };
    }

    case "surface_reasons_drain_clock": {
      const prog = surfaceReasonsProgram();

      return { definitions: prog.definitions, worker: surfaceReasonsDrainClockWorker() };
    }

    case "surface_reasons_subset": {
      const prog = surfaceReasonsProgram();

      return { definitions: prog.subsetDefinitions, worker: surfaceReasonsWorker() };
    }

    case "surface_reasons_outbox": {
      const prog = surfaceReasonsProgram();

      return {
        definitions: prog.subsetDefinitions,
        worker: surfaceReasonsWorker(),
        appDatabases: surfaceReasonsAppDatabases(),
      };
    }

    case "web_ui": {
      const prog = webUiProgram();

      return { definitions: prog.definitions, worker: webUiWorker() };
    }

    case "web_ui_one_seat": {
      const prog = webUiProgram();

      return { definitions: prog.definitions, worker: webUiOneSeatWorker() };
    }

    case "version_refusal": {
      const prog = versionRefusalProgram();

      definitions = prog.definitions;
      profile = versionRefusalProfile();
      workerName = versionRefusalWorkerName();
      break;
    }

    case "observed_blocked": {
      const prog = observedBlockedProgram();
      const port = optionalIntegerEnvironment(METRICS_PORT_VARIABLE);

      definitions = prog.definitions;
      profile = observedBlockedProfile();
      workerName = observedBlockedWorkerName();
      scheduler = { checkInterval: SCHEDULER_CHECK_INTERVAL };
      telemetry = port === undefined ? {} : { metrics: { port } };
      break;
    }

    case "observed_metrics": {
      const port = optionalIntegerEnvironment(METRICS_PORT_VARIABLE);

      telemetry = port === undefined ? {} : { metrics: { port } };

      if (mode === "isolated") {
        definitions = observedMetricsReceiverProgram().definitions;
        profile = observedMetricsReceiverProfile();
        workerName = observedMetricsReceiverWorkerName();
        break;
      }

      definitions = observedMetricsProgram().definitions;
      profile = observedMetricsProfile();
      workerName = observedMetricsWorkerName();
      break;
    }

    case "observed_quiet_logs":
    case "observed_logs": {
      // The threshold of the program stays in the worker and in its children, over the INFO default of both.
      if (name === "observed_quiet_logs") {
        configureLogging({ levels: { default: "WARNING" } });
      }

      if (mode === "isolated") {
        return {
          definitions: observedLogsHeldProgram().definitions,
          worker: observedLogsHeldWorker(),
          telemetry: { logs: "JSON" },
        };
      }

      definitions = observedLogsProgram().definitions;
      profile = observedLogsProfile();
      workerName = observedLogsWorkerName();
      telemetry = { logs: "JSON" };
      break;
    }

    case "app_database_identity": {
      const prog = appDatabaseIdentityProgram();
      const appUrl = process.env[APP_DATABASE_URL_VARIABLE];

      if (appUrl === undefined || appUrl === "") {
        throw new Error(`${APP_DATABASE_URL_VARIABLE} is not set in this process`);
      }

      definitions = prog.definitions;
      profile = identityProfile();
      workerName = identityWorkerName();
      appDatabases = [identityAppDatabase(appUrl)];
      break;
    }

    case "queue_wakes": {
      const prog = queueWakesProgram();

      return { definitions: prog.definitions, worker: queueWakesWorker() };
    }

    case "metering": {
      const prog = meteringProgram(mode);

      definitions = prog.definitions;
      profile = meteringWorkerProfile(mode);
      workerName = meteringWorkerName(mode);
      break;
    }

    case "release_train": {
      const prog = releaseTrainProgram(mode);

      definitions = prog.definitions;
      profile = releaseTrainWorkerProfile(mode);
      workerName = releaseTrainWorkerName(mode);
      break;
    }

    case "wait_bounds": {
      const prog = waitBoundsProgram(mode);

      definitions = prog.definitions;
      profile = waitBoundsWorkerProfile(mode);
      workerName = waitBoundsWorkerName(mode);
      break;
    }

    case "wait_bounds_long_linger": {
      return { definitions: waitBoundsProgram(mode).definitions, worker: waitBoundsLongLingerWorker(mode) };
    }

    case "price_watch": {
      const prog = priceWatchProgram(mode);

      definitions = prog.definitions;
      profile = priceWatchWorkerProfile(mode);
      workerName = priceWatchWorkerName(mode);
      break;
    }

    case "raced_waits": {
      const wakeUpMode = portedMode(mode);

      definitions = racedWaitsProgram(wakeUpMode).definitions;
      profile = racedWaitsWorkerProfile();
      workerName = racedWaitsWorkerName(wakeUpMode);
      break;
    }

    case "repricing": {
      const prog = repricingProgram(mode);

      definitions = prog.definitions;
      profile = repricingWorkerProfile(mode);
      workerName = repricingWorkerName(mode);
      break;
    }

    case "load_point": {
      const prog = loadPointProgram(mode);

      definitions = prog.definitions;
      profile = loadPointWorkerProfile(mode);
      workerName = loadPointWorkerName(mode);
      break;
    }

    case "orders": {
      const prog = ordersProgram(mode);

      definitions = prog.definitions;
      profile = ordersWorkerProfile(mode);
      workerName = ordersWorkerName(mode);
      break;
    }

    case "loans": {
      const prog = loansProgram(mode, integerEnvironment(LOANS_BUILD_VARIABLE));

      definitions = prog.definitions;
      profile = loansWorkerProfile(mode);
      workerName = loansWorkerName(mode);
      break;
    }

    case "fleet_churn_mixed": {
      const prog = fleetChurnProgram();

      definitions = prog.definitions;
      profile = fleetChurnWorkerProfile("mixed");
      workerName = fleetChurnWorkerName("mixed");
      break;
    }

    case "fleet_churn_isolated": {
      const prog = fleetChurnProgram();

      definitions = prog.definitions;
      profile = fleetChurnWorkerProfile("isolated");
      workerName = fleetChurnWorkerName("isolated");
      break;
    }

    case "fleet_churn_shared": {
      const prog = fleetChurnProgram();

      definitions = prog.definitions;
      profile = fleetChurnWorkerProfile("shared");
      workerName = fleetChurnWorkerName("shared");
      break;
    }

    case "task_timeout":
      definitions = taskTimeoutProgram().definitions;
      profile = taskTimeoutWorkerProfile();
      workerName = taskTimeoutWorkerName();
      break;

    case "queue_claim_one_seat":
    case "queue_claim_prefetch":
    case "queue_claim_prefetch_long_lease":
    case "queue_claim_peer":
    case "queue_claim_peer_patient":
    case "queue_claim_prefetch_two_patient": {
      const kind = QUEUE_CLAIMS_WORKER_KINDS.find((known) => name === `queue_claim_${known}`);

      if (kind === undefined) {
        throw new Error(`${name} names no worker of the queue claims program`);
      }

      definitions = queueClaimsWorkerDefinitions(kind);
      profile = queueClaimsWorkerProfile(kind);
      workerName = queueClaimsWorkerName(kind);
      break;
    }

    case "parked_prefetch": {
      const prog = parkedStepProgram();

      definitions = prog.definitions;
      profile = parkedStepWorkerProfile(mode, true);
      workerName = parkedStepWorkerName(true);
      break;
    }

    case "parked_no_prefetch": {
      const prog = parkedStepProgram();

      definitions = prog.definitions;
      profile = parkedStepWorkerProfile(mode, false);
      workerName = parkedStepWorkerName(false);
      break;
    }

    case "surface_ops": {
      const prog = surfaceOpsProgram();

      return { definitions: prog.definitions, worker: mixedSurfaceWorker() };
    }

    case "publish_node": {
      const prog = publishNodeProgram(mode);

      definitions = prog.definitions;
      profile = publishNodeWorkerProfile(mode);
      workerName = publishNodeWorkerName(mode);
      break;
    }

    case "claim_flow": {
      const prog = claimFlowProgram(mode, integerEnvironment(CLAIM_FLOW_BUILD_VARIABLE));

      definitions = prog.definitions;
      profile = claimFlowWorkerProfile(mode);
      workerName = claimFlowWorkerName(mode);
      break;
    }

    case "pricing": {
      const prog = pricingProgram(mode, versionsEnvironment(PRICING_VERSIONS_VARIABLE));

      definitions = prog.definitions;
      profile = pricingWorkerProfile(mode);
      workerName = pricingWorkerName(mode);
      break;
    }

    case "monthly_report": {
      const prog = monthlyReportProgram(mode, integerEnvironment(MONTHLY_REPORT_BUILD_VARIABLE));

      definitions = prog.definitions;
      profile = monthlyReportWorkerProfile(mode);
      workerName = monthlyReportWorkerName(mode);
      break;
    }

    case "org_chart": {
      const prog = orgChartProgram(mode);

      definitions = prog.definitions;
      profile = orgChartWorkerProfile(mode);
      workerName = orgChartWorkerName(mode);
      break;
    }

    case "console": {
      const prog = fulfilmentProgram(fulfilmentUniform("shared_async"));

      definitions = prog.definitions;
      profile = fulfilmentWorkerProfile("shared_async");
      workerName = "obs01";
      setup = installNoticeHandlers;
      break;
    }

    case "deploy_check": {
      const build = integerEnvironment(DEPLOY_CHECK_BUILD_VARIABLE);
      const prog = deployCheckProgram(build);

      return {
        definitions: prog.definitions,
        ...(build === DEPLOY_CHECK_SHARED_WORKER_BUILD ? { worker: deployCheckSharedAsyncWorker("obs02") } : {}),
      };
    }

    case "deploy_check_registrar": {
      const prog = deployCheckProgram(DEPLOY_CHECK_PERMIT_BUILD);

      return { definitions: prog.definitions, worker: deployCheckRegistrarWorker() };
    }

    case "recovery_chain": {
      const prog = recoveryChainProgram(mode);

      definitions = prog.definitions;
      profile = recoveryChainWorkerProfile(mode);
      workerName = recoveryChainWorkerName(mode);
      break;
    }

    case "draining_nodes": {
      const prog = drainingNodesProgram(mode);

      definitions = prog.definitions;
      profile = drainingNodesWorkerProfile(mode);
      workerName = drainingNodesWorkerName(mode);
      break;
    }

    case "region_sync": {
      const prog = regionSyncProgram(mode);

      definitions = prog.definitions;
      profile = regionSyncWorkerProfile(mode);
      workerName = regionSyncWorkerName(mode);
      break;
    }

    case "rolling_restart": {
      const prog = rollingRestartProgram(mode);

      definitions = prog.definitions;
      profile = rollingRestartWorkerProfile(mode);
      workerName = rollingRestartWorkerName(mode);
      break;
    }

    case "poison_wake_up": {
      const prog = poisonWakeUpProgram(mode);

      definitions = prog.definitions;
      profile = poisonWakeUpWorkerProfile(mode);
      workerName = poisonWakeUpWorkerName(mode);
      break;
    }

    case "recovery_bound": {
      const prog = recoveryBoundProgram();

      definitions = prog.definitions;
      profile = recoveryBoundWorkerProfile("isolated");
      workerName = recoveryBoundWorkerName();
      break;
    }

    case "render_jobs": {
      const prog = renderJobsProgram(mode);

      definitions = prog.definitions;
      profile = renderJobsWorkerProfile(mode);
      workerName = renderJobsWorkerName(mode);
      break;
    }

    case "noisy": {
      const prog = noisyProgram(mode);

      return { definitions: prog.definitions, worker: noisyWorker(mode) };
    }

    case "noisy_long_drain": {
      const prog = noisyProgram(mode, NOISY_LONG_DRAIN);

      return { definitions: prog.definitions, worker: noisyWorker(mode, NOISY_LONG_DRAIN) };
    }

    case "long_inline": {
      const prog = longInlineProgram(mode);

      return { definitions: prog.definitions, worker: longInlineWorker(mode) };
    }

    case "one_seat": {
      const prog = oneSeatProgram(mode);

      return { definitions: prog.definitions, worker: oneSeatWorker(mode) };
    }

    case "topologies_isolated_only": {
      const prog = topologiesProgram();

      return { definitions: prog.definitions, worker: topologiesWorker("isolated_only") };
    }

    case "topologies_shared_only": {
      const prog = topologiesProgram();

      return { definitions: prog.sharedDefinitions, worker: topologiesWorker("shared_only") };
    }

    case "topologies_shared_only_every_mode": {
      const prog = topologiesProgram();

      return { definitions: prog.definitions, worker: topologiesWorker("shared_only") };
    }

    case "topologies_mixed": {
      const prog = topologiesProgram();

      return { definitions: prog.definitions, worker: topologiesWorker("mixed") };
    }

    case "boot_faults": {
      const prog = bootFaultsProgram(mode);

      return { definitions: prog.definitions, worker: bootFaultsWorker(mode) };
    }

    case "claims_desk": {
      const prog = claimsDeskProgram(mode);

      definitions = prog.definitions;
      profile = claimsDeskWorkerProfile(mode);
      workerName = claimsDeskWorkerName(mode);
      break;
    }

    case "claims_desk_stubborn": {
      const prog = claimsDeskProgram(mode, { cooperative: false });

      definitions = prog.definitions;
      profile = claimsDeskWorkerProfile(mode);
      workerName = claimsDeskWorkerName(mode);
      break;
    }

    case "ledger_posting": {
      const prog = ledgerPostingProgram(mode);

      return { definitions: prog.definitions, worker: ledgerPostingWorker(mode) };
    }

    case "failures": {
      const prog = failuresProgram(mode);

      definitions = prog.definitions;
      profile = failuresWorkerProfile(mode);
      workerName = failuresWorkerName(mode);
      break;
    }

    case "notifications": {
      const prog = notificationsProgram(mode);

      definitions = prog.definitions;
      profile = notificationsWorkerProfile(mode);
      workerName = notificationsWorkerName(mode);
      break;
    }

    case "mix_claims": {
      const prog = mixClaimsProgram();

      definitions = prog.definitions;
      profile = mixClaimsWorkerProfile(mode);
      workerName = mixClaimsWorkerName(mode);
      break;
    }

    case "mix_books": {
      const prog = mixBooksProgram();

      definitions = prog.definitions;
      profile = mixBooksWorkerProfile(mode);
      workerName = mixBooksWorkerName(mode);
      break;
    }

    case "mix_stops": {
      const prog = mixStopsProgram();

      definitions = prog.definitions;
      profile = mixStopsWorkerProfile(mode);
      workerName = mixStopsWorkerName(mode);
      break;
    }

    case "fulfilment": {
      const prog = fulfilmentProgram(fulfilmentUniform(mode));

      definitions = prog.definitions;
      profile = fulfilmentWorkerProfile(mode);
      workerName = `cmp01-${mode}`;
      break;
    }

    case "reviews": {
      const prog = reviewsProgram(mode);

      definitions = prog.definitions;
      profile = reviewsWorkerProfile(mode);
      workerName = reviewsWorkerName(mode);
      break;
    }

    case "fleet_caller_queued": {
      const prog = fleetProgram(mode, { supervisorSignals: false, inlineCheckpoint: false });

      definitions = prog.definitions;
      profile = fleetWorkerProfile(mode);
      workerName = fleetWorkerName(mode);
      break;
    }

    case "fleet_supervisor_queued": {
      const prog = fleetProgram(mode, { supervisorSignals: true, inlineCheckpoint: false });

      definitions = prog.definitions;
      profile = fleetWorkerProfile(mode);
      workerName = fleetWorkerName(mode);
      break;
    }

    case "fleet_caller_inline": {
      const prog = fleetProgram(mode, { supervisorSignals: false, inlineCheckpoint: true });

      definitions = prog.definitions;
      profile = fleetWorkerProfile(mode);
      workerName = fleetWorkerName(mode);
      break;
    }

    case "fleet_supervisor_inline": {
      const prog = fleetProgram(mode, { supervisorSignals: true, inlineCheckpoint: true });

      definitions = prog.definitions;
      profile = fleetWorkerProfile(mode);
      workerName = fleetWorkerName(mode);
      break;
    }

    case "rerun_tokens": {
      const ported = portedMode(mode);

      definitions = rerunTokensProgram(ported).definitions;
      profile = rerunTokensWorkerProfile(ported);
      workerName = rerunTokensWorkerName(ported);
      break;
    }

    case "refunds": {
      const prog = refundsProgram();

      definitions = prog.definitions;
      profile = refundsWorkerProfile(mode);
      workerName = refundsWorkerName(mode);
      break;
    }

    case "invoices": {
      const prog = invoicesProgram(mode);

      definitions = prog.definitions;
      profile = invoicesWorkerProfile(mode);
      workerName = invoicesWorkerName(mode);
      break;
    }

    case "joins": {
      const prog = joinsProgram(mode);

      definitions = prog.definitions;
      profile = joinsWorkerProfile(mode, false);
      workerName = joinsWorkerName(mode, false);
      break;
    }

    case "joins_one_seat": {
      const prog = joinsProgram(mode);

      definitions = prog.definitions;
      profile = joinsWorkerProfile(mode, true);
      workerName = joinsWorkerName(mode, true);
      break;
    }

    case "storefront": {
      const prog = storefrontProgram();

      definitions = prog.definitions;
      profile = storefrontWorkerProfile(mode);
      workerName = storefrontWorkerName(mode);
      appDatabases = storefrontAppDatabases();
      break;
    }

    case "rerun_desk": {
      const prog = rerunDeskProgram();

      definitions = prog.definitions;
      profile = rerunDeskWorkerProfile(mode);
      workerName = rerunDeskWorkerName(mode);
      appDatabases = rerunDeskAppDatabases();
      break;
    }

    case "one_key": {
      const prog = oneKeyProgram(mode);

      definitions = prog.definitions;
      profile = oneKeyWorkerProfile(mode);
      workerName = oneKeyWorkerName(mode);
      break;
    }

    case "whole_key": {
      const prog = wholeKeyProgram(mode);

      definitions = prog.definitions;
      profile = wholeKeyWorkerProfile(mode);
      workerName = wholeKeyWorkerName(mode);
      break;
    }

    case "begins_at_once":
      return { definitions: beginsAtOnceProgram().definitions, worker: beginsAtOnceWorker() };

    case "claim_order":
      return { definitions: claimOrderProgram().definitions, worker: claimOrderWorker() };

    case "short_linger":
      return {
        definitions: lingerAndSuspendProgram(portedMode(mode)).definitions,
        worker: lingerAndSuspendWorker(portedMode(mode), SHORT_LINGER),
      };

    case "long_linger":
      return {
        definitions: lingerAndSuspendProgram(portedMode(mode)).definitions,
        worker: lingerAndSuspendWorker(portedMode(mode), LONG_LINGER),
      };

    case "member_places":
      return { definitions: memberPlacesProgram().definitions, worker: memberPlacesWorker() };

    case "queue_places_claims_ahead":
      return { definitions: queuePlacesProgram().definitions, worker: queuePlacesWorker("claims_ahead") };

    case "queue_places_free_task_seats":
      return { definitions: queuePlacesProgram().definitions, worker: queuePlacesWorker("free_task_seats") };

    case "retry_route":
      return { definitions: retryRouteProgram().definitions, worker: retryRouteWorker() };

    case "wake_up_seats":
      return { definitions: wakeUpSeatsProgram().definitions, worker: wakeUpSeatsWorker() };

    default:
      throw new Error(`no scenario program ${JSON.stringify(name)}`);
  }

  return {
    definitions,
    worker: mixedWorker(workerName, profile),
    ...(scheduler === undefined ? {} : { scheduler }),
    ...(setup === undefined ? {} : { setup }),
    ...(telemetry === undefined ? {} : { telemetry }),
    ...(appDatabases === undefined ? {} : { appDatabases }),
  };
}

const locator = process.env["PERENNIAL_SCENARIO_APP"] ?? "";
const built = build(locator);

export const definitions = built.definitions;

const scenarioName = locator.split(":")[0];

const databaseUrl = scenarioName === "deploy_check"
  ? (process.env[DEPLOY_CHECK_URL_VARIABLE] ?? "")
  : (process.env["DATABASE_URL"] ?? "");

const created = Perennial.create(definitions, {
  database: scenarioDatabase(databaseUrl),
  ...(built.worker === undefined ? {} : { worker: built.worker }),
  ...(built.scheduler === undefined ? {} : { scheduler: built.scheduler }),
  ...(built.telemetry === undefined ? {} : { telemetry: built.telemetry }),
  ...(built.appDatabases === undefined ? {} : { appDatabases: built.appDatabases }),
});

if (created.kind !== "OK") {
  const lines = created.error.problems.map((problem) => `[${problem.severity}] ${problem.code} (${problem.subject.text}): ${problem.detail}`);

  throw new Error(`scenario worker app refused: ${lines.join("; ")}`);
}

if (built.setup !== undefined) {
  built.setup(created.value);
}

export const app = created.value;
