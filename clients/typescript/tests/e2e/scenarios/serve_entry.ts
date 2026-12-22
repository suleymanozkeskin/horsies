// The user program of the scenario workers: `horsies worker` imports this module and serves the app of the locator in
// HORSIES_SCENARIO_APP (`<program>:<mode>`). The TypeScript scenario port supports the seat modes `isolated`,
// `shared_async` and `shared_thread`; a workflow with SHARED_THREAD wake-ups is refused by the client check.

import { Horsies, type AppDatabase, type Definitions, type Scheduler, type Telemetry, type Worker } from "../../../horsies/src/index.ts";

import { program as batchImportProgram, workerName as batchImportWorkerName, workerProfile as batchImportWorkerProfile } from "./programs/batch_import.ts";
import { program as intakeProgram, workerName as intakeWorkerName, workerProfile as intakeWorkerProfile } from "./programs/intake.ts";
import { OTLP_ENDPOINT_VARIABLE, program as observedFulfilmentProgram } from "./programs/observed_fulfilment.ts";
import { program as workerBatchProgram, workerName as workerBatchWorkerName, workerProfile as workerBatchWorkerProfile } from "./programs/worker_batch.ts";
import { program as workerLifecycleProgram, workerName as workerLifecycleWorkerName, workerProfile as workerLifecycleWorkerProfile } from "./programs/worker_lifecycle.ts";
import { program as workerOptionsProbeProgram, workerName as workerOptionsProbeWorkerName, workerProfile as workerOptionsProbeWorkerProfile } from "./programs/worker_options_probe.ts";
import { program as fleetProgram, workerName as fleetWorkerName, workerProfile as fleetWorkerProfile } from "./programs/fleet.ts";
import { program as invoicesProgram, workerName as invoicesWorkerName, workerProfile as invoicesWorkerProfile } from "./programs/invoices.ts";
import { program as publishNodeProgram, workerName as publishNodeWorkerName, workerProfile as publishNodeWorkerProfile } from "./programs/publish_node.ts";
import { program as queueClaimsProgram, workerName as queueClaimsWorkerName, workerProfile as queueClaimsWorkerProfile } from "./programs/queue_claims.ts";
import { program as fleetChurnProgram, workerName as fleetChurnWorkerName, workerProfile as fleetChurnWorkerProfile } from "./programs/fleet_churn.ts";
import { program as parkedStepProgram, workerName as parkedStepWorkerName, workerProfile as parkedStepWorkerProfile } from "./programs/parked_step.ts";
import { mixedSurfaceWorker, program as surfaceOpsProgram } from "./programs/surface_ops.ts";
import { program as joinsProgram, workerName as joinsWorkerName, workerProfile as joinsWorkerProfile } from "./programs/joins.ts";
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
import { program as noisyProgram, worker as noisyWorker } from "./programs/noisy.ts";
import { program as oneSeatProgram, worker as oneSeatWorker } from "./programs/one_seat.ts";
import { program as renderJobsProgram, workerName as renderJobsWorkerName, workerProfile as renderJobsWorkerProfile } from "./programs/render_jobs.ts";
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
import { SCHEDULER_CHECK_INTERVAL, mixedWorker, type Mode, type WorkerProfileOptions } from "./programs/common.ts";
import { program as digestProgram, workerName as digestWorkerName, workerProfile as digestWorkerProfile } from "./programs/digest.ts";
import { program as dockProgram, workerName as dockWorkerName, workerProfile as dockWorkerProfile } from "./programs/dock.ts";
import { program as meterProgram, RAISED_GREEDY_SEGMENT_STEPS, workerName as meterWorkerName, workerProfile as meterWorkerProfile } from "./programs/meter.ts";
import { program as bodyGuardsProgram, workerName as bodyGuardsWorkerName, workerProfile as bodyGuardsWorkerProfile } from "./programs/body_guards.ts";
import { program as endingPoisonProgram, worker as endingPoisonWorker } from "./programs/ending_poison.ts";
import { program as deployRefusalsProgram, worker as deployRefusalsWorker } from "./programs/deploy_refusals.ts";
import { program as retentionProgram, worker as retentionWorker } from "./programs/retention.ts";
import { program as webUiProgram, worker as webUiWorker } from "./programs/web_ui.ts";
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
  enableInfoLogs,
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
import { program as quotesProgram, workerName as quotesWorkerName, workerProfile as quotesWorkerProfile } from "./programs/quotes.ts";
import { program as recordsProgram, workerName as recordsWorkerName, workerProfile as recordsWorkerProfile } from "./programs/records.ts";
import { program as releaseTrainProgram, workerName as releaseTrainWorkerName, workerProfile as releaseTrainWorkerProfile } from "./programs/release_train.ts";
import { program as loadPointProgram, workerName as loadPointWorkerName, workerProfile as loadPointWorkerProfile } from "./programs/load_point.ts";
import { program as repricingProgram, workerName as repricingWorkerName, workerProfile as repricingWorkerProfile } from "./programs/repricing.ts";
import { program as schedOpsProgram, workerName as schedOpsWorkerName, workerProfile as schedOpsWorkerProfile } from "./programs/sched_ops.ts";
import { program as oneKeyProgram, workerName as oneKeyWorkerName, workerProfile as oneKeyWorkerProfile } from "./programs/one_key.ts";
import { program as wholeKeyProgram, workerName as wholeKeyWorkerName, workerProfile as wholeKeyWorkerProfile } from "./programs/whole_key.ts";
import { PROFILE as signalWindowProfile, WORKER_NAME as signalWindowWorkerName, program as signalWindowProgram } from "./programs/signal_window.ts";
import { program as ticketsProgram, workerName as ticketsWorkerName, workerProfile as ticketsWorkerProfile } from "./programs/tickets.ts";
import { BUILD_VARIABLE as CLAIM_FLOW_BUILD_VARIABLE, program as claimFlowProgram, workerName as claimFlowWorkerName, workerProfile as claimFlowWorkerProfile } from "./programs/claim_flow.ts";
import { installNoticeHandlers } from "./programs/console.ts";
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
import { program as rollingRestartProgram, workerName as rollingRestartWorkerName, workerProfile as rollingRestartWorkerProfile } from "./programs/rolling_restart.ts";

interface Built {
  readonly definitions: Definitions;
  readonly worker?: Worker;
  readonly scheduler?: Scheduler;
  readonly setup?: (app: Horsies) => void;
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
      `HORSIES_SCENARIO_APP must be <program>:isolated, <program>:shared_async or <program>:shared_thread, got ${JSON.stringify(locator)}`,
    );
  }

  return { name, mode: modeLabel };
}

function build(locator: string): Built {
  const { name, mode } = parseLocator(locator);
  let definitions: Definitions;
  let profile: WorkerProfileOptions;
  let workerName: string;
  let scheduler: Scheduler | undefined;
  let setup: ((app: Horsies) => void) | undefined;
  let telemetry: Telemetry | undefined;
  let appDatabases: readonly AppDatabase[] | undefined;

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

    case "web_ui": {
      const prog = webUiProgram();

      return { definitions: prog.definitions, worker: webUiWorker() };
    }

    case "observed_metrics": {
      const port = optionalIntegerEnvironment(METRICS_PORT_VARIABLE);

      telemetry = port === undefined ? {} : { metricsPort: port };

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

    case "observed_logs": {
      enableInfoLogs();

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

    case "price_watch": {
      const prog = priceWatchProgram(mode);

      definitions = prog.definitions;
      profile = priceWatchWorkerProfile(mode);
      workerName = priceWatchWorkerName(mode);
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

    case "queue_claim_one_seat": {
      const prog = queueClaimsProgram();

      definitions = prog.definitions;
      profile = queueClaimsWorkerProfile(mode, false);
      workerName = queueClaimsWorkerName(false);
      break;
    }

    case "queue_claim_prefetch": {
      const prog = queueClaimsProgram();

      definitions = prog.definitions;
      profile = queueClaimsWorkerProfile(mode, true);
      workerName = queueClaimsWorkerName(true);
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

const locator = process.env["HORSIES_SCENARIO_APP"] ?? "";
const built = build(locator);

export const definitions = built.definitions;

const scenarioName = locator.split(":")[0];

const databaseUrl = scenarioName === "deploy_check"
  ? (process.env[DEPLOY_CHECK_URL_VARIABLE] ?? "")
  : (process.env["DATABASE_URL"] ?? "");

const created = Horsies.create(definitions, {
  database: { url: databaseUrl },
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
