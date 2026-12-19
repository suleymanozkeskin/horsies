// The user program of the scenario workers: `horsies worker` imports this module and serves the app of the locator in
// HORSIES_SCENARIO_APP (`<program>:<mode>`). The TypeScript client supports the seat modes `isolated` and
// `shared_async`; it has no `shared_thread` seat.

import { Horsies, type Definitions, type Worker } from "../../../horsies/src/index.ts";

import { program as approvalsProgram, workerName as approvalsWorkerName, workerProfile as approvalsWorkerProfile } from "./programs/approvals.ts";
import { program as auditProgram, workerName as auditWorkerName, workerProfile as auditWorkerProfile } from "./programs/audit.ts";
import { program as campaignProgram, workerName as campaignWorkerName, workerProfile as campaignWorkerProfile } from "./programs/campaign.ts";
import { program as catalogImportProgram, workerName as catalogImportWorkerName, workerProfile as catalogImportWorkerProfile } from "./programs/catalog_import.ts";
import { mixedWorker, type Mode, type WorkerProfileOptions } from "./programs/common.ts";
import { program as digestProgram, workerName as digestWorkerName, workerProfile as digestWorkerProfile } from "./programs/digest.ts";
import { program as meterProgram, workerName as meterWorkerName, workerProfile as meterWorkerProfile } from "./programs/meter.ts";
import { program as importsProgram, workerName as importsWorkerName, workerProfile as importsWorkerProfile } from "./programs/imports.ts";
import { program as meteringProgram, workerName as meteringWorkerName, workerProfile as meteringWorkerProfile } from "./programs/metering.ts";
import { program as onboardingProgram, workerName as onboardingWorkerName, workerProfile as onboardingWorkerProfile } from "./programs/onboarding.ts";
import { program as ordersProgram, workerName as ordersWorkerName, workerProfile as ordersWorkerProfile } from "./programs/orders.ts";
import { program as priceWatchProgram, workerName as priceWatchWorkerName, workerProfile as priceWatchWorkerProfile } from "./programs/price_watch.ts";
import { program as quotesProgram, workerName as quotesWorkerName, workerProfile as quotesWorkerProfile } from "./programs/quotes.ts";
import { program as releaseTrainProgram, workerName as releaseTrainWorkerName, workerProfile as releaseTrainWorkerProfile } from "./programs/release_train.ts";
import { program as repricingProgram, workerName as repricingWorkerName, workerProfile as repricingWorkerProfile } from "./programs/repricing.ts";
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
  readonly setup?: (app: Horsies) => void;
}

function integerEnvironment(name: string): number {
  const raw = process.env[name];

  if (raw === undefined || !/^\d+$/u.test(raw)) {
    throw new Error(`${name} must be an integer, got ${JSON.stringify(raw)}`);
  }

  return Number.parseInt(raw, 10);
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

  if (name === undefined || name.length === 0 || (modeLabel !== "isolated" && modeLabel !== "shared_async")) {
    throw new Error(`HORSIES_SCENARIO_APP must be <program>:isolated or <program>:shared_async, got ${JSON.stringify(locator)}`);
  }

  return { name, mode: modeLabel };
}

function build(locator: string): Built {
  const { name, mode } = parseLocator(locator);
  let definitions: Definitions;
  let profile: WorkerProfileOptions;
  let workerName: string;
  let setup: ((app: Horsies) => void) | undefined;

  switch (name) {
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
    default:
      throw new Error(`no scenario program ${JSON.stringify(name)}`);
  }

  return {
    definitions,
    worker: mixedWorker(workerName, profile),
    ...(setup === undefined ? {} : { setup }),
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
});

if (created.kind !== "OK") {
  throw new Error(`scenario worker app refused: ${JSON.stringify(created.error.problems)}`);
}

if (built.setup !== undefined) {
  built.setup(created.value);
}

export const app = created.value;
