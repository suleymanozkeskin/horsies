// The user program of the scenario workers: `horsies worker` imports this module and serves the app of the locator in
// HORSIES_SCENARIO_APP (`<program>:<mode>`). The TypeScript client supports the seat modes `isolated` and
// `shared_async`; it has no `shared_thread` seat.

import { Horsies, type Definitions, type Scheduler, type Telemetry, type Worker } from "../../../horsies/src/index.ts";
import { OTLP_ENDPOINT_VARIABLE, program as observedFulfilmentProgram } from "./programs/observed_fulfilment.ts";
import { workerProfile as fulfilmentWorkerProfile } from "./programs/fulfilment.ts";

import { program as approvalsProgram, workerName as approvalsWorkerName, workerProfile as approvalsWorkerProfile } from "./programs/approvals.ts";
import { program as auditProgram, workerName as auditWorkerName, workerProfile as auditWorkerProfile } from "./programs/audit.ts";
import { program as backOfficeProgram, workerName as backOfficeWorkerName, workerProfile as backOfficeWorkerProfile } from "./programs/back_office.ts";
import { program as campaignProgram, workerName as campaignWorkerName, workerProfile as campaignWorkerProfile } from "./programs/campaign.ts";
import { program as captureProgram, workerName as captureWorkerName, workerProfile as captureWorkerProfile } from "./programs/capture.ts";
import { program as catalogImportProgram, workerName as catalogImportWorkerName, workerProfile as catalogImportWorkerProfile } from "./programs/catalog_import.ts";
import { program as checkoutProgram, workerName as checkoutWorkerName, workerProfile as checkoutWorkerProfile } from "./programs/checkout.ts";
import { SCHEDULER_CHECK_INTERVAL, mixedWorker, type Mode, type WorkerProfileOptions } from "./programs/common.ts";
import { program as digestProgram, workerName as digestWorkerName, workerProfile as digestWorkerProfile } from "./programs/digest.ts";
import { program as dockProgram, workerName as dockWorkerName, workerProfile as dockWorkerProfile } from "./programs/dock.ts";
import { program as meterProgram, workerName as meterWorkerName, workerProfile as meterWorkerProfile } from "./programs/meter.ts";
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
import { program as repricingProgram, workerName as repricingWorkerName, workerProfile as repricingWorkerProfile } from "./programs/repricing.ts";
import { program as schedOpsProgram, workerName as schedOpsWorkerName, workerProfile as schedOpsWorkerProfile } from "./programs/sched_ops.ts";
import { program as ticketsProgram, workerName as ticketsWorkerName, workerProfile as ticketsWorkerProfile } from "./programs/tickets.ts";

interface Built {
  readonly definitions: Definitions;
  readonly worker: Worker;
  readonly scheduler?: Scheduler;
  readonly telemetry?: Telemetry;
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
  let scheduler: Scheduler | undefined;
  let telemetry: Telemetry | undefined;

  switch (name) {
    case "observed_fulfilment": {
      const prog = observedFulfilmentProgram();
      const endpoint = process.env[OTLP_ENDPOINT_VARIABLE];

      definitions = prog.definitions;
      profile = fulfilmentWorkerProfile("shared_async");
      workerName = "cmp01-observed-shared_async";
      telemetry = endpoint === undefined ? {} : { otlpTraceEndpoint: endpoint };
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

    default:
      throw new Error(`no scenario program ${JSON.stringify(name)}`);
  }

  return {
    definitions,
    worker: mixedWorker(workerName, profile),
    ...(scheduler === undefined ? {} : { scheduler }),
    ...(telemetry === undefined ? {} : { telemetry }),
  };
}

const built = build(process.env["HORSIES_SCENARIO_APP"] ?? "");

export const definitions = built.definitions;

const created = Horsies.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: built.worker,
  ...(built.scheduler === undefined ? {} : { scheduler: built.scheduler }),
  ...(built.telemetry === undefined ? {} : { telemetry: built.telemetry }),
});

if (created.kind !== "OK") {
  throw new Error(`scenario worker app refused: ${JSON.stringify(created.error.problems)}`);
}

export const app = created.value;
