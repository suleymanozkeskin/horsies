// The user program of the scenario workers: `horsies worker` imports this module and serves the app of the locator in
// HORSIES_SCENARIO_APP (`<program>:<mode>`). The TypeScript client supports the seat modes `isolated` and
// `shared_async`; it has no `shared_thread` seat.

import { Horsies, type Definitions, type Worker } from "../../../horsies/src/index.ts";

import { program as auditProgram, workerName as auditWorkerName, workerProfile as auditWorkerProfile } from "./programs/audit.ts";
import { mixedWorker, type Mode, type WorkerProfileOptions } from "./programs/common.ts";
import { program as onboardingProgram, workerName as onboardingWorkerName, workerProfile as onboardingWorkerProfile } from "./programs/onboarding.ts";
import { program as ordersProgram, workerName as ordersWorkerName, workerProfile as ordersWorkerProfile } from "./programs/orders.ts";

interface Built {
  readonly definitions: Definitions;
  readonly worker: Worker;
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

  switch (name) {
    case "onboarding": {
      const prog = onboardingProgram(mode);

      definitions = prog.definitions;
      profile = onboardingWorkerProfile(mode);
      workerName = onboardingWorkerName(mode);
      break;
    }
    case "audit": {
      const prog = auditProgram(mode);

      definitions = prog.definitions;
      profile = auditWorkerProfile(mode);
      workerName = auditWorkerName(mode);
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

  return { definitions, worker: mixedWorker(workerName, profile) };
}

const built = build(process.env["HORSIES_SCENARIO_APP"] ?? "");

export const definitions = built.definitions;

const created = Horsies.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: built.worker,
});

if (created.kind !== "OK") {
  throw new Error(`scenario worker app refused: ${JSON.stringify(created.error.problems)}`);
}

export const app = created.value;
