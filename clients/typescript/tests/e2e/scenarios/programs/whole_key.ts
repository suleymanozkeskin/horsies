// Scenario LIM-05: a graph node whose whole input is the value of an upstream node, with a run limit keyed by a field of
// that input.
//
// One run limit `lim05_tenant` (`WAIT`, one open run per key, key = the field `tenant`) names the task `work`. `work`
// stands at the gate `work:<ref>` before its effect, so the harness frees one place at a time.
//
// The graph `account_flow(AccountIn)` has two nodes: `resolve` (the task `resolve`) turns an account name into the input
// of `work`, whose `tenant` is the tenant of the account (two accounts of one tenant give one tenant text); `work` takes
// the whole value of `resolve` as its input (`resolve.value()`), so its limit key exists only after `resolve` has ended:
// the core reads it from the real value of the upstream node. The account name and the tenant are different texts.

import {
  AllOf,
  Duration,
  RunDeadline,
  RunLimit,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type GraphDefinition,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const LIMIT_NAME = "lim05_tenant";
export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 8;

/** The tenant of each account of the scenario: the key text is a fact of the upstream value, never of the graph input. */
export const TENANT_OF_ACCOUNT: Readonly<Record<string, string>> = {
  "acme-east": "acme",
  "acme-west": "acme",
  "globex-hq": "globex",
};

export const TENANT = RunLimit(LIMIT_NAME, { initialMaxOpen: 1, whenFull: "WAIT" });

/** The gate that the run of `work` for `ref` waits at. */
export function workGate(ref: string): string {
  return `work:${ref}`;
}

export interface AccountIn {
  readonly account: string;
  readonly ref: string;
}

export interface WorkIn {
  readonly tenant: string;
  readonly ref: string;
}

export interface Worked {
  readonly ref: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly resolve: TaskDefinition<AccountIn, WorkIn, never>;
  readonly work: TaskDefinition<WorkIn, Worked, never>;
  readonly accountFlow: GraphDefinition<AccountIn, Worked>;
}

let cached: Program | undefined;

export function program(mode: Mode): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = executionOf(mode);

  const resolve = defineTask({
    name: "lim05_resolve",
    input: h.object({ account: h.string(), ref: h.string() }),
    output: h.object({ tenant: h.string(), ref: h.string() }),
    execution,
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const work = defineTask({
    name: "lim05_work",
    input: h.object({ tenant: h.string(), ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retention: RETENTION,
    runLimit: TENANT.perKey({ field: "tenant" }),
  });

  const accountFlow = defineGraph({
    name: "lim05_account_flow",
    version: 1,
    input: h.object({ account: h.string(), ref: h.string() }),
    output: h.object({ ref: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const resolveBody = implement(resolve, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const tenant = TENANT_OF_ACCOUNT[value.account];

    if (tenant === undefined) {
      throw new Error(`resolve ${value.ref}: the account ${value.account} has no tenant`);
    }

    await ledger.recordStart("resolve", value.ref, facts);
    await ledger.applyEffect("resolve", value.ref, facts);

    return ok({ tenant, ref: value.ref });
  });

  const workBody = implement(work, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("work", value.ref, facts);
    const closed = await ledger.waitGate(workGate(value.ref));

    if (closed !== undefined) {
      throw new Error(`work ${value.ref}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("work", value.ref, facts);

    return ok({ ref: value.ref });
  });

  const accountFlowBody = implement(accountFlow, {
    checkInputs: [{ account: "acme-east", ref: "check" }],
    build(g, value) {
      const resolved = g.task("resolve", resolve, { account: value.account, ref: value.ref });
      const keyed = g.task("work", work, resolved.value(), { waitsFor: AllOf([resolved]) });

      return g.end({ output: keyed, completesWhen: AllOf([keyed]) });
    },
  });

  cached = {
    definitions: scenarioDefinitions({ tasks: [resolveBody, workBody], workflows: [accountFlowBody] }),
    resolve,
    work,
    accountFlow,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(_mode: Mode): string {
  return "lim05-shared-async";
}
