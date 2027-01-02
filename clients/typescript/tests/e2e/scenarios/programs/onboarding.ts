// Scenario CMP-02: tenant onboarding three levels deep.
//
// Durable `onboard_tenant` validates the tenant (an inline step), creates the tenant row (a database step: the row is
// written in the step transaction), runs the child graph `provision`, publishes the phase `provisioned`, sleeps 2 s and
// notifies the owner. Graph `provision` allocates a DNS name (task `dns`) and runs one child durable function
// `configure_service` for each service (node `svc_<name>`, started after `dns`), then runs the smoke test over the
// service nodes. `configure_service` starts the steps `create_schema` and `seed_data` (both at the gate `svc`, retried on
// the process-loss codes), waits for both, and runs the child graph `migrate` (`migrate_up`, then `verify`).

import { Client } from "pg";

import {
  AllOf,
  Duration,
  Retry,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineGraph,
  definePublishedValue,
  defineTask,
  h,
  implement,
  ok,
  RunDeadline,
  valuesOf,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  sharedExecutionOf,
  membersOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const SERVICE_GATE = "svc";
export const MIGRATE_GATE = "migrate";

/** The gate that the bodies of create_schema and seed_data wait at. */
export const NOTIFY_SLEEP = Duration.seconds(2);

/** The sleep of the root between the provision and the notification. */
export const INLINE_TIMEOUT = Duration.seconds(30);

/** The timeout of an inline step: below the 60 s wake-up time limit (a configuration rule), far above its work. */
export const DB_STEP_TIMEOUT = Duration.seconds(45);
export const SEATS_PER_SHARED_PROCESS = 8;
export const ISOLATED_PROCESSES = 4;
export const TENANT_ROWS_SCHEMA = "CREATE TABLE IF NOT EXISTS e2e_tenant_rows (tenant text PRIMARY KEY)";
export const INSERT_TENANT_ROW = "INSERT INTO e2e_tenant_rows (tenant) VALUES ($1)";
export const PHASE_PROVISIONED = "provisioned";

export const PHASE = definePublishedValue({ name: "cmp02_phase", value: h.string() });

export function hostOf(tenantId: string): string {
  return `${tenantId}.tenants.example`;
}

export function serviceKey(value: { readonly tenantId: string; readonly name: string }): string {
  return `${value.tenantId}:${value.name}`;
}

function effectBody<I, O>(
  body: string,
  keyOf: (value: I) => string,
  resultOf: (value: I) => O,
  gate?: string,
): (attempt: Attempt, value: I) => Promise<ReturnType<typeof ok<O>>> {
  return async (attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value);

    await ledger.recordStart(body, key, facts);

    if (gate !== undefined) {
      const closed = await ledger.waitGate(gate);

      if (closed !== undefined) {
        throw new Error(`${body} ${key}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect(body, key, facts);

    return ok(resultOf(value));
  };
}

export interface Tenant {
  readonly tenantId: string;
  readonly services: readonly string[];
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly onboardTenant: DurableFunctionDefinition<
    { readonly tenantId: string; readonly services: readonly string[] },
    { readonly tenantId: string; readonly services: readonly string[] },
    never
  >;
  readonly provision: GraphDefinition<
    { readonly tenantId: string; readonly services: readonly string[] },
    { readonly tenantId: string; readonly services: readonly string[] }
  >;
  readonly configureService: DurableFunctionDefinition<
    {
      readonly tenantId: string;
      readonly name: string;
      readonly dns: { readonly tenantId: string; readonly host: string };
    },
    { readonly tenantId: string; readonly name: string; readonly host: string },
    never
  >;
  readonly migrate: GraphDefinition<
    { readonly tenantId: string; readonly name: string },
    { readonly tenantId: string; readonly name: string }
  >;
  readonly validateTenant: TaskDefinition<{ readonly tenantId: string }, { readonly tenantId: string }, never>;
  readonly allocateDns: TaskDefinition<
    { readonly tenantId: string },
    { readonly tenantId: string; readonly host: string },
    never
  >;
  readonly createSchema: TaskDefinition<
    { readonly tenantId: string; readonly name: string; readonly host: string },
    { readonly tenantId: string; readonly name: string },
    never
  >;
  readonly seedData: TaskDefinition<
    { readonly tenantId: string; readonly name: string; readonly host: string },
    { readonly tenantId: string; readonly name: string },
    never
  >;
  readonly migrateUp: TaskDefinition<
    { readonly tenantId: string; readonly name: string },
    { readonly tenantId: string; readonly name: string },
    never
  >;
  readonly verify: TaskDefinition<
    { readonly tenantId: string; readonly name: string },
    { readonly tenantId: string; readonly name: string },
    never
  >;
  readonly smokeTest: TaskDefinition<
    {
      readonly tenantId: string;
      readonly ready: readonly { readonly tenantId: string; readonly name: string; readonly host: string }[];
    },
    { readonly tenantId: string; readonly services: readonly string[] },
    never
  >;
  readonly notifyOwner: TaskDefinition<{ readonly tenantId: string }, { readonly tenantId: string }, never>;
}

let cached: Program | undefined;

export function program(mode: Mode): Program {
  if (cached !== undefined && cached.mode === mode) {
    return cached;
  }

  const execution = executionOf(mode);
  const sharedExecution = sharedExecutionOf(mode);

  const lossRetry = Retry.fixed({
    maxAttempts: 3,
    delay: RETRY_DELAY,
    on: [...LOSS_CODES],
  });

  const validateTenant = defineTask({
    name: "cmp02_validate_tenant",
    input: h.object({ tenantId: h.string() }),
    output: h.object({ tenantId: h.string() }),
    execution: sharedExecution,
    timeout: INLINE_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const allocateDns = defineTask({
    name: "cmp02_allocate_dns",
    input: h.object({ tenantId: h.string() }),
    output: h.object({ tenantId: h.string(), host: h.string() }),
    execution,
    timeout: Duration.seconds(60),
    retry: Retry.none(),
    retention: RETENTION,
  });

  const createSchema = defineTask({
    name: "cmp02_create_schema",
    input: h.object({ tenantId: h.string(), name: h.string(), host: h.string() }),
    output: h.object({ tenantId: h.string(), name: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: lossRetry,
    retention: RETENTION,
  });

  const seedData = defineTask({
    name: "cmp02_seed_data",
    input: h.object({ tenantId: h.string(), name: h.string(), host: h.string() }),
    output: h.object({ tenantId: h.string(), name: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: lossRetry,
    retention: RETENTION,
  });

  const migrateUp = defineTask({
    name: "cmp02_migrate_up",
    input: h.object({ tenantId: h.string(), name: h.string() }),
    output: h.object({ tenantId: h.string(), name: h.string() }),
    execution,
    timeout: Duration.seconds(60),
    retry: Retry.none(),
    retention: RETENTION,
  });

  const verify = defineTask({
    name: "cmp02_verify",
    input: h.object({ tenantId: h.string(), name: h.string() }),
    output: h.object({ tenantId: h.string(), name: h.string() }),
    execution,
    timeout: Duration.seconds(60),
    retry: Retry.none(),
    retention: RETENTION,
  });

  const smokeTest = defineTask({
    name: "cmp02_smoke_test",
    input: h.object({
      tenantId: h.string(),
      ready: h.array(h.object({ tenantId: h.string(), name: h.string(), host: h.string() })),
    }),
    output: h.object({ tenantId: h.string(), services: h.array(h.string()) }),
    execution,
    timeout: Duration.seconds(60),
    retry: Retry.none(),
    retention: RETENTION,
  });

  const notifyOwner = defineTask({
    name: "cmp02_notify_owner",
    input: h.object({ tenantId: h.string() }),
    output: h.object({ tenantId: h.string() }),
    execution,
    timeout: Duration.seconds(60),
    retry: Retry.none(),
    retention: RETENTION,
  });

  const createTenantRow = defineDatabaseStepTask({
    name: "cmp02_create_tenant_row",
    input: h.object({ tenantId: h.string() }),
    output: h.object({ tenantId: h.string() }),
    timeout: DB_STEP_TIMEOUT,
  });

  const migrate = defineGraph({
    name: "cmp02_migrate",
    version: 1,
    input: h.object({ tenantId: h.string(), name: h.string() }),
    output: h.object({ tenantId: h.string(), name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const configureService = defineDurableFunction({
    name: "cmp02_configure_service",
    version: 1,
    input: h.object({
      tenantId: h.string(),
      name: h.string(),
      dns: h.object({ tenantId: h.string(), host: h.string() }),
    }),
    output: h.object({ tenantId: h.string(), name: h.string(), host: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const provision = defineGraph({
    name: "cmp02_provision",
    version: 1,
    input: h.object({ tenantId: h.string(), services: h.array(h.string()) }),
    output: h.object({ tenantId: h.string(), services: h.array(h.string()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const onboardTenant = defineDurableFunction({
    name: "cmp02_onboard_tenant",
    version: 1,
    input: h.object({ tenantId: h.string(), services: h.array(h.string()) }),
    output: h.object({ tenantId: h.string(), services: h.array(h.string()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    published: [PHASE],
  });

  const validateBody = implement(validateTenant, effectBody<{ readonly tenantId: string }, { readonly tenantId: string }>(
    "validate",
    (value) => value.tenantId,
    (value) => ({ tenantId: value.tenantId }),
  ));

  const dnsBody = implement(allocateDns, effectBody<{ readonly tenantId: string }, { readonly tenantId: string; readonly host: string }>(
    "dns",
    (value) => value.tenantId,
    (value) => ({ tenantId: value.tenantId, host: hostOf(value.tenantId) }),
  ));

  const schemaBody = implement(createSchema, effectBody<
    { readonly tenantId: string; readonly name: string; readonly host: string },
    { readonly tenantId: string; readonly name: string }
  >("schema", serviceKey, (value) => ({ tenantId: value.tenantId, name: value.name }), SERVICE_GATE));

  const seedBody = implement(seedData, effectBody<
    { readonly tenantId: string; readonly name: string; readonly host: string },
    { readonly tenantId: string; readonly name: string }
  >("seed", serviceKey, (value) => ({ tenantId: value.tenantId, name: value.name }), SERVICE_GATE));

  const migrateUpBody = implement(migrateUp, effectBody<
    { readonly tenantId: string; readonly name: string },
    { readonly tenantId: string; readonly name: string }
  >("migrate_up", serviceKey, (value) => ({ tenantId: value.tenantId, name: value.name }), MIGRATE_GATE));

  const verifyBody = implement(verify, effectBody<
    { readonly tenantId: string; readonly name: string },
    { readonly tenantId: string; readonly name: string }
  >("verify", serviceKey, (value) => ({ tenantId: value.tenantId, name: value.name }), MIGRATE_GATE));

  const smokeBody = implement(smokeTest, effectBody<
    {
      readonly tenantId: string;
      readonly ready: readonly { readonly tenantId: string; readonly name: string; readonly host: string }[];
    },
    { readonly tenantId: string; readonly services: readonly string[] }
  >(
    "smoke",
    (value) => value.tenantId,
    (value) => ({ tenantId: value.tenantId, services: value.ready.map((item) => item.name) }),
  ));

  const notifyBody = implement(notifyOwner, effectBody<{ readonly tenantId: string }, { readonly tenantId: string }>(
    "notify",
    (value) => value.tenantId,
    (value) => ({ tenantId: value.tenantId }),
  ));

  const createTenantRowBody = implement(createTenantRow, async (tx, value) => {
    await tx.connection.query(INSERT_TENANT_ROW, [value.tenantId]);

    return ok({ tenantId: value.tenantId });
  });

  const migrateBody = implement(migrate, {
    checkInputs: [{ tenantId: "check", name: "db" }],
    build(g, value) {
      const up = g.task("migrate_up", migrateUp, value);
      const check = g.task("verify", verify, value, { waitsFor: AllOf([up]) });

      return g.end({ output: check, completesWhen: AllOf([check]) });
    },
  });

  const configureBody = implement(configureService, async (ctx, value) => {
    const step = { tenantId: value.tenantId, name: value.name, host: value.dns.host };
    const schema = await ctx.startStep(createSchema, step);
    const seed = await ctx.startStep(seedData, step);
    const results = await ctx.waitAll([schema, seed]);

    for (const outcome of results) {
      if (outcome.kind !== "COMPLETED") {
        return outcome;
      }
    }

    const child = await ctx.runChild(migrate, { tenantId: value.tenantId, name: value.name });

    if (child.kind === "COMPLETED") {
      return ok({ tenantId: value.tenantId, name: value.name, host: value.dns.host });
    }

    return child;
  });

  const provisionBody = implement(provision, {
    checkInputs: [{ tenantId: "check", services: ["db", "cache"] }],
    build(g, value) {
      const dns = g.task("dns", allocateDns, { tenantId: value.tenantId });

      const services = value.services.map((name) =>
        g.child(
          `svc_${name}`,
          configureService,
          { tenantId: value.tenantId, name, dns: dns.value() },
          { waitsFor: AllOf([dns]) },
        ),
      );

      const smoke = g.task(
        "smoke",
        smokeTest,
        { tenantId: value.tenantId, ready: valuesOf(services) },
        { waitsFor: AllOf(membersOf(services)) },
      );

      return g.end({ output: smoke, completesWhen: AllOf([smoke]) });
    },
  });

  const onboardBody = implement(onboardTenant, async (ctx, value) => {
    const tenant = { tenantId: value.tenantId };
    const validated = await ctx.runInlineStep(validateTenant, tenant);

    if (validated.kind !== "COMPLETED") {
      return validated;
    }

    const created = await ctx.runDatabaseStep(createTenantRow, tenant);

    if (created.kind !== "COMPLETED") {
      return created;
    }

    const provisioned = await ctx.runChild(provision, {
      tenantId: value.tenantId,
      services: value.services,
    });

    if (provisioned.kind !== "COMPLETED") {
      return provisioned;
    }

    await ctx.publish(PHASE, PHASE_PROVISIONED);
    await ctx.sleep(NOTIFY_SLEEP);

    const notified = await ctx.runStep(notifyOwner, tenant);

    if (notified.kind !== "COMPLETED") {
      return notified;
    }

    return ok({ tenantId: value.tenantId, services: value.services });
  });

  const definitions = scenarioDefinitions({
    tasks: [
      validateBody,
      createTenantRowBody,
      dnsBody,
      schemaBody,
      seedBody,
      migrateUpBody,
      verifyBody,
      smokeBody,
      notifyBody,
    ],
    workflows: [
      onboardBody,
      provisionBody,
      configureBody,
      migrateBody,
    ],
  });

  const result: Program = {
    mode,
    definitions,
    onboardTenant,
    provision,
    configureService,
    migrate,
    validateTenant,
    allocateDns,
    createSchema,
    seedData,
    migrateUp,
    verify,
    smokeTest,
    notifyOwner,
  };

  cached = result;

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return {
    isolated: ISOLATED_PROCESSES,
    sharedSeats: SEATS_PER_SHARED_PROCESS,
    databaseStepConnections: 2,
  };
}

export function workerName(mode: Mode): string {
  return `cmp02-${mode}`;
}

export async function installTenantRows(url: string): Promise<void> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    await client.query(TENANT_ROWS_SCHEMA);
  } finally {
    await client.end();
  }
}

export async function tenantRows(url: string): Promise<string[]> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const found = await client.query("SELECT tenant FROM e2e_tenant_rows");

    return found.rows.map((row) => String(row.tenant)).sort();
  } finally {
    await client.end();
  }
}


