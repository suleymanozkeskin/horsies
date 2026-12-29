// Code schedules (registered with the definitions) and a data schedule made at run time.

import { Duration, Schedule, SchedulePattern, type Perennial } from "perennial-engine";
import type { ScheduleCreateOutcome } from "perennial-engine/sets";

import { sweepOverdueInvoices } from "./tasks/payments";
import { nightlyReconcile } from "./workflows/nightly-reconcile";

// language rule: TypeScript has no time-zone type, so a time zone is its IANA name, which Perennial checks at the
// boundary.
const UTC = "UTC";

export const DAILY_RECONCILE = Schedule({
  name: "daily_reconcile_platform",
  target: nightlyReconcile,
  input: { tenantId: "platform", accountIds: ["acct-us", "acct-eu", "acct-apac"] },
  pattern: SchedulePattern.daily({ hour: 2, minute: 0 }),
  timezone: UTC,
  catchUp: 1,
});

export const HOURLY_DUNNING_SWEEP = Schedule({
  name: "hourly_dunning_sweep",
  target: sweepOverdueInvoices,
  input: { lookbackHours: 24 },
  pattern: SchedulePattern.interval(Duration.hours(1)),
  timezone: UTC,
  catchUp: 2,
});

/** Creates the nightly reconciliation schedule of one tenant (owned by data). The caller switches on the outcome. */
export async function enableTenantReconcile(
  app: Perennial,
  tenantId: string,
  accountIds: readonly string[],
): Promise<ScheduleCreateOutcome> {
  // The name acts as the key of the call: the same create again gives SCHEDULE_ALREADY_CREATED, and a name with
  // another definition gives SCHEDULE_NAME_TAKEN.
  return app.schedules.create({
    name: `tenant_${tenantId}_reconcile`,
    target: nightlyReconcile,
    input: { tenantId, accountIds },
    pattern: SchedulePattern.daily({ hour: 3, minute: 30 }),
    timezone: UTC,
    catchUp: 1,
    reason: `enabled nightly reconciliation for tenant ${tenantId}`,
  });
}
