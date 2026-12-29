// The worker process of the live caller-transaction tests: serves `DEFINITIONS` and relays the outbox of one app database.

import { appendFileSync } from "node:fs";

import { Duration, Perennial } from "../../perennial/src/index.ts";
import { APP_DATABASE_NAME, DEFINITIONS } from "../support/caller_tx_defs.ts";


const databaseUrl = process.env["PERENNIAL_E2E_DB_URL"] ?? "";
const appDatabaseUrl = process.env["PERENNIAL_E2E_APP_DB_URL"] ?? "";

const created = Perennial.create(DEFINITIONS, {
  database: { url: databaseUrl },
  appDatabases:
    appDatabaseUrl === ""
      ? []
      : [
          {
            name: APP_DATABASE_NAME,
            url: appDatabaseUrl,
            relayWake: { kind: "POLL", every: Duration.milliseconds(100) },
          },
        ],
  worker: {
    name: "e2e-caller-tx",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
    workflows: { wakeUpCrashLimit: 3 },
  },
});

if (created.kind !== "OK") {
  process.stderr.write(`create failed: ${JSON.stringify(created.error.problems)}\n`);
  process.exit(2);
}

const refusedCallsPath = process.env["PERENNIAL_E2E_REFUSED_CALLS"] ?? "";

created.value.ops.onNotice((event) => {
  if (event.kind === "HELD_CALL_REFUSED_EVENT" && refusedCallsPath !== "") {
    const run = event.run.kind === "TASK_RUN" || event.run.kind === "WORKFLOW_RUN" ? event.run.id.toText() : event.run.kind;

    appendFileSync(
      refusedCallsPath,
      `${JSON.stringify({ callId: event.callId, run, verb: event.verb, definition: event.definition, item: event.item ?? "WHOLE_CALL", code: event.code })}\n`,
    );
  }
});

const stopped = await created.value.serve();

await created.value.close();

process.exit(stopped.kind === "OK" ? 0 : 3);
