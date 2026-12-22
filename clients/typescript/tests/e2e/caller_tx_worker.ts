// The worker process of the live caller-transaction tests: serves `DEFINITIONS` and relays the outbox of one app database.

import { Duration, Horsies } from "../../horsies/src/index.ts";
import { APP_DATABASE_NAME, DEFINITIONS } from "../support/caller_tx_defs.ts";


const databaseUrl = process.env["HORSIES_E2E_DB_URL"] ?? "";
const appDatabaseUrl = process.env["HORSIES_E2E_APP_DB_URL"] ?? "";

const created = Horsies.create(DEFINITIONS, {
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
    beatInterval: Duration.seconds(1),
  },
});

if (created.kind !== "OK") {
  process.stderr.write(`create failed: ${JSON.stringify(created.error.problems)}\n`);
  process.exit(2);
}

const stopped = await created.value.serve();

await created.value.close();

process.exit(stopped.kind === "OK" ? 0 : 3);
