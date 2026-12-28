// The worker process: replay-test the open workflow runs against this build, then serve.

import type { Perennial } from "perennial-engine";

import { createWorkerApp } from "./app";

const REPLAY_MAX_RUNS = 1_000_000;
const EXIT_STOPPED = 0;
const EXIT_FAILED = 1;
// The deploy tool starts the worker again later when it exits with this code (EX_TEMPFAIL).
const EXIT_TRY_AGAIN_LATER = 75;

async function main(): Promise<number> {
  // language rule: a missing setting reads as undefined in TypeScript, not as an error, so main checks it.
  const databaseUrl = process.env["DATABASE_URL"];
  if (databaseUrl === undefined) {
    console.error("DATABASE_URL is not set");
    return EXIT_FAILED;
  }
  const created = createWorkerApp(databaseUrl);
  if (created.kind !== "OK") {
    console.error(`invalid Perennial config of the worker app: ${JSON.stringify(created.error.problems)}`);
    return EXIT_FAILED;
  }

  // the app closes at the end of the block with `await using` (Symbol.asyncDispose), as the app
  // of the Python client does with `async with`.
  await using app = created.value;
  // REPLAY_CLEAN: every open run replays on this build with no problem.
  const tested = await app.ops.replayTest({ maxRuns: REPLAY_MAX_RUNS });
  switch (tested.kind) {
    case "REPLAY_CLEAN":
      // `return await`: the app must stay open until serve ends.
      return await serve(app);
    case "REPLAY_FOUND_PROBLEMS":
      console.error(`this build would quarantine open runs: ${JSON.stringify(tested.groups)}`);
      return EXIT_FAILED;
    case "REPLAY_INCOMPLETE":
      // A run that was not tested can be one that this build would quarantine, so the worker does not serve.
      console.error(
        `replay test incomplete: ${tested.report.couldNotTest.length} groups could not be tested, ` +
          `${tested.report.notTested} runs were above maxRuns`,
      );
      return EXIT_FAILED;
    case "NOT_TESTED":
      console.error(`replay test not run: ${tested.reason.code}: ${tested.reason.detail}`);
      return EXIT_FAILED;
    default:
      // language rule: TypeScript checks a switch for every case only through a never check: this line fails
      // the type check when a case is missing.
      return tested satisfies never;
  }
}

/** Serves until the worker stops, and gives the deploy tool an exit code for the end. */
async function serve(app: Perennial): Promise<number> {
  const served = await app.serve();
  if (served.kind === "OK") {
    console.log(`worker stopped: ${served.value.cause}`);
    return EXIT_STOPPED;
  }
  const reason = served.error;
  if (reason.kind === "DEPLOY_ERROR" && reason.code === "SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS") {
    // Older workers still run (the detail names them). The deploy tool tries again after they stop.
    console.error(`schema migration waits for older workers: ${reason.detail}`);
    return EXIT_TRY_AGAIN_LATER;
  }
  console.error(`worker not served: ${reason.code}: ${reason.detail}`);
  return EXIT_FAILED;
}

// language rule: an ES module is its own entry point, so top-level await runs main and sets the exit code.
process.exitCode = await main();
