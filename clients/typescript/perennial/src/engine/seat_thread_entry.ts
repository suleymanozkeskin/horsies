// The entry of a worker-thread seat of a SHARED_THREAD child. The parent passes in workerData the seat marker and the
// resolved load target of the app it already loaded: the user module and export name (CLI entry) or the user program
// script that awaits app.serve() (serve entries). This thread loads the same app again; its app.serve() sees the seat
// marker and serves the seat protocol.

import { pathToFileURL } from "node:url";

import { appCreatedBy, isFunction } from "./created_app.ts";
import { PerennialDefect } from "./results.ts";
import { readSeatArgv, readSeatMarker, readSeatTarget, type SeatTarget } from "./seat_marker.ts";

interface ServingApp {
  serve(): Promise<unknown>;
}

/** The app that the exported function `build` of the module creates for this thread. Defect: the child got an app from the
 * same function, and this thread did not. */
function appOfFunction(build: () => unknown, modulePath: string): ServingApp {
  const created = appCreatedBy(build);

  switch (created.kind) {
    case "CREATED":
      return created.app;
    case "REFUSED":
      throw new PerennialDefect("seatWorkerEntry", `the function of ${modulePath} refused the app: ${created.refusal.detail}`);
    case "NO_CREATE_RESULT":
      throw new PerennialDefect("seatWorkerEntry", `the function of ${modulePath} returned ${created.returned}, not the result of Perennial.create`);
    default:
      return created satisfies never;
  }
}

async function loadSeatTarget(target: SeatTarget): Promise<never> {
  switch (target.kind) {
    case "MODULE_APP": {
      // SAFETY: the module namespace is an object of exports; the named export is checked below.
      const mod = (await import(pathToFileURL(target.modulePath).href)) as Record<string, unknown>;
      const exported = mod[target.appName];
      const app = isFunction(exported) ? appOfFunction(exported, target.modulePath) : exported;

      // SAFETY: this boundary reads the export of a user module; the null check runs before the method check.
      if (app === null || app === undefined || typeof (app as Partial<ServingApp>).serve !== "function") {
        throw new PerennialDefect(
          "seatWorkerEntry",
          `the module ${target.modulePath} exports no app with serve() as ${JSON.stringify(target.appName)}`,
        );
      }

      // SAFETY: the check above established that the export is an object with a serve method.
      const result = await (app as ServingApp).serve();

      throw new PerennialDefect(
        "seatWorkerEntry",
        `the app ${JSON.stringify(target.appName)} of ${target.modulePath} returned from serve() without serving the seat: ${JSON.stringify(result)}`,
      );
    }

    case "PROGRAM_SCRIPT": {
      await import(pathToFileURL(target.scriptPath).href);

      throw new PerennialDefect("seatWorkerEntry", `the program ${target.scriptPath} ended without serving the seat`);
    }

    default:
      return target satisfies never;
  }
}

const marker = readSeatMarker();

if (marker === undefined) {
  throw new PerennialDefect("seatWorkerEntry", "a seat worker thread has no seat marker");
}

const target = readSeatTarget();

if (target === undefined) {
  throw new PerennialDefect("seatWorkerEntry", "a seat worker thread has no load target");
}

const argv = readSeatArgv();

if (argv === undefined) {
  throw new PerennialDefect("seatWorkerEntry", "a seat worker thread has no arguments of its child");
}

// The user module and the user program read their arguments from `process.argv`: give them the arguments of the child.
process.argv = [...argv];

await loadSeatTarget(target);
