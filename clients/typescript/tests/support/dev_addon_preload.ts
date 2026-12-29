// Test-only: loads the dev build of the addon before any test code runs, so that the first `loadAddon()` of the
// process answers it. The published loader (`perennial/src/native/load.ts`) never reads an environment variable.
//
// The dev addon file is `PERENNIAL_NATIVE_ADDON_PATH` (an absolute path) or else
// `clients/typescript/bridge/perennial.<platform>.node`. The module also adds itself to `BUN_OPTIONS`, so that every
// `bun` child process that a test starts (live workers, child hosts) loads the same dev addon.

import { existsSync } from "node:fs";
import path from "node:path";

import { devLoadFailureText, DEV_ADDON_PATH_VARIABLE, loadDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { hostSystem, nativePlatform } from "../../perennial/src/native/load.ts";

const PRELOAD_FILE = import.meta.filename;
const BRIDGE_FOLDER = path.resolve(import.meta.dirname, "../../bridge");

/** The dev addon file: the variable when it is set and not empty, else the build in `bridge/`, else `undefined`. */
function devAddonFile(): string | undefined {
  const named = process.env[DEV_ADDON_PATH_VARIABLE];

  if (named !== undefined && named.length > 0) {
    return named;
  }

  const lookup = nativePlatform(hostSystem());

  if (lookup.kind !== "supported") {
    return undefined;
  }

  const candidate = path.join(BRIDGE_FOLDER, `perennial.${lookup.platform}.node`);

  return existsSync(candidate) ? candidate : undefined;
}

/** Add `flag` to the option variable `name` once. */
function addOption(name: "BUN_OPTIONS" | "NODE_OPTIONS", flag: string): void {
  const current = process.env[name] ?? "";

  if (!current.includes(flag)) {
    process.env[name] = current.length === 0 ? flag : `${current} ${flag}`;
  }
}

/** Add this file to `BUN_OPTIONS` (bun children) and `NODE_OPTIONS` (node children) once. */
function passToChildren(): void {
  addOption("BUN_OPTIONS", `--preload=${PRELOAD_FILE}`);
  addOption("NODE_OPTIONS", `--import=${PRELOAD_FILE}`);
}

const file = devAddonFile();

if (file !== undefined) {
  const load = loadDevAddon(file);

  if (load.kind !== "loaded") {
    throw new Error(devLoadFailureText(load));
  }

  // A test that calls `requireDevAddon()` reads the variable: set it to the file that this module loaded.
  process.env[DEV_ADDON_PATH_VARIABLE] = file;
  passToChildren();
}
