// Test-only: loads the dev build of the addon before any test code runs, so that the first `loadAddon()` of the
// process answers it. The published loader (`horsies/src/native/load.ts`) never reads an environment variable.
//
// The dev addon file is `HORSIES_NATIVE_ADDON_PATH` (an absolute path) or else
// `clients/typescript/bridge/horsies.<platform>.node`. The module also adds itself to `BUN_OPTIONS`, so that every
// `bun` child process that a test starts (live workers, child hosts) loads the same dev addon.

import { existsSync } from "node:fs";
import path from "node:path";

import { devLoadFailureText, DEV_ADDON_PATH_VARIABLE, loadDevAddon } from "../../horsies/src/native/dev-addon.ts";
import { hostSystem, nativePlatform } from "../../horsies/src/native/load.ts";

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

  const candidate = path.join(BRIDGE_FOLDER, `horsies.${lookup.platform}.node`);

  return existsSync(candidate) ? candidate : undefined;
}

/** Add this file to `BUN_OPTIONS` once. */
function passToChildren(): void {
  const flag = `--preload=${PRELOAD_FILE}`;
  const current = process.env["BUN_OPTIONS"] ?? "";

  if (!current.includes(flag)) {
    process.env["BUN_OPTIONS"] = current.length === 0 ? flag : `${current} ${flag}`;
  }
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
