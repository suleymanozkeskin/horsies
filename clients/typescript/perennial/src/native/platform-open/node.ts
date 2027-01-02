// The open step of the platform package on Node and on every runtime that is not Bun: the
// `default` condition of the import `#native/platform-open` (`package.json` `imports`).

import { createRequire } from "node:module";

import { openAddonFile, platformPackageFailure, platformPackageName } from "../addon-file.ts";
import type { NativePlatform, PlatformPackageOpen } from "../addon-file.ts";

/**
 * Resolve the main file of the platform package of `platform` against this module's location, and
 * open it with `process.dlopen`. A package that does not resolve is `notInstalled`, and a file that does not open is
 * `openFailed`, each with its cause.
 */
export function openPlatformPackage(platform: NativePlatform): PlatformPackageOpen {
  const packageName = platformPackageName(platform);
  let path: string;

  try {
    path = createRequire(import.meta.url).resolve(packageName);
  } catch (cause) {
    return platformPackageFailure(packageName, cause);
  }

  return openAddonFile(path);
}
