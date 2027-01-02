// The selection of the open step of the platform package (`#native/platform-open` of the `imports` map of
// `perennial/package.json`), the outcomes of both open steps (the workspace installs no platform package, so each open
// fails with its cause), and the load of the dev build with a built addon. Runs on Node and on Bun.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { describe, test } from "node:test";
import { fileURLToPath } from "node:url";

import { platformPackageName } from "../../perennial/src/native/addon-file.ts";
import type { NativePlatform } from "../../perennial/src/native/addon-file.ts";
import { DEV_ADDON_PATH_VARIABLE, loadDevAddon, requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { loadAddon } from "../../perennial/src/native/load.ts";
import { openPlatformPackage as openOnBun } from "../../perennial/src/native/platform-open/bun.ts";
import { openPlatformPackage as openOnNode } from "../../perennial/src/native/platform-open/node.ts";
import { ClientDefect } from "../../perennial/src/thrown-errors.ts";

const LOADER_FILE = fileURLToPath(new URL("../../perennial/src/native/load.ts", import.meta.url));

const BUN_OPEN_FILE = fileURLToPath(new URL("../../perennial/src/native/platform-open/bun.ts", import.meta.url));

const onBun = process.versions["bun"] !== undefined;

const PLATFORMS: readonly NativePlatform[] = ["darwin-arm64", "linux-arm64-gnu", "linux-arm64-musl", "linux-x64-gnu", "linux-x64-musl"];

/** The cause of an open of a package that is not installed, or the kind of another outcome. */
function causeOf(opened: ReturnType<typeof openOnNode>): string {
  return opened.kind === "notInstalled" ? opened.cause : opened.kind;
}

describe("the import #native/platform-open", () => {
  test("resolves to the Bun open step on Bun and to the Node open step on Node", () => {
    const resolved = createRequire(LOADER_FILE).resolve("#native/platform-open");
    const expected = onBun ? "/native/platform-open/bun.ts" : "/native/platform-open/node.ts";

    assert.ok(resolved.endsWith(expected), `${resolved} is not ${expected}`);
  });
});

describe("the Bun open step", () => {
  test("each platform name maps to a literal require of its platform package", () => {
    const source = readFileSync(BUN_OPEN_FILE, "utf8");

    for (const platform of PLATFORMS) {
      const literal = `case "${platform}":\n      try {\n        const exports: unknown = require("${platformPackageName(platform)}");`;

      assert.ok(source.includes(literal), `bun.ts has no literal require of ${platformPackageName(platform)} for ${platform}`);
    }
  });

  test("it requires no other specifier", () => {
    const specifiers = [...readFileSync(BUN_OPEN_FILE, "utf8").matchAll(/require\("([^"]+)"\)/gu)].map((match) => match[1]);

    assert.deepEqual(specifiers.toSorted(), PLATFORMS.map(platformPackageName).toSorted());
  });

  test("a platform package that is not installed fails with the cause that names it", { skip: onBun ? false : "Node defines no require in an ES module" }, () => {
    for (const platform of PLATFORMS) {
      assert.match(causeOf(openOnBun(platform)), new RegExp(platformPackageName(platform).replace("/", "\\/"), "u"));
    }
  });

  test("a platform name outside the closed type throws the impossible-value defect", () => {
    // SAFETY: the test passes a value outside the type on purpose.
    assert.throws(() => openOnBun("windows-x64" as NativePlatform), ClientDefect);
  });
});

describe("the Node open step", () => {
  test("a platform package that is not installed fails with the cause that names it", () => {
    for (const platform of PLATFORMS) {
      assert.match(causeOf(openOnNode(platform)), new RegExp(platformPackageName(platform).replace("/", "\\/"), "u"));
    }
  });
});

describe("the addon loader with a built addon", () => {
  const exports = requireDevAddon();

  test("the dev entry loads the file that the variable names, on the main thread", () => {
    const path = process.env[DEV_ADDON_PATH_VARIABLE];
    const load = loadDevAddon(path);

    assert.ok(load.kind === "loaded", JSON.stringify(load));
    assert.equal(load.path, path);
    assert.equal(load.exports, exports);
  });

  test("the package loader gives the kept load of the dev build", () => {
    const load = loadAddon();

    assert.ok(load.kind === "loaded", JSON.stringify(load));
    assert.deepEqual(load.source, { kind: "devBuild", path: process.env[DEV_ADDON_PATH_VARIABLE] });
    assert.equal(load.exports, exports);
  });
});
