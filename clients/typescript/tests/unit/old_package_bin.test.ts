// The `perennial` bin of the package: the manifest names the compiled file of `src/tools/bin.ts`, and that source starts with
// the interpreter line that an installed bin needs.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import { test } from "node:test";

const PACKAGE_DIR = path.resolve(import.meta.dirname, "../../perennial");

test("the manifest names the bin perennial at the emitted file of src/tools/bin.ts, and the source starts with the node line", () => {
  // SAFETY: the committed package.json is a JSON object.
  const manifest = JSON.parse(readFileSync(path.join(PACKAGE_DIR, "package.json"), "utf8")) as { readonly bin?: Readonly<Record<string, string>> };

  assert.deepEqual(manifest.bin, { perennial: "./dist/tools/bin.js" });
  assert.ok(readFileSync(path.join(PACKAGE_DIR, "src/tools/bin.ts"), "utf8").startsWith("#!/usr/bin/env node\n"));
});
