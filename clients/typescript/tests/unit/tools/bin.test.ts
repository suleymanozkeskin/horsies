// The `bin` of the package: the manifest names it, it runs as its own process on Bun and on Node, and no module that it
// imports loads the native addon.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, relative, resolve } from "node:path";
import { describe, test } from "node:test";
import { fileURLToPath } from "node:url";

const PACKAGE_DIR = fileURLToPath(new URL("../../../perennial/", import.meta.url));
const SOURCE_DIR = join(PACKAGE_DIR, "src");
const BIN_SOURCE = join(SOURCE_DIR, "tools", "bin.ts");

/** The most modules that the import walk visits: more is a defect of the walk. */
const MAX_WALKED_MODULES = 64;

/** The relative modules that `file` imports as values: `import ... from "./x.ts"`, not `import type`. Pure but for the read. */
function valueImportsOf(file: string): readonly string[] {
  const text = readFileSync(file, "utf8");
  const imports = [...text.matchAll(/^import\s+(?!type\s)[^;]*?from\s+"(\.[^"]+)";/gmu)];

  return imports.map((match) => resolve(dirname(file), match[1] ?? ""));
}

/** Every source module that the bin loads, by its path under `src/`. */
function binModules(): readonly string[] {
  const seen = new Set<string>();
  const waiting = [BIN_SOURCE];

  while (waiting.length > 0) {
    const file = waiting.pop() ?? "";

    if (seen.has(file)) {
      continue;
    }

    assert.ok(seen.size < MAX_WALKED_MODULES, "the import walk passed its bound");
    seen.add(file);
    waiting.push(...valueImportsOf(file));
  }

  return [...seen].map((file) => relative(SOURCE_DIR, file)).toSorted();
}

describe("the bin of the package", () => {
  test("the manifest names the bin perennial at the emitted file of src/tools/bin.ts", () => {
    // SAFETY: the committed package.json is a JSON object.
    const manifest = JSON.parse(readFileSync(join(PACKAGE_DIR, "package.json"), "utf8")) as { readonly bin?: Readonly<Record<string, string>> };

    assert.deepEqual(manifest.bin, { perennial: "./dist/tools/bin.js" });
    assert.ok(readFileSync(BIN_SOURCE, "utf8").startsWith("#!/usr/bin/env node\n"));
  });

  test("no module that the bin loads at its start is a module of the native addon", () => {
    const modules = binModules();

    assert.ok(modules.includes(join("tools", "run.ts")));
    assert.deepEqual(
      modules.filter((module) => module.startsWith(`native${"/"}`) || module.startsWith(`v9${"/"}`)),
      [],
    );
  });

  for (const runtime of ["bun", "node"] as const) {
    test(`it runs on ${runtime}: the help and the version with exit code 0, and the skills install`, () => {
      const help = spawnSync(runtime, [BIN_SOURCE, "--help"], { encoding: "utf8", timeout: 30_000 });

      assert.equal(help.status, 0, help.stderr);
      assert.match(help.stdout, /perennial get-docs/u);
      assert.match(help.stdout, /check MODULE \[--live\]/u);
      assert.match(help.stdout, /app\.ts:buildApp/u);
      assert.equal(help.stderr, "");

      const version = spawnSync(runtime, [BIN_SOURCE, "--version"], { encoding: "utf8", timeout: 30_000 });
      // SAFETY: the committed package.json is a JSON object with a version.
      const manifest = JSON.parse(readFileSync(join(PACKAGE_DIR, "package.json"), "utf8")) as { readonly version: string };

      assert.equal(version.status, 0, version.stderr);
      assert.equal(version.stdout.trim(), `perennial ${manifest.version}`);

      const target = mkdtempSync(join(tmpdir(), "perennial-bin-skills-"));

      try {
        const installed = spawnSync(runtime, [BIN_SOURCE, "skills", "install", "--target", target], { encoding: "utf8", timeout: 30_000 });

        assert.equal(installed.status, 0, installed.stderr);
        assert.equal(installed.stdout.trim(), `installed 5 files to ${join(target, "perennial")}`);
        assert.deepEqual(readdirSync(join(target, "perennial")).toSorted(), ["SKILL.md", "configs.md", "monitoring.md", "tasks.md", "workflows.md"]);

        const again = spawnSync(runtime, [BIN_SOURCE, "skills", "install", "--target", target], { encoding: "utf8", timeout: 30_000 });

        assert.equal(again.stdout.trim(), `${join(target, "perennial")} is already current`);
      } finally {
        rmSync(target, { recursive: true, force: true });
      }
    });
  }
});
