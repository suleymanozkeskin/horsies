// The code blocks of the agent skill files type-check with the strictness of the tests and run on the test runtime.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, describe, test } from "node:test";
import { pathToFileURL } from "node:url";

import { withTempDatabase } from "../support/pg.ts";
import {
  allModules,
  buildModules,
  extractBlocks,
  parseMarker,
  skillPages,
  typeErrors,
  writeModules,
  type SkillModule,
} from "../support/skill_examples.ts";

const MODULES: readonly SkillModule[] = allModules();
const FOLDERS: string[] = [];

/** A module runs its blocks on a fresh database each; the runtime of a block is bounded by this. */
const MODULE_TIMEOUT_MS = 120_000;

function freshFolder(): string {
  const folder = mkdtempSync(path.join(os.tmpdir(), "perennial-skill-examples-"));

  FOLDERS.push(folder);

  return folder;
}

type RunFunction = (url: string) => Promise<void>;

async function loadRunFunction(file: string, name: string): Promise<RunFunction> {
  const loaded: Record<string, unknown> = await import(pathToFileURL(file).href);
  const found = loaded[name];

  assert.equal(typeof found, "function", `${file} does not export the function ${name}`);

  // SAFETY: the marker `run NAME` promises `export async function NAME(url: string): Promise<void>`.
  return found as RunFunction;
}

describe("the code blocks of the skill files", () => {
  after(() => {
    for (const folder of FOLDERS) {
      rmSync(folder, { recursive: true, force: true });
    }
  });

  test("there are the five skill pages with ts blocks", () => {
    assert.deepEqual(skillPages(), ["SKILL.md", "configs.md", "monitoring.md", "tasks.md", "workflows.md"]);
    assert.ok(MODULES.length > 0, "no ts block in the skill files");
  });

  test("every skill block type-checks with the strictness of the tests", { timeout: MODULE_TIMEOUT_MS }, () => {
    const folder = freshFolder();

    writeModules(MODULES, folder);
    assert.deepEqual(typeErrors(MODULES, folder), []);
  });

  for (const module of MODULES) {
    test(`the module ${module.name} imports and its run blocks pass`, { timeout: MODULE_TIMEOUT_MS }, async () => {
      const folder = freshFolder();

      writeModules([module], folder);

      const file = path.join(folder, `${module.name}.ts`);
      const runs = await Promise.all(module.runNames.map(async (name) => await loadRunFunction(file, name)));

      if (runs.length === 0) {
        await import(pathToFileURL(file).href);

        return;
      }

      const previous = process.env["DATABASE_URL"];

      try {
        for (const run of runs) {
          await withTempDatabase(module.name, async (url) => {
            process.env["DATABASE_URL"] = url;
            await run(url);
          });
        }
      } finally {
        if (previous === undefined) {
          delete process.env["DATABASE_URL"];
        } else {
          process.env["DATABASE_URL"] = previous;
        }
      }
    });
  }

  test("markers are read as written", () => {
    assert.deepEqual(parseMarker("alone", "p.md", 1), { kind: "ALONE" });
    assert.deepEqual(parseMarker("run runIt", "p.md", 1), { kind: "RUN", name: "runIt" });
    assert.deepEqual(parseMarker("skip partial -- fragment of a function above", "p.md", 1), {
      kind: "SKIP",
      skip: "partial",
      reason: "fragment of a function above",
    });
  });

  const badMarkers: readonly (readonly [string, RegExp])[] = [
    ["skip", /^p\.md:1: unknown check marker "skip"$/u],
    ["skip partial", /^p\.md:1: skip marker needs `skip KIND -- reason`, got "skip partial"$/u],
    ["skip other -- reason", /^p\.md:1: skip marker needs `skip KIND -- reason`, got "skip other -- reason"$/u],
    ["run Bad Name", /^p\.md:1: run marker needs a function name, got "Bad Name"$/u],
    ["nothing", /^p\.md:1: unknown check marker "nothing"$/u],
  ];

  for (const [marker, expected] of badMarkers) {
    test(`a bad marker is refused: ${marker}`, () => {
      assert.throws(
        () => parseMarker(marker, "p.md", 1),
        (error: unknown) => error instanceof Error && error.name === "Error" && expected.test(error.message),
      );
    });
  }

  test("a marker without a fence and an open fence are refused", () => {
    assert.throws(() => extractBlocks("p.md", "<!-- check: alone -->\n\ntext\n"), /no ts fence/);
    assert.throws(() => extractBlocks("p.md", "```ts\nconst x = 1;\n"), /never closed/);
    assert.throws(() => extractBlocks("p.md", "<!-- check: alone -->\n```bash\nls\n```\n"), /no ts fence/);
  });

  test("blocks chain into one module, and alone and skip blocks stay out of it", () => {
    const page = [
      "```ts",
      "const A = 1;",
      "```",
      "",
      "<!-- check: alone -->",
      "```typescript",
      "const B = 2;",
      "```",
      "",
      "<!-- check: skip elided -- shortened -->",
      "```ts",
      "const C = 3;",
      "```",
      "",
      "```bash",
      "ls",
      "```",
      "",
      "<!-- check: run runIt -->",
      "```ts",
      "const D = A;",
      "```",
      "",
    ].join("\n");

    const blocks = extractBlocks("p.md", page);
    const modules = buildModules("p.md", blocks);

    assert.deepEqual(
      modules.map((module) => module.source),
      ["const A = 1;\nconst D = A;\n", "const B = 2;\n"],
    );
    assert.deepEqual(modules[0]?.runNames, ["runIt"]);
    assert.equal(blocks[0]?.mode.kind, "CHAINED");
    assert.deepEqual(modules[0]?.pageLines, [2, 21]);
  });
});
