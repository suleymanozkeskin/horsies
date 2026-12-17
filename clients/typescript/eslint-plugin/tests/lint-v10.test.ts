import assert from "node:assert/strict";
import { cpSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { lintFiles } from "./lint-v10.ts";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const V10_ROOT = path.resolve(HERE, "../../../../../../roadmap/durable-execution/redesign/api/v10");
const PROGRAMS = path.join(V10_ROOT, "programs/typescript");

function tsFilesUnder(dir: string): string[] {
  const out: string[] = [];

  for (const entry of readdirSyncSafe(dir)) {
    const full = path.join(dir, entry);

    if (entry === "node_modules") {
      continue;
    }

    if (entry.endsWith(".ts")) {
      out.push(full);
    } else if (!entry.includes(".")) {
      out.push(...tsFilesUnder(full));
    }
  }

  return out;
}

import { readdirSync, readFileSync } from "node:fs";

function readdirSyncSafe(dir: string): string[] {
  return readdirSync(dir);
}

describe("horsies/no-dropped-result on the real client types", () => {
  it("reports the lines that shape test N3 marks `// expect:` and nothing else", async () => {
    const file = path.join(V10_ROOT, "tests/typescript/shape/n3-dropped-outcome.ts");
    const reports = await lintFiles([file, path.join(V10_ROOT, "tests/typescript/shape/fixture.ts")]);

    const marked = readFileSync(file, "utf8")
      .split("\n")
      .flatMap((text, index) => (text.includes("// expect:") ? [index + 1] : []));

    assert.equal(marked.length > 0, true, "the N3 file marks no line");
    assert.deepEqual(reports.map((r) => r.line), marked);
  });

  it("reports nothing on the v10 programs and held-out programs", async () => {
    const reports = await lintFiles(tsFilesUnder(PROGRAMS));

    assert.deepEqual(reports, []);
  });

  it("reports a planted `void <outcome>` and a planted `app.send(...)` statement in a program", async () => {
    const tmp = mkdtempSync(path.join(os.tmpdir(), "horsies-planted-"));

    try {
      cpSync(path.join(PROGRAMS, "quick_start"), tmp, { recursive: true });
      const planted = path.join(tmp, "planted.ts");

      writeFileSync(
        planted,
        [
          'import type { Horsies } from "horsies";',
          'import { sendWelcomeEmail } from "./tasks";',
          "export async function planted(app: Horsies): Promise<void> {",
          '  const input = { userName: "a", emailAddress: "b" };',
          "  await app.send(sendWelcomeEmail, input);",
          "  void (await app.send(sendWelcomeEmail, input));",
          "  app.send(sendWelcomeEmail, input);",
          "}",
          "",
        ].join("\n"),
      );
      const reports = await lintFiles(tsFilesUnder(tmp));

      assert.deepEqual(
        reports.map((r) => [path.basename(r.file), r.line, r.messageId]),
        [
          ["planted.ts", 5, "droppedResult"],
          ["planted.ts", 6, "voidedResult"],
          ["planted.ts", 7, "droppedPromisedResult"],
        ],
      );
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });
});
