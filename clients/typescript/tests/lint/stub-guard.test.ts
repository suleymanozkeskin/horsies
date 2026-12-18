import { describe, expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

// No stub in library code: a marker of unfinished work in a hand-written file of the client package fails this test.
//
// The files of `horsies/src/_catalog/` are left out: `horsies-typescript-codegen` writes them, and the tests of the generator
// guard its output. The tests are not in the package.
//
// Each allowed marker names the file, the marker and the count of lines, with the reason. The count must match, so a
// removed marker fails this test until its entry is removed too.

const sourceFolder = fileURLToPath(new URL("../../horsies/src/", import.meta.url));
const generatedFolderName = "_catalog";

/** One regular expression per marker. All match without regard to case. */
const MARKERS: Readonly<Record<string, RegExp>> = {
  NotImplemented: /not[ _-]*implemented/i,
  TODO: /\bTODO\b/i,
  FIXME: /\bFIXME\b/i,
  unimplemented: /unimplemented/i,
  "waits for the core": /waits? for the core/i,
};

interface AllowedMarker {
  readonly file: string;
  readonly marker: string;
  readonly lines: number;
  readonly reason: string;
}

const ALLOWED: readonly AllowedMarker[] = [
  {
    file: "v9/attempt.ts",
    marker: "waits for the core",
    lines: 1,
    reason: "OPEN, listed for the lead: the failure of a `publish` or `output.write` is kept in the attempt until the core has a progress record.",
  },
  {
    file: "v9/test_runtime.ts",
    marker: "waits for the core",
    lines: 2,
    reason: "OPEN, listed for the lead: `loseReplyUntilGiveUp` is a defect until the test runtime of the core can lose every reply of a call until `giveUpAfter`.",
  },
  {
    file: "v9/wire_convert.ts",
    marker: "waits for the core",
    lines: 1,
    reason: "OPEN, listed for the lead: the core's answer does not tell an inline step run from a database step run.",
  },
];

/** The hand-written `.ts` files under `folder`, as paths relative to `sourceFolder` with `/` as separator, sorted. */
function libraryFiles(folder: string): string[] {
  return readdirSync(folder, { withFileTypes: true })
    .flatMap((entry) => {
      const full = path.join(folder, entry.name);

      if (entry.isDirectory()) {
        return entry.name === generatedFolderName ? [] : libraryFiles(full);
      }

      return entry.name.endsWith(".ts") ? [path.relative(sourceFolder, full).split(path.sep).join("/")] : [];
    })
    .sort();
}

/** The count of lines of `text` for each marker that the lines hold. */
function markersIn(text: string): Map<string, number> {
  const found = new Map<string, number>();

  for (const line of text.split("\n")) {
    for (const [marker, pattern] of Object.entries(MARKERS)) {
      if (pattern.test(line)) {
        found.set(marker, (found.get(marker) ?? 0) + 1);
      }
    }
  }

  return found;
}

function foundInLibrary(): Map<string, number> {
  const found = new Map<string, number>();

  for (const file of libraryFiles(sourceFolder)) {
    for (const [marker, count] of markersIn(readFileSync(path.join(sourceFolder, file), "utf8"))) {
      found.set(`${file}|${marker}`, count);
    }
  }

  return found;
}

describe("stub guard", () => {
  test("the library has no marker of unfinished work beyond the allowed ones", () => {
    const allowed = new Map(ALLOWED.map((entry) => [`${entry.file}|${entry.marker}`, entry.lines]));
    const unlisted = [...foundInLibrary()].filter(([key, count]) => allowed.get(key) !== count).map(([key]) => key);

    expect(unlisted).toEqual([]);
  });

  test("every allowed marker is still in the library with the same count", () => {
    const found = foundInLibrary();
    const stale = ALLOWED.filter((entry) => found.get(`${entry.file}|${entry.marker}`) !== entry.lines).map((entry) => `${entry.file}|${entry.marker}`);

    expect(stale).toEqual([]);
  });

  test("every allowed marker has a reason", () => {
    expect(ALLOWED.every((entry) => entry.reason.length > 30)).toBe(true);
  });

  test("the scan finds a marker in one wrong line", () => {
    expect(markersIn('throw new Error("not implemented");\n')).toEqual(new Map([["NotImplemented", 1]]));
    expect(markersIn("// TODO: later\n")).toEqual(new Map([["TODO", 1]]));
    expect(markersIn("// FIXME\n")).toEqual(new Map([["FIXME", 1]]));
    expect(markersIn("return 1;\n")).toEqual(new Map());
  });

  test("the scan reads the hand-written files and leaves out the generated ones", () => {
    const files = libraryFiles(sourceFolder);

    expect(files).toContain("v9/context.ts");
    expect(files.some((file) => file.startsWith(`${generatedFolderName}/`))).toBe(false);
  });
});
