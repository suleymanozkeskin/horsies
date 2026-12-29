import { describe, expect, test } from "bun:test";

import type { Block } from "./extract.ts";
import { pageFolderOf, pageLineOf, programFiles } from "./program.ts";

const PAGE = "website/src/content/docs/typescript/page.md";
const FOLDER = pageFolderOf(7, PAGE);

const BLOCKS: readonly Block[] = [
  { fenceLine: 3, mode: { kind: "chained" }, title: { kind: "untitled" }, code: ['import { Perennial } from "perennial-engine";', "const a = 1;"] },
  { fenceLine: 9, mode: { kind: "alone" }, title: { kind: "untitled" }, code: ["const b = 2;"] },
  { fenceLine: 14, mode: { kind: "skipped", skip: "partial", reason: "a fragment" }, title: { kind: "untitled" }, code: ["app.send();"] },
  { fenceLine: 19, mode: { kind: "chained" }, title: { kind: "titled", name: "tasks.ts" }, code: ["export const t = 1;"] },
  { fenceLine: 24, mode: { kind: "chained" }, title: { kind: "untitled" }, code: ['import { Perennial } from "perennial-engine";', "const d = 4;"] },
  { fenceLine: 30, mode: { kind: "chained" }, title: { kind: "titled", name: "tasks.ts" }, code: ["export const u = 2;"] },
];

describe("programFiles", () => {
  test("one folder per page: the untitled chain, each alone block, each title; a skipped block has no file", () => {
    expect(programFiles(7, PAGE, BLOCKS).map((file) => file.name)).toEqual([
      `${FOLDER}/chain.ts`,
      `${FOLDER}/alone-line-9.ts`,
      `${FOLDER}/tasks.ts`,
    ]);
  });

  test("the chain file: each block after a comment that names the page and the offset, a repeated import dropped", () => {
    const chain = programFiles(7, PAGE, BLOCKS).find((file) => file.name === `${FOLDER}/chain.ts`);

    expect(chain?.text.split("\n")).toEqual([
      `// ${PAGE}, the TypeScript block at line 3: line L of this file is line L + 2 of the page.`,
      'import { Perennial } from "perennial-engine";',
      "const a = 1;",
      `// ${PAGE}, the TypeScript block at line 24: line L of this file is line L + 20 of the page.`,
      "",
      "const d = 4;",
      "export {};",
      "",
    ]);
  });

  test("blocks with one title join one file in page order", () => {
    const titled = programFiles(7, PAGE, BLOCKS).find((file) => file.name === `${FOLDER}/tasks.ts`);

    expect(titled?.text).toContain("export const t = 1;");
    expect(titled?.text.indexOf("export const t")).toBeLessThan(titled?.text.indexOf("export const u") ?? -1);
  });

  test("an empty page and a page of skipped blocks have no file", () => {
    expect(programFiles(0, PAGE, [])).toEqual([]);
    expect(programFiles(0, PAGE, [BLOCKS[2] as Block])).toEqual([]);
  });
});

describe("pageLineOf", () => {
  test("a file line maps to the page line of its block; the comment line maps to the fence line", () => {
    const [chain] = programFiles(7, PAGE, BLOCKS);
    const segments = chain?.segments ?? [];

    expect(pageLineOf(segments, 1)).toBe(3);
    expect(pageLineOf(segments, 2)).toBe(4);
    expect(pageLineOf(segments, 3)).toBe(5);
    expect(pageLineOf(segments, 6)).toBe(26);
  });

  test("a line above the first block has no page line", () => {
    expect(pageLineOf([{ fenceLine: 3, firstFileLine: 2 }], 0)).toBe("none");
  });
});
