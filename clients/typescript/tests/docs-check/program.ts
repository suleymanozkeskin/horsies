// The program files of the blocks of a page, and the page line of a finding in them. Pure.
//
// A page gets one folder. A chained block with a title joins the file of that title; the other chained blocks join
// `chain.ts`; each `alone` block has the file `alone-line-<N>.ts`. Each block in a file starts with a comment that
// names the page and the offset of the block; the file ends with `export {};`, so each file is a module.

import type { Block } from "./extract.ts";
import { mergeImports } from "./imports.ts";

/** The name of the file of the untitled chained blocks. */
export const UNTITLED_CHAIN_FILE = "chain.ts";

/**
 * The file lines of one block: its comment line, then its code from `firstFileLine` on. Line `firstFileLine` of the
 * file is line `fenceLine + 1` of the page.
 */
export type Segment = { readonly fenceLine: number; readonly firstFileLine: number };

/** A program file: its path from the work folder (`<page folder>/<file>`), its page, its text and its segments. */
export type ProgramFile = {
  readonly name: string;
  readonly page: string;
  readonly text: string;
  readonly segments: readonly Segment[];
};

/** A finding of one compiler run. `line` is a page line. */
export type BlockProblem =
  | { readonly kind: "Diagnostic"; readonly page: string; readonly line: number; readonly code: string; readonly message: string }
  | { readonly kind: "OutsideBlocks"; readonly file: string; readonly line: number; readonly code: string; readonly message: string };

/** The text of a file of `blocks` (one block or more) of `page`, and its segments. */
function fileText(page: string, blocks: readonly Block[]): { readonly text: string; readonly segments: readonly Segment[] } {
  const lines: string[] = [];
  let bound: ReadonlySet<string> = new Set();

  const segments = blocks.map((block): Segment => {
    const firstFileLine = lines.length + 2;
    const merged = mergeImports(block.code, bound);

    lines.push(
      `// ${page}, the TypeScript block at line ${block.fenceLine}: ` +
        `line L of this file is line L + ${block.fenceLine + 1 - firstFileLine} of the page.`,
      ...merged.code,
    );
    bound = new Set([...bound, ...merged.bindings]);

    return { fenceLine: block.fenceLine, firstFileLine };
  });

  lines.push("export {};", "");

  return { text: lines.join("\n"), segments };
}

/** The folder name of a page: its index (for a unique name) and its path in letters, digits and dashes. */
export function pageFolderOf(pageIndex: number, page: string): string {
  const path = page.toLowerCase().replace(/\.[a-z]+$/, "").replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");

  return `${String(pageIndex).padStart(4, "0")}-${path}`;
}

/** The file of a block inside its page folder; `none` for a skipped block. */
function fileOf(block: Block): string | "none" {
  switch (block.mode.kind) {
    case "skipped":
      return "none";
    case "alone":
      return `alone-line-${block.fenceLine}.ts`;
    case "chained":
      return block.title.kind === "titled" ? block.title.name : UNTITLED_CHAIN_FILE;
  }
}

/** The program files of the blocks of `page` (the page at `pageIndex` of the run). A skipped block has none. Pure. */
export function programFiles(pageIndex: number, page: string, blocks: readonly Block[]): readonly ProgramFile[] {
  const folder = pageFolderOf(pageIndex, page);
  const grouped = new Map<string, Block[]>();

  for (const block of blocks) {
    const file = fileOf(block);

    if (file !== "none") {
      grouped.set(file, [...(grouped.get(file) ?? []), block]);
    }
  }

  return [...grouped].map(([file, fileBlocks]) => ({ name: `${folder}/${file}`, page, ...fileText(page, fileBlocks) }));
}

/**
 * The page line of `fileLine` (from 1): the line of the block whose comment line or code holds it, or a line below the
 * block above it. A block's comment line maps to its fence. `none` for a line above the first block. Pure.
 */
export function pageLineOf(segments: readonly Segment[], fileLine: number): number | "none" {
  const segment = segments.findLast((candidate) => candidate.firstFileLine - 1 <= fileLine);

  return segment === undefined ? "none" : segment.fenceLine + 1 + fileLine - segment.firstFileLine;
}

/** The text of a problem, for a message. */
export function blockProblemText(problem: BlockProblem): string {
  switch (problem.kind) {
    case "Diagnostic":
      return `${problem.page}:${problem.line}: ${problem.code}: ${problem.message}`;
    case "OutsideBlocks":
      return `${problem.file}:${problem.line}: ${problem.code}: ${problem.message} (outside the blocks)`;
  }
}
