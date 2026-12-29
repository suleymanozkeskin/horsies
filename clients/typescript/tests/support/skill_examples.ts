// The `ts` code blocks of the agent skill files, built into one module per page so that a block cannot drift from the
// client.
//
// Skill files: `perennial/.agents/skills/perennial/*.md`. A page is checked in two steps: `tsc --noEmit` over its module
// with the strictness of `tests/tsconfig.json`, and an import of it. A block marked `run NAME` also names an
// `export async function NAME(url: string): Promise<void>` that the test calls on a fresh test database.
//
// The rules of a block
//
// A marker is a line `<!-- check: ... -->` directly above the opening fence (blank lines between are allowed).
//
// - no marker: the block is chained. The blocks of a page, in order, form one module, so a block sees the names of the
//   blocks above it. A name is defined once per page, and an import names each name once per page.
// - `check: alone`: the block is a module of its own.
// - `check: run NAME`: a chained block that defines `export async function NAME(url: string): Promise<void>`; the test
//   runs it.
// - `check: skip KIND -- reason`: the block is not built. KIND is `elided` (shortened on purpose), `partial` (uses names
//   that the page does not define) or `defect` (wrong for the current client: to be fixed). The reason is required.
//
// An unknown marker, a skip with no kind or no reason, a marker with no `ts` fence under it and a fence that is never
// closed are errors.

import { spawnSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs";
import path from "node:path";

export const SKILL_DIR: string = path.resolve(import.meta.dirname, "../../perennial/.agents/skills/perennial");
const TESTS_ROOT: string = path.resolve(import.meta.dirname, "..");
const CLIENT_ROOT: string = path.resolve(TESTS_ROOT, "..");
const TSC: string = path.join(TESTS_ROOT, "node_modules/typescript/bin/tsc");

const MARKER = /^<!--\s*check:\s*(.*?)\s*-->\s*$/;
const RUN_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;
const FENCE_LANGUAGES: ReadonlySet<string> = new Set(["ts", "typescript"]);

export type SkipKind = "elided" | "partial" | "defect";

const SKIP_KINDS: ReadonlySet<string> = new Set<SkipKind>(["elided", "partial", "defect"]);

export interface ChainedMode {
  readonly kind: "CHAINED";
}

export interface AloneMode {
  readonly kind: "ALONE";
}

export interface RunMode {
  readonly kind: "RUN";
  readonly name: string;
}

export interface SkipMode {
  readonly kind: "SKIP";
  readonly skip: SkipKind;
  readonly reason: string;
}

export type BlockMode = ChainedMode | AloneMode | RunMode | SkipMode;

export interface Block {
  readonly page: string;
  readonly line: number;
  readonly source: string;
  readonly mode: BlockMode;
}

/** The source of one module, with the page line of each of its lines. */
export interface SkillModule {
  readonly name: string;
  readonly page: string;
  readonly source: string;
  readonly pageLines: readonly number[];
  readonly runNames: readonly string[];
}

/** Reads the text of a marker; throws an `Error` with the page and the line for a bad marker. */
export function parseMarker(text: string, page: string, line: number): BlockMode {
  if (text === "alone") {
    return { kind: "ALONE" };
  }

  if (text.startsWith("run ")) {
    const name = text.slice("run ".length).trim();

    if (!RUN_NAME.test(name)) {
      throw new Error(`${page}:${line}: run marker needs a function name, got ${JSON.stringify(name)}`);
    }

    return { kind: "RUN", name };
  }

  if (text.startsWith("skip ")) {
    const rest = text.slice("skip ".length);
    const separatorAt = rest.indexOf(" -- ");
    const head = (separatorAt === -1 ? rest : rest.slice(0, separatorAt)).trim();
    const reason = separatorAt === -1 ? "" : rest.slice(separatorAt + " -- ".length).trim();

    if (!SKIP_KINDS.has(head) || reason === "") {
      throw new Error(`${page}:${line}: skip marker needs \`skip KIND -- reason\`, got ${JSON.stringify(text)}`);
    }

    // SAFETY: the set above holds exactly the three skip kinds.
    return { kind: "SKIP", skip: head as SkipKind, reason };
  }

  throw new Error(`${page}:${line}: unknown check marker ${JSON.stringify(text)}`);
}

interface PendingMarker {
  readonly line: number;
  readonly mode: BlockMode;
}

function markerWithoutFence(page: string, pending: PendingMarker): Error {
  return new Error(`${page}:${pending.line}: marker with no ts fence under it`);
}

/** The `ts` fences of one page, in order, with their modes. */
export function extractBlocks(page: string, text: string): Block[] {
  const blocks: Block[] = [];
  const lines = text.split("\n");
  let pending: PendingMarker | undefined;
  let index = 0;

  while (index < lines.length) {
    const stripped = (lines[index] ?? "").trim();
    const marker = MARKER.exec(stripped);

    if (marker !== null) {
      if (pending !== undefined) {
        throw markerWithoutFence(page, pending);
      }

      pending = { line: index + 1, mode: parseMarker(marker[1] ?? "", page, index + 1) };
      index += 1;
      continue;
    }

    if (stripped.startsWith("```")) {
      const language = stripped.slice(3).trim();
      const start = index + 1;
      const body: string[] = [];

      index += 1;

      while (index < lines.length && (lines[index] ?? "").trim() !== "```") {
        body.push(lines[index] ?? "");
        index += 1;
      }

      if (index >= lines.length) {
        throw new Error(`${page}:${start}: fence is never closed`);
      }

      if (FENCE_LANGUAGES.has(language)) {
        blocks.push({
          page,
          line: start + 1,
          source: `${body.join("\n")}\n`,
          mode: pending === undefined ? { kind: "CHAINED" } : pending.mode,
        });
      } else if (pending !== undefined) {
        throw markerWithoutFence(page, pending);
      }

      pending = undefined;
      index += 1;
      continue;
    }

    if (stripped !== "" && pending !== undefined) {
      throw markerWithoutFence(page, pending);
    }

    index += 1;
  }

  if (pending !== undefined) {
    throw markerWithoutFence(page, pending);
  }

  return blocks;
}

function lineRange(first: number, count: number): number[] {
  return Array.from({ length: count }, (_unused, offset) => first + offset);
}

/** One module for the chained blocks of the page, and one for each `alone` block. */
export function buildModules(page: string, blocks: readonly Block[]): SkillModule[] {
  const stem = page.replace(/\.md$/, "").replaceAll("-", "_");
  const modules: SkillModule[] = [];
  const chainedLines: string[] = [];
  const chainedPageLines: number[] = [];
  const runNames: string[] = [];

  for (const block of blocks) {
    const body = block.source.split("\n").slice(0, -1);

    switch (block.mode.kind) {
      case "SKIP":
        break;
      case "ALONE":
        modules.push({
          name: `skill_${stem}_line_${block.line}`,
          page,
          source: block.source,
          pageLines: lineRange(block.line, body.length),
          runNames: [],
        });
        break;
      case "RUN":
        runNames.push(block.mode.name);
        chainedLines.push(...body);
        chainedPageLines.push(...lineRange(block.line, body.length));
        break;
      case "CHAINED":
        chainedLines.push(...body);
        chainedPageLines.push(...lineRange(block.line, body.length));
        break;
      default:
        block.mode satisfies never;
    }
  }

  if (chainedLines.length > 0) {
    modules.unshift({
      name: `skill_${stem}`,
      page,
      source: `${chainedLines.join("\n")}\n`,
      pageLines: chainedPageLines,
      runNames,
    });
  }

  return modules;
}

export function skillPages(): string[] {
  return readdirSync(SKILL_DIR)
    .filter((file) => file.endsWith(".md"))
    .sort();
}

/** `PERENNIAL_SKILL_PAGE=tasks.md` limits `allModules` to one page, for work on a page. */
export function allModules(): SkillModule[] {
  const modules: SkillModule[] = [];
  const only = process.env["PERENNIAL_SKILL_PAGE"];

  for (const page of skillPages()) {
    if (only !== undefined && page !== only) {
      continue;
    }

    const text = readFileSync(path.join(SKILL_DIR, page), "utf8");

    modules.push(...buildModules(page, extractBlocks(page, text)));
  }

  return modules;
}

/** Writes the modules and a `tsconfig.json` that extends the one of the tests, so the strictness is the same. */
export function writeModules(modules: readonly SkillModule[], folder: string): void {
  for (const module of modules) {
    writeFileSync(path.join(folder, `${module.name}.ts`), module.source);
  }

  // A block may import a driver (`pg`) that the tests install: the folder finds it through this link.
  const modulesLink = path.join(folder, "node_modules");

  if (!existsSync(modulesLink)) {
    symlinkSync(path.join(TESTS_ROOT, "node_modules"), modulesLink, "dir");
  }

  const config = {
    extends: path.join(TESTS_ROOT, "tsconfig.json"),
    compilerOptions: {
      paths: { "perennial-engine": [path.join(CLIENT_ROOT, "perennial/src/index.ts")] },
      typeRoots: [path.join(CLIENT_ROOT, "node_modules/@types")],
      // An example shows names that it may not use again, and a page defines a name once.
      noUnusedLocals: false,
      noUnusedParameters: false,
    },
    include: ["*.ts"],
  };

  writeFileSync(path.join(folder, "tsconfig.json"), JSON.stringify(config, null, 2));
  // The modules are ES modules, as the packages of the workspace are.
  writeFileSync(path.join(folder, "package.json"), JSON.stringify({ type: "module" }));
}

const DIAGNOSTIC = /^(.+?)\((\d+),(\d+)\): error (TS\d+): (.*)$/;

/** Runs `tsc --noEmit` over the written modules; one line per error, with the page and the page line. */
export function typeErrors(modules: readonly SkillModule[], folder: string): string[] {
  const byFile = new Map(modules.map((module) => [path.join(folder, `${module.name}.ts`), module]));

  const done = spawnSync("node", [TSC, "--noEmit", "--pretty", "false", "-p", folder], {
    encoding: "utf8",
    cwd: folder,
  });

  const errors: string[] = [];

  for (const line of `${done.stdout}${done.stderr}`.split("\n")) {
    const found = DIAGNOSTIC.exec(line);

    if (found === null) {
      if (line.trim() !== "" && !line.startsWith(" ")) {
        errors.push(line);
      }

      continue;
    }

    const file = path.resolve(folder, found[1] ?? "");
    const module = byFile.get(file);
    const moduleLine = Number(found[2]);

    if (module === undefined) {
      errors.push(`${file}:${moduleLine}: ${found[4]} ${found[5]}`);
      continue;
    }

    errors.push(`${module.page}:${module.pageLines[moduleLine - 1] ?? moduleLine}: ${found[4]} ${found[5]}`);
  }

  return errors;
}
