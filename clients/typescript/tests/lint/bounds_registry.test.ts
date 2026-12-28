// The bounds registry `crossclient/bounds.toml` against the library code of the TypeScript client.
//
// Every number literal of the library code (other than 0 and 1) is one of two things:
// - the initializer of a named constant (ALL_CAPS) that the registry lists as a use of a bound, with the exact text
//   of the initializer; or
// - a structural number (a unit factor, a bit layout, a code of a closed enum, a position) that the registry lists
//   with its scope and its reason.
// A literal that is neither fails here. A registry entry whose place no longer exists in the code fails here too.
// The generated catalog (`_catalog/`) is a mirror of the core and is not scanned.

import { describe, expect, test } from "bun:test";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import ts from "@typescript/typescript6";

const repositoryRoot = fileURLToPath(new URL("../../../../", import.meta.url));
const registryPath = join(repositoryRoot, "crossclient", "bounds.toml");
const libraryRoot = join(repositoryRoot, "clients", "typescript", "perennial", "src");
const generatedFolder = "_catalog";
const moduleScope = "<module>";
const constantName = /^_?[A-Z][A-Z0-9_]*$/u;
const plainNumbers: ReadonlySet<string> = new Set(["0", "1", "0n", "1n"]);
const scannedLanguages: ReadonlySet<string> = new Set(["python", "typescript"]);
const pureNumber = /^-?[0-9][0-9_]*(\.[0-9_]+)?$/u;

interface Use {
  readonly language: string;
  readonly file: string;
  readonly name: string;
  readonly expr: string;
  readonly unit?: string;
}

interface BoundEntry {
  readonly name: string;
  readonly value: number | string;
  readonly unit: string;
  readonly uses: readonly Use[];
}

interface StructuralRow {
  readonly language: string;
  readonly file: string;
  readonly scopes: readonly string[];
  readonly values: readonly (number | string)[];
}

interface Registry {
  readonly bound: readonly BoundEntry[];
  readonly structural: readonly StructuralRow[];
}

interface FoundLiteral {
  readonly file: string;
  readonly line: number;
  readonly value: string;
  readonly scope: string;
  readonly constantName: string | undefined;
  readonly constantText: string | undefined;
}

function loadRegistry(): Registry {
  // SAFETY: the shape of the registry is pinned by the Python registry test; this test reads the fields it names.
  return Bun.TOML.parse(readFileSync(registryPath, "utf8")) as unknown as Registry;
}

function libraryFiles(folder: string): string[] {
  const files: string[] = [];

  for (const name of readdirSync(folder)) {
    const path = join(folder, name);

    if (statSync(path).isDirectory()) {
      if (name !== generatedFolder) {
        files.push(...libraryFiles(path));
      }
    } else if (path.endsWith(".ts") && !path.endsWith(".d.ts")) {
      files.push(path);
    }
  }

  return files.sort();
}

function normalizeText(text: string): string {
  return text.replaceAll(/\s+/gu, "").replaceAll(/(?<=\d)_(?=\d)/gu, "").replaceAll("'", '"');
}

function scopeOf(node: ts.Node): string {
  const names: string[] = [];

  for (let current: ts.Node | undefined = node.parent; current !== undefined; current = current.parent) {
    if (
      (ts.isFunctionDeclaration(current) || ts.isMethodDeclaration(current) || ts.isClassDeclaration(current)) &&
      current.name !== undefined
    ) {
      names.push(current.name.getText());
    } else if (ts.isConstructorDeclaration(current)) {
      names.push("constructor");
    } else if (
      ts.isVariableDeclaration(current) &&
      current.initializer !== undefined &&
      (ts.isArrowFunction(current.initializer) || ts.isFunctionExpression(current.initializer))
    ) {
      names.push(current.name.getText());
    }
  }

  return names.length === 0 ? moduleScope : names.reverse().join(".");
}

function constantOf(node: ts.Node): { readonly name: string; readonly text: string } | undefined {
  for (let current: ts.Node | undefined = node; current !== undefined; current = current.parent) {
    if (ts.isFunctionLike(current)) {
      return undefined;
    }

    if (ts.isVariableDeclaration(current) && current.initializer !== undefined && ts.isIdentifier(current.name)) {
      return constantName.test(current.name.text) ? { name: current.name.text, text: current.initializer.getText() } : undefined;
    }
  }

  return undefined;
}

function scanLibrary(): FoundLiteral[] {
  const found: FoundLiteral[] = [];

  for (const path of libraryFiles(libraryRoot)) {
    const source = ts.createSourceFile(path, readFileSync(path, "utf8"), ts.ScriptTarget.Latest, true);
    const file = relative(repositoryRoot, path).replaceAll("\\", "/");

    const visit = (node: ts.Node): void => {
      if ((ts.isNumericLiteral(node) || ts.isBigIntLiteral(node)) && !plainNumbers.has(node.text)) {
        const constant = constantOf(node);

        found.push({
          file,
          line: source.getLineAndCharacterOfPosition(node.getStart()).line + 1,
          value: node.text.replaceAll("_", ""),
          scope: scopeOf(node),
          constantName: constant?.name,
          constantText: constant?.text,
        });
      }

      ts.forEachChild(node, visit);
    };

    visit(source);
  }

  return found;
}

function structuralKeys(registry: Registry): Set<string> {
  const keys = new Set<string>();

  for (const row of registry.structural) {
    if (row.language === "typescript") {
      for (const scope of row.scopes) {
        for (const value of row.values) {
          keys.add(`${row.file}|${scope}|${String(value)}`);
        }
      }
    }
  }

  return keys;
}

describe("the bounds registry and the library code of the TypeScript client", () => {
  test("every number literal of the library is a registered constant or a listed structural number", () => {
    const registry = loadRegistry();

    const constants = new Set(
      registry.bound.flatMap((entry) => entry.uses.filter((use) => use.language === "typescript").map((use) => `${use.file}|${use.name}`)),
    );

    const structural = structuralKeys(registry);
    const unexplained: string[] = [];

    for (const literal of scanLibrary()) {
      if (literal.constantName !== undefined) {
        if (!constants.has(`${literal.file}|${literal.constantName}`) && !structural.has(`${literal.file}|${literal.constantName}|${literal.value}`)) {
          unexplained.push(`${literal.file}:${literal.line}: constant ${literal.constantName} holds ${literal.value}; list it in a bound of crossclient/bounds.toml`);
        }
      } else if (!structural.has(`${literal.file}|${literal.scope}|${literal.value}`)) {
        unexplained.push(
          `${literal.file}:${literal.line}: the number ${literal.value} in ${literal.scope} is not a named constant; name it and list it as a bound, or list it as structural`,
        );
      }
    }

    expect(unexplained).toEqual([]);
  });

  test("every registered TypeScript use exists with the initializer that the registry states", () => {
    const registry = loadRegistry();
    const initializers = new Map<string, string>();

    for (const literal of scanLibrary()) {
      if (literal.constantName !== undefined && literal.constantText !== undefined) {
        initializers.set(`${literal.file}|${literal.constantName}`, literal.constantText);
      }
    }

    const problems: string[] = [];

    for (const entry of registry.bound) {
      for (const use of entry.uses.filter((candidate) => candidate.language === "typescript")) {
        const actual = initializers.get(`${use.file}|${use.name}`);

        if (actual === undefined) {
          problems.push(`${entry.name}: ${use.file} has no constant ${use.name} with a number in its initializer`);
        } else if (normalizeText(actual) !== normalizeText(use.expr)) {
          problems.push(`${entry.name}: ${use.name} holds \`${actual}\` in the code and \`${use.expr}\` in the registry`);
        }
      }
    }

    expect(problems).toEqual([]);
  });

  test("every structural TypeScript entry still matches a literal of the code", () => {
    const registry = loadRegistry();

    const seen = new Set(
      scanLibrary().map((literal) => `${literal.file}|${literal.constantName ?? literal.scope}|${literal.value}`),
    );

    const stale: string[] = [];

    for (const row of registry.structural.filter((candidate) => candidate.language === "typescript")) {
      const values = row.values.map((value) => String(value).replaceAll("_", ""));

      for (const scope of row.scopes) {
        if (!values.some((value) => seen.has(`${row.file}|${scope}|${value}`))) {
          stale.push(`${row.file}: scope ${scope} holds none of the numbers ${values.join(", ")}`);
        }
      }

      for (const value of values) {
        if (!row.scopes.some((scope) => seen.has(`${row.file}|${scope}|${value}`))) {
          stale.push(`${row.file}: the number ${value} is in none of the scopes ${row.scopes.join(", ")}`);
        }
      }
    }

    expect(stale).toEqual([]);
  });

  test("one quantity has one value in the TypeScript and Python clients", () => {
    const registry = loadRegistry();
    const problems: string[] = [];

    for (const entry of registry.bound) {
      for (const use of entry.uses) {
        if (!scannedLanguages.has(use.language) && !use.language.endsWith("-generated")) {
          continue;
        }

        const sameUnit = (use.unit ?? entry.unit) === entry.unit;
        const text = use.expr.trim();

        if (sameUnit && pureNumber.test(text) && Number(text.replaceAll("_", "")) !== Number(entry.value)) {
          problems.push(`${entry.name}: ${use.file} holds ${text}, the registry value is ${String(entry.value)}`);
        }
      }
    }

    expect(problems).toEqual([]);
  });
});
