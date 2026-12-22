// The doc texts that an editor shows for the public names of two entry files: the spec declaration and the client.
// It reads them through the TypeScript compiler, never from the text of a file.
//
// A text belongs to an exported name, to a member of its type, to a member of its value (`#static`), or to one call
// signature of these. The caller gives the compiler module.

import type ts from "../../../../spec/typescript/node_modules/typescript/lib/typescript.js";

export type Compiler = typeof ts;

/** One text of a public name. `place` is the file and line of its declaration. */
export interface DocText {
  readonly text: string;
  readonly place: string;
}

/** Public name or member (`Name`, `Name.member`, `Name#static.member`, `Name(0)`) -> its text. */
export type DocTexts = ReadonlyMap<string, DocText>;

function squeeze(text: string): string {
  return text.replace(/\s+/g, " ").trim();
}

/**
 * The doc texts of every exported name of `entry`. `replaced`: file path -> the content to read in place of the file
 * on disk (for a planted error). Throws when the entry does not read.
 */
export function docTexts(
  compiler: Compiler,
  entry: string,
  options: ts.CompilerOptions,
  replaced: ReadonlyMap<string, string> = new Map(),
): DocTexts {
  const host = compiler.createCompilerHost(options, true);
  const readFile = host.readFile.bind(host);
  host.readFile = (fileName: string): string | undefined => replaced.get(fileName) ?? readFile(fileName);
  const program = compiler.createProgram([entry], options, host);
  const checker = program.getTypeChecker();
  const source = program.getSourceFile(entry);
  const module = source === undefined ? undefined : checker.getSymbolAtLocation(source);

  if (source === undefined || module === undefined) {
    throw new Error(`doc texts: ${entry} does not read as a module`);
  }

  const texts = new Map<string, DocText>();

  const placeOf = (declaration: ts.Declaration | undefined): string => {
    if (declaration === undefined) {
      return "no declaration";
    }

    const file = declaration.getSourceFile();
    const line = file.getLineAndCharacterOfPosition(declaration.getStart()).line + 1;

    return `${file.fileName}:${line}`;
  };

  // A member that a library outside the two entries gives (`Error.message`) is not a text of horsies.
  const isOwn = (symbol: ts.Symbol): boolean =>
    (symbol.declarations ?? []).some((declaration) => {
      const name = declaration.getSourceFile().fileName;

      return !name.includes("/node_modules/");
    });

  const put = (key: string, parts: readonly ts.SymbolDisplayPart[], declaration: ts.Declaration | undefined): void => {
    texts.set(key, { text: squeeze(compiler.displayPartsToString(parts as ts.SymbolDisplayPart[])), place: placeOf(declaration) });
  };

  const ownText = (declaration: ts.Declaration): string =>
    squeeze(
      compiler
        .getJSDocCommentsAndTags(declaration)
        .filter((node) => compiler.isJSDoc(node))
        .map((node) => compiler.getTextOfJSDocComment(node.comment) ?? "")
        .join(" "),
    );

  // A member that several declarations give (a property of a union) shows their texts in the order in which the
  // compiler met the declarations. That order is not part of the text, so the texts are compared sorted.
  const putSymbol = (key: string, symbol: ts.Symbol): void => {
    const declarations = symbol.declarations ?? [];
    const parts = [...new Set(declarations.map(ownText).filter((text) => text !== ""))].sort();

    if (parts.length > 1) {
      texts.set(key, { text: parts.join(" "), place: placeOf(declarations[0]) });

      return;
    }

    put(key, symbol.getDocumentationComment(checker), declarations[0]);
  };

  const putSignatures = (key: string, type: ts.Type): void => {
    type.getCallSignatures().forEach((signature, index) => {
      put(`${key}(${index})`, signature.getDocumentationComment(checker), signature.getDeclaration());
    });
  };

  const putMembers = (prefix: string, type: ts.Type): void => {
    for (const member of checker.getPropertiesOfType(type)) {
      const name = member.getName();

      // `__@...` is a unique symbol key: a brand that no user names.
      if (name.startsWith("__") || name.startsWith("_") || name === "prototype" || !isOwn(member)) {
        continue;
      }

      const declaration = member.declarations?.[0];
      putSymbol(`${prefix}.${name}`, member);

      if (declaration !== undefined) {
        putSignatures(`${prefix}.${name}`, checker.getTypeOfSymbolAtLocation(member, declaration));
      }
    }
  };

  for (const exported of checker.getExportsOfModule(module)) {
    const name = exported.getName();
    const symbol = (exported.flags & compiler.SymbolFlags.Alias) !== 0 ? checker.getAliasedSymbol(exported) : exported;
    const declaration = symbol.valueDeclaration ?? symbol.declarations?.[0];
    putSymbol(name, symbol);
    const typeSide = compiler.SymbolFlags.Interface | compiler.SymbolFlags.Class | compiler.SymbolFlags.TypeAlias;

    if ((symbol.flags & typeSide) !== 0) {
      putMembers(name, checker.getDeclaredTypeOfSymbol(symbol));
    }

    if ((symbol.flags & compiler.SymbolFlags.Value) !== 0 && declaration !== undefined) {
      const valueType = checker.getTypeOfSymbolAtLocation(symbol, declaration);
      putMembers(`${name}#static`, valueType);
      putSignatures(name, valueType);
    }
  }

  return texts;
}

/** One name whose text differs between the spec and the client. */
export interface Difference {
  readonly name: string;
  readonly what: "no text" | "another text" | "the spec has no text" | "not in the client" | "not in the spec";
  readonly spec: DocText | undefined;
  readonly client: DocText | undefined;
}

export interface Comparison {
  /** The names that both sides have and at least one side gives a text. */
  readonly compared: number;
  readonly differences: readonly Difference[];
}

/** Compares the two sides. A name that only one side has is a difference. Pure. */
export function compareDocTexts(spec: DocTexts, client: DocTexts): Comparison {
  const differences: Difference[] = [];
  let compared = 0;

  for (const name of new Set([...spec.keys(), ...client.keys()])) {
    const wanted = spec.get(name);
    const built = client.get(name);

    if (wanted === undefined || built === undefined) {
      differences.push({ name, what: wanted === undefined ? "not in the spec" : "not in the client", spec: wanted, client: built });
      continue;
    }

    if (wanted.text === "" && built.text === "") {
      continue;
    }

    compared += 1;

    if (wanted.text !== built.text) {
      const what = built.text === "" ? "no text" : wanted.text === "" ? "the spec has no text" : "another text";
      differences.push({ name, what, spec: wanted, client: built });
    }
  }

  return { compared, differences };
}
