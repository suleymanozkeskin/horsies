// The name that the source declares a definition with: `sendEmail` of `const sendEmail = defineTask(..)`, `charge` of
// `{ charge: defineTask(..) }`. A step or child call of a body writes this name. The name of the definition itself can be
// another one (`send_email_v2`), or the name of another definition.
//
// The module is pure: the caller gives the function that reads a file. Each file is read one time. A definition whose
// source cannot be read, or that its source gives no name of its own, is `NOT_KNOWN`, and never an error.

import type { SourceSite } from "../engine/caller_site.ts";

/** Gives the text of a source file, or `undefined` when it cannot be read. */
export type ReadSource = (file: string) => string | undefined;

/** What the source says about the name of a definition. */
export type Declaration =
  /** The variable, or the member of an object or of a class, that holds the definition. */
  | { readonly kind: "NAMED"; readonly name: string }
  /** No source, no position, or a place with no name of its own: a member of a list, an argument, a returned value. */
  | { readonly kind: "NOT_KNOWN" };

export const NOT_KNOWN: Declaration = Object.freeze({ kind: "NOT_KNOWN" });

/**
 * How many characters before the call the declaration is looked for in. Engine tuning: a name that stands further away
 * (a very long type between the name and the `=`) is `NOT_KNOWN`, and the scan compares the name of the definition, as
 * for a source that it cannot read. The bound keeps the search off the text of a bundle that is one line.
 */
const DECLARATION_CHARACTERS = 1_024;

const IDENTIFIER = "[$_\\p{ID_Start}][$\\p{ID_Continue}]*";

/** What can stand between the `=` or the `:` and the position of the call: a mark of a bundler, a namespace, the name of
 * the function. A runtime gives the position of that name, or of the parenthesis after it. */
const CALLEE_TO_POSITION = `\\s*(?:/\\*(?:[^*]|\\*(?!/))*\\*/\\s*)*(?:${IDENTIFIER}\\s*\\.\\s*)*(?:${IDENTIFIER}\\s*)?$`;

/** The name before the `=` stands after a `:`, so it ends a type (`left: Single =`) and names no variable. */
const NOT_IN_A_TYPE = "(?<!:\\s*[^=;{}(),\\n]*)";

/** The forms of a declaration, each with its name in a group. */
const DECLARATION_FORMS: readonly RegExp[] = [
  new RegExp(`(?:^|[^$\\p{ID_Continue}])${NOT_IN_A_TYPE}(${IDENTIFIER})\\s*=${CALLEE_TO_POSITION}`, "u"),
  new RegExp(
    `\\b(?:const|let|var|static|readonly)\\s+(${IDENTIFIER})\\s*:(?:(?!\\b(?:const|let|var|static)\\b)[^=]|=>)*=${CALLEE_TO_POSITION}`,
    "u",
  ),
  new RegExp(`(?:^|[{,]|\\*/)\\s*(?:(${IDENTIFIER})|"([^"\\\\]*)"|'([^'\\\\]*)')\\s*:${CALLEE_TO_POSITION}`, "u"),
];

const CALL_AT_POSITION = new RegExp(`^(?:${IDENTIFIER}\\s*(?:\\.\\s*${IDENTIFIER}\\s*)*)?[(<]`, "u");
const LINE_COMMENT = /(^|[{,;])[ \t]*\/\/[^\n]*$/gmu;

/** The declaration of the definition that the call at `offset` of `text` makes. Pure. */
export function declarationAt(text: string, offset: number): Declaration {
  if (!CALL_AT_POSITION.test(text.slice(offset, offset + DECLARATION_CHARACTERS))) {
    return NOT_KNOWN;
  }

  const start = Math.max(0, offset - DECLARATION_CHARACTERS);
  const before = text.slice(start, offset).replace(LINE_COMMENT, "$1");

  for (const form of DECLARATION_FORMS) {
    const match = form.exec(before);
    const name = match?.slice(1).find((group) => group !== undefined);

    if (match !== null && name !== undefined) {
      // A match from the first character of a cut text can hold the end of a longer name.
      return start > 0 && match.index === 0 ? NOT_KNOWN : { kind: "NAMED", name };
    }
  }

  return NOT_KNOWN;
}

/** The index in the text of the first character of each line. */
function lineStartsOf(text: string): readonly number[] {
  const starts = [0];

  for (let end = text.indexOf("\n"); end >= 0; end = text.indexOf("\n", end + 1)) {
    starts.push(end + 1);
  }

  return starts;
}

interface SourceFile {
  readonly text: string;
  readonly lineStarts: readonly number[];
}

/** Gives the declaration that stands at a site. Reads each file one time, with `readSource`. */
export function declarationReader(readSource: ReadSource): (site: SourceSite | undefined) => Declaration {
  const files = new Map<string, SourceFile | undefined>();

  const fileOf = (path: string): SourceFile | undefined => {
    if (!files.has(path)) {
      const text = readSource(path);
      files.set(path, text === undefined ? undefined : { text, lineStarts: lineStartsOf(text) });
    }

    return files.get(path);
  };

  return (site) => {
    const file = site === undefined ? undefined : fileOf(site.file);
    const lineStart = site === undefined ? undefined : file?.lineStarts[site.line - 1];

    return site === undefined || file === undefined || lineStart === undefined
      ? NOT_KNOWN
      : declarationAt(file.text, lineStart + site.column - 1);
  };
}
