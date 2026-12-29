// A task or a workflow that a durable body sends or starts, and that the definitions do not list. The run of such a body is
// quarantined at the call (`SENT_RUN_NOT_IN_DEFINITIONS`), so `check` refuses it when the source file proves it.
//
// The proof stands in one file, the file that implements the body:
//
// - the body is implemented at module level, so no parameter of an enclosing function stands behind the name of the call;
// - the file declares that name at module level, one time, as the direct result of `defineTask({ name: "..." })` or of
//   another maker of a definition;
// - no listed definition of that kind has the name that the maker gets.
//
// A call that is not proven (an import, an alias, a parameter, a name that is no literal) is no problem of `check`: the
// definition can be a listed one. The module is pure.

import type { SourceSite } from "../engine/caller_site.ts";
import type { ContextSendCall } from "./body_scan.ts";
import { SEND_METHODS } from "./body_rules.ts";

export interface SentDefinition {
  readonly kind: "TASK" | "WORKFLOW";
  readonly name: string;
}

const MAKER_KIND: Readonly<Record<string, SentDefinition["kind"]>> = {
  defineTask: "TASK",
  defineDurableFunction: "WORKFLOW",
  defineGraph: "WORKFLOW",
};

const BLOCK_COMMENT = /\/\*[^]*?\*\//gu;
const SINGLE_NAME = /^[$_\p{ID_Start}][$\p{ID_Continue}]*$/u;

/** Text that opens a function, a class or a block, or that declares a second variable, between the start of a module-level
 * statement and a call in it. */
const OPENS_A_SCOPE = /=>|\)\s*\{|\b(?:function|class|return)\b|[;{]\s*(?:const|let|var)\b/u;

/** The text without its block comments; each line keeps its number and each character its column. */
function withoutBlockComments(text: string): string {
  return text.replace(BLOCK_COMMENT, (comment) => comment.replace(/[^\n]/gu, " "));
}

/** The start of the module-level statement that holds `offset`: the last line start before it with a word on it. */
function statementStart(text: string, offset: number): number | undefined {
  const starts = [...text.slice(0, offset).matchAll(/^[$_\p{ID_Start}]/gmu)];

  return starts.at(-1)?.index;
}

/** Whether the call at `site` stands at module level, in no function and in no class. */
function isAtModuleLevel(text: string, site: SourceSite): boolean {
  const lines = text.split("\n");

  if (site.line > lines.length) {
    return false;
  }

  const offset = lines.slice(0, site.line - 1).reduce((sum, line) => sum + line.length + 1, 0) + site.column - 1;
  const start = statementStart(text, offset);

  return start !== undefined && !OPENS_A_SCOPE.test(text.slice(start, offset));
}

/** The definition that the file declares under `variable`; `undefined` when the file does not prove one. */
function declaredDefinition(text: string, variable: string): SentDefinition | undefined {
  const escaped = variable.replaceAll("$", "\\$");
  const declarations = [...text.matchAll(new RegExp(`^(?:export\\s+)?const\\s+${escaped}(?![$\\p{ID_Continue}])[^=]*=\\s*`, "gmu"))];
  const [declaration] = declarations;
  const isImported = new RegExp(`^import\\b[^;]*?(?<![$\\p{ID_Continue}])${escaped}(?![$\\p{ID_Continue}])[^;]*?\\bfrom\\b`, "mu").test(text);

  if (declaration === undefined || declarations.length > 1 || isImported) {
    return undefined;
  }

  const rest = text.slice(declaration.index + declaration[0].length);
  const end = rest.search(/\n[^\s)}\]]/u);
  const statement = end < 0 ? rest : rest.slice(0, end);
  const made = /^(?:[$_\p{ID_Start}][$\p{ID_Continue}]*\.)?([$\p{ID_Continue}]+)\(\s*\{\s*name\s*:\s*(?:"([^"\\\n]*)"|'([^'\\\n]*)')\s*[,}]/u.exec(statement);
  const kind = made?.[1] === undefined || !Object.hasOwn(MAKER_KIND, made[1]) ? undefined : MAKER_KIND[made[1]];
  const name = made?.[2] ?? made?.[3];

  // A spread can give another name.
  return kind === undefined || name === undefined || statement.includes("...") ? undefined : { kind, name };
}

/**
 * The definition that a name of the body at `site` proves to be, by the rules at the top of this module. `source` is the
 * text of the file that implements the body. Pure.
 */
export function definitionsInFile(input: {
  readonly source: string;
  readonly site: SourceSite;
}): (path: string) => SentDefinition | undefined {
  const text = withoutBlockComments(input.source);

  return isAtModuleLevel(text, input.site)
    ? (path) => (SINGLE_NAME.test(path) ? declaredDefinition(text, path) : undefined)
    : () => undefined;
}

/**
 * The definitions that `calls` send or start and that are proven not to be listed, once each, in the order of the calls.
 * `source` is the text of the file that implements the body at `site`. Pure.
 */
export function provenUnlistedSends(input: {
  readonly calls: readonly ContextSendCall[];
  readonly source: string;
  readonly site: SourceSite;
  readonly isListed: (definition: SentDefinition) => boolean;
}): readonly SentDefinition[] {
  if (input.calls.length === 0) {
    return [];
  }

  const definitionOf = definitionsInFile(input);
  const unlisted = new Map<string, SentDefinition>();

  for (const call of input.calls) {
    if (call.target.kind === "PATH") {
      const sent = definitionOf(call.target.path);

      if (sent !== undefined && sent.kind === SEND_METHODS[call.method] && !input.isListed(sent)) {
        unlisted.set(`${sent.kind}:${sent.name}`, sent);
      }
    }
  }

  return [...unlisted.values()];
}
