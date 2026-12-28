// The body parser of `check` and `create`: acorn. The text of `Function.prototype.toString()` is always JavaScript, so
// one parser reads it on Node and on Bun.

import { parse } from "acorn";

import type { AstNode, ParseProgram } from "./body_scan.ts";

/** Parses JavaScript text to an ESTree `Program` with `loc` on each node. Throws a `SyntaxError` on a text that is not JavaScript. */
export const parseWithAcorn: ParseProgram = (source: string): AstNode =>
  // SAFETY: acorn gives an ESTree `Program` whose nodes carry `type` and `loc` (the option `locations`).
  parse(source, { ecmaVersion: "latest", locations: true }) as unknown as AstNode;
