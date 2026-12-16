// The one slot of the body parser. The scan of `check/body_scan.ts` takes a parser as an argument; the client
// package has no parser dependency, so a parser (any ESTree parser with `loc`) is installed here by the code that has
// one (the `horsies check` command, a test). With no parser installed, `check` does not scan bodies.

import type { ParseProgram } from "./body_scan.ts";

let installed: ParseProgram | undefined;

/** Installs `parse` as the body parser of this process; `undefined` removes it. */
export function installBodyParser(parse: ParseProgram | undefined): void {
  installed = parse;
}

/** The installed body parser, or `undefined` when none is installed. */
export function installedBodyParser(): ParseProgram | undefined {
  return installed;
}
