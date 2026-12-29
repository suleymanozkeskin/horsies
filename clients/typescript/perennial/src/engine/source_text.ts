// The source files of the program, for the names that the body scan compares.

import { readFileSync } from "node:fs";

import type { ReadSource } from "../check/declared_names.ts";

/** The text of a file, or `undefined` when it cannot be read: a program in one binary, a file that the build did not
 * ship, a file above the largest text of the runtime. */
export const readSourceFile: ReadSource = (file) => {
  try {
    return readFileSync(file, "utf8");
  } catch {
    return undefined;
  }
};
