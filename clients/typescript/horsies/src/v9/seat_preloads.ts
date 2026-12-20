// The `--preload` files that a Bun seat worker takes from its process. A Bun worker reads neither `BUN_OPTIONS` nor the
// `--preload` flags of its process, so the pool gives them to the worker as its `preload` option. A Node worker
// inherits `process.execArgv` itself.

import { HorsiesDefect } from "./results.ts";

/** The words of `text` split as a shell splits a command line: blanks separate words; single quotes keep their content
 * as it is; double quotes keep blanks and give a backslash to `\"` and `\\`; a backslash outside quotes keeps the next
 * character. A quote that is not closed is a defect. Pure. */
export function splitOptionWords(text: string): readonly string[] {
  const words: string[] = [];
  let word = "";
  let inWord = false;
  let quote: "'" | '"' | undefined;

  for (let index = 0; index < text.length; index += 1) {
    const char = text.charAt(index);

    if (quote === "'") {
      if (char === "'") {
        quote = undefined;
      } else {
        word += char;
      }

      continue;
    }

    if (char === "\\") {
      const next = text.charAt(index + 1);
      const escapes = quote === '"' ? next === '"' || next === "\\" : next.length > 0;

      if (escapes) {
        word += next;
        index += 1;
      } else {
        word += char;
      }

      inWord = true;

      continue;
    }

    if (quote === '"') {
      if (char === '"') {
        quote = undefined;
      } else {
        word += char;
      }

      continue;
    }

    if (char === "'" || char === '"') {
      quote = char;
      inWord = true;
    } else if (/\s/u.test(char)) {
      if (inWord) {
        words.push(word);
        word = "";
        inWord = false;
      }
    } else {
      word += char;
      inWord = true;
    }
  }

  if (quote !== undefined) {
    throw new HorsiesDefect("seatPreloads", `the option text has a ${quote} quote that is not closed: ${JSON.stringify(text)}`);
  }

  if (inWord) {
    words.push(word);
  }

  return words;
}

/** The files of the `--preload` flags in `words`, in order. A flag with no file is skipped. Pure. */
function preloadFilesOf(words: readonly string[]): readonly string[] {
  const files: string[] = [];

  for (let index = 0; index < words.length; index += 1) {
    const word = words[index] ?? "";

    if (word.startsWith("--preload=")) {
      const file = word.slice("--preload=".length);

      if (file.length > 0) {
        files.push(file);
      }
    } else if (word === "--preload") {
      const next = words[index + 1];

      if (next !== undefined && next.length > 0) {
        files.push(next);
        index += 1;
      }
    }
  }

  return files;
}

/** The preload files of a Bun process: those of its command-line flags (`execArgv`), then those of `BUN_OPTIONS`, each
 * file once. Pure. */
export function bunPreloads(execArgv: readonly string[], bunOptions: string | undefined): readonly string[] {
  const fromOptions = bunOptions === undefined ? [] : preloadFilesOf(splitOptionWords(bunOptions));

  return [...new Set([...preloadFilesOf(execArgv), ...fromOptions])];
}
