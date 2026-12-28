// The preload files (`--preload`, `-r`, `--require`, `--import`) that a Bun seat worker takes from its process. A Bun
// worker reads neither `BUN_OPTIONS` nor the preload flags of its process, so the pool gives them to the worker as its
// `preload` option. A Node worker inherits `process.execArgv` itself.

import { PerennialDefect } from "./results.ts";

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
    throw new PerennialDefect("seatPreloads", `the option text has a ${quote} quote that is not closed: ${JSON.stringify(text)}`);
  }

  if (inWord) {
    words.push(word);
  }

  return words;
}

/** The flags that Bun reads as one option: a file that runs before the main script. `-r`, `--require` and `--import` are
 * `--preload` under other names. Each takes its file as the next word, after `=`, or (`-r` only) attached. */
const PRELOAD_FLAGS = ["--preload", "-r", "--require", "--import"] as const;

/** What one word of a Bun command line is for the preload list. */
type PreloadWord =
  | { readonly kind: "FILE_FOLLOWS" }
  | { readonly kind: "FILE"; readonly file: string }
  | { readonly kind: "NOT_A_PRELOAD_FLAG" };

function preloadWordOf(word: string): PreloadWord {
  for (const flag of PRELOAD_FLAGS) {
    if (word === flag) {
      return { kind: "FILE_FOLLOWS" };
    }

    if (word.startsWith(`${flag}=`)) {
      return { kind: "FILE", file: word.slice(flag.length + 1) };
    }
  }

  // `-rfile`: the short flag with its file attached. A word of two dashes is another flag (`--rebuild`).
  if (word.startsWith("-r") && !word.startsWith("--") && word.length > "-r".length) {
    return { kind: "FILE", file: word.slice("-r".length) };
  }

  return { kind: "NOT_A_PRELOAD_FLAG" };
}

/** The files of the preload flags in `words`, in order. A flag with no file is skipped. Pure. */
function preloadFilesOf(words: readonly string[]): readonly string[] {
  const files: string[] = [];

  for (let index = 0; index < words.length; index += 1) {
    const word = preloadWordOf(words[index] ?? "");

    switch (word.kind) {
      case "FILE":
        if (word.file.length > 0) {
          files.push(word.file);
        }

        break;
      case "FILE_FOLLOWS": {
        const next = words[index + 1];

        if (next !== undefined && next.length > 0) {
          files.push(next);
          index += 1;
        }

        break;
      }

      case "NOT_A_PRELOAD_FLAG":
        break;
      default:
        word satisfies never;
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
