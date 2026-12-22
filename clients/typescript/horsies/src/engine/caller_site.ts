// The caller site of a definition or a configuration object, captured with the V8 call-site API that Node and Bun
// both provide. Pure apart from reading the current call stack.

import path from "node:path";
import { fileURLToPath } from "node:url";

/** A place in a source file of the user's program; `line` and `column` count from 1. */
export interface SourceSite {
  readonly file: string;
  readonly line: number;
  readonly column: number;
}

const PACKAGE_ROOT = path.resolve(fileURLToPath(new URL("../..", import.meta.url)));

function normalizeFile(file: string): string {
  let resolved = file.startsWith("file://") ? fileURLToPath(file) : file;
  resolved = resolved.replaceAll("\\", "/");

  if (resolved.startsWith("/")) {
    const relative = path.relative(process.cwd(), resolved).replaceAll("\\", "/");

    if (!relative.startsWith("../")) {
      return relative;
    }
  }

  return resolved;
}

/** Whether the file belongs to this package. Pure. */
function isOfPackage(file: string): boolean {
  const filePath = path.resolve(file.startsWith("file://") ? fileURLToPath(file) : file);

  return filePath === PACKAGE_ROOT || filePath.startsWith(`${PACKAGE_ROOT}${path.sep}`);
}

/** The first call site outside this package, or `undefined` when the stack has none. */
export function callerSite(): SourceSite | undefined {
  const capture: unknown = Reflect.get(Error, "captureStackTrace");

  if (typeof capture !== "function") {
    return undefined;
  }

  const previous: unknown = Reflect.get(Error, "prepareStackTrace");
  const holder: { stack?: unknown } = {};

  try {
    Reflect.set(Error, "prepareStackTrace", (_error: unknown, stack: readonly unknown[]) => stack);
    Reflect.apply(capture, Error, [holder, callerSite]);
    const frames: unknown = Reflect.get(holder, "stack");

    if (!Array.isArray(frames)) {
      return undefined;
    }

    for (const raw of frames) {
      if (typeof raw !== "object" || raw === null) {
        continue;
      }

      const getFileName: unknown = Reflect.get(raw, "getFileName");

      if (typeof getFileName !== "function") {
        continue;
      }

      const fileName: unknown = Reflect.apply(getFileName, raw, []);
      const getLineNumber: unknown = Reflect.get(raw, "getLineNumber");
      const line: unknown = typeof getLineNumber === "function" ? Reflect.apply(getLineNumber, raw, []) : undefined;
      const getColumnNumber: unknown = Reflect.get(raw, "getColumnNumber");
      const column: unknown = typeof getColumnNumber === "function" ? Reflect.apply(getColumnNumber, raw, []) : undefined;

      if (typeof fileName !== "string" || fileName.length === 0 || typeof line !== "number" || line < 1) {
        continue;
      }

      if (fileName.startsWith("node:")) {
        continue;
      }

      if (isOfPackage(fileName)) {
        continue;
      }

      return { file: normalizeFile(fileName), line, column: typeof column === "number" ? column : 1 };
    }
  } finally {
    if (previous === undefined) {
      Reflect.deleteProperty(Error, "prepareStackTrace");
    } else {
      Reflect.set(Error, "prepareStackTrace", previous);
    }
  }

  return undefined;
}

/** The place of a frame in the text of a stack: `at name (file:line:column)` or `at file:line:column`. */
const STACK_PLACE = /^\s*at\s+(?:async\s+)?(?:.*?\s\()?(.+?):(\d+):(\d+)\)?\s*$/u;

/** The place in the program where `error` was made: the first line of its stack outside this package, or `undefined` when
 * the value has no stack or no such line. Pure. */
export function raiseSite(error: unknown): SourceSite | undefined {
  const stack = error instanceof Error ? error.stack : undefined;

  for (const row of stack?.split("\n") ?? []) {
    const [, file, line, column] = STACK_PLACE.exec(row) ?? [];

    // A frame of the runtime names no file (`native`, `node:internal/..`, `<anonymous>`).
    if (file === undefined || !(file.startsWith("file://") || path.isAbsolute(file)) || isOfPackage(file)) {
      continue;
    }

    return { file: normalizeFile(file), line: Number(line), column: Number(column) };
  }

  return undefined;
}

/** The bridge DTO of a captured site, or `null` when none was captured. Pure. */
export function siteDto(site: SourceSite | undefined): { readonly file: string; readonly line: number; readonly column: number } | null {
  return site === undefined ? null : { file: site.file, line: site.line, column: site.column };
}
