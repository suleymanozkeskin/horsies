// The copy of a fetched docs tree into the output folder of `perennial get-docs`: only the pages that a TypeScript user
// reads are kept, every page under `typescript/` (the API of the client) and every page with `section: shared`
// (behaviour and guarantees of the core). The Python and Rust API pages and the site pages are dropped. The output
// folder is replaced only after the new copy is complete, and only when `get-docs` wrote each file in it.

import { copyFileSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readdirSync, realpathSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { dirname, join, relative, sep } from "node:path";

import { err, ok, type Result } from "./result.ts";
import { attempt, type IoCause, readBounded } from "./files.ts";

/** The folder of the TypeScript API pages in the docs tree. */
export const TYPESCRIPT_PAGES_FOLDER = "typescript";

/**
 * The file in the output folder that lists what `get-docs` wrote there: the git name of the docs on the first line,
 * then one path per line. The Python client writes and reads the same list.
 */
export const WRITTEN_FILES_LIST = ".perennial-get-docs";

/** The start of the name of the folder beside the output that holds the new copy until it is complete. */
const NEW_COPY_PREFIX = ".perennial-docs-new-";

/** The deepest folder nesting of the docs tree that the copy walks. */
export const MAX_DOCS_DEPTH = 8;

/** The most files of the docs tree that the copy reads. */
export const MAX_DOCS_FILES = 2000;

/** The largest docs page that the copy reads, in bytes. */
export const MAX_PAGE_BYTES: number = 2 * 1024 * 1024;

/** The most frontmatter lines that the section read looks at. */
export const MAX_FRONTMATTER_LINES = 64;

/** The section that a page declares in its frontmatter. `notDeclared`: no `section:` line (a client API page). */
export type PageSection = "shared" | "python" | "site" | "notDeclared";

/** The bound of the docs tree that a copy passed. */
export type TreeBound =
  | { readonly kind: "depth"; readonly folders: number }
  | { readonly kind: "fileCount"; readonly files: number }
  | { readonly kind: "pageSize"; readonly bytes: number };

/** The step of the copy whose system call failed. */
export type TreeOperation =
  | "read the folder"
  | "read"
  | "write"
  | "copy"
  | "create the folder"
  | "remove the old copy"
  | "move the old copy aside"
  | "move the new copy into place";

/** Why `get-docs` may not write to the output path. Nothing was changed. */
export type OutputRefusal =
  | { readonly kind: "outputNotFolder"; readonly output: string }
  | { readonly kind: "outputHasNoList"; readonly output: string }
  | { readonly kind: "outputHoldsOtherEntry"; readonly output: string; readonly other: string };

/** Why the copy wrote no output folder. The output folder is as it was, except for `oldCopyNotBack`: the old copy is at `oldCopy`. */
export type TreeCopyError =
  | OutputRefusal
  | { readonly kind: "oldCopyNotBack"; readonly output: string; readonly oldCopy: string; readonly cause: IoCause }
  | { readonly kind: "sourceMissing"; readonly path: string }
  | { readonly kind: "sourceHoldsLink"; readonly link: string }
  | { readonly kind: "treeBoundExceeded"; readonly path: string; readonly bound: TreeBound }
  | { readonly kind: "io"; readonly path: string; readonly operation: TreeOperation; readonly cause: IoCause }
  | { readonly kind: "noFiles" };

/** The `section:` of the frontmatter of `text`: the lines between a first line `---` and the next `---`. Pure. */
export function pageSectionOf(text: string): PageSection {
  const lines = text.split("\n").map((line) => line.trimEnd());

  if (lines[0] !== "---") {
    return "notDeclared";
  }

  for (const line of lines.slice(1, 1 + MAX_FRONTMATTER_LINES)) {
    if (line === "---") {
      return "notDeclared";
    }

    if (line.startsWith("section:")) {
      const value = line.slice("section:".length).trim();

      return value === "shared" || value === "python" || value === "site" ? value : "notDeclared";
    }
  }

  return "notDeclared";
}

/** Whether a TypeScript user reads the page at `relativePath` (a path inside the docs tree). Pure. */
export function isKeptPage(relativePath: string, text: string): boolean {
  if (relativePath.split(sep)[0] === TYPESCRIPT_PAGES_FOLDER) {
    return true;
  }

  switch (pageSectionOf(text)) {
    case "shared":
      return true;
    case "python":
    case "site":
    case "notDeclared":
      return false;
  }
}

/** The text of a passed tree bound, for a message. Pure. */
export function treeBoundText(bound: TreeBound): string {
  switch (bound.kind) {
    case "depth":
      return `nests deeper than ${bound.folders} folders`;
    case "fileCount":
      return `holds more than ${bound.files} files`;
    case "pageSize":
      return `is larger than ${bound.bytes} bytes`;
  }
}

/** The text of a failed copy, for a message. Pure. */
export function treeCopyErrorText(error: TreeCopyError): string {
  switch (error.kind) {
    case "outputNotFolder":
      return `${error.output} exists and is not a folder. Nothing was changed. Give a folder with --output.`;
    case "outputHasNoList":
      return (
        `${error.output} is not empty, and it has no list of files from get-docs (${WRITTEN_FILES_LIST}). ` +
        `Nothing was changed. Give a new or empty folder with --output, or remove ${error.output} if you do not need its files.`
      );
    case "outputHoldsOtherEntry":
      return (
        `${error.output} holds ${error.other}, which get-docs did not write. Nothing was changed. ` +
        `Move it out of ${error.output}, or give another folder with --output.`
      );
    case "oldCopyNotBack":
      return (
        `the new copy was not moved to ${error.output}, and the old copy could not go back: ${error.cause.message}. ` +
        `The old copy is at ${error.oldCopy}. Move it to ${error.output} by hand.`
      );
    case "sourceMissing":
      return `docs source directory not found: ${error.path}`;
    case "sourceHoldsLink":
      return (
        `the downloaded docs hold a symbolic link, ${error.link}. ` +
        "get-docs copies no link, because its target can be a file of this computer"
      );
    case "treeBoundExceeded":
      return `the docs tree at ${error.path} ${treeBoundText(error.bound)}`;
    case "io":
      return `${error.operation} failed for ${error.path}: ${error.cause.message}`;
    case "noFiles":
      return "no files were copied to the output directory";
  }
}

/** One walk of the docs tree: the count of the files seen, and the paths of the files copied. */
type TreeWalk = { readonly checkout: string; readonly root: string; readonly target: string; seen: number; readonly copied: string[] };

function ioError(path: string, operation: TreeOperation, cause: IoCause): TreeCopyError {
  return { kind: "io", path, operation, cause };
}

function isDirectory(path: string): Result<boolean, TreeCopyError> {
  const stats = attempt(() => statSync(path, { throwIfNoEntry: false }));

  return stats.ok ? ok(stats.value?.isDirectory() === true) : err(ioError(path, "read the folder", stats.error));
}

/**
 * Whether `get-docs` may write to `output`: no entry is there, the folder is empty, or the list of an earlier run names
 * each entry of it. A symbolic link in the folder is never an entry of `get-docs`. A line of the list with a path
 * outside the folder names no entry, so it has no effect. Effects: reads the folder; writes nothing.
 */
export function checkOutputFolder(output: string): Result<undefined, TreeCopyError> {
  const entry = attempt(() => lstatSync(output, { throwIfNoEntry: false }));

  if (!entry.ok) {
    return err(ioError(output, "read the folder", entry.error));
  }

  if (entry.value === undefined) {
    return ok(undefined);
  }

  const isFolder = isDirectory(output);

  if (!isFolder.ok || !isFolder.value) {
    return isFolder.ok ? err({ kind: "outputNotFolder", output }) : isFolder;
  }

  const names = attempt(() => readdirSync(output));

  if (!names.ok) {
    return err(ioError(output, "read the folder", names.error));
  }

  if (names.value.length === 0) {
    return ok(undefined);
  }

  const known = listedEntries(output);

  return known.ok ? checkEachEntryIsListed(output, known.value) : known;
}

/** The entries that the list of an earlier run names. Effects: reads the list. */
function listedEntries(output: string): Result<ReadonlySet<string>, TreeCopyError> {
  const path = join(output, WRITTEN_FILES_LIST);
  const entry = attempt(() => lstatSync(path, { throwIfNoEntry: false }));

  if (!entry.ok) {
    return err(ioError(path, "read", entry.error));
  }

  if (entry.value?.isFile() !== true) {
    return err({ kind: "outputHasNoList", output });
  }

  const list = readBounded(path, MAX_PAGE_BYTES);

  if (list.ok) {
    return ok(entriesNamedBy(list.value.toString("utf8")));
  }

  switch (list.error.kind) {
    case "tooLarge":
      return err({ kind: "treeBoundExceeded", path, bound: { kind: "pageSize", bytes: MAX_PAGE_BYTES } });
    case "io":
      return err(ioError(path, "read", list.error.cause));
  }
}

/** The list itself, each path that `listText` names, and each folder on the way to it. Pure. */
function entriesNamedBy(listText: string): ReadonlySet<string> {
  const entries = new Set([WRITTEN_FILES_LIST]);

  for (const path of listText.split("\n").slice(1)) {
    const parts = path.split("/");

    for (const depth of parts.keys()) {
      entries.add(parts.slice(0, depth + 1).join("/"));
    }
  }

  return entries;
}

/** Walk `output` up to the first entry that `known` does not name. Only folders that `known` names are read. */
function checkEachEntryIsListed(output: string, known: ReadonlySet<string>): Result<undefined, TreeCopyError> {
  const foldersToRead = [""];

  for (const folder of foldersToRead) {
    const entries = attempt(() => readdirSync(join(output, folder), { withFileTypes: true }));

    if (!entries.ok) {
      return err(ioError(join(output, folder), "read the folder", entries.error));
    }

    for (const entry of entries.value) {
      const path = folder === "" ? entry.name : `${folder}/${entry.name}`;

      if (entry.isSymbolicLink() || !known.has(path)) {
        return err({ kind: "outputHoldsOtherEntry", output, other: path });
      }

      if (entry.isDirectory()) {
        foldersToRead.push(path);
      }
    }
  }

  return ok(undefined);
}

/** The move of one entry to a new name: `renameSync`, or a stand-in that fails. */
type Rename = (from: string, to: string) => void;

/**
 * What one copy reads and where it goes. `checkout` is the folder of the download; `docs` and `llms` are paths in it, with
 * `/` between the names. `docsName` is the git name of the docs, the first line of the list.
 */
export type DocsCopy = {
  readonly checkout: string;
  readonly docs: string;
  readonly llms: string;
  readonly output: string;
  readonly docsName: string;
};

/**
 * Refuse a symbolic link at `path` of `checkout` and at each folder on the way to it: a read would follow it, and its
 * target can be any file of this computer. Effects: reads the entries; follows no link.
 */
function refuseLinksTo(checkout: string, path: string): Result<undefined, TreeCopyError> {
  const names = path.split("/");

  for (const depth of names.keys()) {
    const link = names.slice(0, depth + 1).join("/");
    const entry = attempt(() => lstatSync(join(checkout, link), { throwIfNoEntry: false }));

    if (!entry.ok) {
      return err(ioError(join(checkout, link), "read the folder", entry.error));
    }

    if (entry.value?.isSymbolicLink() === true) {
      return err({ kind: "sourceHoldsLink", link });
    }
  }

  return ok(undefined);
}

/**
 * Copy the kept pages of `docs` and the file `llms` (when it is a file) to `output`, with the list of the files. The
 * new copy is complete in a new folder beside `output` before the old copy moves, so a failure leaves `output` as it
 * was. The one exception is `oldCopyNotBack`: the folder with the old copy stays. Gives the count of the docs files.
 * Effects: reads the docs tree; writes beside `output` and replaces it.
 */
export function assembleOutput(copy: DocsCopy, rename: Rename = renameSync): Result<number, TreeCopyError> {
  for (const path of [copy.docs, copy.llms]) {
    const noLinks = refuseLinksTo(copy.checkout, path);

    if (!noLinks.ok) {
      return noLinks;
    }
  }

  const docs = join(copy.checkout, copy.docs);
  const isFolder = isDirectory(docs);

  if (!isFolder.ok || !isFolder.value) {
    return isFolder.ok ? err({ kind: "sourceMissing", path: docs }) : isFolder;
  }

  // The swap moves the folder itself, not a link to it.
  const real = attempt(() => realpathSync(copy.output));
  const output = real.ok ? real.value : copy.output;

  const beside = attempt(() => {
    mkdirSync(dirname(output), { recursive: true });

    return mkdtempSync(join(dirname(output), NEW_COPY_PREFIX));
  });

  if (!beside.ok) {
    return err(ioError(dirname(output), "create the folder", beside.error));
  }

  const placed = placeNewCopy({ ...copy, output }, beside.value, rename);

  // The old copy is deleted only when a copy stands at the output.
  if (!placed.ok && placed.error.kind === "oldCopyNotBack") {
    return placed;
  }

  const removed = attempt(() => rmSync(beside.value, { recursive: true, force: true }));

  return placed.ok && !removed.ok ? err(ioError(beside.value, "remove the old copy", removed.error)) : placed;
}

/** Make the new copy and its list in `beside`, then put it in the place of `copy.output`. Gives the count of the docs files. */
function placeNewCopy(copy: DocsCopy, beside: string, rename: Rename): Result<number, TreeCopyError> {
  const newCopy = join(beside, "new");
  const docs = join(copy.checkout, copy.docs);
  const walk: TreeWalk = { checkout: copy.checkout, root: docs, target: newCopy, seen: 0, copied: [] };
  const walked = copyKeptPages(walk, docs, 0);

  if (!walked.ok) {
    return walked;
  }

  const llmsCopied = copyLlmsFile(join(copy.checkout, copy.llms), newCopy);

  if (!llmsCopied.ok) {
    return llmsCopied;
  }

  const written = [...walk.copied, ...(llmsCopied.value ? ["llms.txt"] : [])].toSorted();

  if (written.length === 0) {
    return err({ kind: "noFiles" });
  }

  const list = join(newCopy, WRITTEN_FILES_LIST);
  const listed = attempt(() => writeFileSync(list, [copy.docsName, ...written, ""].join("\n")));

  if (!listed.ok) {
    return err(ioError(list, "write", listed.error));
  }

  // The download took time: a file that came into the folder since the first check is not deleted.
  const allowed = checkOutputFolder(copy.output);
  const swapped = allowed.ok ? swapIn(newCopy, copy.output, join(beside, "old"), rename) : allowed;

  return swapped.ok ? ok(written.length) : swapped;
}

/**
 * Move `output` to `oldCopy` when it exists, and `newCopy` to `output`. After a failed move the old copy goes back, so
 * `output` is as it was. Errors: `oldCopyNotBack` when that last move fails too.
 */
function swapIn(newCopy: string, output: string, oldCopy: string, rename: Rename): Result<undefined, TreeCopyError> {
  const hasOldCopy = existsSync(output);
  const movedAside = hasOldCopy ? attempt(() => rename(output, oldCopy)) : ok(undefined);

  if (!movedAside.ok) {
    return err(ioError(output, "move the old copy aside", movedAside.error));
  }

  const moved = attempt(() => rename(newCopy, output));

  if (moved.ok) {
    return ok(undefined);
  }

  const movedBack = hasOldCopy ? attempt(() => rename(oldCopy, output)) : ok(undefined);

  return err(movedBack.ok ? ioError(newCopy, "move the new copy into place", moved.error) : { kind: "oldCopyNotBack", output, oldCopy, cause: movedBack.error });
}

/** Copy `llms` to `<staging>/llms.txt` when it is a file. Gives whether it was copied. */
function copyLlmsFile(llms: string, staging: string): Result<boolean, TreeCopyError> {
  const stats = attempt(() => statSync(llms, { throwIfNoEntry: false }));

  if (!stats.ok) {
    return err(ioError(llms, "copy", stats.error));
  }

  if (stats.value === undefined || !stats.value.isFile()) {
    return ok(false);
  }

  const created = attempt(() => mkdirSync(staging, { recursive: true }));

  if (!created.ok) {
    return err(ioError(staging, "create the folder", created.error));
  }

  const copied = attempt(() => copyFileSync(llms, join(staging, "llms.txt")));

  return copied.ok ? ok(true) : err(ioError(llms, "copy", copied.error));
}

/**
 * Copy the kept pages under `folder` into the same relative paths under the walk's target, at most `MAX_DOCS_DEPTH`
 * folders deep and at most `MAX_DOCS_FILES` files read. A symbolic link ends the walk. Effects: reads the tree; writes the
 * target.
 */
function copyKeptPages(walk: TreeWalk, folder: string, depth: number): Result<undefined, TreeCopyError> {
  if (depth > MAX_DOCS_DEPTH) {
    return err({ kind: "treeBoundExceeded", path: folder, bound: { kind: "depth", folders: MAX_DOCS_DEPTH } });
  }

  const names = attempt(() => readdirSync(folder));

  if (!names.ok) {
    return err(ioError(folder, "read the folder", names.error));
  }

  for (const name of names.value.toSorted()) {
    const path = join(folder, name);
    const noLink = refuseLinksTo(folder, name);

    if (!noLink.ok) {
      const link = relative(walk.checkout, path).split(sep).join("/");

      return noLink.error.kind === "sourceHoldsLink" ? err({ kind: "sourceHoldsLink", link }) : noLink;
    }

    const nested = isDirectory(path);
    const step = !nested.ok ? nested : nested.value ? copyKeptPages(walk, path, depth + 1) : copyOnePage(walk, path);

    if (!step.ok) {
      return step;
    }
  }

  return ok(undefined);
}

/** Read the file at `path` and copy it into the walk's target when it is a kept page. */
function copyOnePage(walk: TreeWalk, path: string): Result<undefined, TreeCopyError> {
  walk.seen += 1;

  if (walk.seen > MAX_DOCS_FILES) {
    return err({ kind: "treeBoundExceeded", path, bound: { kind: "fileCount", files: MAX_DOCS_FILES } });
  }

  const bytes = readBounded(path, MAX_PAGE_BYTES);

  if (!bytes.ok) {
    switch (bytes.error.kind) {
      case "tooLarge":
        return err({ kind: "treeBoundExceeded", path, bound: { kind: "pageSize", bytes: MAX_PAGE_BYTES } });
      case "io":
        return err(ioError(path, "read", bytes.error.cause));
    }
  }

  const relativePath = relative(walk.root, path);

  if (!isKeptPage(relativePath, bytes.value.toString("utf8"))) {
    return ok(undefined);
  }

  const destination = join(walk.target, relativePath);
  const created = attempt(() => mkdirSync(dirname(destination), { recursive: true }));

  if (!created.ok) {
    return err(ioError(dirname(destination), "create the folder", created.error));
  }

  const written = attempt(() => writeFileSync(destination, bytes.value));

  if (!written.ok) {
    return err(ioError(destination, "write", written.error));
  }

  walk.copied.push(relativePath.split(sep).join("/"));

  return ok(undefined);
}
