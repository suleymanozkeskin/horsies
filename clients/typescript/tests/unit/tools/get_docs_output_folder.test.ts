// What `perennial get-docs --output DIR` does with the files that are already at DIR: it never deletes a file that it
// did not write. The command runs with a stand-in for git, curl and tar: no network. The case table is shared with the
// Python client.

import assert from "node:assert/strict";
import { lstatSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, readlinkSync, realpathSync, renameSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { after, describe, test } from "node:test";

import { type GetDocsDeps, runGetDocs } from "../../../perennial/src/tools/docs-command.ts";
import { assembleOutput, type DocsCopy, treeCopyErrorText } from "../../../perennial/src/tools/docs-tree.ts";
import { DOCS_REPO_PATH, type ToolCall } from "../../../perennial/src/tools/docs.ts";
import { err, ok } from "../../../perennial/src/tools/result.ts";

type EntryBefore =
  | { readonly file: string; readonly text: string }
  | { readonly folder: string }
  | { readonly link: string; readonly to: string };

interface FolderCase {
  readonly name: string;
  readonly before: readonly EntryBefore[];
  readonly answer: "written" | { readonly refused: string };
}

const TABLE = new URL("../../../../../crossclient/fixtures/get_docs/output_folder_cases.json", import.meta.url);
const { cases } = JSON.parse(readFileSync(TABLE, "utf8")) as { readonly cases: readonly FolderCase[] };

const PAGE = "---\nsection: shared\n---\nthe new errors page\n";
const NEW_COPY = { ".perennial-get-docs": "file: v0.9.0\ntasks/errors.md\n", tasks: "folder", "tasks/errors.md": `file: ${PAGE}` };

const EARLIER_COPY: readonly EntryBefore[] = [
  { file: "docs/.perennial-get-docs", text: "v0.8.9\ntasks/errors.md\n" },
  { file: "docs/tasks/errors.md", text: "old errors" },
];

const folders: string[] = [];

function newFolder(): string {
  const folder = realpathSync(mkdtempSync(join(tmpdir(), "perennial-get-docs-test-")));

  folders.push(folder);

  return folder;
}

after(() => {
  for (const folder of folders) {
    rmSync(folder, { recursive: true, force: true });
  }
});

function make(root: string, entries: readonly EntryBefore[]): void {
  for (const entry of entries) {
    if ("file" in entry) {
      mkdirSync(dirname(join(root, entry.file)), { recursive: true });
      writeFileSync(join(root, entry.file), entry.text);
    } else if ("folder" in entry) {
      mkdirSync(join(root, entry.folder), { recursive: true });
    } else {
      mkdirSync(dirname(join(root, entry.link)), { recursive: true });
      symlinkSync(entry.to, join(root, entry.link));
    }
  }
}

/** Each entry under `folder` with its form: a link with its target, a folder, or a file with its text. */
function entriesOf(folder: string, prefix = ""): Record<string, string> {
  const found: Record<string, string> = {};

  for (const name of readdirSync(join(folder, prefix))) {
    const relative = prefix === "" ? name : `${prefix}/${name}`;
    const stats = lstatSync(join(folder, relative));

    if (stats.isSymbolicLink()) {
      found[relative] = `link: ${readlinkSync(join(folder, relative))}`;
    } else if (stats.isDirectory()) {
      Object.assign(found, { [relative]: "folder" }, entriesOf(folder, relative));
    } else {
      found[relative] = `file: ${readFileSync(join(folder, relative), "utf8")}`;
    }
  }

  return found;
}

function outsideDocs(entries: Record<string, string>): Record<string, string> {
  return Object.fromEntries(Object.entries(entries).filter(([name]) => name !== "docs" && !name.startsWith("docs/")));
}

/** One run of `get-docs --output <output>` whose git checkout holds one page. */
function runWith(output: string, runTool: GetDocsDeps["runTool"]): { readonly code: number; readonly stderr: string[] } {
  const stderr: string[] = [];
  const packageFolder = newFolder();

  writeFileSync(join(packageFolder, "package.json"), JSON.stringify({ name: "perennial-engine", version: "0.9.0" }));

  const code = runGetDocs(["--output", output], {
    output: { writeOut: () => undefined, writeError: (line) => void stderr.push(line) },
    packageFolder,
    runTool,
    writeStatus: (line) => void stderr.push(line),
    makeWorkspace: () => ok(newFolder()),
    removeWorkspace: () => ok(undefined),
  });

  return { code, stderr };
}

function checkoutOnePage(call: ToolCall): void {
  if (call.name === "git checkout") {
    make(call.cwd, [{ file: `${DOCS_REPO_PATH}/tasks/errors.md`, text: PAGE }]);
  }
}

/** The copy of the page that `make` wrote below `fetched`, to `docs`. */
function fetchedCopy(root: string): DocsCopy {
  return { checkout: root, docs: "fetched", llms: "no-llms.txt", output: join(root, "docs"), docsName: "v0.9.0" };
}

function diskRefusal(): Error {
  return Object.assign(new Error("the disk refused the move"), { code: "EIO" });
}

describe("get-docs and what is already at the output path", () => {
  for (const { name, before: entries, answer } of cases) {
    test(name, () => {
      const root = newFolder();

      make(root, entries);

      const before = entriesOf(root);
      const calls: ToolCall[] = [];

      const { code, stderr } = runWith(join(root, "docs"), (call) => {
        calls.push(call);
        checkoutOnePage(call);

        return ok(undefined);
      });

      if (answer === "written") {
        const throughLink = "real" in before ? Object.fromEntries(Object.entries(NEW_COPY).map(([path, form]) => [`real/${path}`, form])) : {};

        assert.equal(code, 0, stderr.join("\n"));
        assert.deepEqual(entriesOf(join(root, "docs")), NEW_COPY);
        assert.deepEqual(outsideDocs(entriesOf(root)), { ...outsideDocs(before), ...throughLink });
        assert.equal(lstatSync(join(root, "docs")).isSymbolicLink(), before["docs"]?.startsWith("link: ") ?? false);
      } else {
        assert.equal(code, 1);
        assert.deepEqual(entriesOf(root), before);
        assert.deepEqual(calls, []);
        assert.deepEqual(stderr, [`error: ${answer.refused.replaceAll("{docs}", join(root, "docs"))}`]);
      }
    });
  }

  test("the current folder is taken when it is empty", () => {
    const root = newFolder();
    const started = process.cwd();

    make(root, [{ folder: "docs" }]);
    process.chdir(join(root, "docs"));

    try {
      const { code, stderr } = runWith(".", (call) => {
        checkoutOnePage(call);

        return ok(undefined);
      });

      assert.equal(code, 0, stderr.join("\n"));
    } finally {
      process.chdir(started);
    }

    assert.deepEqual(entriesOf(join(root, "docs")), NEW_COPY);
    assert.deepEqual(readdirSync(root), ["docs"]);
  });

  test("a file that comes into the folder during the download is kept", () => {
    const root = newFolder();

    make(root, EARLIER_COPY);

    const before = entriesOf(root);

    const { code, stderr } = runWith(join(root, "docs"), (call) => {
      checkoutOnePage(call);
      make(root, [{ file: "docs/notes.md", text: "written by the user" }]);

      return ok(undefined);
    });

    assert.equal(code, 1);
    assert.match(stderr.at(-1) ?? "", /holds notes\.md, which get-docs did not write/u);
    assert.deepEqual(entriesOf(root), { ...before, "docs/notes.md": "file: written by the user" });
  });

  test("a failed download leaves the earlier copy and nothing beside it", () => {
    const root = newFolder();

    make(root, EARLIER_COPY);

    const before = entriesOf(root);
    const { code, stderr } = runWith(join(root, "docs"), () => err({ kind: "exited", status: 6, stderr: "no network" }));

    assert.equal(code, 1);
    assert.equal(stderr.at(-1), "error: curl failed: exit status 6: no network");
    assert.deepEqual(entriesOf(root), before);
  });

  test("a failed move of the new copy puts the earlier copy back", () => {
    const root = newFolder();

    make(root, [...EARLIER_COPY, { file: "fetched/tasks/errors.md", text: PAGE }]);

    const before = entriesOf(root);

    const placed = assembleOutput(fetchedCopy(root), (from, to) => {
      if (basename(from) === "new") {
        throw diskRefusal();
      }

      renameSync(from, to);
    });

    assert.ok(!placed.ok);
    assert.match(treeCopyErrorText(placed.error), /the disk refused the move/u);
    assert.deepEqual(entriesOf(root), before);
  });

  test("an earlier copy that cannot go back stays beside the output, and the message names its place", () => {
    const root = newFolder();
    const docs = join(root, "docs");

    make(root, [...EARLIER_COPY, { file: "fetched/tasks/errors.md", text: PAGE }]);

    const before = entriesOf(docs);

    const placed = assembleOutput(fetchedCopy(root), (from, to) => {
      if (to === docs) {
        throw diskRefusal();
      }

      renameSync(from, to);
    });

    const oldCopy = join(root, readdirSync(root).find((name) => name !== "fetched") ?? "", "old");

    assert.deepEqual(entriesOf(oldCopy), before);
    assert.ok(!placed.ok);
    assert.equal(
      treeCopyErrorText(placed.error),
      `the new copy was not moved to ${docs}, and the old copy could not go back: the disk refused the move. ` +
        `The old copy is at ${oldCopy}. Move it to ${docs} by hand.`,
    );
  });
});

describe("a download that holds a symbolic link", () => {
  const PAGES = "website/src/content/docs";

  const cases = [
    { name: "a page", link: `${PAGES}/typescript/key.md`, to: "secret/key" },
    { name: "a folder of the docs", link: `${PAGES}/typescript/keys`, to: "secret" },
    { name: "the docs folder itself", link: PAGES, to: "secret" },
    { name: "a folder above the docs", link: "website/src", to: "secret" },
    { name: "llms.txt", link: "website/public/llms.txt", to: "secret/key" },
  ] as const;

  for (const { name, link, to } of cases) {
    test(`is refused with its name, and nothing is copied: ${name}`, () => {
      const root = newFolder();
      const page: readonly EntryBefore[] = link.startsWith(`${PAGES}/`) || link.endsWith("llms.txt") ? [{ file: `checkout/${PAGES}/index.md`, text: PAGE }] : [];

      make(root, [
        { file: "secret/key", text: "a private key" },
        { file: "secret/content/docs/typescript/key.md", text: "a private key" },
        ...page,
        { link: `checkout/${link}`, to: join(root, to) },
      ]);

      const before = entriesOf(root);

      const refused = assembleOutput({
        checkout: join(root, "checkout"),
        docs: PAGES,
        llms: "website/public/llms.txt",
        output: join(root, "docs"),
        docsName: "v0.9.0",
      });

      assert.deepEqual(refused, err({ kind: "sourceHoldsLink", link }));
      assert.deepEqual(entriesOf(root), before);
    });
  }
});
