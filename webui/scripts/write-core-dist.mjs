// Brings core/webui-dist, the build that perennial-core embeds, to the content
// of webui/dist, the build that Vite has just made. A file whose bytes are
// equal is not written, so it keeps its time: cargo builds the core again for
// every embedded file with a new time.
//
// It also copies the notice for the npm code of that build to
// core/THIRD_PARTY_LICENSES. That file is not in the folder that the core serves.
//
// Exit status: 0 when both folders are equal, 1 when there is no build to copy.

import { copyFileSync, mkdirSync, readdirSync, readFileSync, rmdirSync, statSync, unlinkSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

/** The files and the folders below `folder`, as paths from it. */
function contentOf(folder) {
  const entries = readdirSync(folder, { recursive: true, withFileTypes: true });
  const pathOf = entry => path.relative(folder, path.join(entry.parentPath, entry.name));
  return {
    files: entries.filter(entry => !entry.isDirectory()).map(pathOf),
    folders: entries.filter(entry => entry.isDirectory()).map(pathOf),
  };
}

/** The bytes of the file `place`, or null when there is no such file. */
const bytesOf = place => (statSync(place, { throwIfNoEntry: false })?.isFile() ? readFileSync(place) : null);

/**
 * Gives `target` the content of `build`: it writes the files that differ,
 * removes what `build` does not have, and touches no other file.
 *
 * `{ kind: 'no_build' }` when `build` has no index.html; `target` is then
 * unchanged. Else `{ kind: 'equal', written, removed }`, with the paths of the
 * files. A file system error throws, and `target` can then be half written:
 * the next run completes it.
 */
export function bringTo(build, target) {
  if (bytesOf(path.join(build, 'index.html')) === null) {
    return { kind: 'no_build' };
  }
  mkdirSync(target, { recursive: true });
  const wanted = contentOf(build);
  const present = contentOf(target);

  const removed = present.files.filter(file => !wanted.files.includes(file));
  removed.forEach(file => unlinkSync(path.join(target, file)));
  // The deepest folder first, so that each one is empty when its turn comes.
  present.folders
    .filter(folder => !wanted.folders.includes(folder))
    .sort((a, b) => b.length - a.length)
    .forEach(folder => rmdirSync(path.join(target, folder)));

  const written = wanted.files.filter(file => {
    const bytes = readFileSync(path.join(build, file));
    return bytesOf(path.join(target, file))?.equals(bytes) !== true;
  });
  for (const file of written) {
    mkdirSync(path.dirname(path.join(target, file)), { recursive: true });
    writeFileSync(path.join(target, file), readFileSync(path.join(build, file)));
  }
  return { kind: 'equal', written, removed };
}

function main() {
  const webui = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
  const done = bringTo(path.join(webui, 'dist'), path.join(webui, '../core/webui-dist'));
  switch (done.kind) {
    case 'no_build':
      console.error('write-core-dist: webui/dist has no index.html; run `bun run build`');
      process.exit(1);
      break;
    case 'equal':
      copyFileSync(path.join(webui, 'third-party-licences.txt'), path.join(webui, '../core/THIRD_PARTY_LICENSES'));
      console.log(`write-core-dist: core/webui-dist: ${done.written.length} files written, ${done.removed.length} removed`);
      break;
  }
}

// Run only when executed directly, not when imported by tests.
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main();
}
