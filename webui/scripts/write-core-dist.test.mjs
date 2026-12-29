import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { bringTo } from './write-core-dist.mjs';

/** A time long before the test, so that every write shows. */
const LONG_AGO = new Date('2020-01-01T00:00:00Z');
const PAGE = { 'index.html': '<html>', 'assets/index-a.js': 'one', 'assets/run-graph-b.js': 'two' };

let root;
let build;
let target;

function fill(folder, files) {
  for (const [file, text] of Object.entries(files)) {
    mkdirSync(path.dirname(path.join(folder, file)), { recursive: true });
    writeFileSync(path.join(folder, file), text);
    utimesSync(path.join(folder, file), LONG_AGO, LONG_AGO);
  }
}

/** The files of `folder` with their text. */
function read(folder) {
  const files = readdirSync(folder, { recursive: true, withFileTypes: true }).filter(entry => entry.isFile());
  return Object.fromEntries(files.map(entry => path.join(entry.parentPath, entry.name)).map(file => [path.relative(folder, file), readFileSync(file, 'utf8')]));
}

const isUntouched = file => statSync(path.join(target, file)).mtimeMs === LONG_AGO.getTime();

beforeEach(() => {
  root = mkdtempSync(path.join(tmpdir(), 'write-core-dist-'));
  build = path.join(root, 'dist');
  target = path.join(root, 'webui-dist');
});
afterEach(() => rmSync(root, { recursive: true }));

describe('the copy of the page build into the core', () => {
  it('changes no file time when the build is the same', () => {
    fill(build, PAGE);
    expect(bringTo(build, target).written).toHaveLength(3);
    fill(target, PAGE);

    expect(bringTo(build, target)).toEqual({ kind: 'equal', written: [], removed: [] });
    expect(Object.keys(PAGE).filter(isUntouched)).toEqual(Object.keys(PAGE));
  });

  it('writes only the file that differs, also at the same length', () => {
    fill(target, PAGE);
    fill(build, { ...PAGE, 'assets/index-a.js': 'ONE' });

    expect(bringTo(build, target)).toEqual({ kind: 'equal', written: ['assets/index-a.js'], removed: [] });
    expect(read(target)).toEqual(read(build));
    expect(Object.keys(PAGE).filter(isUntouched)).toEqual(['index.html', 'assets/run-graph-b.js']);
  });

  it('removes the files and the folders that the build does not have', () => {
    fill(target, { ...PAGE, 'assets/index-old.js': 'old', 'gone/deep/x.js': 'x' });
    fill(build, PAGE);

    const done = bringTo(build, target);
    expect([...done.removed].sort()).toEqual(['assets/index-old.js', 'gone/deep/x.js']);
    expect(read(target)).toEqual(PAGE);
    expect(readdirSync(target).sort()).toEqual(['assets', 'index.html']);
  });

  it('refuses when there is no build, and changes nothing', () => {
    fill(target, PAGE);
    expect(bringTo(build, target)).toEqual({ kind: 'no_build' });
    expect(read(target)).toEqual(PAGE);
  });
});
