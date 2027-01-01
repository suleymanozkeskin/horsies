import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { acceptedLicences, importedStylePackages, noticeOfBundle, packageFolderOf } from './third-party.ts';

let repository: string;
let root: string;

/** Writes a package below webui/node_modules. */
function install(place: string, manifest: Record<string, unknown>, licenceText?: string): void {
  const folder = path.join(root, 'node_modules', place);
  mkdirSync(folder, { recursive: true });
  writeFileSync(path.join(folder, 'package.json'), JSON.stringify(manifest));
  if (licenceText !== undefined) {
    writeFileSync(path.join(folder, 'LICENSE'), licenceText);
  }
}
const moduleOf = (place: string): string => path.join(root, 'node_modules', place, 'index.js');

beforeEach(() => {
  repository = mkdtempSync(path.join(tmpdir(), 'third-party-'));
  root = path.join(repository, 'webui');
  mkdirSync(path.join(repository, 'licences'), { recursive: true });
  writeFileSync(path.join(repository, 'licences/about.toml'), 'accepted = [\n    "MIT",\n    "ISC",\n]\n');
});
afterEach(() => rmSync(repository, { recursive: true }));

describe('the packages of a bundle', () => {
  it('names the package that holds a module, the deepest one for a nested install', () => {
    expect(packageFolderOf('/w', '/w/node_modules/a/node_modules/@s/b/dist/x.js?v=1')).toBe('/w/node_modules/a/node_modules/@s/b');
    expect(packageFolderOf('/w', '\0/w/node_modules/react/index.js?commonjs-module')).toBe('/w/node_modules/react');
    expect(packageFolderOf('/w', '/w/src/main.tsx')).toBeNull();
  });

  it('names the build tool for the code that it adds', () => {
    expect(packageFolderOf('/w', '\0vite/preload-helper.js')).toBe('/w/node_modules/vite');
    expect(packageFolderOf('/w', '\0rolldown/runtime.js')).toBe('/w/node_modules/rolldown');
  });

  it('names the packages of the style sheets, and no file of the repository', () => {
    expect(importedStylePackages("@import 'tailwindcss';\n@import '@s/b/style.css';\n@import './tokens.css';")).toEqual(['tailwindcss', '@s/b']);
  });
});

describe('the notice', () => {
  it('is the same for each order of the modules, with each text one time', () => {
    install('b', { name: 'b', version: '2.0.0', license: 'MIT' }, 'the text\r\n');
    install('a', { name: 'a', version: '1.0.0', license: 'MIT' }, 'the text');
    const notice = noticeOfBundle(root, [moduleOf('b'), moduleOf('a')], '');

    expect(notice).toBe(noticeOfBundle(root, [moduleOf('a'), moduleOf('b'), moduleOf('a')], ''));
    expect(notice).toContain('a 1.0.0: MIT\nb 2.0.0: MIT\n');
    expect(notice.split('the text')).toHaveLength(2);
  });

  it('leaves out the licences of the tools inside a build tool', () => {
    install('vite', { name: 'vite', version: '8.0.0', license: 'MIT' }, '# Vite core license\nthe text\n\n# Licenses of bundled dependencies\nother tools');
    const notice = noticeOfBundle(root, ['\0vite/preload-helper.js'], '');

    expect(notice).toContain('the text');
    expect(notice).not.toContain('other tools');
  });

  it('takes the text of another version of the package, and says so', () => {
    install('a', { name: 'a', version: '1.0.0', license: 'MIT' });
    install('c/node_modules/a', { name: 'a', version: '1.1.0', license: 'MIT' }, 'the text of 1.1.0');

    expect(noticeOfBundle(root, [moduleOf('a')], '')).toContain('a 1.0.0 (the package ships no text; this is the text of its version 1.1.0)\n\nthe text of 1.1.0');
  });

  it('takes the standard text with the author when no version has one, and says so', () => {
    install('a', { name: 'a', version: '1.0.0', license: 'MIT', author: 'Ada <ada@example.com>' });
    const notice = noticeOfBundle(root, [moduleOf('a')], '');

    expect(notice).toContain('this is the standard text of the licence that it declares');
    expect(notice).toContain('Copyright (c) Ada\n');
  });

  it('refuses a licence that is not accepted, a missing one, and a package without a text and a known standard text', () => {
    install('gpl', { name: 'gpl', version: '1.0.0', license: 'GPL-3.0' }, 'text');
    install('none', { name: 'none', version: '1.0.0' }, 'text');
    install('isc', { name: 'isc', version: '1.0.0', license: 'ISC' });

    expect(() => noticeOfBundle(root, [moduleOf('gpl')], '')).toThrow('gpl 1.0.0 is in the web UI bundle, and licences/about.toml does not accept its licence "GPL-3.0"');
    expect(() => noticeOfBundle(root, [moduleOf('none')], '')).toThrow('does not accept its licence null');
    expect(() => noticeOfBundle(root, [moduleOf('isc')], '')).toThrow('isc 1.0.0 ships no licence text, and no standard text of ISC is here');
  });

  it('refuses a style package that is not installed, and settings without the list', () => {
    expect(() => noticeOfBundle(root, [], "@import 'gone';")).toThrow('no package.json in');
    expect(() => acceptedLicences('targets = []')).toThrow('has no list `accepted`');
  });
});
