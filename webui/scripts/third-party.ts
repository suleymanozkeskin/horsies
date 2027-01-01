// The notice for the npm code in the build of the web UI: which packages the bundle holds, with their licence texts.
// `vite.config.ts` runs it at each build, and `write-core-dist.mjs` puts the file into the core.

import { existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';

import type { Plugin } from 'vite';

/** The file of the notice in webui/. Ignored by git: the committed copy is core/THIRD_PARTY_LICENSES. */
export const NOTICE_FILE = 'third-party-licences.txt';

/** Where a licence text comes from. */
type TextSource =
  /** The files of the package itself. */
  | { kind: 'OWN' }
  /** The package ships no text: another version of the same package does. */
  | { kind: 'OTHER_VERSION'; version: string }
  /** No version here ships a text: the standard text of the licence that `package.json` declares, with its author. */
  | { kind: 'STANDARD_TEXT' };

export interface BundledPackage {
  name: string;
  version: string;
  licence: string;
  text: string;
  source: TextSource;
}

const LICENCE_FILE = /^(licen[cs]e|copying|notice)/i;
const NODE_MODULES = 'node_modules/';

/** The code that the build tools add themselves. Its module names have no path, only this start. */
const OF_THE_BUILD_TOOLS = { '\0vite/': 'vite', '\0rolldown/': 'rolldown' } as const;

/**
 * The folder of the package that owns the module `id`, or null for a file of this repository. `root` holds the
 * `node_modules` of the build tools. Pure.
 */
export function packageFolderOf(root: string, id: string): string | null {
  for (const [start, tool] of Object.entries(OF_THE_BUILD_TOOLS)) {
    if (id.startsWith(start)) {
      return path.join(root, 'node_modules', tool);
    }
  }
  const file = id.replace(/^\0/, '').split('?')[0]!;
  const at = file.lastIndexOf(NODE_MODULES);
  if (at < 0) {
    return null;
  }
  const inside = file.slice(at + NODE_MODULES.length).split('/');
  const name = inside.slice(0, inside[0]!.startsWith('@') ? 2 : 1).join('/');
  return file.slice(0, at + NODE_MODULES.length) + name;
}

/** The packages whose style sheets `css` imports by name. Tailwind inlines them, so the bundle does not list them. Pure. */
export function importedStylePackages(css: string): string[] {
  return [...css.matchAll(/@import\s+['"]([^'"]+)['"]/g)]
    .map(([, target]) => target!)
    .filter(target => !target.startsWith('.') && !target.startsWith('/'))
    .map(target => target.split('/').slice(0, target.startsWith('@') ? 2 : 1).join('/'));
}

/** The licences that `licences/about.toml` accepts. Pure. */
export function acceptedLicences(toml: string): ReadonlySet<string> {
  const list = /^accepted = \[([^\]]*)\]/m.exec(toml)?.[1];
  if (list === undefined) {
    throw new Error('licences/about.toml has no list `accepted`');
  }
  return new Set([...list.matchAll(/"([^"]+)"/g)].map(([, name]) => name!));
}

interface Manifest {
  name: string;
  version: string;
  license?: unknown;
  author?: string | { name?: string };
}

const manifestOf = (folder: string): Manifest => JSON.parse(readFileSync(path.join(folder, 'package.json'), 'utf8')) as Manifest;

/** Vite's file goes on with the licences of the tools inside Vite. None of them is in a bundle that Vite makes. */
const LICENCES_OF_THE_TOOLS = '\n# Licenses of bundled dependencies\n';

/** The licence files of the package in `folder`, joined in the order of their names; null when it ships none. */
function ownText(folder: string): string | null {
  const files = readdirSync(folder).filter(file => LICENCE_FILE.test(file)).sort();
  return files.length === 0 ? null : files.map(file => cleaned(readFileSync(path.join(folder, file), 'utf8').split(LICENCES_OF_THE_TOOLS)[0]!)).join('\n\n');
}

/** One form for every text: no carriage return, no space at a line end, no empty line at the start or the end. Pure. */
const cleaned = (text: string): string => text.replaceAll('\r', '').replace(/[ \t]+$/gm, '').replace(/^\n+|\s+$/g, '');

const MIT_CONDITIONS = `Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.`;

/** The standard text of the licence of `manifest`. Only MIT is known here: another one stops the build. Pure. */
function standardText({ name, version, license, author }: Manifest): string {
  if (license !== 'MIT') {
    throw new Error(`${name} ${version} ships no licence text, and no standard text of ${String(license)} is here`);
  }
  const holder = (typeof author === 'string' ? author : author?.name)?.replace(/\s*[<(].*$/, '') ?? `the authors of ${name}`;
  return `MIT License\n\nCopyright (c) ${holder}\n\n${MIT_CONDITIONS}`;
}

/** The folders of every installed copy of the package `name` below `root`. */
function copiesOf(root: string, name: string): string[] {
  return readdirSync(path.join(root, 'node_modules'), { recursive: true, encoding: 'utf8' })
    .filter(entry => entry === `${name}/package.json` || entry.endsWith(`/node_modules/${name}/package.json`))
    .map(entry => path.join(root, 'node_modules', path.dirname(entry)));
}

/** The facts of the package in `folder`. A licence outside `accepted`, or none, throws. */
export function describe(root: string, folder: string, accepted: ReadonlySet<string>): BundledPackage {
  const manifest = manifestOf(folder);
  const { name, version, license } = manifest;
  if (typeof license !== 'string' || !accepted.has(license)) {
    throw new Error(`${name} ${version} is in the web UI bundle, and licences/about.toml does not accept its licence ${JSON.stringify(license ?? null)}`);
  }
  const own = ownText(folder);
  if (own !== null) {
    return { name, version, licence: license, text: own, source: { kind: 'OWN' } };
  }
  const others = copiesOf(root, name)
    .map(copy => ({ manifest: manifestOf(copy), text: ownText(copy) }))
    .filter(copy => copy.text !== null && copy.manifest.license === license)
    .sort((a, b) => (a.manifest.version < b.manifest.version ? -1 : 1));
  const other = others.at(-1);
  return other === undefined
    ? { name, version, licence: license, text: standardText(manifest), source: { kind: 'STANDARD_TEXT' } }
    : { name, version, licence: license, text: other.text!, source: { kind: 'OTHER_VERSION', version: other.manifest.version } };
}

function sourceNote({ name, version, source }: BundledPackage): string {
  switch (source.kind) {
    case 'OWN':
      return `${name} ${version}`;
    case 'OTHER_VERSION':
      return `${name} ${version} (the package ships no text; this is the text of its version ${source.version})`;
    case 'STANDARD_TEXT':
      return `${name} ${version} (the package ships no text; this is the standard text of the licence that it declares)`;
  }
}

const byText = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);

/** The notice for `packages`: the list, then each different text one time under the packages that have it. Pure. */
export function noticeOf(packages: readonly BundledPackage[]): string {
  const sorted = [...new Map(packages.map(each => [`${each.name} ${each.version}`, each])).entries()].sort(([a], [b]) => byText(a, b)).map(([, each]) => each);
  const texts = new Map<string, BundledPackage[]>();
  for (const each of sorted) {
    texts.set(each.text, [...(texts.get(each.text) ?? []), each]);
  }
  const list = sorted.map(({ name, version, licence }) => `${name} ${version}: ${licence}`);
  const parts = [...texts].map(([text, holders]) => `${'-'.repeat(80)}\n${holders.map(sourceNote).join('\n')}\n\n${text}`);
  return ['Packages of the npm registry whose code or styles are in the web UI', '', ...list, '', parts.join('\n\n'), ''].join('\n');
}

/** The notice for the bundle that holds the modules `ids` and the styles of `css`, with the packages below `root`. */
export function noticeOfBundle(root: string, ids: Iterable<string>, css: string): string {
  const accepted = acceptedLicences(readFileSync(path.join(root, '../licences/about.toml'), 'utf8'));
  const styles = importedStylePackages(css).map(name => path.join(root, 'node_modules', name));
  const folders = new Set([...[...ids].map(id => packageFolderOf(root, id)).filter(folder => folder !== null), ...styles]);
  const missing = [...folders].filter(folder => !existsSync(path.join(folder, 'package.json')));
  if (missing.length > 0) {
    throw new Error(`no package.json in ${missing.join(', ')}`);
  }
  return noticeOf([...folders].map(folder => describe(root, folder, accepted)));
}

/** Writes the notice of each build of the page into `NOTICE_FILE`. A package with a licence that is not accepted stops the build. */
export function thirdPartyNotice(root: string): Plugin {
  return {
    name: 'third-party-notice',
    apply: 'build',
    generateBundle(_options, bundle) {
      const ids = Object.values(bundle).flatMap(output => (output.type === 'chunk' ? output.moduleIds : []));
      const css = readFileSync(path.join(root, 'src/styles/app.css'), 'utf8');
      writeFileSync(path.join(root, NOTICE_FILE), noticeOfBundle(root, ids, css));
    },
  };
}
