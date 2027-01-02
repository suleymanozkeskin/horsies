#!/usr/bin/env bun
/**
 * The three `llms.txt` files of the docs site: a page index for AI agents.
 *
 * Sources:
 * - the `sidebar` of `astro.config.mjs`: the groups, the order, the slugs;
 * - the front matter of each page under `src/content/docs`: `title`, `summary`.
 *
 * Output, one line per page: `- <title> -- <summary> -> /perennial/<slug>/`
 * - `public/llms.txt`: every sidebar group;
 * - `public/rust/llms.txt`: the shared group and the Rust API group;
 * - `public/typescript/llms.txt`: the shared group and the TypeScript API group.
 * A page that an earlier group of the same file lists is not listed again.
 * A page with no summary is listed with its title only. A summary longer than
 * MAX_SUMMARY_CHARACTERS is cut at its last sentence end that fits, or at a word.
 * The files hold no API claim and no date, so they follow the pages.
 *
 * Usage:
 *   bun scripts/llms-txt.mjs          # write the three files
 *   bun scripts/llms-txt.mjs --check  # compare the three files; write nothing
 *
 * Exit codes:
 *   0  the files were written, or `--check` found each file equal to the pages
 *   1  `--check` found a file missing or different from the generated text
 *   2  a sidebar slug has no page, a page has no title, the sidebar cannot be
 *      read, a file cannot be read or written, or an argument is not known
 */

import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const WEBSITE_DIRECTORY = join(dirname(fileURLToPath(import.meta.url)), '..');

export const CONFIG_PATH = join(WEBSITE_DIRECTORY, 'astro.config.mjs');
export const DOCS_DIRECTORY = join(WEBSITE_DIRECTORY, 'src', 'content', 'docs');
export const PUBLIC_DIRECTORY = join(WEBSITE_DIRECTORY, 'public');

/** The URL path of the site; `base` of `astro.config.mjs`. */
const SITE_BASE = '/perennial';

/** A longer summary is cut. The changelog summary has more than 20,000 characters. */
export const MAX_SUMMARY_CHARACTERS = 300;

const SHARED_GROUP_LABEL = 'Shared: Behaviour';

/**
 * @typedef {{ label: string, slug: string }} SidebarPage
 * @typedef {{ label: string, items: readonly SidebarEntry[] }} SidebarGroup
 * @typedef {SidebarPage | SidebarGroup} SidebarEntry
 * @typedef {{ title: string, summary: string | undefined }} PageMeta
 * @typedef {{ kind: 'built', files: ReadonlyMap<string, string> } | { kind: 'refused', cause: string }} BuildOutcome
 */

/**
 * The index of the bracket that closes the bracket at `open`. Skips strings,
 * template text and comments. `-1` when it is not closed. Pure.
 *
 * @param {string} text
 * @param {number} open
 * @returns {number}
 */
function closingBracket(text, open) {
	let depth = 0;
	let index = open;
	while (index < text.length) {
		const character = text[index];
		const pair = text.slice(index, index + 2);
		if (pair === '//') {
			const end = text.indexOf('\n', index);
			if (end === -1) return -1;
			index = end;
		} else if (pair === '/*') {
			const end = text.indexOf('*/', index + 2);
			if (end === -1) return -1;
			index = end + 2;
		} else if (character === "'" || character === '"' || character === '`') {
			index += 1;
			while (index < text.length && text[index] !== character) index += text[index] === '\\' ? 2 : 1;
			index += 1;
		} else {
			if (character === '[') depth += 1;
			if (character === ']') {
				depth -= 1;
				if (depth === 0) return index;
			}
			index += 1;
		}
	}
	return -1;
}

/**
 * The `sidebar` array of the text of `astro.config.mjs`. Pure.
 *
 * @param {string} configText
 * @returns {{ kind: 'read', sidebar: readonly SidebarGroup[] } | { kind: 'refused', cause: string }}
 */
export function readSidebar(configText) {
	const start = configText.search(/\bsidebar:\s*\[/);
	if (start === -1) return { kind: 'refused', cause: 'astro.config.mjs has no `sidebar: [` array' };
	const open = configText.indexOf('[', start);
	const close = closingBracket(configText, open);
	if (close === -1) return { kind: 'refused', cause: 'the `sidebar` array of astro.config.mjs is not closed' };
	try {
		const sidebar = new Function(`return ${configText.slice(open, close + 1)};`)();
		return { kind: 'read', sidebar };
	} catch (error) {
		return { kind: 'refused', cause: `the \`sidebar\` array of astro.config.mjs is not a plain literal: ${error}` };
	}
}

/**
 * The value of a front matter key. Reads a plain scalar, a quoted scalar and a
 * folded or literal block (`>`, `>-`, `|`, `|-`). `undefined` when the key is absent. Pure.
 *
 * @param {readonly string[]} lines the lines between the `---` lines
 * @param {string} key
 * @returns {string | undefined}
 */
function frontMatterValue(lines, key) {
	const index = lines.findIndex((line) => line.startsWith(`${key}:`));
	if (index === -1) return undefined;
	const rest = lines[index].slice(key.length + 1).trim();
	if (/^[>|][+-]?$/.test(rest)) {
		const block = [];
		for (const line of lines.slice(index + 1)) {
			if (line !== '' && !/^\s/.test(line)) break;
			block.push(line.trim());
		}
		return block.filter((line) => line !== '').join(' ');
	}
	const quote = rest[0];
	if ((quote === "'" || quote === '"') && rest.length >= 2 && rest.endsWith(quote)) {
		const inner = rest.slice(1, -1);
		return quote === "'" ? inner.replaceAll("''", "'") : inner.replace(/\\(["\\])/g, '$1');
	}
	return rest;
}

/**
 * The title and summary of the front matter of a page. Pure.
 *
 * @param {string} pageText
 * @returns {{ kind: 'read', meta: PageMeta } | { kind: 'refused', cause: string }}
 */
export function readFrontMatter(pageText) {
	const match = /^---\r?\n([\s\S]*?)\r?\n---/.exec(pageText);
	if (match === null) return { kind: 'refused', cause: 'the page has no front matter' };
	const lines = match[1].split(/\r?\n/);
	const title = frontMatterValue(lines, 'title');
	if (title === undefined || title === '') return { kind: 'refused', cause: 'the page has no title' };
	const summary = frontMatterValue(lines, 'summary');
	return { kind: 'read', meta: { title, summary: summary === '' ? undefined : summary } };
}

/**
 * A summary of at most MAX_SUMMARY_CHARACTERS: whole, or cut at the last
 * sentence end that fits, or else at the last word. Pure.
 *
 * @param {string} summary
 * @returns {string}
 */
export function shortSummary(summary) {
	if (summary.length <= MAX_SUMMARY_CHARACTERS) return summary;
	const head = summary.slice(0, MAX_SUMMARY_CHARACTERS);
	const sentenceEnd = head.lastIndexOf('. ');
	if (sentenceEnd !== -1) return head.slice(0, sentenceEnd + 1);
	return `${head.slice(0, head.lastIndexOf(' '))}...`;
}

/**
 * The URL path of a page. Pure.
 *
 * @param {string} slug
 * @returns {string}
 */
function pagePath(slug) {
	return `${SITE_BASE}/${slug}/`;
}

/**
 * The lines of one sidebar group. A slug in `listed` is skipped. Adds the
 * slugs it lists to `listed`. Fails on a slug that `pages` lacks.
 *
 * @param {SidebarGroup} group
 * @param {ReadonlyMap<string, PageMeta>} pages
 * @param {Set<string>} listed
 * @returns {{ kind: 'lines', lines: string[] } | { kind: 'refused', cause: string }}
 */
function groupLines(group, pages, listed) {
	const lines = [`## ${group.label}`];
	/** @param {SidebarPage} entry */
	const pageLine = (entry) => {
		const meta = pages.get(entry.slug);
		if (meta === undefined) return `the sidebar slug "${entry.slug}" has no page`;
		listed.add(entry.slug);
		const summary = meta.summary === undefined ? '' : ` -- ${shortSummary(meta.summary)}`;
		lines.push(`- ${meta.title}${summary} -> ${pagePath(entry.slug)}`);
		return undefined;
	};
	for (const entry of group.items) {
		if ('slug' in entry) {
			if (listed.has(entry.slug)) continue;
			const cause = pageLine(entry);
			if (cause !== undefined) return { kind: 'refused', cause };
			continue;
		}
		const subLines = [];
		for (const page of entry.items) {
			if (!('slug' in page)) return { kind: 'refused', cause: `the sidebar group "${entry.label}" nests a group` };
			if (listed.has(page.slug)) continue;
			const before = lines.length;
			const cause = pageLine(page);
			if (cause !== undefined) return { kind: 'refused', cause };
			subLines.push(...lines.splice(before));
		}
		if (subLines.length > 0) lines.push(`### ${entry.label}`, ...subLines);
	}
	return { kind: 'lines', lines };
}

/** The text of the docs-and-skills header of each file; states no API fact. */
const HEADERS = Object.freeze({
	python: [
		'# Perennial',
		'> A PostgreSQL-backed task queue, graph and durable function engine for Python, Rust and TypeScript.',
		'> Docs: https://suleymanozkeskin.github.io/perennial/',
		'> Source: https://github.com/suleymanozkeskin/perennial',
		'',
		'## Read the docs locally',
		'Local files cost fewer tokens than web requests. Read them instead of the web pages.',
		'- Python: run `perennial get-docs`. It creates the directory `.perennial-docs/`.',
		'- TypeScript: run `npx perennial get-docs`. It creates the directory `.perennial-docs/`.',
		'- Rust: there is no command. Read the pages below, or the skill files of the crate.',
		'',
		'## Agent skills',
		'Each client ships one skill folder named `perennial`.',
		'- Python: `perennial skills install --target DIR`',
		'- TypeScript: `npx perennial skills install --target DIR`',
		'- Rust: no command. The folder is `clients/rust/perennial/.agents/skills/perennial/` in the source repository.',
	],
	rust: [
		'# Perennial (Rust)',
		'> The Rust client of the Perennial core: a PostgreSQL-backed task queue, graph and durable function engine.',
		'> Docs: https://suleymanozkeskin.github.io/perennial/rust/',
		'> Source: https://github.com/suleymanozkeskin/perennial',
		'',
		'## Read the docs locally',
		'Rust has no command to fetch the docs. Read the pages below on the site.',
		'The Python command `perennial get-docs` and the TypeScript command `npx perennial get-docs` fetch the shared pages.',
		'',
		'## Agent skills',
		'The crate ships one skill folder named `perennial`.',
		'There is no install command. The folder is `clients/rust/perennial/.agents/skills/perennial/` in the source repository.',
	],
	typescript: [
		'# Perennial (TypeScript)',
		'> The TypeScript client of the Perennial core: a PostgreSQL-backed task queue, graph and durable function engine.',
		'> Docs: https://suleymanozkeskin.github.io/perennial/typescript/',
		'> Source: https://github.com/suleymanozkeskin/perennial',
		'',
		'## Read the docs locally',
		'Local files cost fewer tokens than web requests. Read them instead of the web pages.',
		'- Run `npx perennial get-docs`. It creates the directory `.perennial-docs/`.',
		'',
		'## Agent skills',
		'The npm package ships one skill folder named `perennial`.',
		'- Run `npx perennial skills install --target DIR`.',
	],
});

/**
 * The text of the three files. Pure.
 *
 * @param {readonly SidebarGroup[]} sidebar
 * @param {ReadonlyMap<string, PageMeta>} pages the meta of each slug that exists
 * @returns {BuildOutcome} the files keyed by their path under `public/`
 */
export function buildFiles(sidebar, pages) {
	/** @type {ReadonlyArray<readonly [string, keyof typeof HEADERS, (label: string) => boolean]>} */
	const plan = [
		['llms.txt', 'python', () => true],
		['rust/llms.txt', 'rust', (label) => label === SHARED_GROUP_LABEL || label === 'Rust API'],
		['typescript/llms.txt', 'typescript', (label) => label === SHARED_GROUP_LABEL || label === 'TypeScript API'],
	];
	/** @type {Map<string, string>} */
	const files = new Map();
	for (const [path, header, includes] of plan) {
		const listed = new Set();
		const body = [];
		for (const group of sidebar.filter((candidate) => includes(candidate.label))) {
			const outcome = groupLines(group, pages, listed);
			if (outcome.kind === 'refused') return outcome;
			body.push('', ...outcome.lines);
		}
		files.set(path, [...HEADERS[header], ...body, ''].join('\n'));
	}
	return { kind: 'built', files };
}

/**
 * The slugs of a sidebar, in order. Pure.
 *
 * @param {readonly SidebarEntry[]} entries
 * @returns {string[]}
 */
function slugsOf(entries) {
	return entries.flatMap((entry) => ('slug' in entry ? [entry.slug] : slugsOf(entry.items)));
}

/**
 * The meta of every slug of the sidebar, read from the docs directory.
 * Reads files.
 *
 * @param {readonly SidebarGroup[]} sidebar
 * @param {string} docsDirectory
 * @returns {{ kind: 'read', pages: Map<string, PageMeta> } | { kind: 'refused', cause: string }}
 */
export function readPages(sidebar, docsDirectory) {
	/** @type {Map<string, PageMeta>} */
	const pages = new Map();
	for (const slug of slugsOf(sidebar)) {
		if (pages.has(slug)) continue;
		const candidates = ['.md', '.mdx', '/index.md', '/index.mdx'].map((suffix) => join(docsDirectory, `${slug}${suffix}`));
		const path = candidates.find((candidate) => existsSync(candidate));
		if (path === undefined) return { kind: 'refused', cause: `the sidebar slug "${slug}" has no page` };
		const outcome = readFrontMatter(readFileSync(path, 'utf8'));
		if (outcome.kind === 'refused') return { kind: 'refused', cause: `${outcome.cause}: ${path}` };
		pages.set(slug, outcome.meta);
	}
	return { kind: 'read', pages };
}

/** @typedef {{ kind: 'present', text: string } | { kind: 'missing' }} CurrentFile */
/** @typedef {{ path: string, cause: 'missing' | 'different' }} StaleFile */

/**
 * The file at each path under `publicDirectory`, as it is now. Reads files.
 * A file that does not exist is `missing`; any other read error is thrown.
 *
 * @param {readonly string[]} paths the paths under `public/`
 * @param {string} publicDirectory
 * @returns {Map<string, CurrentFile>}
 */
export function readCurrentFiles(paths, publicDirectory) {
	/** @type {Map<string, CurrentFile>} */
	const current = new Map();
	for (const path of paths) {
		const target = join(publicDirectory, path);
		current.set(path, existsSync(target) ? { kind: 'present', text: readFileSync(target, 'utf8') } : { kind: 'missing' });
	}
	return current;
}

/**
 * The files that differ from the generated text, in the order of `files`. Pure.
 *
 * @param {ReadonlyMap<string, string>} files the generated text of each path
 * @param {ReadonlyMap<string, CurrentFile>} current the file of each path as it is now
 * @returns {StaleFile[]}
 */
export function staleFiles(files, current) {
	/** @type {StaleFile[]} */
	const stale = [];
	for (const [path, text] of files) {
		const file = current.get(path) ?? { kind: 'missing' };
		switch (file.kind) {
			case 'missing':
				stale.push({ path, cause: 'missing' });
				break;
			case 'present':
				if (file.text !== text) stale.push({ path, cause: 'different' });
				break;
		}
	}
	return stale;
}

/**
 * Writes the three files, or with `--check` compares them. Exits with 2 and a
 * message on a refusal, and with 1 when `--check` finds a stale file.
 *
 * @returns {void}
 */
function main() {
	/** @param {string} cause @returns {never} */
	const refuse = (cause) => {
		console.error(`llms-txt: ${cause}`);
		process.exit(2);
	};
	const args = process.argv.slice(2);
	const unknown = args.filter((arg) => arg !== '--check');
	if (unknown.length > 0) return refuse(`unknown arguments ${unknown.join(' ')}; the only argument is --check`);
	const check = args.includes('--check');
	const sidebarOutcome = readSidebar(readFileSync(CONFIG_PATH, 'utf8'));
	if (sidebarOutcome.kind === 'refused') return refuse(sidebarOutcome.cause);
	const pagesOutcome = readPages(sidebarOutcome.sidebar, DOCS_DIRECTORY);
	if (pagesOutcome.kind === 'refused') return refuse(pagesOutcome.cause);
	const built = buildFiles(sidebarOutcome.sidebar, pagesOutcome.pages);
	if (built.kind === 'refused') return refuse(built.cause);
	if (check) {
		/** @type {Map<string, CurrentFile>} */
		let current;
		try {
			current = readCurrentFiles([...built.files.keys()], PUBLIC_DIRECTORY);
		} catch (error) {
			return refuse(`cannot read a file under public/: ${String(error)}`);
		}
		const stale = staleFiles(built.files, current);
		if (stale.length === 0) {
			console.log('llms-txt: the three files equal the pages');
			return;
		}
		for (const file of stale) console.error(`llms-txt: public/${file.path} is ${file.cause}`);
		console.error('llms-txt: run bun run llms:generate');
		process.exitCode = 1;
		return;
	}
	for (const [path, text] of built.files) {
		const target = join(PUBLIC_DIRECTORY, path);
		try {
			mkdirSync(dirname(target), { recursive: true });
			writeFileSync(target, text);
		} catch (error) {
			return refuse(`cannot write public/${path}: ${String(error)}`);
		}
	}
}

if (import.meta.main) main();
