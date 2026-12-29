#!/usr/bin/env bun
/**
 * The changelog page of the docs, generated from the repository CHANGELOG.md.
 *
 * Source: `CHANGELOG.md`. The page keeps its front matter and its body is the
 * text of `CHANGELOG.md` below the `# Changelog` title, byte for byte. Every
 * released section of the page equals the section of `CHANGELOG.md`.
 *
 * Usage:
 *   bun scripts/changelog.mjs          # write the page
 *   bun scripts/changelog.mjs --check  # compare the page; write nothing
 *
 * Exit codes:
 *   0  the page was written, or `--check` found it equal
 *   1  `--check` found the page different from the generated text
 *   2  the source or page cannot be read or written, or an argument is not known
 */

import { readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const WEBSITE_DIRECTORY = join(dirname(fileURLToPath(import.meta.url)), '..');
export const SOURCE_PATH = join(WEBSITE_DIRECTORY, '..', 'CHANGELOG.md');
export const PAGE_PATH = join(WEBSITE_DIRECTORY, 'src', 'content', 'docs', 'changelog.md');

/** The body of the page for `source`: the CHANGELOG text below `# Changelog`. Pure. */
export function renderBody(source) {
	const marker = '\n## [Unreleased]\n';
	const at = source.indexOf(marker);
	if (at < 0) throw new Error('CHANGELOG.md has no ## [Unreleased] section');
	const intro = source.slice(0, at);
	const lines = intro.split('\n');
	if (lines[0] !== '# Changelog') throw new Error('CHANGELOG.md does not start with # Changelog');
	// Drop the title and the blank line after it; keep the rest of the intro.
	const head = lines.slice(2).join('\n').replace(/^\n+/, '').replace(/\n+$/, '');
	return `${head}\n${source.slice(at)}`;
}

/** The page text for `source` and the existing page's front matter. Pure. */
export function renderPage(source, page) {
	const end = page.indexOf('\n---\n', 4);
	if (!page.startsWith('---\n') || end < 0) throw new Error('the changelog page has no front matter');
	const front = page.slice(0, end + 5);
	const body = renderBody(source);
	return `${front}\n${body.endsWith('\n') ? body : `${body}\n`}`;
}

function main() {
	const args = process.argv.slice(2);
	const check = args.includes('--check');
	const unknown = args.filter((arg) => arg !== '--check');
	if (unknown.length > 0) {
		console.error(`changelog: unknown arguments ${unknown.join(' ')}; the only argument is --check`);
		process.exitCode = 2;
		return;
	}
	let source;
	let page;
	try {
		source = readFileSync(SOURCE_PATH, 'utf-8');
		page = readFileSync(PAGE_PATH, 'utf-8');
	} catch (error) {
		console.error(`changelog: cannot read the source or the page: ${String(error)}`);
		process.exitCode = 2;
		return;
	}
	let rendered;
	try {
		rendered = renderPage(source, page);
	} catch (error) {
		console.error(`changelog: ${String(error)}`);
		process.exitCode = 2;
		return;
	}
	if (check) {
		if (page === rendered) {
			console.log('changelog: the page equals CHANGELOG.md');
		} else {
			console.error('changelog: the page differs from CHANGELOG.md; run bun scripts/changelog.mjs');
			process.exitCode = 1;
		}
		return;
	}
	writeFileSync(PAGE_PATH, rendered);
	console.log('changelog: wrote the changelog page from CHANGELOG.md');
}

if (import.meta.main) main();
