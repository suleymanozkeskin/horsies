import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { PAGE_PATH, SOURCE_PATH, renderBody, renderPage } from './changelog.mjs';

/** The text of every `## [version]` section of a changelog body, by version. Pure. */
function sectionsOf(text) {
	const headings = [...text.matchAll(/^## \[([^\]]+)\][^\n]*$/gm)];
	const sections = new Map();
	for (let index = 0; index < headings.length; index += 1) {
		const heading = headings[index];
		const next = headings[index + 1];
		sections.set(heading[1], text.slice(heading.index, next === undefined ? undefined : next.index));
	}
	return sections;
}

test('the changelog page equals CHANGELOG.md for every released section', () => {
	const source = readFileSync(SOURCE_PATH, 'utf-8');
	const page = readFileSync(PAGE_PATH, 'utf-8');
	assert.equal(renderPage(source, page), page);
	const body = renderBody(source);
	const pageBody = page.slice(page.indexOf('\n---\n', 4) + 5);
	assert.equal(pageBody, `\n${body}`);
	const pageSections = sectionsOf(pageBody);
	const sourceSections = sectionsOf(source);
	for (const [version, section] of sourceSections) {
		if (version.startsWith('Unreleased')) continue;
		assert.equal(pageSections.get(version), section, version);
	}
});
