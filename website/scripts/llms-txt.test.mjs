import { describe, expect, test } from 'bun:test';
import { MAX_SUMMARY_CHARACTERS, buildFiles, readCurrentFiles, readFrontMatter, readPages, readSidebar, shortSummary, staleFiles } from './llms-txt.mjs';
import { mkdtempSync, mkdirSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const SIDEBAR = [
	{
		label: 'Shared: Behaviour',
		items: [
			{ label: 'Concepts', items: [{ label: 'A', slug: 'concepts/a' }] },
			{ label: 'Q', slug: 'questions' },
		],
	},
	{ label: 'Python API', items: [{ label: 'Tasks', items: [{ label: 'A again', slug: 'concepts/a' }, { label: 'B', slug: 'tasks/b' }] }] },
	{ label: 'Rust API', items: [{ label: 'Overview', slug: 'rust' }] },
	{ label: 'TypeScript API', items: [{ label: 'Overview', slug: 'typescript' }] },
];

const PAGES = new Map([
	['concepts/a', { title: 'Alpha', summary: 'The alpha page.' }],
	['questions', { title: 'Questions', summary: undefined }],
	['tasks/b', { title: 'Beta', summary: 'The beta page.' }],
	['rust', { title: 'Overview', summary: 'The Rust overview.' }],
	['typescript', { title: 'Overview', summary: 'The TypeScript overview.' }],
]);

/** @param {string} text */
function lines(text) {
	return text.split('\n').filter((line) => line.startsWith('- ') && line.includes(' -> /perennial/') || line.startsWith('#'));
}

describe('buildFiles', () => {
	const outcome = buildFiles(SIDEBAR, PAGES);
	if (outcome.kind !== 'built') throw new Error(outcome.cause);

	test('llms.txt lists every group in sidebar order, a repeated page once, a missing summary as the title', () => {
		expect(lines(outcome.files.get('llms.txt') ?? '').filter((line) => !line.startsWith('# ') && !line.startsWith('## Read') && !line.startsWith('## Agent'))).toEqual([
			'## Shared: Behaviour',
			'### Concepts',
			'- Alpha -- The alpha page. -> /perennial/concepts/a/',
			'- Questions -> /perennial/questions/',
			'## Python API',
			'### Tasks',
			'- Beta -- The beta page. -> /perennial/tasks/b/',
			'## Rust API',
			'- Overview -- The Rust overview. -> /perennial/rust/',
			'## TypeScript API',
			'- Overview -- The TypeScript overview. -> /perennial/typescript/',
		]);
	});

	test('the Rust file holds the shared group and the Rust group only', () => {
		const text = outcome.files.get('rust/llms.txt') ?? '';
		expect(text).toContain('## Shared: Behaviour');
		expect(text).toContain('/perennial/rust/');
		expect(text).not.toContain('## Python API');
		expect(text).not.toContain('/perennial/typescript/');
	});

	test('the TypeScript file holds the shared group and the TypeScript group only', () => {
		const text = outcome.files.get('typescript/llms.txt') ?? '';
		expect(text).toContain('/perennial/typescript/');
		expect(text).not.toContain('/perennial/rust/');
	});

	test('the output is the same on a second build', () => {
		const again = buildFiles(SIDEBAR, PAGES);
		expect(again).toEqual(outcome);
	});

	test('a sidebar slug with no page is refused with its slug', () => {
		const pages = new Map(PAGES);
		pages.delete('tasks/b');
		const refused = buildFiles(SIDEBAR, pages);
		expect(refused).toEqual({ kind: 'refused', cause: 'the sidebar slug "tasks/b" has no page' });
	});
});

describe('readFrontMatter', () => {
	test('reads a plain title, a quoted summary and a folded summary', () => {
		const plain = readFrontMatter("---\ntitle: Alpha\nsummary: 'It''s here.'\n---\nBody");
		expect(plain).toEqual({ kind: 'read', meta: { title: 'Alpha', summary: "It's here." } });
		const folded = readFrontMatter('---\ntitle: Beta\nsummary: >-\n  One\n  two.\nrelated: [x]\n---\n');
		expect(folded).toEqual({ kind: 'read', meta: { title: 'Beta', summary: 'One two.' } });
	});

	test('a page with no title is refused', () => {
		expect(readFrontMatter('---\nsummary: Text.\n---\n')).toEqual({ kind: 'refused', cause: 'the page has no title' });
	});

	test('a page with no summary has an undefined summary', () => {
		expect(readFrontMatter('---\ntitle: Gamma\n---\n')).toEqual({ kind: 'read', meta: { title: 'Gamma', summary: undefined } });
	});
});

describe('readPages', () => {
	test('a missing page and a page with no title are refused', () => {
		const directory = mkdtempSync(join(tmpdir(), 'llms-txt-'));
		mkdirSync(join(directory, 'concepts'));
		writeFileSync(join(directory, 'concepts', 'a.md'), '---\nsummary: No title.\n---\n');
		const sidebar = [{ label: 'G', items: [{ label: 'A', slug: 'concepts/a' }] }];
		const noTitle = readPages(sidebar, directory);
		expect(noTitle.kind).toBe('refused');
		expect(noTitle.kind === 'refused' && noTitle.cause).toContain('the page has no title');
		const missing = readPages([{ label: 'G', items: [{ label: 'Z', slug: 'zzz' }] }], directory);
		expect(missing).toEqual({ kind: 'refused', cause: 'the sidebar slug "zzz" has no page' });
	});
});

describe('readSidebar', () => {
	test('reads the array after `sidebar:` with comments and brackets in strings', () => {
		const text = `export default { a: [1], sidebar: [ // note [\n { label: 'X ]', items: [{ label: 'P', slug: 'p' }] }, /* ] */ ], other: 1 };`;
		expect(readSidebar(text)).toEqual({ kind: 'read', sidebar: [{ label: 'X ]', items: [{ label: 'P', slug: 'p' }] }] });
	});

	test('a config with no sidebar is refused', () => {
		expect(readSidebar('export default {};').kind).toBe('refused');
	});
});

describe('shortSummary', () => {
	test('a short summary stays whole and a long one is cut at a sentence end', () => {
		expect(shortSummary('Short.')).toBe('Short.');
		const long = `First sentence. ${'word '.repeat(100)}`;
		expect(shortSummary(long)).toBe('First sentence.');
		expect(shortSummary('x '.repeat(MAX_SUMMARY_CHARACTERS)).length).toBeLessThanOrEqual(MAX_SUMMARY_CHARACTERS + 3);
	});
});

describe('staleFiles', () => {
	const files = new Map([
		['llms.txt', 'all\n'],
		['rust/llms.txt', 'rust\n'],
	]);

	test('files equal to the generated text are not stale', () => {
		const current = new Map([
			['llms.txt', { kind: 'present', text: 'all\n' }],
			['rust/llms.txt', { kind: 'present', text: 'rust\n' }],
		]);
		expect(staleFiles(files, current)).toEqual([]);
	});

	test('a file with another text is different', () => {
		const current = new Map([
			['llms.txt', { kind: 'present', text: 'all\n' }],
			['rust/llms.txt', { kind: 'present', text: 'an old summary\n' }],
		]);
		expect(staleFiles(files, current)).toEqual([{ path: 'rust/llms.txt', cause: 'different' }]);
	});

	test('a file that does not exist is missing', () => {
		const current = new Map([
			['llms.txt', { kind: 'missing' }],
			['rust/llms.txt', { kind: 'present', text: 'rust\n' }],
		]);
		expect(staleFiles(files, current)).toEqual([{ path: 'llms.txt', cause: 'missing' }]);
	});
});

describe('readCurrentFiles', () => {
	test('reads a present file and names an absent one missing', () => {
		const directory = mkdtempSync(join(tmpdir(), 'llms-txt-'));
		mkdirSync(join(directory, 'rust'));
		writeFileSync(join(directory, 'rust', 'llms.txt'), 'rust\n');
		const current = readCurrentFiles(['llms.txt', 'rust/llms.txt'], directory);
		expect(current.get('llms.txt')).toEqual({ kind: 'missing' });
		expect(current.get('rust/llms.txt')).toEqual({ kind: 'present', text: 'rust\n' });
	});
});
