import { describe, expect, test } from 'bun:test';
import { renderPage } from './outbox-ddl.mjs';

describe('renderPage', () => {
	test('the page holds the sql verbatim in a sql fence', () => {
		const sql = 'CREATE TABLE IF NOT EXISTS "public".perennial_app_outbox (id int);\n';
		const page = renderPage(sql, 'core/store/src/broker/outbox/app_outbox_install.sql');
		expect(page).toContain('```sql\nCREATE TABLE IF NOT EXISTS "public".perennial_app_outbox (id int);\n```');
		expect(page).toContain('core/store/src/broker/outbox/app_outbox_install.sql');
		expect(page).toContain('replace `"public"` with the quoted schema name');
	});
});
