"""The docs page of PgBouncer shows the connect query of the fixture. A test of the core compares the fixture with the settings of the core."""

from __future__ import annotations

from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[4]
PAGE = REPOSITORY / 'website/src/content/docs/troubleshooting/pgbouncer.md'
FIXTURE = REPOSITORY / 'clients/python/tests/fixtures/pgbouncer/pgbouncer-connect-query.ini'


def test_the_page_shows_the_connect_query_of_the_fixture() -> None:
    lines = [line for line in FIXTURE.read_text(encoding='utf-8').splitlines() if 'connect_query' in line and not line.startswith((';', '#'))]
    assert lines
    queries = {line[line.index('connect_query') :] for line in lines}
    page = PAGE.read_text(encoding='utf-8')
    assert [query for query in queries if query not in page] == []
