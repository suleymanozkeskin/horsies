"""The URL of the database through a fault proxy (`database_urls.proxy_url`)."""

from __future__ import annotations

from tests.e2e.history.long_run.database_urls import proxy_url


def test_the_url_through_a_proxy_keeps_the_user_the_password_the_database_and_the_other_options() -> None:
    url = proxy_url('postgresql://perennial:secret@db.example:6543/runs?application_name=hc&sslmode=require', 7001)
    assert url == 'postgresql://perennial:secret@127.0.0.1:7001/runs?application_name=hc&sslmode=disable'


def test_the_url_through_a_proxy_of_a_url_with_no_password_and_no_options() -> None:
    assert proxy_url('postgresql://postgres@127.0.0.1:55433/postgres', 7002) == 'postgresql://postgres@127.0.0.1:7002/postgres?sslmode=disable'


def test_the_url_through_a_proxy_of_a_url_with_no_user() -> None:
    assert proxy_url('postgresql://127.0.0.1/postgres', 7003) == 'postgresql://127.0.0.1:7003/postgres?sslmode=disable'
