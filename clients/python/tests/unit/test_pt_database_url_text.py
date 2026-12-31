# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The text of a database url in a refusal: a url with no password stays as it is, a password is masked, and a url
with another scheme or no scheme is refused by its scheme."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import pytest

import perennial


@perennial.task(
    'pt_url_echo',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=5),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _echo(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value)


DEFINITIONS = perennial.Definitions(tasks=(_echo,))


async def _detail_of_a_send_to(url: str) -> str:
    """Nothing listens on port 1 of the machine itself: the send is refused and its detail names the url."""
    created = perennial.AsyncPerennial.create(
        DEFINITIONS, database=perennial.Database(url=url), give_up_after=timedelta(seconds=1)
    )
    assert isinstance(created, perennial.Ok), created
    sent = await created.value.send(_echo, 'x')
    assert isinstance(sent, perennial.NotSent), sent
    assert isinstance(sent.reason, perennial.TransientError), sent
    assert sent.reason.code is perennial.TransientCode.DATABASE_UNREACHABLE
    return sent.reason.detail


@pytest.mark.parametrize(
    'url',
    [
        'postgresql://127.0.0.1:1/db',
        'postgresql://u@127.0.0.1:1/db?application_name=a',
        'postgresql://127.0.0.1:1/db?sslmode=disable&connect_timeout=2',
    ],
    ids=['no_user', 'user_without_password', 'query_parameters'],
)
def test_a_url_with_no_password_appears_in_the_refusal_as_it_is(url: str) -> None:
    detail = asyncio.run(_detail_of_a_send_to(url))
    assert f'connecting to {url} failed' in detail, detail


def test_a_password_of_the_url_is_masked_and_the_rest_of_the_url_is_kept() -> None:
    detail = asyncio.run(_detail_of_a_send_to('postgresql://u:secretpw@127.0.0.1:1/db?sslmode=disable'))
    assert 'connecting to postgresql://u:***@127.0.0.1:1/db?sslmode=disable failed' in detail, detail
    assert 'secretpw' not in detail


# --- a url that is not a url of PostgreSQL ------------------------------------------------------------------------


def _only_problem(url: str) -> tuple[perennial.CheckProblemCode, str, str]:
    created: Any = perennial.AsyncPerennial.create(DEFINITIONS, database=perennial.Database(url=url))
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    (problem,) = created.error.problems
    return problem.code, problem.subject.text, problem.detail


@pytest.mark.parametrize(
    'url',
    ['mysql+pymysql://u:secretpw@h/db', 'sqlite:///tmp/test.db', 'mongodb://u:secretpw@h/db'],
    ids=['mysql_with_a_driver', 'sqlite', 'mongodb'],
)
def test_a_url_of_another_database_is_refused_naming_its_scheme_and_never_the_password(url: str) -> None:
    code, subject, detail = _only_problem(url)
    assert code is perennial.CheckProblemCode.DATABASE_URL_MALFORMED and subject == 'database'
    scheme = url.split('://', 1)[0]
    assert f'scheme "{scheme}"' in detail, detail
    assert 'secretpw' not in detail


@pytest.mark.parametrize(
    ('url', 'scheme'),
    [
        ('u:secretpw@h/db', '<no scheme>'),
        ('://u:secretpw@h/db', '<no scheme>'),
        ('', '<no scheme>'),
    ],
    ids=['no_separator', 'empty_scheme', 'empty_text'],
)
def test_a_url_without_a_scheme_is_refused_as_a_url_of_no_scheme_and_never_shows_the_password(
    url: str, scheme: str
) -> None:
    code, subject, detail = _only_problem(url)
    assert code is perennial.CheckProblemCode.DATABASE_URL_MALFORMED and subject == 'database'
    assert f'scheme "{scheme}"' in detail, detail
    assert 'secretpw' not in detail
