# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live test of the placement group of a run id, through the public calls: a keyed send takes the group of its key,
and a rerun the group of its source. The group is bits 50 to 61 of an id; the test computes the key digest itself."""

from __future__ import annotations

import asyncio
import hashlib
import pathlib
import struct
import time
from typing import Final

import pytest

import perennial
from tests.e2e import integration_behaviour_apps as apps
from tests.e2e.test_cluster_live import ID_RANGE_WAIT_SECONDS, _locator, _sent, _wait_for_workers
from tests.e2e.test_six_programs_live_worker import _id_range_not_open, _producer, _running_worker
from tests.e2e.test_task_processes_live import _end

TASK_KEY_DOMAIN: Final = b'perennial:0.9:idem:task'
"""The domain of the key digest of a task send (`DOMAIN_TASK_IDEMPOTENCY_KEY` of the core)."""


def _key_digest(domain: bytes, parts: list[bytes]) -> int:
    """The 128-bit key digest, written out from the framing of the core: SHA-256 over the length-prefixed domain and
    parts, its first 16 bytes."""
    hasher = hashlib.sha256()
    hasher.update(struct.pack('>Q', len(domain)))
    hasher.update(domain)
    hasher.update(struct.pack('>Q', len(parts)))
    for part in parts:
        hasher.update(struct.pack('>Q', len(part)))
        hasher.update(part)
    return int.from_bytes(hasher.digest()[:16], 'big')


def _group(bits: int) -> int:
    """The placement group of a 128-bit id or digest: its bits 50 to 61."""
    return (bits >> 50) & 0xFFF


async def _sent_keyed(
    app: perennial.AsyncPerennial, key: str, path: pathlib.Path
) -> perennial.TaskRunRef[apps.Token, int, apps.Boom]:
    """The run of a keyed send; a send that meets `ID_RANGE_NOT_OPEN` is made again for up to
    `ID_RANGE_WAIT_SECONDS`."""
    deadline = time.monotonic() + ID_RANGE_WAIT_SECONDS
    while True:
        sent = await app.send_keyed(
            apps.fail_reporting_origin,
            apps.Token(path=str(path), token=key, seconds=0),
            key=perennial.Once.forever(key),
        )
        if isinstance(sent, perennial.Sent):
            return sent.run
        assert _id_range_not_open(sent) and time.monotonic() < deadline, sent
        await asyncio.sleep(0.2)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_keyed_send_takes_the_group_of_its_key_and_a_rerun_the_group_of_its_source_on_a_live_worker(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'groups'
    async with _running_worker(_locator('ig_one_child_app'), db_url):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            for key in ('inv-42', 'k\u00e9y-\u00fc'):
                run = await _sent_keyed(app, key, path)
                digest = _key_digest(TASK_KEY_DOMAIN, [b'ig_fail_reporting_origin', key.encode()])
                assert _group(run.id._uuid.int) == _group(digest), (key, run.id._uuid)
            source = await _sent(app, apps.fail_reporting_origin, apps.Token(path=str(path), token='source', seconds=0))
            await _end(app, source)
            rerun = await app.rerun(source, reason='in the group of its source')
            assert isinstance(rerun, perennial.Rerun), rerun
            assert _group(rerun.run.id._uuid.int) == _group(source.id._uuid.int), (source.id._uuid, rerun.run.id._uuid)
