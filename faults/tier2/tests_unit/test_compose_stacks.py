"""The Compose files of both tiers: one PostgreSQL image, and the repository files that the code in a container reads."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Final

import pytest

from faults.tier2.app.l49_profile import read_core_held_end_byte_bounds
from faults.tier2.tests.test_l49_failover_under_load import (
    L49_ABOVE_BUDGET_SERVICE,
    L49_ALL_WORKER_SERVICES,
    L49_WORKER_APPLICATION_NAMES,
)

REPO_ROOT: Final = Path(__file__).resolve().parents[3]
TIER2_COMPOSE: Final = REPO_ROOT / 'faults' / 'tier2' / 'compose.yaml'
FILES_WITH_A_SERVER: Final = (
    REPO_ROOT / 'faults' / 'tier1' / 'compose.yaml',
    TIER2_COMPOSE,
    REPO_ROOT / 'faults' / 'tier2' / 'postgres' / 'Dockerfile.faketime',
)
POSTGRES_IMAGE_RE: Final = re.compile(r'ghcr\.io/suleymanozkeskin/perennial/postgres:\S+')
CORE_SOURCES_MOUNT: Final = '- ../../core/src:/workspace/core/src:ro'


def _service_block(service: str) -> str:
    """The lines of one service of the tier 2 Compose file."""
    text = TIER2_COMPOSE.read_text(encoding='utf-8')
    match = re.search(rf'^  {re.escape(service)}:\n((?:(?:    .*)?\n)+)', text, re.MULTILINE)
    assert match is not None, f'no service {service} in {TIER2_COMPOSE}'
    return match.group(1)


def test_every_postgres_server_runs_the_same_pinned_image() -> None:
    images = {path: POSTGRES_IMAGE_RE.findall(path.read_text(encoding='utf-8')) for path in FILES_WITH_A_SERVER}

    assert all(images.values()), images
    pinned = {image for found in images.values() for image in found}
    assert len(pinned) == 1, images
    assert re.fullmatch(r'ghcr\.io/suleymanozkeskin/perennial/postgres:\d+@sha256:[0-9a-f]{64}', pinned.pop())


@pytest.mark.parametrize('service', ['runner', L49_ABOVE_BUDGET_SERVICE])
def test_a_container_that_reads_the_core_sources_has_them(service: str) -> None:
    assert CORE_SOURCES_MOUNT in _service_block(service)


def test_the_core_sources_give_the_byte_bounds_of_the_held_ends() -> None:
    bounds = read_core_held_end_byte_bounds(REPO_ROOT)

    assert (bounds.ends_to_exceed - 1) * bounds.per_end_payload_bytes < bounds.held_ends_byte_bound
    assert bounds.ends_to_exceed * bounds.per_end_payload_bytes > bounds.held_ends_byte_bound


@pytest.mark.parametrize('service', L49_ALL_WORKER_SERVICES)
def test_each_failover_worker_connects_with_the_name_that_the_row_reads(service: str) -> None:
    url = re.search(r'^      FAULT_DB_URL: (\S+)$', _service_block(service), re.MULTILINE)

    assert url is not None
    assert url.group(1).endswith(f'application_name={L49_WORKER_APPLICATION_NAMES[service]}')


def test_only_the_above_budget_worker_has_the_isolated_seats() -> None:
    with_setting = [svc for svc in L49_ALL_WORKER_SERVICES if 'FAULT_L49_ABOVE_BUDGET: "1"' in _service_block(svc)]

    assert with_setting == [L49_ABOVE_BUDGET_SERVICE]
