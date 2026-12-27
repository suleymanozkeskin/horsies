"""The images of the workflows: pinned by digest, one PostgreSQL image for each major, and none from Docker Hub.

Docker Hub can refuse a pull of a GitHub runner ("Request blocked"), and a job with a refused service image fails before its
first step. The Docker official images have a mirror with the same digests, public.ecr.aws/docker/library, which needs no login.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = sorted((ROOT / '.github/workflows').glob('*.yml'))
# The files that the workflows start or build images from.
FIXTURES = sorted(
    file
    for folder in ('faults', 'clients/python/tests/fixtures', 'crossclient/fixtures')
    for pattern in ('compose*.yaml', 'Dockerfile*')
    for file in (ROOT / folder).rglob(pattern)
)
PINNED = re.compile(r'[\w.-]+\.[\w.-]+/[\w./-]+:[\w.-]+@sha256:[0-9a-f]{64}')
# Not a Docker official image, and its publisher has it on Docker Hub only.
DOCKER_HUB_ONLY = 'docker.io/edoburu/pgbouncer:'


def images_of(text: str) -> list[str]:
    """The images that the text names as `image:`, `FROM` or `..._IMAGE:`, without a value that a run computes."""
    found: list[str] = re.findall(r'^\s*(?:image:|FROM|(?!BUILD|NODE|BUN|IMPORT)[A-Z]+_IMAGE:)\s+(\S.*?)\s*$', text, re.MULTILINE)
    return [image for image in found if not image.endswith(':local')]


def resolved(image: str) -> list[str]:
    """An image, or each image that a matrix expression with a table of digests can give."""
    table = re.fullmatch(r"(\S+:)\$\{\{ fromJSON\('(\{.*\})'\)\[format\('\{0\}', matrix\.postgres\)\] \}\}", image)
    return [image] if table is None else [f'{table[1]}{tag}' for tag in re.findall(r'"\d+":"([^"]+)"', table[2])]


@pytest.mark.parametrize('file', [*WORKFLOWS, *FIXTURES], ids=lambda file: str(file.relative_to(ROOT)))
def test_each_image_is_pinned_and_comes_from_a_registry_that_serves_the_runners(file: Path) -> None:
    for image in (one for written in images_of(file.read_text(encoding='utf-8')) for one in resolved(written)):
        assert PINNED.fullmatch(image), f'{image} has no registry, no tag or no digest'
        assert not image.startswith('docker.io/') or image.startswith(DOCKER_HUB_ONLY), f'{image} comes from Docker Hub'


def test_the_workflows_have_one_postgres_image_for_each_major() -> None:
    text = '\n'.join(file.read_text(encoding='utf-8') for file in WORKFLOWS)
    # A shell step can name an image too, so this reads the whole text.
    assert not re.search(r'(?<![\w/])postgres:(?:\d|\$)', text)
    found = {tag for tag in re.findall(r'(\d\d@sha256:[0-9a-f]{64})', text)}
    assert sorted(tag.partition('@')[0] for tag in found) == ['16', '17', '18']
