"""The images of the workflows: pinned by digest, and one PostgreSQL image for each major.

A registry can refuse a pull of a GitHub runner, and a job with a refused service image fails before its first step. Docker Hub
did so ("Request blocked"), and so did its mirror public.ecr.aws ("Data limit exceeded"). So the PostgreSQL, PgBouncer and Bun
images come from the copies that copy-images.yml makes on ghcr.io. From Docker Hub come only the other Docker official images.
"""

from __future__ import annotations

import json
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
COPIES = json.loads((ROOT / '.github/image-copies.json').read_text(encoding='utf-8'))['images']
# The files that name a copy: the workflows, the fixtures, and the list of the Bun images of the package checks.
USERS_OF_COPIES = [*WORKFLOWS, *FIXTURES, ROOT / 'clients/typescript/tests/packages/matrix.ts']


def images_of(text: str) -> list[str]:
    """The images that the text names as `image:`, `FROM` or `..._IMAGE:`, without a value that a run computes."""
    found: list[str] = re.findall(r'^\s*(?:image:|FROM|(?!BUILD|NODE|BUN|IMPORT)[A-Z]+_IMAGE:)\s+(\S.*?)\s*$', text, re.MULTILINE)
    return [image for image in found if not image.endswith(':local')]


def resolved(image: str) -> list[str]:
    """An image, or each image that a matrix expression with a table of digests can give."""
    table = re.fullmatch(r"(\S+:)\$\{\{ fromJSON\('(\{.*\})'\)\[format\('\{0\}', matrix\.postgres\)\] \}\}", image)
    return [image] if table is None else [f'{table[1]}{tag}' for tag in re.findall(r'"\d+":"([^"]+)"', table[2])]


@pytest.mark.parametrize('file', [*WORKFLOWS, *FIXTURES], ids=lambda file: str(file.relative_to(ROOT)))
def test_each_image_is_pinned_and_comes_from_a_known_registry(file: Path) -> None:
    for image in (one for written in images_of(file.read_text(encoding='utf-8')) for one in resolved(written)):
        assert PINNED.fullmatch(image), f'{image} has no registry, no tag or no digest'
        assert not image.startswith('docker.io/') or image.startswith('docker.io/library/'), f'{image} has another registry than Docker Hub'
        assert not image.startswith('public.ecr.aws/'), f'{image} comes from a mirror that refused the runners'


def test_the_users_of_the_copies_have_the_images_of_the_list() -> None:
    """The one digest of each listed tag, and no other PostgreSQL, PgBouncer or Bun image."""
    text = '\n'.join(file.read_text(encoding='utf-8') for file in USERS_OF_COPIES)
    # A shell step can name an image too, so this reads the whole text.
    assert not re.search(r'(?<!horsies/)postgres:(?:1[678]|\$)|edoburu/pgbouncer|(?<!copy of )oven/bun:', text)
    used = set(re.findall(r'horsies/(?:postgres|pgbouncer):([\w.-]+)@(sha256:[0-9a-f]{64})', text))
    used |= set(re.findall(r'"(\d\d)":"\d\d@(sha256:[0-9a-f]{64})"', text))
    used |= set(re.findall(r'\["([\w.-]+)", "(sha256:[0-9a-f]{64})"\]', text))
    # Node and Python: the copies come first, and their users change when the copies exist.
    in_use = [image for image in COPIES if not image['copy'].endswith(('/node', '/python'))]
    assert used == {(image['tag'], image['digest']) for image in in_use}
