"""The images of the workflows: pinned by digest, and one PostgreSQL image for each major.

A registry can refuse a pull of a GitHub runner, and a job with a refused service image fails before its first step. Docker Hub
did so ("Request blocked"), and so did its mirror public.ecr.aws ("Data limit exceeded"). So each image of
.github/image-copies.json comes from the copy that copy-images.yml makes on ghcr.io. From Docker Hub comes only Ubuntu, for the
images that the fault suites build.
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
# The files that name a copy: the workflows, the fixtures, and the lists of the images of the package checks.
USERS_OF_COPIES = [
    *WORKFLOWS, *FIXTURES, ROOT / '.github/release-platforms.json', ROOT / 'clients/typescript/tests/packages/matrix.ts',
]


def images_of(text: str) -> list[str]:
    """The images that the text names as `image:`, `FROM` or `..._IMAGE:`, without a value that a run computes."""
    found: list[str] = re.findall(r'^\s*(?:image:|FROM|(?!BUILD|NODE|BUN|IMPORT)[A-Z]+_IMAGE:)\s+(\S.*?)\s*$', text, re.MULTILINE)
    return [image for image in found if not image.endswith(':local')]


def resolved(image: str) -> list[str]:
    """An image, or each image that a matrix expression with a table of digests can give."""
    # The digest of the major that the matrix names, or of the first one that the caller names.
    chosen = r"""(?:format\('\{0\}', matrix\.postgres\)|fromJSON\(inputs\.postgres_majors \|\| '\["16"\]'\)\[0\])"""
    table = re.fullmatch(r"(\S+:)\$\{\{ fromJSON\('(\{.*\})'\)\[" + chosen + r"\] \}\}", image)
    return [image] if table is None else [f'{table[1]}{tag}' for tag in re.findall(r'"\d+":"([^"]+)"', table[2])]


@pytest.mark.parametrize('file', [*WORKFLOWS, *FIXTURES], ids=lambda file: str(file.relative_to(ROOT)))
def test_each_image_is_pinned_and_comes_from_a_known_registry(file: Path) -> None:
    for image in (one for written in images_of(file.read_text(encoding='utf-8')) for one in resolved(written)):
        assert PINNED.fullmatch(image), f'{image} has no registry, no tag or no digest'
        assert not image.startswith('docker.io/') or image.startswith('docker.io/library/ubuntu:'), f'{image} has another registry than Docker Hub'
        assert not image.startswith('public.ecr.aws/'), f'{image} comes from a mirror that refused the runners'


def test_the_users_of_the_copies_have_the_images_of_the_list() -> None:
    """The one digest of each listed image, and no other image of a listed name."""
    text = '\n'.join(file.read_text(encoding='utf-8') for file in USERS_OF_COPIES)
    # A shell step can name an image too, so this reads the whole text.
    assert not re.search(r'(?<!perennial/)(?:postgres:(?:1[678]|\$)|python:3)|docker\.io/library/node|edoburu/pgbouncer|oven/bun:\d', text)
    pinned = r'((?:postgres|pgbouncer|bun|node|python):[\w.-]+)'
    used = set(re.findall(rf'perennial/{pinned}@(sha256:[0-9a-f]{{64}})', text))
    used |= {(f'postgres:{tag}', digest) for tag, digest in re.findall(r'"(\d\d)":"\d\d@(sha256:[0-9a-f]{64})"', text)}
    used |= set(re.findall(rf'\["{pinned}", "(sha256:[0-9a-f]{{64}})"\]', text))
    assert used == {(f'{image["copy"].rpartition("/")[2]}:{image["tag"]}', image['digest']) for image in COPIES}
