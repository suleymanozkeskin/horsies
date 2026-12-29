"""copy-images.sh with a stand-in for skopeo, and the rules of copy-images.yml."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

GITHUB = Path(__file__).resolve().parents[1]
MANIFEST = 'the manifest'
DIGEST = f'sha256:{hashlib.sha256(MANIFEST.encode()).hexdigest()}'
IMAGE = {'source': 'docker.io/a/b', 'tag': '1', 'digest': DIGEST, 'copy': 'ghcr.io/c/b'}
# A registry in a folder: `copy` is what the registry of the copies serves, `public` says that it needs no login.
SKOPEO = """#!/usr/bin/env bash
echo "$*" >>"$REGISTRY/calls"
case "$1 $*" in
  copy*) [ ! -e "$REGISTRY/refuses" ] && printf %s "$(cat "$REGISTRY/source")" >"$REGISTRY/copy" ;;
  *--no-creds*) [ -e "$REGISTRY/public" ] && cat "$REGISTRY/copy" ;;
  *) cat "$REGISTRY/copy" ;;
esac
"""


def run(folder: Path, **files: str) -> tuple[int, str, bool]:
    """The exit code, the output, and whether the script copied, with `files` in the registry."""
    skopeo = folder / 'skopeo'
    skopeo.write_text(SKOPEO, encoding='utf-8')
    skopeo.chmod(0o755)
    for name, text in {'source': MANIFEST, **files}.items():
        (folder / name).write_text(text, encoding='utf-8')
    (folder / 'list.json').write_text(json.dumps({'images': [IMAGE]}), encoding='utf-8')
    environment = os.environ | {'PATH': f'{folder}:{os.environ["PATH"]}', 'REGISTRY': str(folder)}
    command = [str(GITHUB / 'scripts/copy-images.sh'), str(folder / 'list.json')]
    ended = subprocess.run(command, env=environment, capture_output=True, text=True, check=False, timeout=30)
    copied = any(line.startswith('copy ') for line in (folder / 'calls').read_text(encoding='utf-8').splitlines())
    return ended.returncode, ended.stdout, copied


def test_a_copy_that_is_there_is_not_pulled_again(tmp_path: Path) -> None:
    assert run(tmp_path, copy=MANIFEST, public='') == (0, f'there    ghcr.io/c/b:1@{DIGEST}\n', False)


def test_a_missing_copy_is_made(tmp_path: Path) -> None:
    assert run(tmp_path, public='') == (0, f'copied   ghcr.io/c/b:1@{DIGEST}\n', True)


@pytest.mark.parametrize('files', [{'refuses': ''}, {'source': 'another manifest'}], ids=['refused', 'another digest'])
def test_an_image_that_is_not_copied_with_its_digest_is_red(tmp_path: Path, files: dict[str, str]) -> None:
    code, output, _ = run(tmp_path, public='', **files)
    assert (code, 'is not copied' in output) == (1, True)


def test_a_private_copy_is_red(tmp_path: Path) -> None:
    code, output, _ = run(tmp_path, copy=MANIFEST)
    assert (code, 'without a login' in output) == (1, True)


def test_the_list_pins_each_image() -> None:
    images = json.loads((GITHUB / 'image-copies.json').read_text(encoding='utf-8'))['images']
    assert len({(image['copy'], image['tag']) for image in images}) == len(images) > 0
    for image in images:
        assert image.keys() == IMAGE.keys()
        assert re.fullmatch(r'sha256:[0-9a-f]{64}', image['digest'])
        assert image['copy'].startswith('ghcr.io/suleymanozkeskin/horsies/')


def test_the_workflow_starts_by_hand_once_a_week_or_when_its_own_file_changes_and_has_no_secret_of_its_own() -> None:
    text = (GITHUB / 'workflows/copy-images.yml').read_text(encoding='utf-8')
    document: dict[Any, Any] = yaml.safe_load(text)
    # YAML 1.1 reads the key `on` as true.
    assert document[True].keys() == {'workflow_dispatch', 'schedule', 'push'}
    assert document[True]['push'] == {'branches': ['program/durable-execution'], 'paths': ['.github/workflows/copy-images.yml']}
    crons = [entry['cron'].split() for entry in document[True]['schedule']]
    # One minute, one hour, any day of the month, any month, one day of the week.
    assert len(crons) == 1 and all(crons[0][at].isdigit() for at in (0, 1, 4)) and crons[0][2:4] == ['*', '*']
    assert 'secrets.' not in text
    assert document['permissions'] == {}
    assert [job['permissions'] for job in document['jobs'].values()] == [{'contents': 'read', 'packages': 'write'}]


def test_the_note_of_the_workflow_names_each_image_of_the_list() -> None:
    # A push starts the copy only when the workflow file changes, so a change of the list has to reach it.
    note = (GITHUB / 'workflows/copy-images.yml').read_text(encoding='utf-8').partition('\non:\n')[0]
    for image in json.loads((GITHUB / 'image-copies.json').read_text(encoding='utf-8'))['images']:
        assert image['copy'].rpartition('/')[2] in note and image['tag'] in note, image


def test_the_postgres_images_of_the_workflows_are_in_the_list() -> None:
    text = '\n'.join(file.read_text(encoding='utf-8') for file in sorted((GITHUB / 'workflows').glob('*.yml')))
    images = json.loads((GITHUB / 'image-copies.json').read_text(encoding='utf-8'))['images']
    listed = {f'{image["tag"]}@{image["digest"]}' for image in images if image['copy'].endswith('/postgres')}
    assert set(re.findall(r'\d\d@sha256:[0-9a-f]{64}', text)) == listed
