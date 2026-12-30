"""The musl check of the clients (.github/workflows/worker-on-musl.yml) has each musl row, and the versions of the release."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import musl_rows
import pytest
import yaml

WORKFLOWS = musl_rows.REPOSITORY / '.github/workflows'
PLATFORMS: list[dict[str, Any]] = json.loads(musl_rows.PLATFORMS_FILE.read_text(encoding='utf-8'))['platforms']


def workflow(name: str) -> dict[Any, Any]:
    return yaml.safe_load((WORKFLOWS / name).read_text(encoding='utf-8'))


def builds() -> list[dict[str, str]]:
    return [{'name': row['name'], 'node_image': f'node-of-{row["name"]}', 'bun_image': f'bun-of-{row["name"]}'} for row in PLATFORMS]


def test_each_musl_row_is_an_entry_with_its_images_and_its_wheel_policy() -> None:
    rows = musl_rows.musl_rows(PLATFORMS, builds(), '1.95.0')
    assert [(row['name'], row['platform'], row['runner']) for row in rows] == [
        ('linux-musl-x86_64', 'linux-x64-musl', 'ubuntu-latest'),
        ('linux-musl-aarch64', 'linux-arm64-musl', 'ubuntu-24.04-arm'),
    ]
    for row in rows:
        assert row['node_image'] == f'node-of-{row["name"]}'
        assert (row['wheel_policy'], row['rust_toolchain']) == ('musllinux_1_2', '1.95.0')
        assert '/python:3.13-alpine@sha256:' in row['python_image']


def test_a_musl_row_with_no_build_is_an_error() -> None:
    with pytest.raises(KeyError):
        musl_rows.musl_rows(PLATFORMS, [], '1.95.0')


def test_each_field_that_the_jobs_read_is_in_the_matrix() -> None:
    text = (WORKFLOWS / 'worker-on-musl.yml').read_text(encoding='utf-8')
    read = {part.split(' ')[0].split('}')[0] for part in text.split('matrix.')[1:]} - {'outputs'}
    # `needs.rows.outputs.matrix }}` is no field.
    fields = {name for name in read if name.isidentifier()}
    assert fields <= set(musl_rows.musl_rows(PLATFORMS, builds(), '1.95.0')[0])
    assert {'node_image', 'bun_image', 'python_image', 'rust_target', 'wheel_policy'} <= fields


def test_the_versions_are_those_of_the_workflows_that_build_and_test_on_glibc() -> None:
    here = workflow('worker-on-musl.yml')['env']
    assert here['BUILD_MATURIN_VERSION'] == workflow('release.yml')['env']['BUILD_MATURIN_VERSION']
    assert here['TYPESCRIPT_BUN_VERSION'] == workflow('typescript-packages.yml')['env']['TYPESCRIPT_BUN_VERSION']
    assert f'version: {here["UV_VERSION"]}\n' in (WORKFLOWS / 'tests-full.yml').read_text(encoding='utf-8')


def test_only_a_person_starts_the_check() -> None:
    packages = workflow('typescript-packages.yml')
    # YAML 1.1 reads the key `on` as true.
    assert packages[True]['workflow_dispatch']['inputs']['worker_on_musl']['default'] is False
    assert 'inputs' not in packages[True]['workflow_call']
    condition = packages['jobs']['worker-on-musl']['if']
    assert '&& inputs.worker_on_musl &&' in condition
    # Without it, a cancelled macOS build of another addon would skip the check.
    assert '!cancelled()' in condition
