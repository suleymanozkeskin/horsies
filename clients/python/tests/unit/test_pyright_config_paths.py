"""`pyrightconfig.clean.json` names only paths that exist, and it covers the whole package.

Pyright skips a path of `include` that does not exist and says nothing, so a config that names moved files checks
nothing. The config must name the `perennial` package and every path must exist.
"""

from __future__ import annotations

import json
from pathlib import Path

CLIENT_FOLDER = Path(__file__).resolve().parents[2]
CLEAN_CONFIG = CLIENT_FOLDER / 'pyrightconfig.clean.json'
PACKAGE_PATH = 'perennial'


def included_paths(config_file: Path) -> list[str]:
    """The `include` list of the pyright config `config_file`."""
    config = json.loads(config_file.read_text(encoding='utf-8'))
    included = config['include']
    assert isinstance(included, list)
    return [str(path) for path in included]  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]  # SAFETY: the included paths come from untyped config data


def missing_paths(config_file: Path) -> list[str]:
    """The paths of `include` that do not exist, relative to the folder of the config."""
    return [path for path in included_paths(config_file) if not (config_file.parent / path).exists()]


def test_every_path_of_the_clean_config_exists() -> None:
    assert missing_paths(CLEAN_CONFIG) == []


def test_the_clean_config_covers_the_whole_package() -> None:
    assert PACKAGE_PATH in included_paths(CLEAN_CONFIG)


def test_the_check_finds_a_path_that_does_not_exist(tmp_path: Path) -> None:
    config = tmp_path / 'pyrightconfig.json'
    _ = (tmp_path / 'real.py').write_text('x = 1\n', encoding='utf-8')
    _ = config.write_text(json.dumps({'include': ['real.py', 'moved.py']}), encoding='utf-8')
    assert missing_paths(config) == ['moved.py']
