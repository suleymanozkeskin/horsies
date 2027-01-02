"""The crates that hold the code of the core: core/tests/fixtures/crates.toml, for the CI scripts.

    python3 -I .github/scripts/core_crates.py packages   the arguments that name each crate for cargo: -p <package> ...
    python3 -I .github/scripts/core_crates.py tests      the same, with the features of the unit tests
    python3 -I .github/scripts/core_crates.py programs   one line for each crate: package, library name and folder, with tabs

Exit codes: 0 printed, 1 the list is not valid (the text names the entry), 2 a wrong call.
"""

from __future__ import annotations

import argparse
import sys
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
CRATE_LIST: Final[str] = 'core/tests/fixtures/crates.toml'


@dataclass(frozen=True, slots=True)
class CoreCrate:
    package: str
    # From the root of the repository.
    folder: str
    test_features: tuple[str, ...]

    @property
    def library(self) -> str:
        """The name of the library, as Rust code and cargo's messages write it."""
        return self.package.replace('-', '_')

    @property
    def root_file(self) -> str:
        return f'{self.folder}/src/lib.rs'


@dataclass(frozen=True, slots=True)
class CrateListRefused:
    entry: str
    cause: str


def read_core_crates(repository: Path) -> tuple[CoreCrate, ...] | CrateListRefused:
    """The crates in the order of the list: at least one, each package and each folder once."""
    try:
        document = tomllib.loads((repository / CRATE_LIST).read_text(encoding='utf-8'))
    except (OSError, tomllib.TOMLDecodeError) as error:
        return CrateListRefused(CRATE_LIST, str(error))
    crates: list[CoreCrate] = []
    for index, entry in enumerate(document.get('crate', [])):
        match entry:
            case {'package': str(package), 'folder': str(folder), 'test_features': list(features), **rest} if not rest:
                if not all(isinstance(feature, str) for feature in features):
                    return CrateListRefused(package, 'test_features is a list of texts')
                crates.append(CoreCrate(package, folder, tuple(features)))
            case _:
                return CrateListRefused(f'entry {index + 1}', 'it has package, folder and test_features, and nothing else')
    if not crates:
        return CrateListRefused(CRATE_LIST, 'it names no crate')
    for names in ([crate.package for crate in crates], [crate.folder for crate in crates]):
        for name in names:
            if names.count(name) > 1:
                return CrateListRefused(name, 'it stands twice in the list')
    return tuple(crates)


def package_arguments(crates: Sequence[CoreCrate]) -> str:
    return ' '.join(f'-p {crate.package}' for crate in crates)


def unit_test_arguments(crates: Sequence[CoreCrate]) -> str:
    """The arguments of `cargo test` for the unit tests of `crates`. No argument holds a space."""
    features = ','.join(f'{crate.package}/{feature}' for crate in crates for feature in crate.test_features)
    return package_arguments(crates) + (f' --features {features}' if features else '')


def main() -> int:
    parser = argparse.ArgumentParser(description='Print the crates of the core.')
    parser.add_argument('form', choices=('packages', 'tests', 'programs'))
    form = parser.parse_args().form
    crates = read_core_crates(REPOSITORY)
    if isinstance(crates, CrateListRefused):
        print(f'::error::{CRATE_LIST}: {crates.entry}: {crates.cause}', file=sys.stderr)
        return 1
    match form:
        case 'packages':
            print(package_arguments(crates))
        case 'tests':
            print(unit_test_arguments(crates))
        case _:
            print('\n'.join(f'{crate.package}\t{crate.library}\t{crate.folder}' for crate in crates))
    return 0


if __name__ == '__main__':
    sys.exit(main())
