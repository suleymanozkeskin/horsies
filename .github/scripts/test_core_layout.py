"""Faults of the core's crates that compile, or that only a build of the full suite shows. Each check reads the source and git.

Each check has a list of exceptions with a reason for each. An exception that nothing needs any more is a fault too.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tomllib
from collections.abc import Iterator, Mapping
from functools import cache
from pathlib import Path

import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPOSITORY / 'scripts'), str(REPOSITORY / 'ci')]

import select_tests  # noqa: E402  # the folder of the module is no package
from move_core_module import Kind, ModuleId, World, read_world  # noqa: E402  # the folder of the module is no package
from rust_gates import Form, Gate, GatedPlace, gate_at, gated_places  # noqa: E402  # the folder of the module is no package

FEATURE = 'test-support'
RUST_CLIENT = 'clients/rust/perennial'


@cache
def world_of(root: Path) -> World:
    return read_world(root)


@cache
def places_of(root: Path) -> dict[str, list[GatedPlace]]:
    return {file: gated_places(source) for file, source in world_of(root).sources.items()}


@cache
def gates_of_files(root: Path) -> dict[str, Gate | None]:
    """The gate over each source file of the core: the narrowest one of the `mod` lines that lead to it."""
    world, places = world_of(root), places_of(root)
    found: dict[str, Gate | None] = {}
    for module in sorted(world.modules, key=lambda one: len(one.path)):
        here = world.modules[module]
        if here.inline:
            continue
        if not module.path:
            found[here.file] = None
            continue
        parent = world.modules[ModuleId(module.crate, module.path[:-1])]
        line = world.lexed[parent.file].tokens[parent.children[module.path[-1]].keyword].start
        above = {found[parent.file], gate_at(places[parent.file], line)}
        found[here.file] = Gate.TEST if Gate.TEST in above else Gate.TEST_SUPPORT if Gate.TEST_SUPPORT in above else None
    return found


def gate_over(root: Path, file: str, at: int) -> Gate | None:
    above = {gates_of_files(root)[file], gate_at(places_of(root)[file], at)}
    return Gate.TEST if Gate.TEST in above else Gate.TEST_SUPPORT if Gate.TEST_SUPPORT in above else None


def manifests(root: Path) -> dict[str, tuple[Path, dict[str, object]]]:
    """The folder and the manifest of each crate of the core, by package."""
    listed = tomllib.loads((root / 'core/tests/fixtures/crates.toml').read_text(encoding='utf-8'))['crate']
    return {
        crate['package']: (root / crate['folder'], tomllib.loads((root / crate['folder'] / 'Cargo.toml').read_text(encoding='utf-8')))
        for crate in listed
    }


def line_of(source: str, at: int) -> int:
    return source.count('\n', 0, at) + 1


def open_faults(faults: Mapping[str, str], exceptions: Mapping[str, str]) -> list[str]:
    """The faults that no exception covers, and the exceptions that cover nothing. Both maps go by the place of the fault."""
    return [
        *(text for place, text in sorted(faults.items()) if place not in exceptions),
        *(f'the exception for {place} covers nothing: remove it' for place in sorted(set(exceptions) - set(faults))),
    ]


# --- Features --------------------------------------------------------------------------------------------------------------------


def features_that_stop(root: Path) -> dict[str, str]:
    """A feature that a crate does not give to a crate below that has it too: the code there stays off, and nothing is red."""
    crates = manifests(root)
    faults: dict[str, str] = {}
    for package, (_folder, manifest) in crates.items():
        features = manifest.get('features', {})
        for feature, gives in features.items():
            for below in manifest.get('dependencies', {}):
                if feature == 'default' or below not in crates or feature not in crates[below][1].get('features', {}):
                    continue
                if f'{below}/{feature}' not in gives:
                    faults[f'{package}/{feature} -> {below}'] = f'the feature {feature} of {package} does not turn on {below}/{feature}'
        given = {gift.removeprefix('dep:') for gives in features.values() for gift in gives}
        for name, wanted in manifest.get('dependencies', {}).items():
            if isinstance(wanted, dict) and wanted.get('optional') and name not in given:
                faults[f'{package} -> {name}'] = f'{package} has the optional dependency {name}, and no feature turns it on'
    return faults


# What code behind the feature needs, by the entry of the feature: the words of the source that use it.
NEEDS_OF_TEST_SUPPORT = {
    'dep:futures': (('futures', '::'),),
    'tokio/test-util': tuple(('tokio', '::', 'time', '::', name) for name in ('pause', 'resume', 'advance')),
}


def needs_that_test_support_misses(root: Path) -> dict[str, str]:
    """Code behind the feature test-support that uses what the feature does not turn on. The dev-dependencies hide it in the crate."""
    world, faults = world_of(root), dict[str, str]()
    for package, (folder, manifest) in manifests(root).items():
        given = manifest.get('features', {}).get(FEATURE)
        if given is None:
            continue
        source = f'{(folder / "src").relative_to(root).as_posix()}/'
        for file in (file for file in world.sources if file.startswith(source)):
            tokens = world.lexed[file].tokens
            for index, token in enumerate(tokens):
                if token.text not in {'futures', 'tokio'} or (index and tokens[index - 1].text == '::'):
                    continue
                for entry, uses in NEEDS_OF_TEST_SUPPORT.items():
                    used = any(tuple(one.text for one in tokens[index : index + len(use)]) == use for use in uses)
                    if used and entry not in given and gate_over(root, file, token.start) is Gate.TEST_SUPPORT:
                        faults.setdefault(f'{package}: {entry}', f'{FEATURE} of {package} does not turn on {entry}: {file}:{line_of(world.sources[file], token.start)} uses it')
    return faults


def test_a_feature_reaches_each_crate_that_has_it() -> None:
    assert open_faults(features_that_stop(REPOSITORY), {}) == []


def test_the_feature_for_shared_test_code_turns_on_what_that_code_uses() -> None:
    assert open_faults(needs_that_test_support_misses(REPOSITORY), {}) == []


# --- Gates ----------------------------------------------------------------------------------------------------------------------


def parts_behind_the_plain_gate(root: Path) -> dict[str, str]:
    """A statement, a field or an arm behind `cfg(test)` in a crate that another crate of the core uses. The tests of that other
    crate build it without the part, so a check in it is off, and nothing is red."""
    crates = manifests(root)
    used = {name for _folder, manifest in crates.values() for name in manifest.get('dependencies', {}) if name in crates}
    faults: dict[str, str] = {}
    for package in used:
        source = f'{(crates[package][0] / "src").relative_to(root).as_posix()}/'
        for file, places in places_of(root).items():
            if not file.startswith(source) or gates_of_files(root)[file] is Gate.TEST:
                continue
            for place in places:
                inside = any(one is not place and one.gate is Gate.TEST and one.start < place.start < one.end for one in places)
                if place.gate is Gate.TEST and place.form is Form.PART and not inside:
                    source_text = world_of(root).sources[file]
                    part = ' '.join(source_text[place.start : place.end].partition(']')[2].split())
                    faults[f'{file}: {part}'] = (
                        f'{file}:{line_of(source_text, place.start)}: use cfg(any(test, feature = "{FEATURE}")): the tests of the crates above need this part'
                    )
    return faults


_COUNTS_FOR_ONE_MODULE = 'It counts for the tests of claim_count_tests only, and that module is closed to the other crates.'
PARTS_WITH_A_REASON = {
    'core/worker/src/worker/from_manifest/serve.rs: super::claim_count_tests::claim_sent(modes);': _COUNTS_FOR_ONE_MODULE,
    'core/worker/src/worker/from_manifest/serve.rs: super::claim_count_tests::step_begins(&woke);': _COUNTS_FOR_ONE_MODULE,
}


def test_no_part_of_a_lower_crate_is_there_for_its_own_tests_only() -> None:
    assert open_faults(parts_behind_the_plain_gate(REPOSITORY), PARTS_WITH_A_REASON) == []


# --- Files that a crate reads ----------------------------------------------------------------------------------------------------

_READS = ('include_str', 'include_bytes', 'include_dir', 'include')


def reads_that_leave_the_crate(root: Path) -> dict[str, str]:
    """A file that a library reads at compile time from outside of its crate. The package has no such file, so it does not build."""
    world, faults = world_of(root), dict[str, str]()
    for package, crate in world.crates.items():
        folder = (root / crate.source).parent
        for file in (file for file in world.sources if file.startswith(f'{crate.source}/')):
            tokens = world.lexed[file].tokens
            for index, token in enumerate(tokens):
                if token.text not in _READS or [one.text for one in tokens[index + 1 : index + 3]] != ['!', '('] or tokens[index + 3].kind is not Kind.TEXT:
                    continue
                path = tokens[index + 3].text.strip('"').replace('$CARGO_MANIFEST_DIR/', '')
                base = folder if '$CARGO_MANIFEST_DIR' in tokens[index + 3].text else (root / file).parent
                read = (base / path).resolve()
                if not read.is_relative_to(folder.resolve()) and gate_over(root, file, token.start) is not Gate.TEST:
                    shown = read.relative_to(root.resolve()).as_posix()
                    faults[f'{file} reads {shown}'] = f'{file}:{line_of(world.sources[file], token.start)} reads {shown}, which is not in the package of {package}'
    return faults


_SHARED_TEST_CODE = 'Shared test code. No released crate, wheel or addon has the feature on (test_released_features.py), and the file stands once.'
READS_WITH_A_REASON = {
    'core/operations/src/operations_test_support/code_sets.rs reads core/tests/fixtures/model/code-sets.toml': _SHARED_TEST_CODE,
    'core/store/src/broker/migrations/tests.rs reads core/contract/contract.snapshot': _SHARED_TEST_CODE,
}


def test_a_library_reads_only_files_of_its_own_package() -> None:
    assert open_faults(reads_that_leave_the_crate(REPOSITORY), READS_WITH_A_REASON) == []


_FILE_NAME = re.compile(r'/?(?:[\w.-]+/)+[\w.-]+\.(?:json|jsonl|toml|sql|txt|md|rs|snapshot|yml|py|ts|tsv)')
_STEPS = re.compile(r'CARGO_MANIFEST_DIR"\)\)?((?:\s*\.(?:join\("[^"]*"\)|parent\(\)|expect\("[^"]*"\)|unwrap\(\)))+)')
_STEP = re.compile(r'\.(?:join\("([^"]*)"\)|(parent)\(\))')


def paths_that_a_test_does_not_find(root: Path) -> dict[str, str]:
    """A text with a path in a Rust file that starts from CARGO_MANIFEST_DIR, where no step of that start leads to a file. A test
    with it is red when it runs, and a landing run does not run each test."""
    faults: dict[str, str] = {}
    folders = [folder for folder, _manifest in manifests(root).values()] + [root / RUST_CLIENT]
    for folder in sorted(folders, key=lambda one: -len(one.parts)):
        for file in sorted([*folder.glob('src/**/*.rs'), *folder.glob('tests/*.rs')]):
            source = file.read_text(encoding='utf-8')
            if 'CARGO_MANIFEST_DIR' not in source:
                continue
            bases = {folder, file.parent, root}
            for steps in _STEPS.findall(source):
                at = folder
                for join, _parent in _STEP.findall(steps):
                    at = at / join if join else at.parent
                    bases.add(at)
            for text in re.findall(r'"([^"\n]*)"', source):
                if _FILE_NAME.fullmatch(text.replace('../', '')) and not any((base / text.lstrip('/')).exists() for base in bases):
                    name = file.relative_to(root).as_posix()
                    faults[f'{name}: {text}'] = f'{name} names {text}, and no folder that it starts from has it'
    return faults


PATHS_WITH_A_REASON = {
    'core/tests/layer_rule.rs: high/mod.rs': 'A file of the made-up tree in a test of the rule.',
    'core/tests/workflow_run_state_writers.rs: workflow_engine/lifecycle/transitions.rs': 'A path from the source folder of its crate.',
    'core/tests/writer_inventory.rs: durable/inline_step.rs': 'A path from the source folder of its crate.',
}


def test_each_path_that_a_rust_test_starts_from_its_crate_leads_to_a_file() -> None:
    assert open_faults(paths_that_a_test_does_not_find(REPOSITORY), PATHS_WITH_A_REASON) == []


# --- Texts and rules that name the source ------------------------------------------------------------------------------------------

_CORE_PATH = re.compile(r'(?<![\w./-])(?:\.\./)*(core/[\w.*/{},?-]*[\w*}])')
_TEXT_FILE = re.compile(r'\.(?:ya?ml|toml|py|pyi|sh|rs|ts|tsx|js|mjs|cjs|json|md|mdx|tsv|cfg|txt)$|Dockerfile$|ignore$|CODEOWNERS$')
# The changelog tells of the past. A lock file is written by its tool. The core names its files from other folders.
_NOT_READ = re.compile(r'^core/|(?:^|/)CHANGELOG|/changelog\.mdx?$|lock(?:\.json|b)?$')


def _named_files(root: Path, tracked: list[str]) -> Iterator[tuple[str, str, int]]:
    for name in tracked:
        if _TEXT_FILE.search(name) and not _NOT_READ.search(name) and (root / name).is_file():
            for number, line in enumerate((root / name).read_text(encoding='utf-8', errors='replace').splitlines(), 1):
                for path in _CORE_PATH.findall(line):
                    yield name, path.rstrip('.,'), number


def core_paths_that_match_nothing(root: Path, tracked: list[str]) -> dict[str, str]:
    """A text outside of core/ that names a file, a folder or a pattern below core/ that is not there. A pattern of a workflow or
    of a list that matches nothing does nothing, and no run is red."""
    known = {'/'.join(name.split('/')[:count]) for name in tracked for count in range(1, name.count('/') + 2)}
    # The Python package has a folder core/ too, and its tests name files from there.
    known |= {name.removeprefix('clients/python/perennial/') for name in known if name.startswith('clients/python/perennial/core/')}
    matched: dict[str, bool] = {}
    faults: dict[str, str] = {}
    for name, path, number in _named_files(root, tracked):
        if path not in matched:
            pattern = _pattern(path) if re.search(r'[*?{]', path) else None
            matched[path] = path in known if pattern is None else any(pattern.fullmatch(one) for one in known)
        if not matched[path]:
            faults.setdefault(f'{name}: {path}', f'{name}:{number} names {path}, and nothing below core/ has that name')
    return faults


def _pattern(glob: str) -> re.Pattern[str]:
    text = ''
    for part in re.split(r'(\*\*/|\*\*|\*|\?|\{[^{}]*\})', glob):
        match part:
            case '**/':
                text += '(?:.*/)?'
            case '**':
                text += '.*'
            case '*':
                text += '[^/]*'
            case '?':
                text += '[^/]'
            case _ if part.startswith('{'):
                text += f'(?:{"|".join(re.escape(one) for one in part[1:-1].split(","))})'
            case _:
                text += re.escape(part)
    return re.compile(text)


# By file: every path that the file names and that is not there has this reason.
_SAMPLES = 'The paths are samples of a test or of a text about the form.'
_REMOVED = 'A comment names the file that a number of the harness came from. The core has no such file any more.'
FILES_WITH_A_REASON = {
    '.github/scripts/group_verify.py': 'The folder of the migrations before 0.9.0: its check of a stale migration has nothing to read.',
    '.github/scripts/test_core_layout.py': _SAMPLES,
    '.github/scripts/test_group_verify.py': _SAMPLES,
    '.github/scripts/test_landing_plan.py': _SAMPLES,
    '.github/scripts/test_move_core_module.py': _SAMPLES,
    'ci/README.md': _SAMPLES,
    'clients/typescript/bridge/src/logging/js_sink.rs': _SAMPLES,
    'clients/typescript/tests/lint/stub-guard.test.ts': _SAMPLES,
    'faults/tests_unit/test_evidence.py': _SAMPLES,
    'faults/tests_unit/test_fault_runner.py': _SAMPLES,
    'faults/tier1/app/config.py': _REMOVED,
    'faults/tier1/harness/l36_helpers.py': _REMOVED,
    'faults/tier1/harness/report.py': _REMOVED,
    'faults/tier1/tests/test_l01_db_outage_at_finalize.py': _REMOVED,
    'faults/tier1/tests/test_l15_web_under_db_failure.py': _REMOVED,
    'faults/tier1/tests/test_l36_finalize_and_phase2_reply_reset.py': _REMOVED,
    'faults/tier1/tests_unit/test_rubric_and_invariants.py': _REMOVED,
    'faults/tier2/harness/verdicts.py': _REMOVED,
    'scripts/move_core_module.py': _SAMPLES,
    'tools/row-rules/generate.py': 'The head of 0002_row_rules.sql. A change of that text changes the checksum of the baseline.',
}


def test_a_text_names_only_paths_of_the_core_that_are_there() -> None:
    listed = subprocess.run(['git', 'ls-files', '-z'], cwd=REPOSITORY, capture_output=True, text=True, check=True).stdout
    faults = core_paths_that_match_nothing(REPOSITORY, [name for name in listed.split('\0') if name])
    by_file = {place.split(': ')[0]: '' for place in faults}
    assert [text for place, text in sorted(faults.items()) if place.split(': ')[0] not in FILES_WITH_A_REASON] == []
    assert sorted(set(FILES_WITH_A_REASON) - set(by_file)) == [], 'these exceptions cover nothing: remove them'


def sources_without_a_rule(root: Path, test_map: select_tests.TestMap) -> dict[str, str]:
    """A source file of the core that no rule of ci/test-map.toml covers. A change of it selects the fallback group only."""
    folders = [folder for folder, _manifest in manifests(root).values()]
    files = [file for folder in folders for ending in ('src/**/*.rs', 'src/**/*.sql', 'baseline/*.sql') for file in folder.glob(ending)]
    names = sorted(file.relative_to(root).as_posix() for file in files)
    selection = select_tests.select_groups(test_map, (), names, frozenset())
    return {name: f'{name} has no rule in ci/test-map.toml' for name in selection.fallback_paths if name}


def test_each_source_file_of_the_core_has_a_rule_in_the_test_map() -> None:
    assert open_faults(sources_without_a_rule(REPOSITORY, select_tests.load_test_map(select_tests.DEFAULT_MAP_PATH)), {}) == []


# --- Each check finds its fault ---------------------------------------------------------------------------------------------------

_LOWER = '#[cfg(any(test, feature = "test-support"))]\npub mod kit;\npub fn run() {\n    let done = 1;\n}\n'
MADE_UP = {
    'core/tests/fixtures/crates.toml': (
        '[[crate]]\npackage = "top"\nfolder = "core"\n[[crate]]\npackage = "low"\nfolder = "core/low"\n'
    ),
    'core/Cargo.toml': '[package]\nname = "top"\n[features]\ntest-support = ["low/test-support"]\n[dependencies]\nlow = { path = "low" }\n',
    'core/src/lib.rs': 'pub mod part;\n',
    'core/src/part.rs': '#[cfg(test)]\nmod tests {\n    const TEXT: &str = include_str!("../../notes.txt");\n}\n',
    'core/low/Cargo.toml': (
        '[package]\nname = "low"\n[features]\ntest-support = ["dep:futures"]\n'
        '[dependencies]\nfutures = { version = "0.3", optional = true }\n'
    ),
    'core/low/src/lib.rs': _LOWER,
    'core/low/src/kit.rs': 'pub fn both() {\n    futures::join!(a, b);\n}\n',
    'core/low/data/row.sql': 'SELECT 1;\n',
    'notes.txt': 'The file core/low/data/row.sql and each core/**/*.rs.\n',
}


def made_up(root: Path, changes: Mapping[str, tuple[str, str]]) -> Path:
    """A small core of two crates with no fault, and with `changes`: for each file an old text and its new one."""
    for name, text in MADE_UP.items():
        old, new = changes.get(name, ('', ''))
        assert old in text, f'{name} has no {old!r}'
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text.replace(old, new) if old else text, encoding='utf-8')
    return root


def all_faults(root: Path) -> list[str]:
    checks = (features_that_stop, needs_that_test_support_misses, parts_behind_the_plain_gate, reads_that_leave_the_crate, paths_that_a_test_does_not_find)
    return [*(fault for check in checks for fault in check(root)), *core_paths_that_match_nothing(root, sorted(MADE_UP))]


def test_a_core_with_no_fault_passes_each_check(tmp_path: Path) -> None:
    assert all_faults(made_up(tmp_path, {})) == []


@pytest.mark.parametrize(
    ('file', 'old', 'new', 'fault'),
    [
        ('core/Cargo.toml', '"low/test-support"', '', 'top/test-support -> low'),
        ('core/low/Cargo.toml', '"dep:futures"', '', 'low -> futures|low: dep:futures'),
        ('core/low/src/kit.rs', 'futures::join!(a, b);', 'tokio::time::pause();', 'low: tokio/test-util'),
        ('core/low/src/lib.rs', '    let done', '    #[cfg(test)]\n    prove();\n    let done', 'core/low/src/lib.rs: prove();'),
        ('core/src/part.rs', '#[cfg(test)]\n', '', 'core/src/part.rs reads notes.txt'),
        ('core/low/src/kit.rs', 'futures::join!(a, b);', 'let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("data/gone.sql");', 'core/low/src/kit.rs: data/gone.sql'),
        ('notes.txt', 'core/**/*.rs', 'core/src/*.sql', 'notes.txt: core/src/*.sql'),
        ('notes.txt', 'data/row.sql', 'data/rows.sql', 'notes.txt: core/low/data/rows.sql'),
    ],
    ids=['a feature that stops', 'a dependency that is off', 'a clock that is off', 'a statement for own tests', 'a read outside', 'a path at run time', 'a pattern', 'a file'],
)
def test_each_fault_is_found(tmp_path: Path, file: str, old: str, new: str, fault: str) -> None:
    assert sorted(all_faults(made_up(tmp_path, {file: (old, new)}))) == fault.split('|')


def test_a_source_file_with_no_rule_is_found(tmp_path: Path) -> None:
    text = 'version = 1\n[fallback]\ngroup = "all"\n[[rules]]\npaths = ["core/src/**"]\ngroups = ["all"]\n'
    text += '[groups.all]\ncommand = "cargo test"\ntimeout_seconds = 1\nrunner = "cargo"\nlane = "cargo"\ntargets = ["a"]\n[smoke]\ngroups = ["all"]\n'
    (tmp_path / 'map.toml').write_text(text, encoding='utf-8')
    found = sources_without_a_rule(made_up(tmp_path, {}), select_tests.load_test_map(tmp_path / 'map.toml'))
    assert list(found) == ['core/low/src/kit.rs', 'core/low/src/lib.rs']


def test_an_exception_that_covers_nothing_is_a_fault() -> None:
    assert open_faults({'a': 'the fault a', 'b': 'the fault b'}, {'a': 'a reason', 'c': 'a reason'}) == [
        'the fault b', 'the exception for c covers nothing: remove it',
    ]
