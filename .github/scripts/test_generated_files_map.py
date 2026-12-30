"""scripts/generated_files.toml has one row for each part of scripts/write_generated_files.sh, and a change starts the right parts."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts'))

import generated_files_map as files_map  # noqa: E402  # the folder of the module is no package

SCRIPT = ROOT / 'scripts/write_generated_files.sh'
CORE_FILE = 'core/durable/src/durable/inline_step.rs'


def parts_of_the_script() -> list[str]:
    return subprocess.run(['bash', str(SCRIPT), '--list'], capture_output=True, text=True, check=True).stdout.splitlines()


class TheMap(unittest.TestCase):
    rows = files_map.rows_of(files_map.MAP.read_text())

    def started_by(self, *changed: str) -> set[str]:
        """The parts of [reads] that a change of these files starts."""
        return {
            part
            for part, row in self.rows.items()
            if isinstance(row, files_map.Reads) and files_map.verdict(row, list(changed)).startswith('run ')
        }

    def test_each_part_has_one_row_and_each_row_a_part(self) -> None:
        parts = parts_of_the_script()
        self.assertEqual(len(parts), len(set(parts)), 'two parts have one name')
        self.assertEqual(set(parts), set(self.rows))

    def test_each_path_of_a_row_is_there(self) -> None:
        tracked = subprocess.run(['git', '-C', str(ROOT), 'ls-files'], capture_output=True, text=True, check=True).stdout.splitlines()
        for part, row in self.rows.items():
            if isinstance(row, files_map.Reads):
                for glob in row.globs:
                    pattern = files_map.pattern_of(glob)
                    self.assertTrue(any(map(pattern.fullmatch, tracked)), f'{part}: no tracked file matches {glob}')

    def test_a_change_of_a_page_starts_no_part_that_compiles(self) -> None:
        self.assertEqual(self.started_by('website/src/content/docs/cli.md', 'CHANGELOG.md'), set())

    def test_a_change_of_the_core_starts_each_part_that_contains_it(self) -> None:
        self.assertEqual(
            self.started_by(CORE_FILE),
            {
                'the catalogs of the Python client',
                'the catalogs of the TypeScript client',
                'the wire answers and the refusals',
                'the event fixtures',
                'the contract of the web pages',
                'the public surface of the core',
                'the snapshot of the metric catalog',
                'the contract snapshot',
                'the outcomes of the wire answers',
            },
        )
        self.assertEqual(self.started_by('Cargo.lock'), self.started_by(CORE_FILE))

    def test_a_hand_edit_of_a_generated_file_starts_its_program(self) -> None:
        for path, part in {
            'clients/python/perennial/_catalog/catalog.py': 'the catalogs of the Python client',
            'clients/python/perennial/_core.pyi': 'the catalogs of the Python client',
            'clients/typescript/perennial/src/engine/reason_codes.ts': 'the catalogs of the TypeScript client',
            'webui/src/types/server-codes.ts': 'the contract of the web pages',
            'core/contract/contract.snapshot': 'the contract snapshot',
            'core/webui-dist/index.html': 'the build of the web UI',
            'core/tests/fixtures/wire_answers/outcomes.jsonl': 'the outcomes of the wire answers',
            'website/src/content/docs/tasks/errors.md': 'the errors page of the Python client',
        }.items():
            with self.subTest(path):
                self.assertIn(part, self.started_by(path))


class TheRows(unittest.TestCase):
    def refused(self, text: str) -> str:
        with self.assertRaises(files_map.MapError) as raised:
            files_map.rows_of(text)
        return str(raised.exception)

    def test_a_part_with_two_rows_is_refused(self) -> None:
        self.assertIn("'a'", self.refused('[sets]\n[always]\nparts = ["a", "a"]\n[reads]\n'))
        self.assertIn("'a'", self.refused('[sets]\n[always]\nparts = ["a"]\n[reads]\na = ["x"]\n'))

    def test_an_unknown_set_and_an_empty_row_are_refused(self) -> None:
        self.assertIn("'@gone'", self.refused('[sets]\n[always]\nparts = []\n[reads]\na = ["@gone"]\n'))
        self.assertIn('would never run', self.refused('[sets]\n[always]\nparts = []\n[reads]\na = []\n'))

    def test_the_stars_of_a_path(self) -> None:
        for glob, path, matches in (
            ('core/**', 'core/src/lib.rs', True),
            ('core/**', 'website/core/a.md', False),
            ('spec/**/gen.py', 'spec/gen.py', True),
            ('spec/**/gen.py', 'spec/rust/tools/gen.py', True),
            ('spec/*.toml', 'spec/model/a.toml', False),
            ('a.toml', 'aXtoml', False),
        ):
            with self.subTest(glob=glob, path=path):
                self.assertEqual(files_map.pattern_of(glob).fullmatch(path) is not None, matches)


class ARun(unittest.TestCase):
    """The program in a small tree of its own: what a part changes counts for the next ones."""

    def setUp(self) -> None:
        made = tempfile.TemporaryDirectory()
        self.addCleanup(made.cleanup)
        self.tree, self.state = Path(made.name) / 'tree', Path(made.name) / 'state'
        self.state.mkdir()
        (self.tree / 'core').mkdir(parents=True)
        (self.tree / 'core/codes.rs').write_text('1')
        (self.tree / 'changed').write_text('CHANGELOG.md\n')
        self.call('begin', str(self.state), 'changed')

    def call(self, *arguments: str) -> str:
        done = subprocess.run([sys.executable, '-I', str(files_map.__file__), *arguments], cwd=self.tree, capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)
        return done.stdout

    def answer(self) -> str:
        return self.call('asks', str(self.state), 'the event fixtures')

    def test_a_file_that_a_part_changed_starts_a_later_part(self) -> None:
        self.assertTrue(self.answer().startswith('skip '))
        (self.tree / 'core/codes.rs').write_text('2')
        self.call('ran', str(self.state))
        self.assertEqual(self.answer(), 'run core/codes.rs matches core/**\n')

    def test_a_file_that_a_part_wrote_with_the_same_content_starts_nothing(self) -> None:
        (self.tree / 'core/codes.rs').unlink()
        (self.tree / 'core/codes.rs').write_text('1')
        self.call('ran', str(self.state))
        self.assertTrue(self.answer().startswith('skip '))

    def test_a_file_that_a_part_removed_or_made_starts_a_later_part(self) -> None:
        (self.tree / 'core/codes.rs').unlink()
        self.call('ran', str(self.state))
        self.assertTrue(self.answer().startswith('run core/codes.rs'))

    def test_a_part_with_no_row_is_refused(self) -> None:
        done = subprocess.run([sys.executable, '-I', str(files_map.__file__), 'asks', str(self.state), 'no such part'], cwd=self.tree, capture_output=True, text=True)
        self.assertEqual(done.returncode, 1)
        self.assertIn("'no such part' has no row", done.stderr)


if __name__ == '__main__':
    unittest.main()
