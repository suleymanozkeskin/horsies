"""scripts/generated_files.toml has one row for each part of scripts/write_generated_files.sh, and a change starts the right parts."""

from __future__ import annotations

import os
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
        # The lock file also names the crates of the notices.
        self.assertEqual(self.started_by('Cargo.lock'), self.started_by(CORE_FILE) | {'the licences of third-party code'})

    def test_a_part_that_always_runs_calls_no_cargo(self) -> None:
        # A landing of texts or of a client runs these parts in a place where cargo cannot build.
        lines = SCRIPT.read_text().splitlines()
        for part, row in self.rows.items():
            if isinstance(row, files_map.Always):
                self.assertEqual([line for line in lines if f'"{part}"' in line and 'cargo' in line], [], part)

    def test_a_change_of_the_script_or_of_the_map_starts_every_part(self) -> None:
        every = {part for part, row in self.rows.items() if isinstance(row, files_map.Reads)}
        for path in (
            'scripts/write_generated_files.sh', 'scripts/one_core_build.sh', 'scripts/generated_files.toml', 'scripts/generated_files_map.py',
        ):
            with self.subTest(path):
                self.assertEqual(self.started_by(path), every)

    def test_a_hand_edit_of_a_generated_file_starts_its_program(self) -> None:
        for path, part in {
            'clients/python/perennial/_catalog/catalog.py': 'the catalogs of the Python client',
            'clients/python/perennial/_core.pyi': 'the catalogs of the Python client',
            'clients/typescript/perennial/src/engine/reason_codes.ts': 'the catalogs of the TypeScript client',
            'clients/typescript/perennial/package.json': 'the catalogs of the TypeScript client',
            'webui/src/types/server-codes.ts': 'the contract of the web pages',
            'core/contract/contract.snapshot': 'the contract snapshot',
            'core/webui-dist/index.html': 'the build of the web UI',
            'core/tests/fixtures/wire_answers/outcomes.jsonl': 'the outcomes of the wire answers',
        }.items():
            with self.subTest(path):
                self.assertIn(part, self.started_by(path))


class TheRows(unittest.TestCase):
    def refused(self, text: str) -> str:
        with self.assertRaises(files_map.MapError) as raised:
            files_map.rows_of(text)
        return str(raised.exception)

    def test_a_part_with_two_rows_is_refused(self) -> None:
        self.assertIn("'a'", self.refused('[every_part]\npaths = []\n[sets]\n[always]\nparts = ["a", "a"]\n[reads]\n'))
        self.assertIn("'a'", self.refused('[every_part]\npaths = []\n[sets]\n[always]\nparts = ["a"]\n[reads]\na = ["x"]\n'))

    def test_an_unknown_set_and_an_empty_row_are_refused(self) -> None:
        self.assertIn("'@gone'", self.refused('[every_part]\npaths = []\n[sets]\n[always]\nparts = []\n[reads]\na = ["@gone"]\n'))
        self.assertIn('would never run', self.refused('[every_part]\npaths = []\n[sets]\n[always]\nparts = []\n[reads]\na = []\n'))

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
        (self.tree / 'core/Cargo.toml').write_text('1')
        self.time = (self.tree / 'core/Cargo.toml').stat().st_mtime_ns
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
        (self.tree / 'core/Cargo.toml').write_text('2')
        self.call('ran', str(self.state))
        self.assertEqual(self.answer(), 'run core/Cargo.toml matches core/**\n')

    def test_a_file_that_a_part_wrote_with_the_same_content_starts_nothing(self) -> None:
        (self.tree / 'core/Cargo.toml').unlink()
        (self.tree / 'core/Cargo.toml').write_text('1')
        os.utime(self.tree / 'core/Cargo.toml', ns=(0, 0))
        self.call('ran', str(self.state))
        self.assertTrue(self.answer().startswith('skip '))
        self.assertEqual((self.tree / 'core/Cargo.toml').stat().st_mtime_ns, self.time, 'cargo compares the time of the file')

    def test_a_file_that_a_part_changed_keeps_its_new_time(self) -> None:
        (self.tree / 'core/Cargo.toml').write_text('2')
        os.utime(self.tree / 'core/Cargo.toml', ns=(self.time + 5, self.time + 5))
        self.call('ran', str(self.state))
        self.assertEqual((self.tree / 'core/Cargo.toml').stat().st_mtime_ns, self.time + 5)
        self.call('end', str(self.state))

    def test_the_end_refuses_an_unchanged_file_with_a_new_time(self) -> None:
        os.utime(self.tree / 'core/Cargo.toml', ns=(self.time + 5, self.time + 5))
        done = subprocess.run([sys.executable, '-I', str(files_map.__file__), 'end', str(self.state)], cwd=self.tree, capture_output=True, text=True)
        self.assertEqual(done.returncode, 1)
        self.assertIn('core/Cargo.toml', done.stderr)
        self.call('ran', str(self.state))
        self.call('end', str(self.state))

    def test_a_file_that_a_part_removed_or_made_starts_a_later_part(self) -> None:
        (self.tree / 'core/Cargo.toml').unlink()
        self.call('ran', str(self.state))
        self.assertTrue(self.answer().startswith('run core/Cargo.toml'))

    def test_a_part_with_no_row_is_refused(self) -> None:
        done = subprocess.run([sys.executable, '-I', str(files_map.__file__), 'asks', str(self.state), 'no such part'], cwd=self.tree, capture_output=True, text=True)
        self.assertEqual(done.returncode, 1)
        self.assertIn("'no such part' has no row", done.stderr)


class ThePageOfTheErrors(unittest.TestCase):
    """website/scripts/errors_reference_alone.py: the stand-in for the native module is closed after the import of the client."""

    PROGRAM = """
import importlib.util, sys
spec = importlib.util.spec_from_file_location('alone', sys.argv[1])
alone = importlib.util.module_from_spec(spec); spec.loader.exec_module(alone)
native = alone.NativeModule('perennial._core')
known = native.Known
alone.StandIn.closed = True
exec(sys.argv[2])
"""

    def test_a_page_that_reads_the_native_module_stops_and_names_what_it_read(self) -> None:
        program = ROOT / 'website/scripts/errors_reference_alone.py'
        for reads, named in (
            ('native.check_definitions', 'read check_definitions of'),
            ('known.CODE', 'read Known.CODE of'),
            ('known()', 'read Known() of'),
            ('str(known)', 'the text of Known'),
            ('f"{known}"', 'the text of Known'),
            ('list(known)', 'the text of Known'),
        ):
            with self.subTest(reads):
                done = subprocess.run([sys.executable, '-c', self.PROGRAM, str(program), reads], capture_output=True, text=True)
                self.assertEqual(done.returncode, 1, done.stdout)
                self.assertIn('StandInRead', done.stderr)
                self.assertIn(named, done.stderr)


class TheScript(unittest.TestCase):
    """The functions of the script, with small programs in the place of the real ones."""

    def run_parts(self, body: str, changed: str | None) -> subprocess.CompletedProcess[str]:
        """Runs `body` behind the functions of the script, in a copy that has the files that the script reads for itself."""
        text = SCRIPT.read_text()
        functions = text[: text.index('# The model gives the code sets')]
        with tempfile.TemporaryDirectory() as made:
            tree = Path(made) / 'tree'
            (tree / 'scripts').mkdir(parents=True)
            for name in ('generated_files_map.py', 'generated_files.toml', 'one_core_build.sh'):
                (tree / 'scripts' / name).write_text((ROOT / 'scripts' / name).read_text())
            (tree / 'scripts/write.sh').write_text(functions + body)
            arguments = []
            if changed is not None:
                (Path(made) / 'changed').write_text(changed)
                arguments = ['--changed', str(Path(made) / 'changed')]
            environment = {'PATH': os.environ['PATH'], 'PERENNIAL_TEST_DATABASE_URL': 'none'}
            return subprocess.run(['bash', str(tree / 'scripts/write.sh'), *arguments], capture_output=True, text=True, env=environment)

    BODY = """
prepare_a_program() { echo "prepared"; }
part --after a_program "the event fixtures" true
part --after a_program "the wire answers and the refusals" true
part "the row rules" true
echo "the end"
"""

    def test_a_preparation_is_made_once_for_all_parts_that_need_it(self) -> None:
        for changed in (None, f'{CORE_FILE}\n'):
            with self.subTest(changed=changed):
                done = self.run_parts(self.BODY, changed)
                self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
                self.assertEqual(done.stdout.count('prepared'), 1)
                self.assertTrue(done.stdout.endswith('the end\n'), done.stdout)

    def test_a_part_that_is_left_out_names_its_cause_and_prepares_nothing(self) -> None:
        done = self.run_parts(self.BODY, 'CHANGELOG.md\n')
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn('left out  the event fixtures: no changed file matches core/**', done.stdout)
        self.assertNotIn('prepared', done.stdout)
        self.assertIn('s  the row rules', done.stdout)

    def test_a_program_that_fails_ends_the_script_with_its_output(self) -> None:
        done = self.run_parts('part "the row rules" bash -c "echo the cause; exit 3"\necho "the end"\n', None)
        self.assertEqual(done.returncode, 3)
        self.assertIn('the cause', done.stdout)
        self.assertIn('::error::the row rules: its program ended with 3', done.stdout)
        self.assertNotIn('the end\n', done.stdout)


if __name__ == '__main__':
    unittest.main()
