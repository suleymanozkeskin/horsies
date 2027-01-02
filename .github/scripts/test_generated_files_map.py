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
    table = files_map.table_of(files_map.MAP.read_text())
    tracked = subprocess.run(['git', '-C', str(ROOT), 'ls-files'], capture_output=True, text=True, check=True).stdout.splitlines()
    reach = files_map.reach_of(ROOT, tracked)

    def started_by(self, *changed: str) -> set[str]:
        """The generators of the graph that a change of these files starts."""
        return {part for part in self.reach.nodes if files_map.verdict(part, self.table, self.reach, list(changed)).startswith('run ')}

    def test_each_part_of_the_script_always_runs_or_is_a_generator_of_the_graph(self) -> None:
        parts = parts_of_the_script()
        self.assertEqual(len(parts), len(set(parts)), 'two parts have one name')
        self.assertEqual(set(parts), self.table.always | self.reach.nodes.keys())
        self.assertFalse(self.table.always & self.reach.nodes.keys())

    def test_each_file_that_starts_every_part_is_there_and_does(self) -> None:
        for path in self.table.every_part:
            with self.subTest(path):
                self.assertIn(path, self.tracked)
                self.assertEqual(self.started_by(path), set(self.reach.nodes))

    def test_a_change_of_a_page_starts_no_part_that_compiles(self) -> None:
        self.assertEqual(self.started_by('website/src/content/docs/cli.md', 'CHANGELOG.md'), set())

    def test_a_change_of_the_core_starts_what_contains_it(self) -> None:
        whole_core = {
            'the catalogs of the Python client', 'the catalogs of the TypeScript client', 'the wire answers and the refusals',
            'the contract of the web pages', 'the contract snapshot', 'the outcomes of the wire answers', 'the public surface of the core',
            'the Rust client: gen_mirror', 'the inventory of the numeric constants',
        }
        self.assertEqual(self.started_by(CORE_FILE), whole_core)
        # These two are tests of a crate low in the core.
        self.assertEqual(self.started_by('core/model/src/lib.rs'), whole_core | {'the event fixtures', 'the snapshot of the metric catalog', 'the code sets and the defaults of the model'})
        # The lock file reaches what compiles, and it names the crates of the notices. No program reads it as a source.
        only_read = {'the Rust client: gen_mirror', 'the inventory of the numeric constants'}
        compiled = whole_core - only_read | {'the event fixtures', 'the snapshot of the metric catalog'}
        self.assertEqual(self.started_by('Cargo.lock'), compiled | {'the licences of third-party code'})

    def test_an_inner_change_of_the_core_starts_no_generator_that_writes_what_other_crates_see(self) -> None:
        declared = set(self.reach.inner_nodes)
        self.assertIn('the catalogs of the Python client', declared & self.started_by(CORE_FILE))
        inner = frozenset({CORE_FILE})
        started = {part for part in self.reach.nodes if files_map.verdict(part, self.table, self.reach, [CORE_FILE], inner).startswith('run ')}
        self.assertEqual(started, self.started_by(CORE_FILE) - declared)
        self.assertIn('the inventory of the numeric constants', started, 'it reads the inside of every function')

    def test_an_inner_change_of_the_program_of_a_generator_starts_it(self) -> None:
        for part, path in (
            ('the catalogs of the Python client', 'clients/python/codegen/src/core_stub.rs'), ('the catalogs of the TypeScript client', 'clients/typescript/codegen/src/main.rs'),
            ('the contract snapshot', 'tools/contract-check/src/main.rs'), ('the contract of the web pages', 'core/src/web/page_contract_tests.rs'),
            ('the outcomes of the wire answers', 'clients/python/bridge/src/lib.rs'),
        ):
            with self.subTest(part):
                self.assertIn(path, self.tracked)
                self.assertEqual(files_map.verdict(part, self.table, self.reach, [path], frozenset({path})).split()[0], 'run')

    def test_a_test_file_of_a_crate_starts_only_what_reads_every_source(self) -> None:
        self.assertEqual(
            self.started_by('core/durable/src/durable/step_pool_tests.rs'),
            {'the public surface of the core', 'the Rust client: gen_mirror', 'the inventory of the numeric constants'},
        )

    def test_a_digest_builds_no_native_module(self) -> None:
        digests = ('clients/python/perennial/_build_text.py', 'clients/python/bridge/src/build_text.rs')
        self.assertEqual(self.started_by(*digests), {'the inventory of the numeric constants'})

    def test_a_part_that_always_runs_calls_no_cargo(self) -> None:
        # A landing of texts or of a client runs these parts in a place where cargo cannot build.
        lines = SCRIPT.read_text().splitlines()
        for part in self.table.always:
            self.assertEqual([line for line in lines if f'"{part}"' in line and 'cargo' in line], [], part)

    def test_a_file_with_no_owner_starts_every_part(self) -> None:
        self.assertEqual(self.started_by('a_new_folder/x'), set(self.reach.nodes))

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
            'core/tests/fixtures/event_contract/v1.txt': 'the event fixtures',
            'core/telemetry/src/telemetry/catalog_snapshot.txt': 'the snapshot of the metric catalog',
        }.items():
            with self.subTest(path):
                self.assertIn(part, self.started_by(path))

    def test_a_part_that_stands_twice_is_refused(self) -> None:
        with self.assertRaisesRegex(files_map.MapError, "'a'"):
            files_map.table_of('[every_part]\npaths = []\n[always]\nparts = ["a", "a"]\n')


RULES = """every_package_uses = []
packages = {}
[parts]
inputs = { files = ["inputs/", "Cargo.toml", "rust-toolchain.toml", "scripts/", "src/"] }
outputs = { files = ["outputs/"] }
others = { files = ["others/", "changed"] }
[targets."the event fixtures"]
generator = true
reads = ["inputs", "outputs"]
[targets."the wire answers and the refusals"]
generator = true
reads = ["inputs", "outputs"]
inner_changes_of = ["outputs"]
why = "a rule for this test"
"""


class ARun(unittest.TestCase):
    """The program in a small tree of its own: what a part changes counts for the next ones."""

    def setUp(self) -> None:
        made = tempfile.TemporaryDirectory()
        self.addCleanup(made.cleanup)
        self.tree, self.state = Path(made.name) / 'tree', Path(made.name) / 'state'
        self.state.mkdir()
        for path, text in {
            'Cargo.toml': '[package]\nname = "a-tree"\nversion = "0.0.0"\n', 'src/lib.rs': '', 'scripts/repository_graph.toml': RULES,
            'rust-toolchain.toml': (ROOT / 'rust-toolchain.toml').read_text(), 'inputs/one': '1', 'outputs/made': '1', 'others/text': '1', 'changed': 'others/text\n',
        }.items():
            (self.tree / path).parent.mkdir(parents=True, exist_ok=True)
            (self.tree / path).write_text(text)
        self.input = self.tree / 'inputs/one'
        self.time = self.input.stat().st_mtime_ns
        self.call('begin', str(self.state), 'changed')

    def run_it(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run([sys.executable, '-I', str(files_map.__file__), *arguments], cwd=self.tree, capture_output=True, text=True)

    def call(self, *arguments: str) -> str:
        done = self.run_it(*arguments)
        self.assertEqual(done.returncode, 0, done.stderr)
        return done.stdout

    def answer(self) -> str:
        return self.call('asks', str(self.state), 'the event fixtures')

    def after(self, part: str = 'the row rules') -> None:
        self.call('ran', str(self.state), part)

    def test_a_file_that_a_part_changed_starts_a_later_part(self) -> None:
        self.assertTrue(self.answer().startswith('skip '))
        self.input.write_text('2')
        self.after()
        self.assertEqual(self.answer(), 'run inputs/one is in inputs\n')

    def test_an_inner_change_counts_in_full_after_a_part_wrote_the_file(self) -> None:
        part = 'the wire answers and the refusals'
        (self.tree / 'changed').write_text('inputs/one\n')
        self.call('begin', str(self.state), 'changed', 'changed')
        self.assertEqual(self.call('asks', str(self.state), part), 'skip nothing changed that another crate can see, as in inputs/one\n')
        self.assertEqual(self.answer(), 'run inputs/one is in inputs\n', 'a generator without the rule starts as before')
        self.input.write_text('2')
        self.after()
        self.assertEqual(self.call('asks', str(self.state), part), 'run inputs/one is in inputs\n')

    def test_an_inner_change_that_is_no_changed_path_is_refused(self) -> None:
        (self.tree / 'others/text').write_text('inputs/one\n')
        done = self.run_it('begin', str(self.state), 'changed', 'others/text')
        self.assertEqual(done.returncode, 1)
        self.assertIn('inputs/one is an inner change, but no changed path', done.stderr)

    def test_a_file_that_a_part_wrote_with_the_same_content_starts_nothing(self) -> None:
        self.input.unlink()
        self.input.write_text('1')
        os.utime(self.input, ns=(0, 0))
        self.after()
        self.assertTrue(self.answer().startswith('skip '))
        self.assertEqual(self.input.stat().st_mtime_ns, self.time, 'cargo compares the time of the file')

    def test_a_file_that_a_part_changed_keeps_its_new_time(self) -> None:
        self.input.write_text('2')
        os.utime(self.input, ns=(self.time + 5, self.time + 5))
        self.after()
        self.assertEqual(self.input.stat().st_mtime_ns, self.time + 5)
        self.call('end', str(self.state))

    def test_the_end_refuses_an_unchanged_file_with_a_new_time(self) -> None:
        os.utime(self.input, ns=(self.time + 5, self.time + 5))
        done = self.run_it('end', str(self.state))
        self.assertEqual(done.returncode, 1)
        self.assertIn('inputs/one', done.stderr)
        self.after()
        self.call('end', str(self.state))

    def test_a_file_that_a_part_removed_or_made_starts_a_later_part(self) -> None:
        self.input.unlink()
        self.after()
        self.assertTrue(self.answer().startswith('run inputs/one'))

    def test_a_new_file_in_a_known_folder_and_one_in_no_folder_start_a_later_part(self) -> None:
        for path, cause in {'inputs/two': 'run inputs/two is in inputs\n', 'nowhere/three': 'run no rule of repository_graph.toml owns nowhere/three\n'}.items():
            with self.subTest(path):
                self.setUp()
                (self.tree / path).parent.mkdir(exist_ok=True)
                (self.tree / path).write_text('new')
                self.after()
                self.assertEqual(self.answer(), cause)

    def test_a_generator_that_writes_a_file_that_does_not_start_it_is_refused(self) -> None:
        (self.tree / 'outputs/made').write_text('2')
        self.after('the event fixtures')
        (self.tree / 'others/text').write_text('2')
        done = self.run_it('ran', str(self.state), 'the event fixtures')
        self.assertEqual(done.returncode, 1)
        self.assertIn("'the event fixtures' wrote others/text, which does not start it", done.stderr)

    def test_a_part_that_neither_file_names_is_refused(self) -> None:
        done = self.run_it('asks', str(self.state), 'no such part')
        self.assertEqual(done.returncode, 1)
        self.assertIn("'no such part' is not under [always]", done.stderr)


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

    def run_parts(self, body: str, changed: str | None, inner: str | None = None) -> subprocess.CompletedProcess[str]:
        """Runs `body` behind the functions of the script, in a copy that has the files that the script reads for itself."""
        text = SCRIPT.read_text()
        functions = text[: text.index('# The model gives the code sets')]
        with tempfile.TemporaryDirectory() as made:
            tree = Path(made) / 'tree'
            (tree / 'scripts').mkdir(parents=True)
            for name in ('generated_files_map.py', 'generated_files.toml', 'one_core_build.sh', 'repository_graph.py'):
                (tree / 'scripts' / name).write_text((ROOT / 'scripts' / name).read_text())
            (tree / 'scripts/repository_graph.toml').write_text(self.RULES)
            (tree / 'Cargo.toml').write_text('[package]\nname = "a-tree"\nversion = "0.0.0"\n[lib]\npath = "core/src/lib.rs"\n')
            (tree / 'rust-toolchain.toml').write_text((ROOT / 'rust-toolchain.toml').read_text())
            (tree / 'core/src').mkdir(parents=True)
            (tree / 'core/src/lib.rs').write_text('')
            (tree / 'scripts/write.sh').write_text(functions + body)
            arguments = []
            if changed is not None:
                (Path(made) / 'changed').write_text(changed)
                arguments = ['--changed', str(Path(made) / 'changed')]
                if inner is not None:
                    (Path(made) / 'inner').write_text(inner)
                    arguments += ['--inner', str(Path(made) / 'inner')]
            environment = {'PATH': os.environ['PATH'], 'HOME': os.environ['HOME'], 'PERENNIAL_TEST_DATABASE_URL': 'none'}
            return subprocess.run(['bash', str(tree / 'scripts/write.sh'), *arguments], capture_output=True, text=True, env=environment)

    RULES = """every_package_uses = []
packages = {}
[parts]
core = { files = ["core/"] }
others = { files = ["scripts/", "Cargo.toml", "CHANGELOG.md"] }
[targets]
"the event fixtures" = { generator = true, reads = ["core"] }
"the wire answers and the refusals" = { generator = true, reads = ["core"], inner_changes_of = ["others"], why = "a rule for this test" }
"""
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
        self.assertIn('left out  the event fixtures: no changed file is in what it reads (repository_graph.toml)', done.stdout)
        self.assertNotIn('prepared', done.stdout)
        self.assertIn('s  the row rules', done.stdout)

    def test_the_script_passes_the_inner_changes_on(self) -> None:
        done = self.run_parts(self.BODY, f'{CORE_FILE}\n', f'{CORE_FILE}\n')
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn('s  the event fixtures', done.stdout)
        self.assertIn(f'left out  the wire answers and the refusals: nothing changed that another crate can see, as in {CORE_FILE}', done.stdout)

    def test_a_program_that_fails_ends_the_script_with_its_output(self) -> None:
        done = self.run_parts('part "the row rules" bash -c "echo the cause; exit 3"\necho "the end"\n', None)
        self.assertEqual(done.returncode, 3)
        self.assertIn('the cause', done.stdout)
        self.assertIn('::error::the row rules: its program ended with 3', done.stdout)
        self.assertNotIn('the end\n', done.stdout)


if __name__ == '__main__':
    unittest.main()
