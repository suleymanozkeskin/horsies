"""Unit tests of ci/select_tests.py against the repository map."""

from __future__ import annotations

import dataclasses
import sys
import tempfile
import unittest
from pathlib import Path

CI_DIR = Path(__file__).resolve().parent
if str(CI_DIR) not in sys.path:
    sys.path.insert(0, str(CI_DIR))

import select_tests  # noqa: E402

MAP_PATH = CI_DIR / "test-map.toml"
QUARANTINE_PATH = CI_DIR / "quarantine.toml"


class SelectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.test_map = select_tests.load_test_map(MAP_PATH)
        self.quarantine = select_tests.load_quarantine(QUARANTINE_PATH)

    def select(self, *paths: str, quarantine: tuple[select_tests.QuarantineEntry, ...] | None = None) -> select_tests.Selection:
        entries = self.quarantine if quarantine is None else quarantine
        return select_tests.select_groups(self.test_map, entries, list(paths), frozenset(paths))

    def names(self, selection: select_tests.Selection) -> list[str]:
        return [group.name for group in selection.groups]

    def test_every_selection_contains_the_smoke_set(self) -> None:
        selection = self.select("core/src/broker/claims/take.rs")
        for name in self.test_map.smoke:
            self.assertIn(name, self.names(selection))

    def test_a_group_whose_tests_another_selected_group_runs_is_left_out(self) -> None:
        narrow = self.names(self.select("core/src/operations/commands/queues.rs"))
        self.assertIn("core-operations-commands", narrow)
        self.assertNotIn("core-operations", narrow)

        both = select_tests.without_contained_groups(
            (self.test_map.groups["core-operations-commands"], self.test_map.groups["core-operations"])
        )
        self.assertEqual([group.name for group in both], ["core-operations"])

    def test_a_group_with_another_filter_or_another_command_stays(self) -> None:
        commands = self.test_map.groups["core-operations-commands"]
        outer = self.test_map.groups["core-operations"]
        other_thread_count = dataclasses.replace(
            outer, command=outer.command.replace("--test-threads 4", "--test-threads 1")
        )
        skips_a_test = dataclasses.replace(outer, command=f"{outer.command} --skip a_test")
        for other in (self.test_map.groups["core-operations-sends"], other_thread_count, skips_a_test):
            with self.subTest(other=other.command):
                self.assertEqual(select_tests.without_contained_groups((commands, other)), (commands, other))

    def test_a_group_does_not_remove_itself(self) -> None:
        for group in self.test_map.groups.values():
            self.assertEqual(select_tests.without_contained_groups((group,)), (group,))

    def test_smoke_set_has_each_mode_of_each_client_and_one_fault_row(self) -> None:
        expected = {
            f"smoke-{client}-{mode}"
            for client in ("python", "typescript", "rust")
            for mode in ("isolated", "shared-async", "shared-thread")
        } | {"smoke-fault-lost-begin-reply"}
        self.assertEqual(set(self.test_map.smoke), expected)

    def test_core_claims_change_selects_the_claims_group_and_no_fallback(self) -> None:
        selection = self.select("core/src/broker/claims/take.rs")
        names = self.names(selection)
        self.assertIn("core-claims", names)
        self.assertNotIn("core-broker", names)
        self.assertNotIn("fallback", names)
        command = next(group.command for group in selection.groups if group.name == "core-claims")
        self.assertIn("broker::claims::tests", command)

    def test_python_client_change_selects_python_unit_and_typing(self) -> None:
        selection = self.select("clients/python/horsies/core/run_limit_key.py")
        names = self.names(selection)
        self.assertIn("python-unit", names)
        self.assertIn("python-typing", names)
        self.assertNotIn("fallback", names)

    def test_a_change_of_a_place_that_holds_a_seat_selects_the_suite_of_each_client(self) -> None:
        suites = {"body-ends-python", "body-ends-typescript", "body-ends-rust"}
        for path in (
            "core/src/worker/executor/child_host/run_work.rs",
            "core/src/worker/executor/slots/shared_slot.rs",
            "core/src/workflow_engine/durable/inline_step.rs",
            "core/src/host/context_handle.rs",
            "core/tests/fixtures/body_ends/cases.toml",
        ):
            self.assertLessEqual(suites, set(self.names(self.select(path))), path)
        self.assertIn("body-ends-python", self.names(self.select("clients/python/bridge/src/run_tasks.rs")))
        self.assertIn("body-ends-typescript", self.names(self.select("clients/typescript/bridge/src/run_work.rs")))
        self.assertNotIn("body-ends-rust", self.names(self.select("core/src/workflow_engine/start.rs")))

    def test_a_change_of_what_the_clients_read_selects_the_record_of_the_answers_and_its_readers(self) -> None:
        readers = {"answer-record-python", "answer-record-typescript", "answer-record-rust"}
        for path in (
            "core/src/operations/wire/families/reads.rs",
            "core/src/refusal/codes.rs",
            "core/src/catalog/closed_codes.rs",
            "core/tests/fixtures/wire_answers/shapes.json",
            "core/tests/fixtures/event_wire/vectors.json",
            "spec/model/reasons.toml",
        ):
            self.assertLessEqual(readers | {"answer-record-core"}, set(self.names(self.select(path))), path)
        self.assertLessEqual(readers, set(self.names(self.select("core/src/events/feed_values.rs"))))
        # A new form of an answer fails the check of the record in the core until the record is written again.
        self.assertIn("answer-record-core", self.names(self.select("core/src/operations/reads/state.rs")))
        # The unit tests of a client hold its readers of the record.
        for path, group in (
            ("clients/python/horsies/core/wire_reads.py", "python-unit"),
            ("clients/typescript/horsies/src/engine/app.ts", "typescript-unit"),
            ("clients/rust/horsies/src/reads.rs", "rust-client-lib"),
        ):
            self.assertIn(group, self.names(self.select(path)), path)

    def test_spec_change_selects_spec_rules(self) -> None:
        selection = self.select("spec/model/catalog.toml")
        names = self.names(selection)
        self.assertIn("spec-rules", names)
        self.assertNotIn("fallback", names)
        command = next(group.command for group in selection.groups if group.name == "spec-rules")
        self.assertIn("spec/tools/test_check_parity_rules.py", command)

    def test_a_change_of_the_typescript_declarations_selects_the_lint_tests_that_read_them(self) -> None:
        names = self.names(self.select("spec/typescript/horsies.d.ts"))
        self.assertIn("typescript-eslint-plugin", names)
        self.assertIn("spec-rules", names)

    def test_a_change_of_the_shipped_surface_selects_the_check_of_the_retired_names(self) -> None:
        for path in ("website/src/content/docs/tasks/errors.md", "clients/python/horsies/_app.py", "webui/src/main.tsx"):
            self.assertIn("spec-rules", self.names(self.select(path)), path)

    def test_a_change_of_a_generator_input_selects_the_check_of_the_generated_rust_client_files(self) -> None:
        paths = (
            "clients/rust/scripts/gen_mirror.py",
            "clients/rust/horsies/src/client.rs",
            "clients/rust/horsies/src/refusal_map.rs",
            "clients/rust/horsies/src/blocking_forms.rs",
            "core/src/catalog/closed_codes.rs",
            "core/src/check/problem_code.rs",
            "core/src/operations/call_name.rs",
            "core/src/refusal/code.rs",
            "spec/model/catalog.toml",
        )
        for path in paths:
            with self.subTest(path=path):
                selection = self.select(path)
                self.assertIn("rust-client-generated", self.names(selection))
                command = next(group.command for group in selection.groups if group.name == "rust-client-generated")
                for script in ("gen_code_sets.py", "gen_mirror.py", "gen_blocking.py"):
                    self.assertIn(f"scripts/{script} --check", command)

    def test_docs_only_change_selects_docs_python_and_no_code_group(self) -> None:
        selection = self.select("website/src/content/docs/concepts/architecture.md")
        names = self.names(selection)
        self.assertIn("docs-python", names)
        self.assertNotIn("docs-rust", names)
        self.assertNotIn("docs-typescript", names)
        self.assertNotIn("fallback", names)

    def test_path_that_no_rule_covers_selects_the_named_fallback_group(self) -> None:
        selection = self.select("notes/unmapped-input.bin")
        names = self.names(selection)
        self.assertIn("fallback", names)
        self.assertEqual(selection.fallback_paths, ("notes/unmapped-input.bin",))
        command = next(group.command for group in selection.groups if group.name == "fallback")
        self.assertIn("public_surface", command)

    def test_empty_changed_paths_select_the_fallback_group(self) -> None:
        selection = self.select()
        self.assertIn("fallback", self.names(selection))
        self.assertEqual(selection.fallback_paths, ("",))

    def test_rust_external_crate_change_selects_its_check_group_and_no_fallback(self) -> None:
        cases = {
            "clients/rust/examples/examples/basic_tasks.rs": "rust-examples-check",
            "clients/rust/examples/showcase/src/app.rs": "rust-showcase-check",
            "clients/rust/tests/docs-check/tests/app_state.rs": "docs-rust",
            "clients/rust/horsies/.agents/skills/horsies/tasks.md": "docs-rust",
            "clients/rust/horsies/README.md": "docs-rust",
            "tools/end-path-bench/rust/src/main.rs": "rust-end-path-bench-check",
            "website/src/content/docs/rust/index.mdx": "docs-rust",
        }
        for path, group in cases.items():
            with self.subTest(path=path):
                selection = self.select(path)
                names = self.names(selection)
                self.assertIn(group, names)
                self.assertNotIn("fallback", names)

    def load_quarantine_text(self, text: str) -> tuple[select_tests.QuarantineEntry, ...]:
        with tempfile.TemporaryDirectory(prefix="select-tests-") as folder:
            path = Path(folder) / "quarantine.toml"
            path.write_text(text, encoding="utf-8")
            return select_tests.load_quarantine(path)

    def test_quarantined_pytest_test_is_left_out_of_its_group(self) -> None:
        quarantine = self.load_quarantine_text(
            'version = 1\n'
            'entries = [{ test = "clients/python/tests/unit/test_codec.py::test_codec_decode_strict_rejections", owner = "the codec fix", date = "2026-12-21", evidence = "report.md" }]\n'
        )
        selection = self.select("clients/python/tests/unit/test_codec.py", quarantine=quarantine)
        command = next(group.command for group in selection.groups if group.name == "python-unit")
        self.assertIn("--deselect", command)
        self.assertIn("test_codec_decode_strict_rejections", command)

    def test_quarantined_cargo_test_is_left_out_of_its_group(self) -> None:
        quarantine = self.load_quarantine_text(
            'version = 1\n'
            'entries = [{ test = "broker::claims::tests::one_claim_test", owner = "the claim fix", date = "2026-12-21", evidence = "run id" }]\n'
        )
        selection = self.select("core/src/broker/claims/take.rs", quarantine=quarantine)
        command = next(group.command for group in selection.groups if group.name == "core-claims")
        self.assertIn("--skip broker::claims::tests::one_claim_test", command)

    def test_quarantined_bun_test_is_left_out_of_its_group(self) -> None:
        quarantine = self.load_quarantine_text(
            'version = 1\n'
            'entries = [{ test = "clients/typescript/tests/unit/ctx_v10.test.ts::one title", owner = "the context fix", date = "2026-12-21", evidence = "report.md" }]\n'
        )
        selection = self.select("clients/typescript/tests/unit/ctx_v10.test.ts", quarantine=quarantine)
        command = next(group.command for group in selection.groups if group.name == "typescript-unit")
        self.assertIn("--test-name-pattern", command)
        self.assertIn("one title", command)

    def test_invalid_quarantine_date_is_rejected(self) -> None:
        with self.assertRaises(select_tests.SelectionError):
            self.load_quarantine_text(
                'version = 1\n'
                'entries = [{ test = "some::test", owner = "owner", date = "21-12-2026", evidence = "log" }]\n'
            )

    def test_lint_groups_match_every_area_and_none_when_outside_all_areas(self) -> None:
        rust = "rust-workspace-clippy"
        typescript = {
            "typescript-tsc-client",
            "typescript-tsc-tests",
            "typescript-lint",
            "typescript-lint-client",
        }
        python = {"python-pyright", "python-kein-slop", "python-ruff"}
        all_lint = {rust, "rust-e2e-clippy"} | typescript | python
        cases = {
            "core/src/broker/claims/take.rs": {rust},
            "clients/rust/horsies/src/lib.rs": {rust, "rust-e2e-clippy"},
            "clients/rust/tests/e2e/tests/ctl_07_refunds.rs": {rust, "rust-e2e-clippy"},
            "clients/python/bridge/src/lib.rs": {rust} | python,
            "clients/python/codegen/src/main.rs": {rust} | python,
            "clients/python/horsies/core/run_limit_key.py": python,
            "clients/typescript/bridge/src/attempt.rs": {rust} | typescript,
            "clients/typescript/codegen/src/main.rs": {rust} | typescript,
            "clients/typescript/horsies/src/api/types.ts": typescript,
            "tools/contract-check/src/main.rs": {rust},
            "Cargo.toml": {rust},
            "Cargo.lock": {rust},
            "clippy.toml": {rust},
            "rust-toolchain.toml": {rust},
            "tools/end-path-bench/rust/Cargo.toml": set(),
            "spec/rust/Cargo.toml": set(),
            "website/src/content/docs/concepts/architecture.md": set(),
            "spec/model/catalog.toml": set(),
        }
        for path, expected in cases.items():
            with self.subTest(path=path):
                selected = set(self.names(self.select(path))) & all_lint
                self.assertEqual(selected, expected)

    def test_invalid_lint_table_is_rejected(self) -> None:
        base = (
            'version = 1\n'
            '[smoke]\ngroups = ["g"]\n'
            '[fallback]\ngroup = "g"\n'
            '[groups.g]\ncommand = "echo ok"\ntimeout_seconds = 10\nrunner = "shell"\nlane = "static"\n'
        )
        for bad in (
            '[[rules]]\npaths = ["core/**"]\ngroups = ["g"]\nextra = true\n',
            'lint = "not-a-list"\n',
            '[[lint]]\npaths = ["core/**"]\ngroups = ["missing"]\n',
            '[[lint]]\npaths = ["core/**"]\ngroups = ["g"]\nextra = true\n',
        ):
            with self.subTest(bad=bad), tempfile.TemporaryDirectory(prefix="select-tests-") as folder:
                path = Path(folder) / "map.toml"
                path.write_text(base + bad, encoding="utf-8")
                with self.assertRaises(select_tests.SelectionError):
                    select_tests.load_test_map(path)

    def load_map_text(self, text: str) -> select_tests.TestMap:
        with tempfile.TemporaryDirectory(prefix="select-tests-") as folder:
            path = Path(folder) / "map.toml"
            path.write_text(text, encoding="utf-8")
            return select_tests.load_test_map(path)

    def changed_group(self, path: str, quarantine: tuple[select_tests.QuarantineEntry, ...] = ()) -> select_tests.Group:
        selection = self.select(path, quarantine=quarantine)
        found = [group for group in selection.groups if "-scenario-" in group.name]
        self.assertEqual(len(found), 1, self.names(selection))
        return found[0]

    def test_a_changed_scenario_file_of_each_client_runs_itself(self) -> None:
        cases = {
            "clients/python/tests/e2e/scenarios/test_ctl_05_claims.py": (
                "python-scenario-test_ctl_05_claims",
                "cd clients/python && .venv/bin/pytest -q -p no:cacheprovider "
                "tests/e2e/scenarios/test_ctl_05_claims.py",
            ),
            "clients/typescript/tests/e2e/scenarios/test_ctl_05_claims.test.ts": (
                "typescript-scenario-test_ctl_05_claims.test",
                "cd clients/typescript && bun test "
                "./tests/e2e/scenarios/test_ctl_05_claims.test.ts --timeout 300000",
            ),
            "clients/rust/tests/e2e/tests/ctl_07_refunds.rs": (
                "rust-scenario-ctl_07_refunds",
                "cargo test --offline --manifest-path clients/rust/tests/e2e/Cargo.toml "
                "--test ctl_07_refunds -- --test-threads 1",
            ),
        }
        for path, (name, command) in cases.items():
            with self.subTest(path=path):
                group = self.changed_group(path)
                self.assertEqual((group.name, group.command), (name, command))
                self.assertEqual(group.lane, select_tests.Lane.LIVE)

    def test_a_deleted_scenario_file_and_a_file_outside_the_folders_run_no_file_group(self) -> None:
        deleted = "clients/python/tests/e2e/scenarios/test_gone.py"
        selection = select_tests.select_groups(self.test_map, (), [deleted], frozenset())
        self.assertFalse([name for name in self.names(selection) if "-scenario-" in name])
        for path in (
            "clients/python/tests/e2e/scenarios/helpers.py",
            "clients/typescript/tests/unit/ctx_v10.test.ts",
            "clients/rust/tests/e2e/src/lib.rs",
        ):
            with self.subTest(path=path):
                self.assertFalse([name for name in self.names(self.select(path)) if "-scenario-" in name])

    def test_a_quarantined_test_is_left_out_of_a_changed_file_group(self) -> None:
        cases = {
            "clients/python/tests/e2e/scenarios/test_x.py": (
                "clients/python/tests/e2e/scenarios/test_x.py::test_slow",
                "--deselect",
            ),
            "clients/rust/tests/e2e/tests/ctl_07_refunds.rs": ("test_slow", "--skip test_slow"),
        }
        for path, (test_id, expected) in cases.items():
            with self.subTest(path=path):
                quarantine = self.load_quarantine_text(
                    'version = 1\n'
                    f'entries = [{{ test = "{test_id}", owner = "o", date = "2026-12-22", evidence = "e" }}]\n'
                )
                self.assertIn(expected, self.changed_group(path, quarantine).command)

    def test_invalid_changed_tests_entry_or_group_lane_is_rejected(self) -> None:
        base = (
            'version = 1\n'
            '[smoke]\ngroups = ["g"]\n'
            '[fallback]\ngroup = "g"\n'
        )
        group = '[groups.g]\ncommand = "echo ok"\ntimeout_seconds = 10\nrunner = "shell"\n'
        entry = (
            '[[changed_tests]]\nclient = "python"\npaths = ["a/*"]\nroot = "."\n'
            'runner = "pytest"\ntimeout_seconds = 10\n'
        )
        for name, text in {
            "unknown placeholder": base + group + 'lane = "live"\n' + entry + 'command = "x {name}"\n',
            "missing command": base + group + 'lane = "live"\n' + entry,
            "missing lane": base + group,
            "unknown lane": base + group + 'lane = "fast"\n',
        }.items():
            with self.subTest(name=name), self.assertRaises(select_tests.SelectionError):
                self.load_map_text(text)


if __name__ == "__main__":
    unittest.main()
