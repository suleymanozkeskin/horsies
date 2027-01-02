"""Tests for clients/rust/scripts/gen_skill_table.py and the generated Rust SKILL.md names table."""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
GENERATOR = REPOSITORY / 'clients/rust/scripts/gen_skill_table.py'
OUTCOMES = REPOSITORY / 'clients/rust/perennial/src/outcomes.rs'
SKILL = REPOSITORY / 'clients/rust/perennial/.agents/skills/perennial/SKILL.md'
START = '<!-- generated: rust-names-table (clients/rust/scripts/gen_skill_table.py) -->'
END = '<!-- generated end -->'


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, '-I', str(GENERATOR), *args], capture_output=True, text=True, check=False)


def _copy_spec(tmp_path: Path) -> Path:
    spec_copy = tmp_path / 'spec'
    shutil.copytree(REPOSITORY / 'spec', spec_copy)
    return spec_copy


def _empty_skill(tmp_path: Path) -> Path:
    skill = tmp_path / 'SKILL.md'
    skill.write_text(f'# Skill\n\n{START}\n{END}\n\nafter\n', encoding='utf-8')
    return skill


def test_committed_rust_skill_table_matches_model() -> None:
    result = _run('--check')
    assert result.returncode == 0, result.stdout + result.stderr


def test_check_fails_when_table_is_stale(tmp_path: Path) -> None:
    skill = tmp_path / 'SKILL.md'
    skill.write_text(f'# Skill\n\n{START}\n\n| stale |\n\n{END}\n', encoding='utf-8')
    result = _run('--skill', str(skill), '--check')
    assert result.returncode == 1
    assert 'differs' in result.stdout


def test_missing_markers_are_refused(tmp_path: Path) -> None:
    skill = tmp_path / 'SKILL.md'
    skill.write_text('# Skill without markers\n', encoding='utf-8')
    result = _run('--skill', str(skill))
    assert result.returncode != 0
    assert 'marker block' in result.stderr


def test_key_rows_repair_types_and_facts_match_rust_code() -> None:
    text = SKILL.read_text(encoding='utf-8')
    assert '| `app.send_keyed` | `KeyedSendOutcome` | `KeyedSendReason` | `MaybeKeyedSent` (`LostReply<RepairBySameCall>`) | same call again, or `app.repeat` |' in text
    assert '| `no_wait_app.send_keyed` | `KeyedSendOutcome` | `NoWaitKeyedSendReason` | `MaybeKeyedSent` (`LostReply<RepairBySameCall>`) | same call again, or `attempt.app().repeat` |' in text
    assert '| `app.cancel.task` | `CommandOutcome` | `TaskCancelReason` | `MaybeApplied` (`LostReply<RepairByReadingTheState>`) | same command again (reads state) |' in text
    assert '| `feed.register` | `FeedRegisterOutcome` | `FeedRegisterReason` | `MaybeReaderRegistered` (`LostReply<RepairBySameCall>`) | same call again |' in text
    assert '| `feed.acknowledge_and_read` | `FeedReadOutcome` | `FeedReadReason` | `MaybeAcknowledged` (`LostReply<RepairBySameCall>`) | same call again |' in text
    assert '| `app.repeat.send` | `SendOutcome` | `RepeatSendReason` | `MaybeSent` (`MaybeReason`) | on `LostReply`, repeat original `Maybe` via `app.repeat`; on `OutcomeUnknowable`, cannot repeat |' in text
    assert '| `no_wait_app.send` | `SendOutcome` | `NoWaitSendReason` | `MaybeSent` (`LostReply`) | `attempt.app().repeat` |' in text
    assert '| `no_wait_app.signal_or_start` | `SignalOrStartOutcome` | `NoWaitSignalOrStartReason` | `MaybeSignaledOrStarted` (`LostReply` / `LostReply<RepairBySameCall>`) | no dedup key: `attempt.app().repeat`; dedup key: same call again only |' in text
    assert '| `app.signal_or_start` | `SignalOrStartOutcome` | `SignalOrStartReason` | `MaybeSignaledOrStarted` (`LostReply` / `LostReply<RepairBySameCall>`) | no dedup key: `app.repeat`; dedup key: same call again only |' in text
    assert 'Receivers: `app.*` = `Client`' in text
    for expected in ('`CallerConnection`', '`WebUiRequest`', '`WebUiResponse`', '`Client::close(&self) -> CloseOutcome`', '`KeyedStartOutcome`', '`OutboxInstallOutcome`'):
        assert expected in text, expected


def test_adding_a_call_with_equals_api_dir_adds_its_row(tmp_path: Path) -> None:
    spec_copy = _copy_spec(tmp_path)
    calls_file = spec_copy / 'model' / 'calls-sends.toml'
    calls_file.write_text(
        calls_file.read_text(encoding='utf-8')
        + '\n[[call]]\n'
        + 'id = "app.send_extra"\n'
        + 'capability = ["SND-1"]\n'
        + 'surfaces = ["app"]\n'
        + 'name = "send_extra"\n'
        + 'family = "write"\n'
        + 'blocking = true\n'
        + 'inputs = [{ name = "task", type = "Task[In, T, E]" }]\n'
        + 'outcomes = ["Sent", { name = "NotSent", reasons = ["InvalidCall", "RunLimitFull", "DeployError", "TransientError"] }, { name = "MaybeSent", reasons = ["LostReply"] }]\n'
        + 'lost_reply = "ONLY_AS_REPEAT"\n'
        + 'codes = ["send"]\n',
        encoding='utf-8',
    )
    forms_file = spec_copy / 'model' / 'forms-rust.toml'
    forms_text = forms_file.read_text(encoding='utf-8')
    forms_file.write_text(forms_text.replace('"app.send",', '"app.send", "app.send_extra",', 1), encoding='utf-8')
    skill = _empty_skill(tmp_path)
    result = _run(f'--api-dir={spec_copy}', '--skill', str(skill))
    assert result.returncode == 0, result.stdout + result.stderr
    rendered = skill.read_text(encoding='utf-8')
    assert '| `app.send_extra` | `SendOutcome` | `SendReason` | `MaybeSent` (`LostReply`) | `app.repeat` |' in rendered
    assert rendered.endswith('\nafter\n')


def test_wrong_repair_type_in_outcomes_rs_is_refused(tmp_path: Path) -> None:
    outcomes_copy = tmp_path / 'outcomes.rs'
    text = OUTCOMES.read_text(encoding='utf-8')
    needle = 'pub struct MaybeApplied {\n    pub reason: LostReply<RepairByReadingTheState>,'
    assert needle in text
    outcomes_copy.write_text(text.replace(needle, 'pub struct MaybeApplied {\n    pub reason: LostReply,', 1), encoding='utf-8')
    result = _run('--outcomes', str(outcomes_copy), '--skill', str(_empty_skill(tmp_path)))
    assert result.returncode != 0
    assert 'MaybeApplied' in result.stderr and 'expected LostReply<RepairByReadingTheState>' in result.stderr


def _load_generator():
    import importlib.util

    spec = importlib.util.spec_from_file_location('gen_skill_table_under_test', GENERATOR)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_missing_call_in_forms_rust_is_refused(tmp_path: Path) -> None:
    spec_copy = _copy_spec(tmp_path)
    forms_file = spec_copy / 'model' / 'forms-rust.toml'
    forms_text = forms_file.read_text(encoding='utf-8')
    forms_file.write_text(forms_text.replace('"app.send",', '"app.send", "app.does_not_exist",', 1), encoding='utf-8')
    result = _run(f'--api-dir={spec_copy}', '--skill', str(_empty_skill(tmp_path)))
    assert result.returncode != 0
    assert 'model has' in result.stdout or 'app.does_not_exist' in result.stderr

    # Also test _selected_calls directly so our own guard is proven independent of model.py.
    import pytest

    gen = _load_generator()
    model_mod, _ = gen._load_modules(REPOSITORY / 'spec')
    with pytest.raises(SystemExit, match='app.does_not_exist'):
        gen._selected_calls(model_mod.load(), {'app.does_not_exist': 'SendOutcome'})


def test_missing_reason_set_is_refused(tmp_path: Path) -> None:
    import pytest

    gen = _load_generator()
    model_mod, _ = gen._load_modules(REPOSITORY / 'spec')
    model = model_mod.load()
    send_call = next(call for call in model.calls if call.id == 'app.send')
    failure_names = gen._failure_outcome_names(REPOSITORY / 'spec')
    with pytest.raises(SystemExit, match='missing reason set'):
        gen._reason_set(send_call, failure_names, {})

    # Also test end-to-end CLI refusal when a call's failure reasons match no reason set.
    spec_copy = _copy_spec(tmp_path)
    calls_file = spec_copy / 'model' / 'calls-sends.toml'
    calls_file.write_text(
        calls_file.read_text(encoding='utf-8')
        + '\n[[call]]\n'
        + 'id = "app.send_no_reason_set"\n'
        + 'capability = ["SND-1"]\n'
        + 'surfaces = ["app"]\n'
        + 'name = "send_no_reason_set"\n'
        + 'family = "write"\n'
        + 'blocking = true\n'
        + 'inputs = [{ name = "task", type = "Task[In, T, E]" }]\n'
        + 'outcomes = ["Sent", { name = "NotSent", reasons = ["InvalidCall", "RunLimitFull"] }, { name = "MaybeSent", reasons = ["LostReply"] }]\n'
        + 'lost_reply = "ONLY_AS_REPEAT"\n'
        + 'codes = ["send"]\n',
        encoding='utf-8',
    )
    forms_file = spec_copy / 'model' / 'forms-rust.toml'
    forms_text = forms_file.read_text(encoding='utf-8')
    forms_file.write_text(forms_text.replace('"app.send",', '"app.send", "app.send_no_reason_set",', 1), encoding='utf-8')
    result = _run(f'--api-dir={spec_copy}', '--skill', str(_empty_skill(tmp_path)))
    assert result.returncode != 0
    assert 'model has' in result.stdout or 'reason set' in result.stderr or 'no name' in result.stderr


def test_check_generated_files_and_full_unit_job_run_the_generator() -> None:
    script = (REPOSITORY / '.github/scripts/check-generated-files.sh').read_text(encoding='utf-8')
    assert 'clients/rust/scripts/gen_skill_table.py --check' in script
    workflow = (REPOSITORY / '.github/workflows/tests.yml').read_text(encoding='utf-8')
    assert '.github/scripts/test_rust_skill_table.py' in workflow


def test_api_dir_equals_points_rust_gen_code_sets_model_module_at_fixture(tmp_path: Path) -> None:
    spec_copy = _copy_spec(tmp_path)
    gen = _load_generator()
    model_mod, rust_gcs = gen._load_modules(spec_copy)
    assert rust_gcs.API_DIR == spec_copy
    assert rust_gcs.model_module is model_mod
    assert Path(rust_gcs.model_module.__file__).resolve() == (spec_copy / 'tools' / 'model.py').resolve()
    assert Path(rust_gcs.model_module.MODEL_DIR).resolve() == (spec_copy / 'model').resolve()


def test_key_input_branch_checks_rust_repeatable_and_fails_closed(tmp_path: Path) -> None:
    outcomes_copy = tmp_path / 'outcomes.rs'
    text = OUTCOMES.read_text(encoding='utf-8')
    needle = 'impl<R: Send + \'static> Repeatable for MaybeSignaled<R, LostReply> {'
    assert needle in text
    outcomes_copy.write_text(text.replace(needle, 'impl<R: Send + \'static> NotRepeatable for MaybeSignaled<R, LostReply> {', 1), encoding='utf-8')
    result = _run('--outcomes', str(outcomes_copy), '--skill', str(_empty_skill(tmp_path)))
    assert result.returncode != 0
    assert 'lacks Repeatable impl' in result.stderr and 'MaybeSignaled' in result.stderr
