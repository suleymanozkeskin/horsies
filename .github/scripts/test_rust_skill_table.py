"""Tests for clients/rust/scripts/gen_skill_table.py and the generated Rust SKILL.md names table."""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
GENERATOR = REPOSITORY / 'clients/rust/scripts/gen_skill_table.py'
SKILL = REPOSITORY / 'clients/rust/perennial/.agents/skills/perennial/SKILL.md'
START = '<!-- generated: rust-names-table (clients/rust/scripts/gen_skill_table.py) -->'
END = '<!-- generated end -->'


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, '-I', str(GENERATOR), *args], capture_output=True, text=True, check=False)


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


def test_signal_or_start_dedup_key_exception_and_key_facts_are_present() -> None:
    text = SKILL.read_text(encoding='utf-8')
    assert '| `app.signal_or_start` | `SignalOrStartOutcome` | `SignalOrStartReason` |' in text
    assert 'no dedup key: `app.repeat`; dedup key: same call again only' in text
    for expected in ('`CallerConnection`', '`WebUiRequest`', '`WebUiResponse`', '`Client::close(self) -> CloseOutcome`', '`KeyedStartOutcome`', '`OutboxInstallOutcome`'):
        assert expected in text, expected


def test_adding_a_call_to_a_fixture_model_adds_its_row(tmp_path: Path) -> None:
    spec_copy = tmp_path / 'spec'
    shutil.copytree(REPOSITORY / 'spec', spec_copy)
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
    assert '"app.send",' in forms_text
    forms_file.write_text(forms_text.replace('"app.send",', '"app.send", "app.send_extra",', 1), encoding='utf-8')
    skill = tmp_path / 'SKILL.md'
    skill.write_text(f'# Skill\n\n{START}\n{END}\n\nafter\n', encoding='utf-8')
    result = _run('--api-dir', str(spec_copy), '--skill', str(skill))
    assert result.returncode == 0, result.stdout + result.stderr
    rendered = skill.read_text(encoding='utf-8')
    assert '| `app.send_extra` | `SendOutcome` | `SendReason` | `MaybeSent` (`LostReply`) | `app.repeat` |' in rendered
    assert rendered.endswith('\nafter\n')


@pytest.mark.parametrize('name', ('gen_skill_table.py',))
def test_check_generated_files_runs_the_generator_check(name: str) -> None:
    script = (REPOSITORY / '.github/scripts/check-generated-files.sh').read_text(encoding='utf-8')
    assert f'clients/rust/scripts/{name} --check' in script
