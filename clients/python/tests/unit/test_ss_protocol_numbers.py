"""The exit codes of a child process that the extension names, as the worker reads them."""

from __future__ import annotations

from perennial import _core  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it


def test_the_run_lease_exit_code_is_83_and_every_exit_code_of_a_child_is_a_different_number() -> None:
    numbers = _core.protocol_numbers()
    exit_codes = {
        'bad_arguments': numbers.bad_arguments_exit_code,
        'bad_parent_frame': numbers.bad_parent_frame_exit_code,
        'boot_failed': numbers.boot_failed_exit_code,
        'child_hook_failed': numbers.child_hook_failed_exit_code,
        'core_stopped': numbers.core_stopped_exit_code,
        'parent_gone': numbers.parent_gone_exit_code,
        'protocol_mismatch': numbers.protocol_mismatch_exit_code,
        'reparent_failed': numbers.reparent_failed_exit_code,
        'run_lease_ended': numbers.run_lease_ended_exit_code,
    }
    assert numbers.run_lease_ended_exit_code == 83
    assert exit_codes['core_stopped'] == 80
    assert exit_codes['protocol_mismatch'] == 78
    assert exit_codes['bad_parent_frame'] == 72
    assert exit_codes['parent_gone'] == 71
    assert len(set(exit_codes.values())) == len(exit_codes), exit_codes
