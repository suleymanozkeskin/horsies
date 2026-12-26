"""Generate horsies/src/code_sets.rs: the exact code types and the reason sets of the API specification, from the model.

Input: the model (tools/model.py reads model/*.toml), model/forms-rust.toml (the split forms) and the variants of
`AnyRefusal` in horsies/src/refusal_map.rs. Output, in one file:
- `ReasonCode`: one variant per distinct code text over the ReasonCode catalog and the coded catalogs (flat; no
  variant wraps another enum).
- `FailureCause` (BuiltInCode and WorkflowFailureCause) and `CallerStatementCause` (TransientCode and DeployCode):
  the flat catalogs of `BuiltInFailure.code` and `CallerTransactionFailed.cause`.
- One code-set enum per code profile and coded reason class that a Rust call uses, named as the Python alias
  (`SendTransient`, `StateReadDeploy`, `TxSendCallerCause`, `StepEndFailure`): its variants are the exact codes.
  Each converts into its catalog and into `ReasonCode` by `From`.
- One reason-set enum per failure outcome with two or more reasons, one per distinct pair of reason set and code
  profiles (a coded reason carries its exact code type: `TransientError(TransientError<SendTransient>)`). The names
  are the table NAMES; a group with no name, a name with no group, or a name used twice stops the generator.

A rerun gives a byte-identical file.
Usage: python3 -I scripts/gen_code_sets.py [--api-dir <path to spec>] [--check]
With no `--api-dir`, reads `spec/` at the repository root. (`--check`: exit 1 when the file differs from the generated text)
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))  # `python3 -I` does not put the script folder on the path
from rustfmt_text import formatted  # noqa: E402

RUST_DIR = Path(__file__).resolve().parent.parent
TARGET = RUST_DIR / "horsies" / "src" / "code_sets.rs"
# The file of the enum `AnyRefusal`, which each reason set is read from. The enum is the one list of its variants.
REFUSAL_MAP = RUST_DIR / "horsies" / "src" / "refusal_map.rs"
DEFAULT_API_DIR = Path(__file__).resolve().parents[3] / "spec"


def _api_dir() -> Path:
    """The `--api-dir` argument, or `spec/` at the repository root: the directory of the API model, with `model/` and `tools/`."""
    for index, argument in enumerate(sys.argv):
        if argument == "--api-dir" and index + 1 < len(sys.argv):
            return Path(sys.argv[index + 1])
    return DEFAULT_API_DIR


API_DIR = _api_dir()
sys.path.insert(0, str(API_DIR / "tools"))
import model as model_module  # noqa: E402
import set_names  # noqa: E402

LINE_WIDTH = 120
# The code-set suffix of each coded reason class (the Python alias names: scripts/gen_code_sets.py ALIAS_KIND).
SUFFIX = {
    "TransientError": "Transient", "DeployError": "Deploy", "InvalidCall": "Invalid",
    "CallerTransactionFailed": "CallerCause", "BuiltInFailure": "Failure", "Cancelled": "Cancel",
    "DeadlinePassed": "Deadline",
}
# The Rust catalog type of each coded reason class (the default code type of the reason).
CATALOG_TYPE = {
    "TransientError": "TransientCode", "DeployError": "DeployCode", "InvalidCall": "InvalidCallCode",
    "CallerTransactionFailed": "CallerStatementCause", "BuiltInFailure": "FailureCause", "Cancelled": "CancelCause",
    "DeadlinePassed": "DeadlineCause",
}
# The model catalogs whose codes each coded reason class takes, in catalog order.
MODEL_CATALOGS = {
    "TransientError": ("TransientCode",), "DeployError": ("DeployCode",), "InvalidCall": ("InvalidCallCode",),
    "CallerTransactionFailed": ("TransientCode", "DeployCode", "CallerTransactionCode"),
    "BuiltInFailure": ("BuiltInCode", "WorkflowFailureCause"),
    "Cancelled": ("CancelCause",), "DeadlinePassed": ("DeadlineCause",),
}
CODED = tuple(SUFFIX)
# The flat enums that the script writes beside the sets.
FLAT_ENUMS = ("ReasonCode", "FailureCause", "CallerTransactionCode", "CallerStatementCause")
# The parts of the flat ReasonCode, in output order.
FLAT_PARTS = ("ReasonCode", "TransientCode", "DeployCode", "InvalidCallCode", "BuiltInCode", "WorkflowFailureCause",
              "CancelCause", "DeadlineCause", "CallerTransactionCode")

# The name of each reason set: the key is the first `<call id>:<outcome>` of the group in model order (`held.<verb>`
# for a held answer). Only names live here; the members come from the model.
NAMES: dict[str, str] = {
    "app.send:NotSent": "SendReason",
    "app.send_keyed:NotSent": "KeyedSendReason",
    "app.send_batch:NotSent": "BatchSendReason",
    "app.send_batch_keyed:NotSent": "KeyedBatchSendReason",
    "app.start:NotStarted": "StartReason",
    "app.start_keyed:NotStarted": "KeyedStartReason",
    "app.start_batch:NotStarted": "BatchStartReason",
    "app.start_batch_keyed:NotStarted": "KeyedBatchStartReason",
    "app.signal:NotSignaled": "SignalReason",
    "app.signal_or_start:NotSignaledOrStarted": "SignalOrStartReason",
    "no_wait_app.send:NotSent": "NoWaitSendReason",
    "no_wait_app.send_keyed:NotSent": "NoWaitKeyedSendReason",
    "no_wait_app.send_batch:NotSent": "NoWaitBatchSendReason",
    "no_wait_app.send_batch_keyed:NotSent": "NoWaitKeyedBatchSendReason",
    "no_wait_app.start:NotStarted": "NoWaitStartReason",
    "no_wait_app.start_keyed:NotStarted": "NoWaitKeyedStartReason",
    "no_wait_app.start_batch:NotStarted": "NoWaitBatchStartReason",
    "no_wait_app.start_batch_keyed:NotStarted": "NoWaitKeyedBatchStartReason",
    "no_wait_app.signal:NotSignaled": "NoWaitSignalReason",
    "no_wait_app.signal_or_start:NotSignaledOrStarted": "NoWaitSignalOrStartReason",
    "no_wait_app.repeat.send:NotSent": "NoWaitRepeatSendReason",
    "no_wait_app.repeat.keyed_send:NotSent": "NoWaitRepeatKeyedSendReason",
    "no_wait_app.repeat.send_batch:NotSent": "NoWaitRepeatBatchSendReason",
    "no_wait_app.repeat.keyed_send_batch:NotSent": "NoWaitRepeatKeyedBatchSendReason",
    "no_wait_app.repeat.start:NotStarted": "NoWaitRepeatStartReason",
    "no_wait_app.repeat.keyed_start:NotStarted": "NoWaitRepeatKeyedStartReason",
    "no_wait_app.repeat.start_batch:NotStarted": "NoWaitRepeatBatchStartReason",
    "no_wait_app.repeat.keyed_start_batch:NotStarted": "NoWaitRepeatKeyedBatchStartReason",
    "no_wait_app.repeat.signal:NotSignaled": "NoWaitRepeatSignalReason",
    "no_wait_app.repeat.signal_or_start:NotSignaledOrStarted": "NoWaitRepeatSignalOrStartReason",
    "app.rerun.task:NotRerun": "TaskRerunReason",
    "app.rerun.workflow:NotRerun": "WorkflowRerunReason",
    "app.rerun_keyed.task:NotRerun": "KeyedTaskRerunReason",
    "app.rerun_keyed.workflow:NotRerun": "KeyedWorkflowRerunReason",
    "app.repeat.send:NotSent": "RepeatSendReason",
    "app.repeat.keyed_send:NotSent": "RepeatKeyedSendReason",
    "app.repeat.send:MaybeSent": "MaybeReason",
    "app.repeat.keyed_send:MaybeKeyedSent": "MaybeKeyedReason",
    "app.repeat.send_batch:NotSent": "RepeatBatchSendReason",
    "app.repeat.keyed_send_batch:NotSent": "RepeatKeyedBatchSendReason",
    "app.repeat.start:NotStarted": "RepeatStartReason",
    "app.repeat.keyed_start:NotStarted": "RepeatKeyedStartReason",
    "app.repeat.start_batch:NotStarted": "RepeatBatchStartReason",
    "app.repeat.keyed_start_batch:NotStarted": "RepeatKeyedBatchStartReason",
    "app.repeat.signal:NotSignaled": "RepeatSignalReason",
    "app.repeat.signal_or_start:NotSignaledOrStarted": "RepeatSignalOrStartReason",
    "app.repeat.rerun_task:NotRerun": "RepeatTaskRerunReason",
    "app.repeat.rerun_workflow:NotRerun": "RepeatWorkflowRerunReason",
    "app.repeat.keyed_rerun_task:NotRerun": "RepeatKeyedTaskRerunReason",
    "app.repeat.keyed_rerun_workflow:NotRerun": "RepeatKeyedWorkflowRerunReason",
    "app.run_for_key:NotRead": "RunForKeyReason",
    "calls_now.send:NotSent": "TxSendReason",
    "calls_after_commit.send_keyed:NotSent": "TxKeyedSendReason",
    "calls_now.send_batch:NotSent": "TxBatchSendReason",
    "calls_after_commit.send_batch_keyed:NotSent": "TxKeyedBatchSendReason",
    "calls_now.start:NotStarted": "TxStartReason",
    "calls_after_commit.start_keyed:NotStarted": "TxKeyedStartReason",
    "calls_now.start_batch:NotStarted": "TxBatchStartReason",
    "calls_after_commit.signal:NotSignaled": "TxSignalReason",
    "calls_after_commit.signal_or_start:NotSignaledOrStarted": "TxSignalOrStartReason",
    "calls_now.rerun.task:NotRerun": "TxTaskRerunReason",
    "calls_now.rerun.workflow:NotRerun": "TxWorkflowRerunReason",
    "calls_after_commit.rerun_keyed:NotRerun": "TxKeyedRerunReason",
    "outbox_calls_after_commit.send:NotSent": "OutboxCallReason",
    "outbox_calls_after_commit.send_batch:NotSent": "OutboxBatchReason",
    "app.held_answer:NotRead": "HeldAnswerReadReason",
    "app.state.task:NotRead": "ReadReason",
    "app.workflow_run:NotRead": "WorkflowRunReadReason",
    "app.input:NotRead": "InputReadReason",
    "app.published:NotRead": "PublishedReadReason",
    "app.steps.durable:NotRead": "PageReadReason",
    "app.steps.graph:NotRead": "GraphStepsReadReason",
    "app.step.durable:NotRead": "DurableStepReadReason",
    "app.step.graph:NotRead": "GraphStepReadReason",
    "app.end_hooks.durable_step:NotRead": "DurableStepEndHooksReadReason",
    "app.end_hooks.graph_node:NotRead": "GraphStepEndHooksReadReason",
    "ops.list_runs:NotRead": "ListRunsReason",
    "app.wait.task:NotCompleted": "TaskRunEndReason",
    "app.wait.task:NotRead": "WaitReadReason",
    "app.wait.durable:NotCompleted": "DurableRunEndReason",
    "app.wait.graph:NotCompleted": "GraphRunEndReason",
    "app.wait_change:NotRead": "ChangeWaitReason",
    "app.wait_change.after_token:NotRead": "TokenChangeWaitReason",
    "app.wait_reply:NotRead": "ReplyWaitReason",
    "app.wait_published:NotRead": "PublishedWaitReason",
    "app.wait_published.after_token:NotRead": "TokenPublishedWaitReason",
    "app.wait_output:NotRead": "OutputWaitReason",
    "app.cancel.task:NotApplied": "TaskCancelReason",
    "no_wait_app.cancel.task:NotApplied": "NoWaitTaskCancelReason",
    "workflow_context.cancel.task:NotApplied": "RecordedTaskCancelReason",
    "app.cancel.workflow:NotApplied": "WorkflowCommandReason",
    "no_wait_app.cancel.workflow:NotApplied": "NoWaitWorkflowCommandReason",
    "workflow_context.cancel.workflow:NotApplied": "RecordedWorkflowCommandReason",
    "app.unblock:NotApplied": "UnblockReason",
    "no_wait_app.unblock:NotApplied": "NoWaitUnblockReason",
    "workflow_context.unblock:NotApplied": "RecordedUnblockReason",
    "app.request_end:NotApplied": "RequestEndReason",
    "no_wait_app.request_end:NotApplied": "NoWaitRequestEndReason",
    "workflow_context.request_end:NotApplied": "RecordedRequestEndReason",
    "app.move_to_version:NotApplied": "VersionMoveReason",
    "no_wait_app.move_to_version:NotApplied": "NoWaitVersionMoveReason",
    "workflow_context.move_to_version:NotApplied": "RecordedVersionMoveReason",
    "workflow_context.new_segment:Err": "NewSegmentReason",
    "schedules.create:ScheduleNotCreated": "ScheduleCreateReason",
    "schedules.change:NotApplied": "ScheduleChangeReason",
    "schedules.remove:NotApplied": "ScheduleRemoveReason",
    "schedules.pause:NotApplied": "SchedulePauseReason",
    "schedules.fire:NotFired": "ScheduleFireReason",
    "schedules.state:NotRead": "ScheduleReadReason",
    "schedules.fires:NotRead": "ScheduleFiresReadReason",
    "queues.state:NotRead": "QueueReadReason",
    "queues.pause:NotApplied": "QueueCommandReason",
    "limits.set_max_open:NotApplied": "LimitSetMaxOpenReason",
    "limits.state:NotRead": "LimitReadReason",
    "limits.list_runs:NotRead": "LimitRunsReadReason",
    "feed.register:ReaderNotRegistered": "FeedRegisterReason",
    "feed.unregister:ReaderNotRemoved": "FeedUnregisterReason",
    "feed.acknowledge_and_read:NotRead": "FeedReadReason",
    "feed.current_position:NotRead": "OpsReadReason",
    "ops.drain_worker:NotApplied": "WorkerDrainReason",
    "ops.registered_workflow:NotRead": "RegisteredWorkflowReason",
    "ops.replay_test:NotTested": "ReplayTestReason",
    "ops.install_outbox:OutboxNotInstalled": "OutboxInstallReason",
    "attempt.read_published:NotRead": "AttemptReadReason",
    "workflow_context.run_step:NotCompleted": "StepEndReason",
    "workflow_context.run_child.durable:NotCompleted": "DurableChildEndReason",
    "workflow_context.run_child.graph:NotCompleted": "GraphChildEndReason",
    "workflow_context.send:NotSent": "RecordedNewRunReason",
    "workflow_context.send_keyed:NotSent": "RecordedKeyedNewRunReason",
    "workflow_context.signal:NotSignaled": "RecordedSignalReason",
    "workflow_context.signal_or_start:NotSignaledOrStarted": "RecordedSignalOrStartReason",
    "workflow_context.state.task:NotRead": "RecordedReadReason",
    "workflow_context.published:NotRead": "RecordedPublishedReadReason",
    "change_of.end.task:NotRead": "ChangeOfTaskEndReason",
    "change_of.end.durable:NotRead": "ChangeOfWorkflowEndReason",
    "change_of.state:NotRead": "ChangeOfStateAfterReason",
    "change_of.published:NotRead": "ChangeOfPublishedAfterReason",
    "change_of.reply:NotRead": "ChangeOfReplyReason",
    "work_node.outcome:NotCompleted": "NodeEndReason",
    "graph_child_node.outcome:NotCompleted": "GraphNodeEndReason",
    "app.serve:Err": "ServeReason",
    "test_runtime.create:Err": "TestRuntimeReason",
    "test_clock.advance:Err": "ClockAdvanceReason",
    "test_clock.now:Err": "ClockNowReason",
    "test_runtime.run_until_idle:Err": "RunUntilIdleReason",
    "test_runtime.run_next:Err": "TestServiceReason",
    "held.send:NotSent": "HeldNewRunReason",
    "held.send_batch:NotSent": "HeldBatchReason",
    "held.send_batch_keyed:NotSent": "HeldKeyedBatchReason",
    "held.signal:NotSignaled": "HeldSignalReason",
    "held.signal_or_start:NotSignaledOrStarted": "HeldSignalOrStartReason",
    "held.rerun:NotRerun": "HeldRerunReason",
    "held.rerun_keyed:NotRerun": "HeldKeyedRerunReason",
}
# The reason set of the member without the input of a split form (model/forms-rust.toml kind = "split"), when it
# is not the set of another call (`ChangeOf::state` has the set of `ctx.state`: RecordedReadReason).
SPLIT_NAMES: dict[str, str] = {
    "change_of.published:NotRead": "ChangeOfPublishedReason",
}
# The Rust name of the reason set of each found value of the model (`found_value` in model/calls-reads.toml): the end
# of a step as `app.step` reads it, by the kind of the definition. A task step has the set of a node
# (`work_node.outcome:NotCompleted`).
FOUND_VALUE_NAMES: dict[str, str] = {
    "step_task": "NodeEndReason",
    "step_durable_function": "ChildStepEndReason",
    "step_graph": "GraphChildStepEndReason",
    "step_signal": "SignalWaitEndReason",
}


@dataclass(frozen=True)
class CodeSet:
    name: str
    class_name: str
    profile: str
    codes: tuple[str, ...]


@dataclass
class ReasonSet:
    name: str
    reasons: tuple[str, ...]
    code_sets: dict[str, str]
    uses: list[str]


def camel(code: str) -> str:
    return "".join(part.capitalize() for part in code.split("_"))


def pascal(name: str) -> str:
    return "".join(part[:1].upper() + part[1:] for part in name.split("_"))


def wrap(values: list[str], indent: str) -> list[str]:
    """The values, comma-separated, in lines of at most LINE_WIDTH characters."""
    lines: list[str] = []
    current = indent
    for value in values:
        item = f"{value},"
        if current != indent and len(current) + 1 + len(item) > LINE_WIDTH:
            lines.append(current)
            current = indent
        current = f"{current}{item}" if current == indent else f"{current} {item}"
    lines.append(current)
    return lines


def raw_profiles() -> dict[str, tuple[str, ...]]:
    """The profile names that each call lists (`codes = [...]`), by call id."""
    result: dict[str, tuple[str, ...]] = {}
    for file_name in model_module.CALL_FILES:
        data = tomllib.loads((API_DIR / "model" / file_name).read_text())
        for call in data.get("call", []):
            result[call["id"]] = tuple(call.get("codes", []))
    return result


def rust_gives(model: model_module.Model, catalog: str, code: str) -> bool:
    """`False` for a client-only code of other languages (model catalog_client_only, keyed per catalog): INVALID_CALL
    `TEXT_NOT_UTF8`, which a Rust `String` cannot hold, and `WORKER_ENTRY_NOT_RERUNNABLE`, which the Rust worker binary
    cannot meet. The check code `TEXT_NOT_UTF8` is in Rust: a worker command is an OS path."""
    entries = model.client_only.get(catalog, {})
    return "rust" in entries.get(code, model_module.LANGUAGES)


def rust_catalog(model: model_module.Model, catalog: str) -> list[str]:
    """The codes of one catalog that Rust can give, in catalog order: a code that `rust_gives` refuses is in no Rust
    type of that catalog."""
    return [code for code in model.catalogs[catalog] if rust_gives(model, catalog, code)]


def catalog_order(model: model_module.Model, class_name: str, codes: tuple[str, ...]) -> tuple[str, ...]:
    order = [code for catalog in MODEL_CATALOGS[class_name] for code in rust_catalog(model, catalog)]
    missing = [code for code in codes if code not in order and any(
        rust_gives(model, catalog, code) for catalog in MODEL_CATALOGS[class_name])]
    if missing:
        raise SystemExit(f"{class_name}: codes {missing} are in no catalog of the class")
    return tuple(code for code in order if code in codes)


def code_set_of(model: model_module.Model, class_name: str, profile: str, sets: dict[str, CodeSet]) -> str:
    name = pascal(profile) + SUFFIX[class_name]
    codes = catalog_order(model, class_name, model.profiles[profile][class_name])
    found = sets.get(name)
    if found is not None and found.codes != codes:
        raise SystemExit(f"code set {name}: two code lists")
    sets[name] = CodeSet(name, class_name, profile, codes)
    return name


def profile_of(call_id: str, class_name: str, profiles: tuple[str, ...], model: model_module.Model) -> str:
    giving = [p for p in profiles if model.profiles.get(p, {}).get(class_name)]
    if len(giving) != 1:
        raise SystemExit(f"{call_id}: {len(giving)} profiles give {class_name} codes ({giving})")
    return rust_profile(giving[0], class_name, model)


def rust_profile(profile: str, class_name: str, model: model_module.Model) -> str:
    """A profile that adds to its `from` parent only the code of an unknown option key, which Rust cannot give, is the
    parent in Rust: one code set has one name."""
    parent = model_module._read("catalog.toml")["profile"][profile].get("from")
    if not isinstance(parent, str) or class_name not in model.profiles[parent]:
        return profile
    own, inherited = model.profiles[profile], model.profiles[parent]
    added = {code for key in own for code in set(own[key]) - set(inherited.get(key, ()))}
    return parent if set(own) == set(inherited) and added == {"OPTION_KEY_UNKNOWN"} else profile


def split_reasons() -> dict[str, tuple[str, ...]]:
    """The reasons that only the input of a split form brings, by call id (model/forms-rust.toml)."""
    forms = tomllib.loads((API_DIR / "model" / "forms-rust.toml").read_text())
    return {f["call"]: tuple(f.get("input_reasons", [])) for f in forms.get("form", []) if f["kind"] == "split"}


def collect(model: model_module.Model) -> tuple[dict[str, CodeSet], list[ReasonSet]]:
    profiles = raw_profiles()
    splits = split_reasons()
    code_sets: dict[str, CodeSet] = {}
    groups: dict[tuple[tuple[str, ...], tuple[tuple[str, str], ...]], ReasonSet] = {}  # key: sorted reasons
    order: list[ReasonSet] = []

    def add(key: str, reasons: tuple[str, ...], coded: dict[str, str], names: dict[str, str]) -> None:
        group_key = (tuple(sorted(reasons)), tuple(sorted(coded.items())))
        group = groups.get(group_key)
        if group is None:
            if key not in names:
                raise SystemExit(f"reason set of {key} ({', '.join(reasons)}) has no name in the table")
            group = ReasonSet(names[key], reasons, coded, [])
            groups[group_key] = group
            order.append(group)
        elif key in names and names[key] != group.name:
            raise SystemExit(f"{key}: named {names[key]}, and its set is {group.name}")
        group.uses.append(key)

    for call in model.calls:
        if "rust" not in call.languages:
            continue
        for use in call.outcomes:
            if not use.reasons:
                continue
            coded = {r: code_set_of(model, r, profile_of(call.id, r, profiles[call.id], model), code_sets)
                     for r in use.reasons if r in CODED}
            if "LostReply" in use.reasons and call.lost_reply is not None and call.lost_reply.fixed == "SAME_CALL_AGAIN":
                coded["LostReply"] = "RepairBySameCall"
            if len(use.reasons) == 1:
                continue
            key = f"{call.id}:{use.name}"
            add(key, use.reasons, coded, NAMES)
            removed = splits.get(call.id, ())
            if removed and any(r in use.reasons for r in removed):
                reduced = tuple(r for r in use.reasons if r not in removed)
                add(key, reduced, {r: c for r, c in coded.items() if r in reduced}, SPLIT_NAMES)
    for verb, uses in model.held_answers.items():
        for use in uses:
            if len(use.reasons) > 1:
                add(f"held.{verb}:{use.name}", use.reasons, {}, NAMES)
    for key, value in model.found_values.items():
        name = FOUND_VALUE_NAMES[key]
        coded = {r: code_set_of(model, r, profile_of(f"found_value.{key}", r, value.profiles, model), code_sets)
                 for r in value.reasons if r in CODED}
        add(f"value.{key}", value.reasons, coded, {f"value.{key}": name})
    for class_name in ("DeployError", "InvalidCall"):
        _ = code_set_of(model, class_name, "apply_refused", code_sets)
    names = [group.name for group in order]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise SystemExit(f"reason set names used twice: {repeated}")
    used = {key for group in order for key in group.uses}
    unused = sorted(set(NAMES) - used) + sorted(set(SPLIT_NAMES) - used)
    if unused:
        raise SystemExit(f"names with no reason set: {unused}")
    return code_sets, order


HEADER = """//! Generated by `scripts/gen_code_sets.py` from the model (`spec/model/`). Do not edit.
//!
//! - [`ReasonCode`]: every reason code, one variant per code text.
//! - [`FailureCause`] and [`CallerStatementCause`]: the catalogs of `BuiltInFailure.code` and
//!   `CallerTransactionFailed.cause`.
//! - The exact code sets: one enum per code profile of the model and coded reason class (`SendTransient`: the
//!   `TransientError` codes that `send` can give). A coded reason carries the code set of its call
//!   (`TransientError<SendTransient>`), so a `match` on its code names exactly the codes that the call can give. Each
//!   code set converts into its catalog and into [`ReasonCode`] by `From`.
//! - The reason sets: one closed enum per failure fact of a call, with the exact code set of each coded reason.
// Exact code sets are types, generated from the model; the
// reason code is flat.

use std::fmt;

use crate::definitions::BuiltInCode;
use crate::error_codec::end_reason_wire;
use crate::reasons::*;
use crate::refusal_map::{AnyRefusal, FromAnyRefusal};
use crate::runs::{QuarantineReason, WorkflowFailureCause};
"""


def render_flat(name: str, doc: str, codes: list[str]) -> list[str]:
    lines = [doc, "#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]", f"pub enum {name} {{"]
    lines.extend(f"    {camel(code)}," for code in codes)
    lines.append("}")
    lines.append("")
    if name != "ReasonCode":
        lines.append(f"code_text!({name});")
        return lines
    lines += [f"impl {name} {{", "    /// Every code, in the order of their declaration.", f"    pub const ALL: &'static [{name}] = &["]
    lines.extend(f"        {name}::{camel(code)}," for code in codes)
    lines += ["    ];", "", "    /// The stable code text (`\"RUN_NOT_FOUND\"`, `\"DATABASE_UNREACHABLE\"`).",
              "    pub fn text(self) -> &'static str {", "        match self {"]
    lines.extend(f'            {name}::{camel(code)} => "{code}",' for code in codes)
    lines += ["        }", "    }", "}", "", f"impl fmt::Display for {name} {{",
              "    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {", "        f.write_str(self.text())",
              "    }", "}"]
    return lines


END_CLASSES = ("BuiltInFailure", "Cancelled", "DeadlinePassed")


def refusal_patterns() -> dict[str, str]:
    """The pattern of each variant of `AnyRefusal` by its name, in the order of the enum: `AnyRefusal::RunNotFound(_)`,
    `AnyRefusal::KeyConflict { .. }`, `AnyRefusal::ScheduleNameTaken`. A line of the enum in another form stops the
    generator."""
    _, start, rest = REFUSAL_MAP.read_text().partition("\npub enum AnyRefusal {\n")
    body, end, _ = rest.partition("\n}\n")
    if not start or not end:
        raise SystemExit(f"{REFUSAL_MAP.name}: the enum AnyRefusal was not found")
    # The named members of a variant and the comments say nothing about its pattern.
    variants = re.sub(r"(?ms)^    (\w+) \{$.*?^    \},$", r"    \1 { .. },", re.sub(r"(?m)^ *//.*\n", "", body))
    patterns: dict[str, str] = {}
    for line in variants.split("\n"):
        found = re.fullmatch(r"    (\w+)(\([\w<>]+\)| \{ \.\. \}|),", line)
        if found is None:
            raise SystemExit(f"{REFUSAL_MAP.name}: a variant of AnyRefusal has a form that this script does not know: {line!r}")
        name, members = found.groups()
        patterns[name] = f"AnyRefusal::{name}{'(_)' if members.startswith('(') else members}"
    return patterns


def render_wire_impls(group: ReasonSet, refusals: dict[str, str]) -> list[str]:
    """How a reason set is read from a core refusal (`FromAnyRefusal`), or from the wire (an end reason set). `refusals`:
    the pattern of each refusal. The conversion names each one that it gives back, so a new refusal stops the build
    until this script has judged it for each set."""
    if any(reason in END_CLASSES for reason in group.reasons):
        return [f"end_reason_wire! {{ {group.name} {{ {', '.join(group.reasons)} }} }}"]
    lines = [f"impl FromAnyRefusal for {group.name} {{",
             "    fn from_any(any: AnyRefusal) -> Result<Self, AnyRefusal> {", "        match any {"]
    taken = {"LostReplyRepeatable" if reason == "LostReply" else reason
             for reason in group.reasons if reason != "InvalidConfig"}
    unknown = sorted(taken - refusals.keys())
    if unknown:
        raise SystemExit(f"{group.name}: AnyRefusal has no variant for {unknown}")
    for reason in group.reasons:
        match reason:
            case "TransientError" | "DeployError" | "InvalidCall":
                lines += [f"            AnyRefusal::{reason}(found) => found", "                .narrow()",
                          f"                .map({group.name}::{reason})", f"                .map_err(AnyRefusal::{reason}),"]
            case "InvalidConfig":
                continue
            case "LostReply":
                found = "(*reply).into_same_call()" if group.code_sets.get(reason) == "RepairBySameCall" else "*reply"
                lines.append(f"            AnyRefusal::LostReplyRepeatable {{ reply, .. }} => Ok({group.name}::LostReply({found})),")
            case "CallerTransactionFailed":
                lines += [f"            AnyRefusal::CallerTransactionFailed(found) => found", "                .narrow()",
                          f"                .map({group.name}::CallerTransactionFailed)",
                          "                .map_err(AnyRefusal::CallerTransactionFailed),"]
            case _:
                lines.append(f"            AnyRefusal::{reason}(found) => Ok({group.name}::{reason}(found)),")
    given_back = " | ".join(pattern for name, pattern in refusals.items() if name not in taken)
    lines += [f"            other @ ({given_back}) => Err(other),", "        }", "    }", "}"]
    return lines


def render_registries(code_sets: dict[str, CodeSet], reason_sets: list[ReasonSet]) -> list[str]:
    lines = ["/// The reason set of each failure fact of the model, by name, with the keys of the calls that give it.",
             "pub(crate) const REASON_SET_USES: &[(&str, &[&str])] = &["]
    for group in reason_sets:
        uses = ", ".join(f'"{key}"' for key in group.uses)
        lines.append(f'    ("{group.name}", &[{uses}]),')
    lines += ["];", "", "/// Every exact code set, by name, with its codes as reason codes.", "#[cfg(test)]",
              "pub(crate) fn exact_code_sets() -> Vec<(&'static str, Vec<ReasonCode>)> {", "    vec!["]
    for name in sorted(code_sets):
        lines.append(f'        ("{name}", {name}::ALL.iter().map(|code| ReasonCode::from(*code)).collect()),')
    lines += ["    ]", "}"]
    return lines


def render_exports(code_sets: dict[str, CodeSet], reason_sets: list[ReasonSet]) -> list[str]:
    """The two public parts of the module: what the root exports, and what `horsies::sets` exports (the sets of the
    caller transactions, `[sets_module]` in model/set-names.toml)."""
    table = set_names.load()
    in_sets = sorted([name for name, code_set in code_sets.items() if code_set.profile in table.sets_profiles]
                     + [group.name for group in reason_sets if set_names.is_in_sets_module(table, group.name)])
    names = {*code_sets, *(group.name for group in reason_sets), *FLAT_ENUMS}
    lines: list[str] = []
    for module, doc, members in (
        ("in_root", "What the root of the crate exports.", sorted(names - set(in_sets))),
        ("in_sets", "What `horsies::sets` exports: the sets of the calls of a caller transaction.", in_sets),
    ):
        lines += ["", f"/// {doc}", f"pub mod {module} {{", "    pub use super::{", *wrap(members, "        "), "    };", "}"]
    return lines


def render(model: model_module.Model) -> str:
    code_sets, reason_sets = collect(model)
    refusals = refusal_patterns()
    out: list[str] = [HEADER]
    flat: list[str] = []
    for part in FLAT_PARTS:
        flat.extend(code for code in rust_catalog(model, part) if code not in flat)
    out.extend(render_flat("ReasonCode", "/// Every reason code: one variant per code text (`\"RUN_NOT_FOUND\"`, "
                           "`\"DATABASE_UNREACHABLE\"`).", flat))
    out.append("")
    failure = [c for part in MODEL_CATALOGS["BuiltInFailure"] for c in rust_catalog(model, part)]
    out.extend(render_flat("FailureCause", "/// Why a run failed when its code returned no declared error: a built-in "
                           "code or a workflow failure cause.", failure))
    out.append("")
    out.extend(render_flat("CallerTransactionCode", "/// The causes of `CallerTransactionFailed` that are neither a "
                           "transient nor a deployment code.", rust_catalog(model, "CallerTransactionCode")))
    out.append("")
    caller = [c for part in MODEL_CATALOGS["CallerTransactionFailed"] for c in rust_catalog(model, part)]
    out.extend(render_flat("CallerStatementCause", "/// The cause of a failed statement on the caller's connection: a "
                           "transient or a deployment code, or the transaction was already aborted.", caller))
    out.append("")
    for name, catalog_codes in (
        ("TransientCode", rust_catalog(model, "TransientCode")), ("DeployCode", rust_catalog(model, "DeployCode")),
        ("InvalidCallCode", rust_catalog(model, "InvalidCallCode")),
        ("BuiltInCode", rust_catalog(model, "BuiltInCode")),
        ("WorkflowFailureCause", rust_catalog(model, "WorkflowFailureCause")), ("FailureCause", failure),
        ("CallerTransactionCode", rust_catalog(model, "CallerTransactionCode")), ("CallerStatementCause", caller),
        ("CancelCause", rust_catalog(model, "CancelCause")), ("DeadlineCause", rust_catalog(model, "DeadlineCause")),
    ):
        out.append(f"into_reason_code!({name} {{")
        out.extend(wrap([camel(c) for c in catalog_codes], "    "))
        out.append("});")
    out.append("")
    out.append("impl QuarantineReason {")
    out.append("    /// The stable code text.")
    out.append("    pub fn text(self) -> &'static str {")
    out.append("        match self {")
    out.extend(f'            QuarantineReason::{camel(code)} => "{code}",' for code in rust_catalog(model, "QuarantineReason"))
    out.extend(["        }", "    }", "}", "", "impl fmt::Display for QuarantineReason {",
                "    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {", "        f.write_str(self.text())", "    }", "}"])
    out.append("")
    out.append("catalog_codes!(")
    out.append("    TransientCode, DeployCode, InvalidCallCode, BuiltInCode, WorkflowFailureCause, FailureCause,")
    out.append("    CallerTransactionCode, CallerStatementCause, CancelCause, DeadlineCause,")
    out.append(");")
    out.append("")
    out.append("code_parts!(BuiltInCode => FailureCause {")
    out.extend(wrap([camel(c) for c in rust_catalog(model, "BuiltInCode")], "    "))
    out.append("});")
    out.append("code_parts!(WorkflowFailureCause => FailureCause {")
    out.extend(wrap([camel(c) for c in rust_catalog(model, "WorkflowFailureCause")], "    "))
    out.append("});")
    out.append("code_parts!(TransientCode => CallerStatementCause {")
    out.extend(wrap([camel(c) for c in rust_catalog(model, "TransientCode")], "    "))
    out.append("});")
    out.append("code_parts!(DeployCode => CallerStatementCause {")
    out.extend(wrap([camel(c) for c in rust_catalog(model, "DeployCode")], "    "))
    out.append("});")
    out.append("code_parts!(CallerTransactionCode => CallerStatementCause {")
    out.extend(wrap([camel(c) for c in rust_catalog(model, "CallerTransactionCode")], "    "))
    out.append("});")
    out.append("")
    out.append("// " + "-" * 117)
    out.append("// The exact code sets, per code profile and coded reason class")
    out.append("// " + "-" * 117)
    for name in sorted(code_sets):
        code_set = code_sets[name]
        out.append("")
        out.append(f"/// The `{code_set.class_name}` codes of the calls of profile `{code_set.profile}`.")
        out.append("#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]")
        out.append(f"pub enum {name} {{")
        out.extend(f"    {camel(code)}," for code in code_set.codes)
        out.append("}")
        out.append("")
        out.append(f"code_set!({name} => {CATALOG_TYPE[code_set.class_name]} {{")
        out.extend(wrap([camel(code) for code in code_set.codes], "    "))
        out.append("});")
    out.append("")
    out.append("// " + "-" * 117)
    out.append("// The reason sets: one closed enum per failure fact of a call")
    out.append("// " + "-" * 117)
    for group in reason_sets:
        uses = ", ".join(f"`{key}`" for key in group.uses)
        out.append("")
        out.append(f"/// The reasons of {uses}.")
        out.append("#[derive(Debug, Clone, PartialEq)]")
        out.append(f"pub enum {group.name} {{")
        for reason in group.reasons:
            code_set = group.code_sets.get(reason)
            out.append(f"    {reason}({reason}<{code_set}>)," if code_set else f"    {reason}({reason}),")
        out.append("}")
        out.append("")
        out.append(f"reason_set!({group.name} {{ {', '.join(group.reasons)} }});")
        out.append("")
        out.extend(render_wire_impls(group, refusals))
    out.append("")
    out.extend(render_registries(code_sets, reason_sets))
    out.extend(render_exports(code_sets, reason_sets))
    return "\n".join(out) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser()
    _ = parser.add_argument("--check", action="store_true")
    _ = parser.add_argument("--api-dir", type=Path, default=DEFAULT_API_DIR)
    args = parser.parse_args()
    model = model_module.load()
    if model.problems:
        print(f"the model has {len(model.problems)} problems: run tools/model.py")
        return 1
    text = formatted(render(model))
    if args.check:
        if not TARGET.is_file() or TARGET.read_text() != text:
            print("code_sets.rs differs from the generated text")
            return 1
        print("code_sets.rs is current")
        return 0
    _ = TARGET.write_text(text)
    print(f"wrote {TARGET} ({text.count(chr(10))} lines)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
