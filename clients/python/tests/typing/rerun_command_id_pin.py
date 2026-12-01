'''Type pin: the id of a rerun and the id of a task send are different types.

pyright checks this file through ``pyrightconfig.clean.json``. pytest does not
collect it (no ``test_`` prefix), and nothing imports it. A rerun command id
is ``CommandId[RerunApplied, RerunRefused]``. The id of a task send is
``CommandId[TaskSendApplied[T, C], TaskSendRefused]``. Each wrong use below
has an ignore comment, and the config makes an unneeded ignore comment an
error. So a change that lets one id stand for the other fails the check.
'''

from __future__ import annotations

from typing import assert_type

from horsies import (
    CommandId,
    CommandReadError,
    CommandResult,
    Horsies,
    Result,
    RerunApplied,
    RerunCommandId,
    RerunRefused,
    TaskSendApplied,
    TaskSendRefused,
)

type SendId = CommandId[TaskSendApplied[int, str], TaskSendRefused]


def read_rerun(app: Horsies, rerun_id: RerunCommandId) -> None:
    result = app.command_result(rerun_id)
    assert_type(result, Result[CommandResult[RerunApplied, RerunRefused], CommandReadError])


def read_send(app: Horsies, send_id: SendId) -> None:
    result = app.command_result(send_id)
    assert_type(
        result,
        Result[CommandResult[TaskSendApplied[int, str], TaskSendRefused], CommandReadError],
    )


def wanted_rerun_id(rerun_id: RerunCommandId) -> RerunCommandId:
    return rerun_id


def send_id_is_not_a_rerun_id(send_id: SendId) -> RerunCommandId:
    return send_id  # pyright: ignore[reportReturnType]


def rerun_id_is_not_a_send_id(rerun_id: RerunCommandId) -> SendId:
    return rerun_id  # pyright: ignore[reportReturnType]

