"""The send in the caller's transaction of the unit-test fakes of
`TaskFunction`: the workflow tests build nodes from the fakes and never send
in a transaction, so each call raises `SendInNotFaked`."""

from __future__ import annotations

from typing import Any

from horsies.core.send_in.flow import TaskSendCommandId, TaskSendQueued
from horsies.core.send_in.types import (
    AppTransaction,
    AsyncCallerConnection,
    BlockingCallerConnection,
    CommandIdInvalid,
    TaskSendInError,
)
from horsies.core.types.result import Result


class SendInNotFaked(Exception):
    """A test called a send in the caller's transaction on a fake of
    `TaskFunction` that does not fake it."""

    def __init__(self, task_name: str, method: str) -> None:
        super().__init__(f'the fake of task {task_name!r} does not fake {method}')


class NoSendInFake:
    """`send_in`, `send_in_async` and `parse_command_id` of a fake
    `TaskFunction`: each raises `SendInNotFaked`. Put it before
    `TaskFunction` in the bases of the fake."""

    task_name: str

    def send_in(
        self,
        transaction: AppTransaction[BlockingCallerConnection],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> Result[TaskSendQueued[Any, Any], TaskSendInError[Any, Any]]:
        raise SendInNotFaked(self.task_name, 'send_in')

    async def send_in_async(
        self,
        transaction: AppTransaction[AsyncCallerConnection],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> Result[TaskSendQueued[Any, Any], TaskSendInError[Any, Any]]:
        raise SendInNotFaked(self.task_name, 'send_in_async')

    def parse_command_id(
        self,
        text: str,
    ) -> Result[TaskSendCommandId[Any, Any], CommandIdInvalid]:
        raise SendInNotFaked(self.task_name, 'parse_command_id')
