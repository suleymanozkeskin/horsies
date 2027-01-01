"""The app of `left_task_app.py` in a child process whose event loop is one of uvloop."""

from __future__ import annotations

import asyncio

import uvloop

import perennial

from tests.extension import left_task_app

asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())  # pyright: ignore[reportDeprecated]  # SAFETY: a child takes its loop from `asyncio.new_event_loop`, and only the policy names uvloop there


def __getattr__(name: str) -> perennial.AsyncPerennial:
    return left_task_app.__getattr__(name)
