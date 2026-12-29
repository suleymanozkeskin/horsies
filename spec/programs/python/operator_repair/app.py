"""Operator app builder for operator_repair (no worker, no local workflow definitions)."""

import os

from perennial import AsyncPerennial, Database, Definitions, Err, InvalidConfig, Ok

DEFINITIONS = Definitions()


def build_operator_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    """The app of the operator tool: it reads and commands, and serves nothing."""
    return AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]))
