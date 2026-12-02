"""The answers of the schema install of an app (``Horsies.install_schema``)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True, frozen=True)
class SchemaInstalled:
    """The schema mode installs (``MIGRATE_AND_VALIDATE``): the migrations of
    this build are applied and the coverage pass ran, so the database is at
    ``version``, the schema version of this build."""

    version: int


@dataclass(slots=True, frozen=True)
class SchemaInstallNotRun:
    """The schema mode runs no install (``OBSERVE_ONLY``,
    ``ASSUME_INITIALIZED``): no schema statement ran, and the stored release
    line admits this build."""


type SchemaInstall = SchemaInstalled | SchemaInstallNotRun
"""How the schema install of an app ended: one variant per schema mode."""
