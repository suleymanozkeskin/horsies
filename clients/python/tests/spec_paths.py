"""Locator for the frozen v10 specification folder in the repository (`spec/`)."""

from __future__ import annotations

import pathlib

SPEC_ROOT: pathlib.Path = pathlib.Path(__file__).resolve().parents[3] / 'spec'
