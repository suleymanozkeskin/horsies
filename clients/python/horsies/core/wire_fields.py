"""Reads of a field that a dictionary from the core must hold."""

from __future__ import annotations

from collections.abc import Mapping

from horsies._reasons import HorsiesDefect


def required_field(raw: Mapping[str, object], key: str, subject: str) -> object:
    """The value of `key` in `raw`. A key that is not there is a defect: the core always gives it, so no value is made up
    in its place. Effects: none."""
    if key not in raw:
        raise HorsiesDefect(subject, f'core fact missing: the dictionary of the core has no key {key!r}')
    return raw[key]
