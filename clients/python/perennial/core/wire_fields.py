"""Reads of a field that a dictionary from the core must hold."""

from __future__ import annotations

from collections.abc import Mapping

from perennial._reasons import PerennialDefect


# SAFETY: `raw` is a dictionary that the core wrote (parsed JSON or a bridge dictionary): its values have different types, and the caller checks the type of the value that it asks for.
def required_field(raw: Mapping[str, object], key: str, subject: str) -> object:
    """The value of `key` in `raw`. A key that is not there is a defect: the core always gives it, so no value is made up
    in its place. Effects: none."""
    if key not in raw:
        raise PerennialDefect(subject, f'core fact missing: the dictionary of the core has no key {key!r}')
    return raw[key]
