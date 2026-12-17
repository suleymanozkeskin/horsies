"""Formats generated Rust text the way `cargo fmt` formats the crate: edition 2024, the `rustfmt.toml` of the repository.

A generator writes the formatted text, and `--check` compares the formatted text, so `cargo fmt --check` and the
generators never disagree.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parent.parent.parent.parent
EDITION = "2024"


def formatted(text: str) -> str:
    """`text` formatted by rustfmt. A text that rustfmt refuses stops the generator with rustfmt's message."""
    result = subprocess.run(
        ["rustfmt", "--edition", EDITION, "--config-path", str(REPOSITORY_ROOT / "rustfmt.toml"), "--emit", "stdout"],
        input=text,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        sys.exit(f"rustfmt refused the generated text (exit {result.returncode}): {result.stderr.strip()}")
    return result.stdout
