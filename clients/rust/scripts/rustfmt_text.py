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
    """`text` formatted by the rustfmt that `rust-toolchain.toml` pins: rustup reads that file from the folder of the call,
    so the call is made in the root of the repository. A text that rustfmt refuses, and a machine without rustfmt, stop
    the generator with the cause."""
    try:
        result = subprocess.run(
            ["rustfmt", "--edition", EDITION, "--config-path", str(REPOSITORY_ROOT / "rustfmt.toml"), "--emit", "stdout"],
            input=text,
            capture_output=True,
            text=True,
            check=False,
            cwd=REPOSITORY_ROOT,
        )
    except FileNotFoundError:
        sys.exit("rustfmt is not installed, and the generated text is not checked or written: run `rustup toolchain install`")
    if result.returncode != 0:
        sys.exit(f"rustfmt refused the generated text (exit {result.returncode}): {result.stderr.strip()}")
    return result.stdout
