"""Logging setup for Python Perennial processes and core log level forwarding."""

from __future__ import annotations

import logging
from typing import Final

import perennial._core as _core

PERENNIAL_LOGGER_NAME: Final[str] = 'perennial'


def configure_logging(level: int | str = logging.INFO) -> logging.Logger:
    """Configure the root `perennial` logger and refresh core cached levels."""
    logger = logging.getLogger(PERENNIAL_LOGGER_NAME)
    if isinstance(level, str):
        parsed = logging.getLevelNamesMapping().get(level.upper(), logging.INFO)
        logger.setLevel(parsed)
    else:
        logger.setLevel(level)
    if not logger.handlers and not logging.getLogger().handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(name)s: %(message)s'))
        logger.addHandler(handler)
    _core.refresh_log_levels()
    return logger


def refresh_core_log_levels() -> None:
    """Notify the Rust log bridge when Python logger levels change."""
    _core.refresh_log_levels()
