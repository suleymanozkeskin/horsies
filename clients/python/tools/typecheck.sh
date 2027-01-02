#!/usr/bin/env bash
# Strict pyright over the package, its tools and its tests, with the settings of pyproject.toml.
# The job `unit` of tests.yml runs it, and so does a landing that changes clients/python/. It needs the dev group in .venv.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
uv run --no-sync pyright -p pyproject.toml perennial tools \
  tests/*.py tests/docs_examples tests/e2e tests/extension tests/integration tests/texts tests/typing tests/unit
