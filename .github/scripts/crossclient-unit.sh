#!/usr/bin/env bash
# The unit tests of crossclient/. tests.yml and group-verify.yml run this script from the repository root, after they
# installed the Python client of the checkout into clients/python/.venv.
#
# Both the package root and the perf harness run with the Python client of the checkout.
# Both run, also when the first one fails.
set -uo pipefail

failed=0

uv run --no-sync pytest -c clients/python/pyproject.toml --rootdir . crossclient/test_*.py -v --tb=short || failed=1

uv run --no-sync pytest -c crossclient/perf/pytest.ini --rootdir . crossclient/perf -v --tb=short || failed=1

exit "$failed"
