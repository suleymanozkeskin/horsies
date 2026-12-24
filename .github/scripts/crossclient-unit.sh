#!/usr/bin/env bash
# The unit tests of crossclient/. tests.yml and group-verify.yml run this script from the repository root, after they
# installed the Python client of the checkout into clients/python/.venv.
#
# - The package root, with the Python client of the checkout.
# - The perf harness, with the released client that it is written for (crossclient/perf/requirements.txt), in an
#   environment of its own.
#
# Both run, also when the first one fails.
set -uo pipefail

failed=0

uv run --no-sync pytest -c clients/python/pyproject.toml --rootdir . crossclient/test_*.py -v --tb=short || failed=1

uv run --no-project --python 3.13 --with-requirements crossclient/perf/requirements.txt \
  python -m pytest -c crossclient/perf/pytest.ini --rootdir . crossclient/perf -v --tb=short || failed=1

exit "$failed"
