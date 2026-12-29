# The Python worker of the end-path lab bench. Context: a directory with
# `dist/perennial_engine-*.whl` (a release build of the wheel) and `bench_app.py`.
FROM docker.io/library/python:3.13-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app

COPY dist /tmp/wheelhouse
RUN pip install --no-cache-dir --root-user-action=ignore /tmp/wheelhouse/perennial_engine-*.whl

COPY bench_app.py /app/bench_app.py
WORKDIR /app
