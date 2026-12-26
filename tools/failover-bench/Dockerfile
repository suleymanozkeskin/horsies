# Offline layer over horsies-fault-tier1:local with the release horsies wheel and failover_bench package.
FROM horsies-fault-tier1:local

ARG WHEELHOUSE_REL

COPY ${WHEELHOUSE_REL} /tmp/failover-wheelhouse
RUN uv pip install --offline --no-deps --reinstall --python /opt/venv/bin/python \
        /tmp/failover-wheelhouse/horsies-*.whl

COPY failover_bench /workspace/failover_bench
