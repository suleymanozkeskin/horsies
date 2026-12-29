#!/bin/bash
# The lab steps of the end-path bench. Run on the lab host, from a copy of the
# repository at $BENCH_HOME/repo (default BENCH_HOME: /root/work/end-path-bench).
#
#   lab.sh hold      Take the lab lock in a background holder, and keep it until `lab.sh release`.
#                    Every other step refuses to run without the hold.
#   lab.sh build     Check the free disk, then build (one CPU, one cargo job, release): the Python
#                    wheel, the TypeScript addon and the Rust bench binary; then the three images.
#   lab.sh run ARGS  Run `bench.py run --out $BENCH_HOME/results ARGS`.
#   lab.sh bisect ARGS  Run `bench.py bisect --out $BENCH_HOME/results ARGS` (the lowest cap of one container).
#   lab.sh clean     Remove the bench containers, network, images and the cargo target directory.
#   lab.sh release   End the hold.
set -euo pipefail

BENCH_HOME="${BENCH_HOME:-/root/work/end-path-bench}"
REPO="$BENCH_HOME/repo"
LOCK=/root/.perennial-lab-build.lock
HELD="$BENCH_HOME/lock-held"
HOLDER_PID="$BENCH_HOME/lock-holder-pid"
RELEASE="$BENCH_HOME/lock-release"
MIN_FREE_KB=$((9 * 1024 * 1024))
BUILD_IMAGE=docker.io/library/rust:1.95-bookworm
UV_VERSION=0.11.14

# The marker files alone do not prove the hold: after a reboot they stay. The hold
# is proved by the flock process whose pid the holder wrote: it must be alive and
# hold this lock file.
require_hold() {
    if [ ! -f "$HELD" ] || [ ! -f "$HOLDER_PID" ]; then
        echo "lab.sh: the lab lock is not held; run 'lab.sh hold' first" >&2
        exit 1
    fi
    pid=$(cat "$HOLDER_PID")
    case "$pid" in
        ''|*[!0-9]*)
            echo "lab.sh: the holder pid file does not hold a pid: '$pid'" >&2
            exit 1
            ;;
    esac
    if [ ! -r "/proc/$pid/cmdline" ] || ! tr '\0' ' ' < "/proc/$pid/cmdline" | grep -q -F "flock $LOCK"; then
        echo "lab.sh: process $pid does not hold $LOCK (a stale marker); run 'lab.sh hold' again" >&2
        exit 1
    fi
}

hold() {
    rm -f "$HELD" "$HOLDER_PID" "$RELEASE"
    nohup flock "$LOCK" bash -c "echo \$PPID > '$HOLDER_PID'; date -u +%FT%TZ > '$HELD'; while [ ! -f '$RELEASE' ]; do sleep 2; done; rm -f '$HELD' '$HOLDER_PID'" \
        > "$BENCH_HOME/lock.log" 2>&1 &
    for _ in $(seq 1 1800); do
        [ -f "$HELD" ] && { echo "lock held since $(cat "$HELD")"; return 0; }
        sleep 1
    done
    echo "lab.sh: the lab lock was not free within 30 minutes" >&2
    exit 1
}

release() {
    touch "$RELEASE"
    for _ in $(seq 1 30); do
        [ -f "$HELD" ] || { echo "lock released"; return 0; }
        sleep 1
    done
    echo "lab.sh: the holder did not end" >&2
    exit 1
}

check_disk() {
    local free_kb
    free_kb=$(df --output=avail / | tail -1 | tr -d ' ')
    df -h / | tail -1
    if [ "$free_kb" -lt "$MIN_FREE_KB" ]; then
        echo "lab.sh: less than 9 GB free on /" >&2
        exit 1
    fi
}

in_build_container() {
    nice -n 19 docker run --rm --name end-path-bench-build --cpus 1 --cpu-shares 128 --memory 6g \
        -v "$BENCH_HOME:/work" -w /work/repo \
        -e CARGO_TARGET_DIR=/work/target -e CARGO_HOME=/work/cargo-home \
        -e CARGO_BUILD_JOBS=1 -e CARGO_INCREMENTAL=0 -e CARGO_PROFILE_DEV_DEBUG=0 \
        -e UV_PYTHON_INSTALL_DIR=/work/uv-python -e UV_CACHE_DIR=/work/uv-cache \
        --entrypoint bash "$BUILD_IMAGE" -c "$1"
}

build() {
    require_hold
    check_disk
    mkdir -p "$BENCH_HOME/cargo-home"
    echo "wheel $(date -u +%T)"
    in_build_container "
        set -euo pipefail
        mkdir -p /work/uv-bin
        curl -LsSf https://github.com/astral-sh/uv/releases/download/$UV_VERSION/uv-x86_64-unknown-linux-gnu.tar.gz \
            | tar -xz -C /work/uv-bin --strip-components=1
        rm -rf /work/dist && /work/uv-bin/uv build clients/python --wheel --python 3.13 --out-dir /work/dist
    "
    echo "addon $(date -u +%T)"
    in_build_container "cargo build --release -p perennial-typescript"
    echo "bench binary $(date -u +%T)"
    in_build_container "cargo build --release --manifest-path tools/end-path-bench/rust/Cargo.toml"
    echo "images $(date -u +%T)"
    local bench="$REPO/tools/end-path-bench" ctx="$BENCH_HOME/ctx"
    rm -rf "$ctx" && mkdir -p "$ctx/py/dist" "$ctx/rs" "$ctx/ts/perennial"
    cp "$BENCH_HOME"/dist/perennial_engine-*.whl "$ctx/py/dist/"
    cp "$bench/python/bench_app.py" "$bench/python/Dockerfile" "$ctx/py/"
    cp "$BENCH_HOME/target/release/end-path-bench" "$bench/rust/Dockerfile" "$ctx/rs/"
    cp -R "$REPO/clients/typescript/perennial/src" "$ctx/ts/perennial/src"
    cp "$REPO/clients/typescript/perennial/package.json" "$ctx/ts/perennial/package.json"
    cp "$BENCH_HOME/target/release/libperennial_native.so" "$ctx/ts/perennial.linux-x64-gnu.node"
    cp "$bench/typescript/dev_addon_preload.ts" "$bench/typescript/bench.ts" "$bench/typescript/package.json" \
        "$bench/typescript/Dockerfile" "$ctx/ts/"
    docker build -q -t end-path-bench-py:bench "$ctx/py"
    docker build -q -t end-path-bench-rs:bench "$ctx/rs"
    docker build -q -t end-path-bench-ts:bench "$ctx/ts"
    check_disk
    echo "build done $(date -u +%T)"
}

run() {
    require_hold
    check_disk
    python3 "$REPO/tools/end-path-bench/bench.py" run --out "$BENCH_HOME/results" "$@"
}

bisect() {
    require_hold
    check_disk
    python3 "$REPO/tools/end-path-bench/bench.py" bisect --out "$BENCH_HOME/results" "$@"
}

clean() {
    require_hold
    docker rm -f -v end-path-bench-worker end-path-bench-burn end-path-bench-sender end-path-bench-pg end-path-bench-build 2>/dev/null || true
    docker network rm end-path-bench-net 2>/dev/null || true
    docker image rm end-path-bench-py:bench end-path-bench-rs:bench end-path-bench-ts:bench 2>/dev/null || true
    rm -rf "$BENCH_HOME/target" "$BENCH_HOME/ctx" "$BENCH_HOME/cargo-home" "$BENCH_HOME/uv-cache" \
        "$BENCH_HOME/uv-python" "$BENCH_HOME/uv-bin" "$BENCH_HOME/dist"
    df -h / | tail -1
}

case "${1:-}" in
    hold) hold ;;
    build) build ;;
    run) shift; run "$@" ;;
    bisect) shift; bisect "$@" ;;
    clean) clean ;;
    release) release ;;
    *) echo "usage: lab.sh hold | build | run [bench.py args] | bisect [bench.py args] | clean | release" >&2; exit 2 ;;
esac
