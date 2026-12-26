#!/usr/bin/env bash
# Prepared launcher for the 8 GiB Goblin Store versus plain-RocksDB benchmark.
set -euo pipefail

INSTALL_ROOT=${INSTALL_ROOT:-/mnt/local/goblin-rocksdb-benchmark}
BINARY=${BINARY:-"$INSTALL_ROOT/build/bench_goblin_and_rocksdb"}
DATA=${DATA:-"$HOME/ae/data"}
PREFETCH=${PREFETCH:-"$HOME/ae/prefetch.txt"}
SCHEDULE=${SCHEDULE:-"$HOME/ae/order.txt"}
SCRATCH=${SCRATCH:-"$INSTALL_ROOT/scratch"}
RESULT_ROOT=${RESULT_ROOT:-"$INSTALL_ROOT/results"}
RUN_ID=${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}
OUTPUT=${OUTPUT:-"$RESULT_ROOT/goblin-rocksdb-$RUN_ID"}
CASE=${CASE:-all}

case "$CASE" in
    all|goblin|rocksdb) ;;
    *)
        echo "CASE must be all, goblin, or rocksdb" >&2
        exit 2
        ;;
esac

for required in "$BINARY" "$PREFETCH" "$SCHEDULE"; do
    if [[ ! -f "$required" ]]; then
        echo "missing required file: $required" >&2
        exit 1
    fi
done
if [[ ! -x "$BINARY" ]]; then
    echo "benchmark is not executable: $BINARY" >&2
    exit 1
fi
if [[ ! -d "$DATA" ]]; then
    echo "missing source directory: $DATA" >&2
    exit 1
fi

if [[ $(ulimit -Hl) != unlimited ]]; then
    echo "locked-memory hard limit must be unlimited; reconnect after installing limits.d config" >&2
    exit 1
fi
ulimit -l unlimited
ulimit -n 266240

if [[ -e "$OUTPUT" ]]; then
    echo "result directory already exists: $OUTPUT" >&2
    exit 1
fi
mkdir -p "$SCRATCH" "$OUTPUT"

STATUS_FILE="$OUTPUT/run-status.txt"
STARTED_UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)
printf 'state=running\nrun_id=%s\nstarted_utc=%s\npid=%s\n' \
    "$RUN_ID" "$STARTED_UTC" "$$" > "$STATUS_FILE"
finish_status() {
    local rc=$?
    trap - EXIT
    if (( rc == 0 )); then
        state=complete
    else
        state=failed
    fi
    printf 'state=%s\nrun_id=%s\nstarted_utc=%s\nfinished_utc=%s\nexit_code=%s\n' \
        "$state" "$RUN_ID" "$STARTED_UTC" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$rc" \
        > "$STATUS_FILE"
    exit "$rc"
}
trap finish_status EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

set +e
"$BINARY" \
    --data "$DATA" \
    --scratch "$SCRATCH" \
    --prefetch "$PREFETCH" \
    --schedule "$SCHEDULE" \
    --goblin-small-memory 1120M \
    --goblin-large-memory 4100M \
    --goblin-head-size 16K \
    --goblin-read-chunk 256K \
    --goblin-read-depth 4 \
    --goblin-file-handles 262144 \
    --goblin-population-workers 4 \
    --rocksdb-buffer 5220M \
    --case "$CASE" \
    --output "$OUTPUT" \
    2>&1 | tee "$OUTPUT/driver.log"
benchmark_rc=${PIPESTATUS[0]}
set -e
exit "$benchmark_rc"
