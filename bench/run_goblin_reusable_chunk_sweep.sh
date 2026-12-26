#!/usr/bin/env bash
# Sweep the embedded streaming reader's O_DIRECT request quantum while preserving the corpus,
# population order, request order, memory geometry, and descriptor-cache geometry.
set -euo pipefail

BINARY=${BINARY:-/var/tmp/goblin-embedded-build/bench_goblin_and_rocksdb}
ANALYZER=${ANALYZER:-/var/tmp/goblin-embedded-src/bench/analyze_goblin_rocksdb.py}
DATA=${DATA:-"$HOME/ae/data"}
PREFETCH=${PREFETCH:-"$HOME/ae/prefetch.txt"}
SCHEDULE=${SCHEDULE:-"$HOME/ae/order.txt"}
WORKING=${WORKING:-"$HOME/ae/working"}
RUN_ID=${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}
ROOT=${ROOT:-"$WORKING/goblin-reusable-chunk-sweep-$RUN_ID"}

chunks=(
    128K 256K 512K
    1M 2M 4M 8M 16M 32M 64M 128M 256M 512M
    1G 2G 4G
)

if [[ -e "$ROOT" ]]; then
    echo "sweep output already exists: $ROOT" >&2
    exit 1
fi
mkdir -p "$ROOT"
ulimit -n 266240

{
    echo "benchmark=goblin_reusable_chunk_sweep"
    echo "started_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "host=$(hostname)"
    echo "data=$DATA"
    echo "prefetch=$PREFETCH"
    echo "schedule=$SCHEDULE"
    echo "chunks=${chunks[*]}"
    echo "goblin_small_memory=1640M"
    echo "goblin_large_memory=4300M"
    echo "goblin_head_size=16K"
    echo "goblin_file_handles=262144"
} > "$ROOT/sweep-metadata.txt"
printf 'chunk\tstate\tstarted_utc\tfinished_utc\n' > "$ROOT/status.tsv"
printf 'read_chunk,engine,io_mode,population_ns,populated_objects,populated_bytes,read_phase_ns,read_requests,read_bytes\n' \
    > "$ROOT/summary.csv"
printf 'read_chunk,engine,io_mode,size_class,metric,count,mean_ns,p50_ns,p75_ns,p90_ns,p95_ns,p99_ns,p99_9_ns,p99_99_ns,max_ns\n' \
    > "$ROOT/latency-summary.csv"

current=
started=
record_failure() {
    local rc=$?
    if [[ -n "$current" ]]; then
        printf '%s\tfailed:%s\t%s\t%s\n' \
            "$current" "$rc" "$started" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$ROOT/status.tsv"
    fi
    exit "$rc"
}
trap record_failure ERR INT TERM

for chunk in "${chunks[@]}"; do
    current=$chunk
    started=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    label=${chunk,,}
    output="$ROOT/$label"
    scratch="$ROOT/scratch-$label"
    mkdir -p "$output" "$scratch"
    printf '%s\trunning\t%s\t-\n' "$chunk" "$started" >> "$ROOT/status.tsv"

    "$BINARY" \
        --data "$DATA" \
        --scratch "$scratch" \
        --prefetch "$PREFETCH" \
        --schedule "$SCHEDULE" \
        --case goblin \
        --goblin-small-memory 1640M \
        --goblin-large-memory 4300M \
        --goblin-head-size 16K \
        --goblin-read-chunk "$chunk" \
        --goblin-file-handles 262144 \
        --output "$output" \
        > "$output/driver.log" 2>&1

    python3 "$ANALYZER" "$output/reads.csv" --output "$output/latency-summary.csv"
    tail -n +2 "$output/summary.csv" |
        awk -v chunk="$chunk" 'BEGIN { FS=OFS="," } { print chunk, $0 }' \
        >> "$ROOT/summary.csv"
    tail -n +2 "$output/latency-summary.csv" |
        awk -v chunk="$chunk" 'BEGIN { FS=OFS="," } { print chunk, $0 }' \
        >> "$ROOT/latency-summary.csv"

    printf '%s\tcomplete\t%s\t%s\n' \
        "$chunk" "$started" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$ROOT/status.tsv"
    current=
done

trap - ERR INT TERM
echo "finished_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$ROOT/sweep-metadata.txt"
echo "complete: $ROOT"
