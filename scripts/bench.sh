#!/usr/bin/env bash
# Benchmark matrix, median of 3 runs per configuration.
#
#   scripts/bench.sh                     # print to stdout
#   scripts/bench.sh bench/baseline.txt  # also save to a file
#
# Close other heavy programs first; run-to-run noise on a busy desktop is easily ±20%.
set -euo pipefail
cd "$(dirname "$0")/.."

export RUSTFLAGS="${RUSTFLAGS:--C target-cpu=native}"
cargo build --release --examples -q
BIN=target/release/examples

# Run a command 3 times and print the run with the median `unique=` value.
median() {
    for _ in 1 2 3; do "$@"; done |
        awk 'match($0, /unique= *[0-9.]+/) { v = substr($0, RSTART, RLENGTH); gsub(/[^0-9.]/, "", v); print v "\t" $0 }' |
        sort -n | sed -n 2p | cut -f2-
}

run() {
    echo "# $(date -u +%Y-%m-%dT%H:%MZ)  $(git rev-parse --short HEAD)$(git diff --quiet || echo '+dirty')  $(lscpu | sed -n 's/^Model name: *//p')"
    echo
    echo "## Roofline"
    "$BIN/roofline"
    echo
    echo "## Broadcast, real reads (unique = distinct bytes/s; eff = unique / single-core ceiling)"
    for b in 4096 8192 16384 65536; do
        n=$((4 * 1024 * 1024 * 1024 / b)) # 4 GiB of blocks per run
        for c in 1 2 4 8; do
            median "$BIN/throughput_monitor" --blocksize "$b" --consumers "$c" --numblocks "$n"
        done
    done
    echo
    echo "## Realistic source: the producer writes every block (eff = unique / producer alone)"
    for cfg in "4096 4" "8192 4" "65536 4" "4096 8"; do
        set -- $cfg
        n=$((4 * 1024 * 1024 * 1024 / $1))
        for s in alloc recycle; do
            median "$BIN/throughput_monitor" --blocksize "$1" --consumers "$2" --numblocks "$n" --source "$s"
        done
    done
    echo
    echo "## Transport overhead, no reads (src = blocks/s the pipeline can move)"
    for c in 1 4 8; do
        median "$BIN/throughput_monitor" --blocksize 4096 --consumers "$c" --numblocks 2000000 --noread
    done
    if "$BIN/throughput_monitor" --help | grep -q -- '--wait'; then
        echo
        echo "## Wait strategies, 4 KiB blocks, 4 consumers"
        for w in sleep block yield spin; do
            median "$BIN/throughput_monitor" --blocksize 4096 --consumers 4 --numblocks 1048576 --wait "$w"
        done
    fi
    echo
    echo "## Synchronous chain overhead"
    for s in 1 8; do "$BIN/chain_overhead" --stages "$s"; done
}

if [[ $# -ge 1 ]]; then
    run | tee "$1"
else
    run
fi
