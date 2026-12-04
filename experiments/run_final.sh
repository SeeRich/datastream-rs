#!/usr/bin/env bash
# Final measurements for docs/ARCHITECTURE_EXPERIMENTS.md section 9.4, after phases B2/B3
# (runtime edits, pools, devices, merge, lossy taps) and their review fixes.
#
#   1. The parity gate again (experiments/run_parity.sh): flow vs v0.2 on every
#      bench/v3-baseline.txt row, fused chain overhead. B2/B3 must not regress B1's rows.
#   2. Async vs sync pipe head (E3's gate: an async head costs <= +3 ns/block over a sync one),
#      flow_chain --head inline|sync|async at S=1 and S=8.
#   3. Runtime edits under load (flow_edit_stress): producer throughput with no edits vs a
#      back-to-back storm of every kind (E4: 93-95% of steady), and each kind's p99 latency at
#      2000 edits/s (E4: fused 4.4 us, tap 4.4 us, head 63 us, handoff 99 us).
#   4. Lossy tap cost per block (the ignored test flow_features::lossy_tap_cost).
#   5. A BlockPool-fed writing source (flow_pool_source) vs flow_throughput's recycle and alloc
#      sources (D10: E6 found a prototype pool 19.8% slower than recycling).
#   6. The combined example flow_demo in both drive modes at its default size (exit status and
#      summary only: SlowNet's virtual 4 GB/s link sets its pace, so it is not a speed test).
#
# Every timed group goes through experiments/interleave.sh (interleaved rounds, median, spread,
# quiet guard incl. foreign CPU load). Builds once into target/bench with -C target-cpu=native.
#
#   experiments/run_final.sh 2>&1 | tee bench/exp/final-$(date +%F).txt
set -uo pipefail
cd "$(dirname "$0")/.."

ROUNDS=${ROUNDS:-5}
scratch=$(mktemp -d); trap 'rm -rf "$scratch"' EXIT
export CARGO_TARGET_DIR=target/bench RUSTFLAGS="-C target-cpu=native"
if [[ ${NOBUILD:-0} != 1 ]]; then
  cargo build --release -q --features tokio \
    --example flow_throughput --example flow_chain --example throughput_monitor \
    --example chain_overhead --example flow_edit_stress --example flow_demo \
    --example flow_pool_source || exit 1
fi
# Cargo 1.100's build-dir layout puts test binaries under release/build/<pkg>/<hash>/out/, so take
# the path from cargo's own "Executable" line instead of guessing it.
FEAT=$(cargo test --release --features flow,tokio,futures --test flow_features --no-run 2>&1 |
  sed -n 's/.*Executable tests\/flow_features.rs (\(.*\))$/\1/p')
B=target/bench/release/examples
FT=$B/flow_throughput
FC=$B/flow_chain
ES=$B/flow_edit_stress
DEMO=$B/flow_demo
PS=$B/flow_pool_source

echo "# final  $(date -u +%Y-%m-%dT%H:%MZ)  $(git rev-parse --short HEAD)$(git diff --quiet || echo '+dirty')  $(lscpu | sed -n 's/^Model name: *//p')"
echo "# load: $(cut -d' ' -f1-3 /proc/loadavg); ROUNDS=$ROUNDS; quiet guard on (FOREIGN_MAX=${FOREIGN_MAX:-1.5})"

failed=0
group() {
  local title=$1
  shift
  printf '\n## %s\n' "$title"
  experiments/interleave.sh "$ROUNDS" "$@" || {
    echo "!! group failed (exit $?): $title"
    failed=$((failed + 1))
  }
}

# ---- 1. parity
printf '\n# ===== 1. parity (experiments/run_parity.sh) =====\n'
NOBUILD=1 ROUNDS=$ROUNDS experiments/run_parity.sh || failed=$((failed + 1))

# ---- 2. async vs sync head
printf '\n# ===== 2. pipe heads: inline vs sync vs async (metric = ns/block/stage, lower is better) =====\n'
chain_metric="sed -E 's/ +([0-9.]+) ns\\/block/ metric=\\1 ns\\/block/'"
for s in 1 8; do
  group "heads: S=$s (inline, --head sync, --head async)" \
    "$FC --stages $s --numblocks 5000000 | $chain_metric" \
    "$FC --stages $s --numblocks 5000000 --head sync | $chain_metric" \
    "$FC --stages $s --numblocks 5000000 --head async | $chain_metric"
done

# ---- 3. runtime edits under load
printf '\n# ===== 3. runtime edits under load (flow_edit_stress, 4 KiB, 4 consumers) =====\n'
# Throughput: "steady" = one fused edit after 5 s (rate 0.2/s); "storm" = every kind back to back
# for 5 s. metric= is rewritten to mblk_s so interleave.sh takes the median throughput.
mblk="sed -E 's/ metric=[^ ]+//; s/ mblk_s=([0-9.]+)/ metric=\\1 mblk_s=\\1/'"
group "edit storm throughput (metric = producer Mblk/s): steady, storm" \
  "$ES --mode stress --kinds fused --edits 1 --rate 0.2 | $mblk" \
  "$ES --mode stress --kinds all --edits 1000000000 --seconds 5 | $mblk"
# Correctness at E4's scale: 100k edits of every kind; violations must be 0 (exit 1 otherwise).
printf '\n## edit stress at E4 scale (100000 edits per kind, violations must be 0)\n'
"$ES" --mode stress --kinds all --edits 100000 --timeout-s 900 || { echo "!! edit stress failed (exit $?)"; failed=$((failed + 1)); }
for k in fused head tap handoff; do
  group "edit latency: $k at 2000/s (metric = p99 us)" "$ES --mode latency --kinds $k"
done

# ---- 4. lossy tap cost
printf '\n# ===== 4. lossy tap cost (flow_features::lossy_tap_cost, 4 KiB; metric = delivering ns/push) =====\n'
if [[ -n $FEAT ]]; then
  # Run a copy from outside target/: interleave.sh's quiet guard treats test binaries under target/
  # as someone else's test run and would discard every group.
  cp "$FEAT" "$scratch/flow_features_bench"
  group "lossy tap cost (the test interleaves plain/delivering/dropping itself)" \
    "$scratch/flow_features_bench lossy_tap_cost --ignored --nocapture --test-threads=1 2>&1 | grep 'lossy tap' | sed -E 's/delivering ([0-9.]+)/metric=\\1 delivering \\1/'"
else
  echo "!! flow_features test binary not found"; failed=$((failed + 1))
fi

# ---- 5. BlockPool source
printf '\n# ===== 5. BlockPool-fed writing source vs recycle and alloc (D10) =====\n'
for spec in "4096 4" "65536 4" "4096 1"; do
  read -r bs c <<<"$spec"
  nb=$((4096 * 1048576 / bs))
  group "writing source: $((bs / 1024)) KiB x $c (flow alloc, flow recycle, flow blockpool)" \
    "$FT --blocksize $bs --consumers $c --numblocks $nb --source alloc" \
    "$FT --blocksize $bs --consumers $c --numblocks $nb --source recycle" \
    "$PS --blocksize $bs --consumers $c --numblocks $nb"
done

# ---- 6. flow_demo
printf '\n# ===== 6. flow_demo at its default size (2 x 200000 x 16 KiB) =====\n'
for mode in "" "--async-drive"; do
  printf '\n## flow_demo %s\n' "${mode:-(sync drive)}"
  start=$EPOCHREALTIME
  if "$DEMO" $mode > "$scratch/demo.txt" 2>&1; then
    printf 'exit=0 secs=%s  %s\n' "$(awk -v a="$start" -v b="$EPOCHREALTIME" 'BEGIN { printf "%.2f", b - a }')" "$(tail -1 "$scratch/demo.txt")"
  else
    echo "!! flow_demo $mode failed:"; cat "$scratch/demo.txt"; failed=$((failed + 1))
  fi
  grep -E '^(R[1-4]|    )' "$scratch/demo.txt" | head -60
done

echo
echo "# final done: $failed failure(s)"
exit $((failed > 0))
