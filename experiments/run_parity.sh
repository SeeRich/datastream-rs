#!/usr/bin/env bash
# Phase-2 parity gate: the `flow` module against the v0.2 baseline it replaces.
#
#   - flow_throughput (inlet -> queue -> N subscriber pipes) vs throughput_monitor (v0.2
#     DataStream -> ThreadedBuffer -> N stages), on every row of bench/v3-baseline.txt:
#     reads at 4/8/16/64 KiB x 1/2/4/8 consumers, transport (no reads), writing sources.
#     Gate (docs/research/04 section 6): flow within 3% of v0.2 on every read row.
#     The tokio executor (one task per pipe) runs alongside for information.
#   - flow_chain (inlet -> S fused stages) vs chain_overhead (S v0.2 DataStreams).
#     Target (section 2.7): <= 5 ns per fused stage; E2's `segment` measured 3.9 ns at S=8.
#
# Builds into target/bench with -C target-cpu=native (as measure_all.sh does), checks the read
# kernel's codegen, then runs every group through experiments/interleave.sh (quiet guard on).
#
#   experiments/run_parity.sh | tee bench/exp/parity-$(date +%F).txt
set -uo pipefail
cd "$(dirname "$0")/.."

if [[ ${NOBUILD:-0} != 1 ]]; then
  CARGO_TARGET_DIR=target/bench RUSTFLAGS="-C target-cpu=native" cargo build --release -q \
    --features tokio --example flow_throughput --example flow_chain \
    --example throughput_monitor --example chain_overhead || exit 1
fi
B=target/bench/release/examples
TM=$B/throughput_monitor
FT=$B/flow_throughput
CO=$B/chain_overhead
FC=$B/flow_chain

ROUNDS=${ROUNDS:-5}
READ_MIB=${READ_MIB:-8192}
by_mib() { echo $(($1 * 1048576 / $2)); }

for b in throughput_monitor flow_throughput; do
  n=$(objdump -d --no-show-raw-insn "$B/$b" | awk '/6common3sum>:$/{f=1} f&&/^$/{f=0} f' | grep -c vpgather || true)
  echo "# codegen $b: vpgather in the read kernel = $n (must be 0)"
done
echo "# parity  $(date -u +%Y-%m-%dT%H:%MZ)  $(git rev-parse --short HEAD)$(git diff --quiet || echo '+dirty')  $(lscpu | sed -n 's/^Model name: *//p')"
echo "# load: $(cut -d' ' -f1-3 /proc/loadavg); ROUNDS=$ROUNDS; quiet guard on"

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

# Adds `metric=` to the chain examples' "stages=S  X ns/block/stage" line.
chain_metric="sed -E 's/ +([0-9.]+) ns\\/block/ metric=\\1 ns\\/block/'"

# Reads: every v3-baseline broadcast row. Order: v0.2, flow threads, flow tokio.
for bs in 4096 65536 16384 8192; do
  nb=$(by_mib "$READ_MIB" "$bs")
  for c in 1 4 2 8; do
    group "reads: $((bs / 1024)) KiB x $c (v0.2, flow threads, flow tokio)" \
      "$TM --blocksize $bs --consumers $c --numblocks $nb" \
      "$FT --blocksize $bs --consumers $c --numblocks $nb --exec threads" \
      "$FT --blocksize $bs --consumers $c --numblocks $nb --exec tokio"
  done
done

# Owned delivery (single subscriber) on and off, and the byte high-water mark (D7 default).
nb=$(by_mib "$READ_MIB" 4096)
group "owned delivery and byte mark: 4 KiB x 1 (v0.2, flow, flow --no-owned, flow --hwm 4MiB)" \
  "$TM --blocksize 4096 --consumers 1 --numblocks $nb" \
  "$FT --blocksize 4096 --consumers 1 --numblocks $nb" \
  "$FT --blocksize 4096 --consumers 1 --numblocks $nb --no-owned" \
  "$FT --blocksize 4096 --consumers 1 --numblocks $nb --hwm 4MiB"
nb=$(by_mib "$READ_MIB" 65536)
group "byte mark: 64 KiB x 4 (v0.2, flow --depth 1024, flow --hwm 4MiB)" \
  "$TM --blocksize 65536 --consumers 4 --numblocks $nb" \
  "$FT --blocksize 65536 --consumers 4 --numblocks $nb" \
  "$FT --blocksize 65536 --consumers 4 --numblocks $nb --hwm 4MiB"

# Transport: no reads, 4 KiB.
for c in 1 4 8; do
  nt=$((c == 1 ? 16000000 : 12000000))
  group "transport: 4 KiB x $c, --noread (v0.2, flow threads, flow tokio)" \
    "$TM --blocksize 4096 --consumers $c --noread --numblocks $nt" \
    "$FT --blocksize 4096 --consumers $c --noread --numblocks $nt --exec threads" \
    "$FT --blocksize 4096 --consumers $c --noread --numblocks $nt --exec tokio"
done

# Writing sources (the producer writes every block).
for spec in "4096 4" "8192 4" "65536 4" "4096 8"; do
  read -r bs c <<<"$spec"
  nb=$(by_mib $((READ_MIB / 2)) "$bs")
  group "writing source: $((bs / 1024)) KiB x $c (v0.2 alloc, flow alloc, v0.2 recycle, flow recycle)" \
    "$TM --blocksize $bs --consumers $c --numblocks $nb --source alloc" \
    "$FT --blocksize $bs --consumers $c --numblocks $nb --source alloc" \
    "$TM --blocksize $bs --consumers $c --numblocks $nb --source recycle" \
    "$FT --blocksize $bs --consumers $c --numblocks $nb --source recycle"
done

# Fused chain overhead (metric = ns per block per stage; lower is better).
for s in 1 8 32; do
  group "chain: S=$s (v0.2, flow --batch 1, flow --batch 64; metric = ns/block/stage)" \
    "$CO --stages $s --numblocks 5000000 | $chain_metric" \
    "$FC --stages $s --numblocks 5000000 --batch 1 | $chain_metric" \
    "$FC --stages $s --numblocks 5000000 --batch 64 | $chain_metric"
done

echo
echo "# done: $failed group(s) failed"
exit $((failed > 0))
