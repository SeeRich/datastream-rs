#!/usr/bin/env bash
# experiments/run_e6.sh: E6 measurement matrix (simulated FPGA backend and block pools).
# Plan: docs/research/04-design-synthesis-and-experiment-plan.md section 3.6; flags and output
# format: the doc comment at the top of experiments/e6_device_backend.rs.
#
# Uses the PREBUILT binary and never builds. Build it first:
#   RUSTFLAGS="-C target-cpu=native" cargo build --release --example e6_device_backend
# Run (the lead checks machine load first; this script does not):
#   experiments/run_e6.sh | tee bench/exp/e6-$(date +%F).txt
#   ROUNDS=5 (default): rounds per interleaved group.
#   QUICK=1: one round, reduced matrix (a smoke test of the script).
#   TARGET_S=0.5 (default): seconds per process run, used to size --numblocks.
#
# Each comparison group goes through experiments/interleave.sh: the commands run round-robin,
# and each prints its median run plus the min-max spread. Gates (H2 abort, checker self-test)
# run every command every round, and every run must pass. A failing group is reported, and the
# script carries on with the next one; the exit status is 1 if anything failed.
# About 3-4 minutes at ROUNDS=5 on an i9-9900K (estimated: ~280 runs of ~0.5 s plus startup).
#
# Variant names: `-notags` = owner tags off, `-poisonoff`/`-poisonfull` = --poison off|full (no
# suffix: tags on and edge poison, the default). `-notags-poisonoff` rows carry no debug aids at all
# (production-equivalent); every row still checks checksums, counts, order and leaks.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

BIN=target/release/examples/e6_device_backend
IL=experiments/interleave.sh
QUICK=${QUICK:-0}
ROUNDS=${ROUNDS:-5}
[[ $QUICK == 1 ]] && ROUNDS=1
TARGET_S=${TARGET_S:-0.5}
[[ -x $BIN ]] || { echo "missing $BIN: build it first (see the header of $0)" >&2; exit 1; }

# --force: the lead has already checked load. timeout: a hang fails its group instead of the run.
E="timeout 60 $BIN --force"
status=0

# nb GBPS BLOCKSIZE: --numblocks for about TARGET_S seconds at an expected rate (at least 2000).
nb() { LC_ALL=C awk -v g="$1" -v b="$2" -v t="$TARGET_S" 'BEGIN { n = int(g * 1e9 * t / b); if (n < 2000) n = 2000; print n }'; }
# bufs W J: pools large enough that the window, not the pool, bounds work in flight.
bufs() { local n=$(( 2 * $1 * $2 )); (( n < 32 )) && n=32; echo "--h2d-bufs $n --d2h-bufs $n"; }

group() { # group "title" 'cmd' ...
  echo; echo "## $1"; shift
  "$IL" "$ROUNDS" "$@" || { echo "!! group failed (exit $?)"; status=1; }
}
gate() { # gate ROUNDS "title" 'cmd' ...: every run must exit 0
  local rounds=$1 title=$2; shift 2
  echo; echo "## $title"
  local pass=0 total=0
  for ((r = 0; r < rounds; r++)); do
    for c in "$@"; do
      total=$((total + 1))
      if bash -c "$c"; then pass=$((pass + 1)); else echo "!! FAILED (exit $?): $c"; status=1; fi
    done
  done
  echo "gate: $pass/$total runs passed"
}

echo "# e6_device_backend  $(date -u +%FT%TZ)  $(git rev-parse --short HEAD 2>/dev/null)  ROUNDS=$ROUNDS QUICK=$QUICK TARGET_S=$TARGET_S"
echo "# $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')   uptime:$(uptime)"

# ---------------------------------------------------------------------------------------------
# 1. H2, the hard gate: dropping the pipe while the card still holds jobs must cause zero ownership
#    violations, return every buffer, and deliver exactly what was forwarded. abort_ok also
#    requires on_card_jobs > 0 (the card owned buffers at the drop, so the gate is not vacuous).
#    L >= 50 us keeps several jobs on the card at the drop. (Every throughput row below also
#    fails, non-zero exit, on any violation.)
ABORT=(
  "$E --mode device --driver thread --byob on  --blocksize 65536 --latency-us 50 --numblocks 20000 --abort-after 3000"
  "$E --mode device --driver tokio  --byob on  --blocksize 65536 --latency-us 50 --numblocks 20000 --abort-after 3000"
  "$E --mode device --driver thread --byob off --blocksize 4096 --blocks-per-job 4 --latency-us 50 --numblocks 50000 --abort-after 7777"
  "$E --mode device --driver tokio  --byob off --blocksize 4096 --blocks-per-job 4 --latency-us 50 --numblocks 50000 --abort-after 7777"
  "$E --mode device --driver thread --byob on  --blocksize 4096 --latency-us 200 --numblocks 5000 --abort-after 1000"
)
if [[ $QUICK == 1 ]]; then ABORT=("${ABORT[0]}" "${ABORT[3]}"); fi
gate "$ROUNDS" "H2 ownership gate: abort with jobs in flight (every line: abort_ok=1 violations=0 leaks=0)" "${ABORT[@]}"

# ---------------------------------------------------------------------------------------------
# 2. H1 headline: 64 KiB, W=8, L=5 us, G=10 GB/s. Expect unique >= 9 and eff (unique/predicted) >= 90%.
N=$(nb 10 65536)
group "H1 headline: 64 KiB, W=8, L=5us, G=10 (expect unique >= 9 GB/s, eff >= 90%), thread vs tokio driver" \
  "$E --mode device --driver thread --blocksize 65536 --window 8 --latency-us 5 --dev-gbps 10 --numblocks $N" \
  "$E --mode device --driver tokio  --blocksize 65536 --window 8 --latency-us 5 --dev-gbps 10 --numblocks $N"

# ---------------------------------------------------------------------------------------------
# 3. H6 (decides D10): 4 KiB x 4 consumers through v0.2 ThreadedBuffer::broadcast. Pool must be
#    >= recycle (baseline 20.9) and >= 1.15 x alloc (baseline 17.1). The plan's pool carries the
#    ownership debug aids (owner tags, edge poison). The *-notags-poisonoff rows drop them, as a
#    release build of the framework would: judge D10 on those, and read the gap as the cost of
#    the debug aids. chan is a FIFO free list, so it cycles through all pool_bufs (ring + 64)
#    buffers; mutex is LIFO and reuses the hottest one.
N=$(nb 20 4096)
group "H6 CPU pools: 4 KiB x 4 consumers (pool >= recycle and >= 1.15 x alloc?)" \
  "$E --mode pool --source alloc   --blocksize 4096 --consumers 4 --numblocks $N" \
  "$E --mode pool --source recycle --blocksize 4096 --consumers 4 --numblocks $N" \
  "$E --mode pool --source pool --freelist chan  --owner-tags off --poison off --blocksize 4096 --consumers 4 --numblocks $N" \
  "$E --mode pool --source pool --freelist mutex --owner-tags off --poison off --blocksize 4096 --consumers 4 --numblocks $N" \
  "$E --mode pool --source pool --freelist chan  --blocksize 4096 --consumers 4 --numblocks $N" \
  "$E --mode pool --source pool --freelist mutex --blocksize 4096 --consumers 4 --numblocks $N"

# ---------------------------------------------------------------------------------------------
# 4. H3 BYOB: zero-copy into lent DMA buffers vs host buffers bounce-copied at submit, with the
#    device faster than 10 GB/s. Check eng_pass_gbps / eng_late_us: if the simulator is the limit,
#    the row does not test H3.
N=$(nb 18 65536)
group "H3 BYOB on vs off: 64 KiB, J=1, W=8, L=5us, unthrottled device (G=0)" \
  "$E --mode device --byob on  --blocksize 65536 --dev-gbps 0 --numblocks $N" \
  "$E --mode device --byob off --blocksize 65536 --dev-gbps 0 --numblocks $N"
if [[ $QUICK != 1 ]]; then
  group "H3 BYOB on vs off: 64 KiB, J=1, W=8, L=5us, G=20" \
    "$E --mode device --byob on  --blocksize 65536 --dev-gbps 20 --numblocks $N" \
    "$E --mode device --byob off --blocksize 65536 --dev-gbps 20 --numblocks $N"
  N=$(nb 10 4096)
  group "H3 BYOB on vs off: 4 KiB, J=16, W=8, L=5us, G=0" \
    "$E --mode device --byob on  --blocksize 4096 --blocks-per-job 16 $(bufs 8 16) --dev-gbps 0 --numblocks $N" \
    "$E --mode device --byob off --blocksize 4096 --blocks-per-job 16 $(bufs 8 16) --dev-gbps 0 --numblocks $N"
fi

# ---------------------------------------------------------------------------------------------
# 5. H4 host cost per job (host_us_per_job <= 1 us), thread vs tokio driver.
N=$(nb 4.5 4096)
group "H4 host cost: 4 KiB, J=1, W=8, L=5us, G=10 (host_us_per_job <= 1?), thread vs tokio; -notags-poisonoff = without debug aids" \
  "$E --mode device --driver thread --blocksize 4096 --numblocks $N" \
  "$E --mode device --driver tokio  --blocksize 4096 --numblocks $N" \
  "$E --mode device --driver thread --owner-tags off --poison off --blocksize 4096 --numblocks $N" \
  "$E --mode device --driver tokio  --owner-tags off --poison off --blocksize 4096 --numblocks $N"
if [[ $QUICK != 1 ]]; then
  group "H4 host cost when the driver always parks (--spin-us 0: every wait is an IRQ wake), 4 KiB, J=1" \
    "$E --mode device --driver thread --spin-us 0 --blocksize 4096 --numblocks $N" \
    "$E --mode device --driver tokio  --spin-us 0 --blocksize 4096 --numblocks $N"
  N=$(nb 10 4096)
  group "H4 host cost per block at J=16: 4 KiB, W=8, L=5us, G=10, thread vs tokio" \
    "$E --mode device --driver thread --blocksize 4096 --blocks-per-job 16 $(bufs 8 16) --numblocks $N" \
    "$E --mode device --driver tokio  --blocksize 4096 --blocks-per-job 16 $(bufs 8 16) --numblocks $N"
  N=$(nb 4.5 4096)
  group "pool free list in the device path: chan vs mutex, 4 KiB, J=1, W=8, L=5us, G=10" \
    "$E --mode device --freelist chan  --blocksize 4096 --numblocks $N" \
    "$E --mode device --freelist mutex --blocksize 4096 --numblocks $N"
fi

if [[ $QUICK != 1 ]]; then
  # -------------------------------------------------------------------------------------------
  # 6. H1 sweeps.
  cmds=()
  for J in 1 2 4 8 16 32; do
    g=$(LC_ALL=C awk -v j=$J 'BEGIN { r = 4.5 * j; if (r > 10) r = 10; print r }')
    cmds+=("$E --mode device --blocksize 4096 --blocks-per-job $J $(bufs 8 $J) --numblocks $(nb "$g" 4096)")
  done
  group "H1 job-size sweep: 4 KiB, W=8, L=5us, G=10, J=1..32 (which J reaches 50% = 5 GB/s?)" "${cmds[@]}"

  cmds=()
  for W in 1 2 4 8 16; do
    g=$(LC_ALL=C awk -v w=$W 'BEGIN { r = 1.31 * w; if (r > 10) r = 10; print r }')
    cmds+=("$E --mode device --blocksize 65536 --window $W $(bufs $W 1) --latency-us 50 --numblocks $(nb "$g" 65536)")
  done
  group "H1 Little's law: 64 KiB, L=50us, G=10, W=1,2,4,8,16 (predicted = min(10, W x 64 KiB / 50 us); W=16 saturates at G)" "${cmds[@]}"

  # -------------------------------------------------------------------------------------------
  # 7. The device path against the same transform as a fused CPU stage (unthrottled, no latency).
  N=$(nb 18 65536)
  group "device path vs fused CPU stage: 64 KiB, G=0, L=0" \
    "$E --mode cpu --driver thread --blocksize 65536 --numblocks $N" \
    "$E --mode cpu --driver tokio  --blocksize 65536 --numblocks $N" \
    "$E --mode device --driver thread --blocksize 65536 --dev-gbps 0 --latency-us 0 --numblocks $N" \
    "$E --mode device --driver tokio  --blocksize 65536 --dev-gbps 0 --latency-us 0 --numblocks $N"
  N=$(nb 8 4096)
  group "device path vs fused CPU stage: 4 KiB, G=0, L=0 (device J=1 and J=16)" \
    "$E --mode cpu --blocksize 4096 --numblocks $N" \
    "$E --mode device --blocksize 4096 --dev-gbps 0 --latency-us 0 --numblocks $N" \
    "$E --mode device --blocksize 4096 --blocks-per-job 16 $(bufs 8 16) --dev-gbps 0 --latency-us 0 --numblocks $N"

  # -------------------------------------------------------------------------------------------
  # 8. H6 secondary rows.
  N=$(nb 27 65536)
  NT="--owner-tags off --poison off"
  group "H6 CPU pools: 64 KiB x 4 consumers" \
    "$E --mode pool --source alloc   --blocksize 65536 --consumers 4 --numblocks $N" \
    "$E --mode pool --source recycle --blocksize 65536 --consumers 4 --numblocks $N" \
    "$E --mode pool --source pool --freelist chan  $NT --blocksize 65536 --consumers 4 --numblocks $N" \
    "$E --mode pool --source pool --freelist mutex $NT --blocksize 65536 --consumers 4 --numblocks $N"
  N=$(nb 13 4096)
  group "H6 CPU pools: 4 KiB x 8 consumers (oversub: 9 runnable threads > 8 cores)" \
    "$E --mode pool --source alloc   --blocksize 4096 --consumers 8 --numblocks $N" \
    "$E --mode pool --source recycle --blocksize 4096 --consumers 8 --numblocks $N" \
    "$E --mode pool --source pool --freelist chan  $NT --blocksize 4096 --consumers 8 --numblocks $N" \
    "$E --mode pool --source pool --freelist mutex $NT --blocksize 4096 --consumers 8 --numblocks $N"
  N=$(nb 20 4096)
  group "H6 cost of the ownership debug aids: pool (chan), 4 KiB x 4: tags off+poison off | tags on+poison off | tags on+edge (plan default) | tags on+full" \
    "$E --mode pool --source pool --owner-tags off --poison off --blocksize 4096 --consumers 4 --numblocks $N" \
    "$E --mode pool --source pool --poison off  --blocksize 4096 --consumers 4 --numblocks $N" \
    "$E --mode pool --source pool --poison edge --blocksize 4096 --consumers 4 --numblocks $N" \
    "$E --mode pool --source pool --poison full --blocksize 4096 --consumers 4 --numblocks $N"
fi

# ---------------------------------------------------------------------------------------------
# 9. Checker self-test: deliberately broken glue must be caught (selftest=pass), which shows that
#    violations=0 above means something. Runs once; these are not measurements. Their stderr
#    (the expected VIOLATION messages) is discarded. The two -notags-poisonoff lines show that
#    checksums alone still catch early release and host writes in rows without debug aids
#    (skip-quiesce needs the owner tags, which is why the H2 gate always runs with them).
gate 1 "checker self-test: injected bugs must be detected (every line: selftest=pass)" \
  "$E --mode device --inject early-release --blocksize 4096 --numblocks 4000 --latency-us 50 2>/dev/null" \
  "$E --mode device --inject skip-quiesce  --blocksize 4096 --numblocks 4000 --latency-us 200 --abort-after 1000 2>/dev/null" \
  "$E --mode device --inject host-write    --blocksize 4096 --numblocks 4000 --latency-us 200 2>/dev/null" \
  "$E --mode device --inject early-release --owner-tags off --poison off --blocksize 4096 --numblocks 4000 --latency-us 50 2>/dev/null" \
  "$E --mode device --inject host-write    --owner-tags off --poison off --blocksize 4096 --numblocks 4000 --latency-us 200 2>/dev/null"

echo
if [[ $status == 0 ]]; then echo "# run_e6: all groups completed"; else echo "# run_e6: SOME GROUPS FAILED (see '!!' lines)"; fi
exit $status
