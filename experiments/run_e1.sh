#!/usr/bin/env bash
# experiments/run_e1.sh: the E1 (edges) measurement matrix, plan §3.1
# (docs/research/04-design-synthesis-and-experiment-plan.md). See experiments/e1_edges.rs for
# what each variant and tag field means.
#
#   experiments/run_e1.sh | tee bench/exp/e1-$(date +%F).txt   # ROUNDS=5 by default
#   ROUNDS=3 experiments/run_e1.sh
#   QUICK=1 experiments/run_e1.sh                               # 1 round, reduced matrix, 1/4 of the blocks
#   DRYRUN=1 experiments/run_e1.sh                              # list the commands, run nothing
#
# Never builds. Build first (the validity-gate rows also use throughput_monitor if it is built):
#   RUSTFLAGS="-C target-cpu=native" cargo build --release --example e1_edges --example throughput_monitor
# Does not check load (the lead does, plan §3.0 step 1); every e1 run gets --force.
#
# Each "## section" is one experiments/interleave.sh group: its commands run round-robin ROUNDS
# times and each prints its median run (by unique=, or metric= for idle rows) plus the min-max
# spread. Rerun a group whose spread exceeds 5%; treat a difference as real only above
# max(3%, 2x spread). Groups are ordered most decision-relevant first. Every e1 run verifies
# counts, per-block contents/sequence and ownership, and exits non-zero on failure; a failed
# group is reported as "!! group failed" and the script carries on.
#
# Sizing: about 0.3-1.0 s of streaming per run (8 GiB of payload per read run; transport block
# counts per edge and consumer count, sized from smoke rates). Estimated total at ROUNDS=5 on a
# quiet machine: ~7 min (not yet timed on a quiet machine; per-row counts are explicit below).
set -uo pipefail
cd "$(dirname "$0")/.."

BIN=target/release/examples/e1_edges
TM=target/release/examples/throughput_monitor
if [[ ! -x $BIN ]]; then
  echo "missing $BIN: build it first (see the header of $0)" >&2
  exit 1
fi
QUICK=${QUICK:-0}
if [[ $QUICK == 1 ]]; then ROUNDS=1; DIV=4; IDLE_MS=300; else ROUNDS=${ROUNDS:-5}; DIV=1; IDLE_MS=1000; fi
READ_MIB=8192 # payload per read run

e1() { printf '%s --force' "$BIN"; printf ' %s' "$@"; }
n() { echo $(($1 / DIV)); }                         # a block count, scaled for QUICK
by_mib() { echo $(($1 * 1048576 / $2 / DIV)); }     # blocks carrying $1 MiB at block size $2

failed=0
group() {
  local title=$1
  shift
  printf '\n## %s\n' "$title"
  if [[ ${DRYRUN:-0} == 1 ]]; then
    printf '%s\n' "$@"
    return
  fi
  experiments/interleave.sh "$ROUNDS" "$@" || {
    echo "!! group failed (exit $?): $title"
    failed=$((failed + 1))
  }
}

# Transport: 4 KiB, no reads, every edge with thread consumers, plus ring3-batch and tokio-mpsc
# with task consumers. Args: consumers, then block counts for rings, xbeam, tokio-mpsc (thread),
# tokio-mpsc (task), tokio-bcast.
transport() {
  local c=$1 label=""
  ((c >= 8)) && label=" (oversub: $c consumers + producer > 8 cores)"
  group "H1/H2/H4 transport: 4 KiB, --noread, $c consumer(s)$label" \
    "$(e1 --edge ring02 --noread --consumers "$c" --numblocks "$(n "$2")")" \
    "$(e1 --edge ring3 --noread --consumers "$c" --numblocks "$(n "$2")")" \
    "$(e1 --edge ring3-batch --noread --consumers "$c" --numblocks "$(n "$2")")" \
    "$(e1 --edge ring3-bytes --noread --consumers "$c" --numblocks "$(n "$2")")" \
    "$(e1 --edge ring3-batch --noread --consumers "$c" --numblocks "$(n "$2")" --consumer task)" \
    "$(e1 --edge xbeam --noread --consumers "$c" --numblocks "$(n "$3")")" \
    "$(e1 --edge tokio-mpsc --noread --consumers "$c" --numblocks "$(n "$4")")" \
    "$(e1 --edge tokio-mpsc --noread --consumers "$c" --numblocks "$(n "$5")" --consumer task)" \
    "$(e1 --edge tokio-bcast --noread --consumers "$c" --numblocks "$(n "$6")")"
}

# Reads from DRAM (64 MiB pool): ring02 / ring3 / ring3-batch with thread consumers, ring3-batch
# task consumers at spin 0/1/5 us, tokio-mpsc task consumers. Args: block size, consumers, MiB
# for the (slower) tokio-mpsc row, then optional extra commands.
reads() {
  local b=$1 c=$2 mpsc_mib=$3 label="" nb
  shift 3
  nb=$(by_mib $READ_MIB "$b")
  ((c >= 8)) && label=" (oversub)"
  group "H1/H5 reads: $((b / 1024)) KiB x $c$label" \
    "$(e1 --edge ring02 --blocksize "$b" --consumers "$c" --numblocks "$nb")" \
    "$(e1 --edge ring3 --blocksize "$b" --consumers "$c" --numblocks "$nb")" \
    "$(e1 --edge ring3-batch --blocksize "$b" --consumers "$c" --numblocks "$nb")" \
    "$(e1 --edge ring3-batch --blocksize "$b" --consumers "$c" --numblocks "$nb" --consumer task --spin-us 0)" \
    "$(e1 --edge ring3-batch --blocksize "$b" --consumers "$c" --numblocks "$nb" --consumer task --spin-us 1)" \
    "$(e1 --edge ring3-batch --blocksize "$b" --consumers "$c" --numblocks "$nb" --consumer task --spin-us 5)" \
    "$(e1 --edge tokio-mpsc --blocksize "$b" --consumers "$c" --numblocks "$(by_mib "$mpsc_mib" "$b")" --consumer task)" \
    "$@"
}

# Producer writes: --source recycle (eff = unique / producer alone). Args: block size.
writes() {
  local b=$1 nb
  nb=$(by_mib $READ_MIB "$b")
  group "H2 producer writes: --source recycle, $((b / 1024)) KiB x 4" \
    "$(e1 --edge ring02 --source recycle --blocksize "$b" --consumers 4 --numblocks "$nb")" \
    "$(e1 --edge ring3 --source recycle --blocksize "$b" --consumers 4 --numblocks "$nb")" \
    "$(e1 --edge ring3-batch --source recycle --blocksize "$b" --consumers 4 --numblocks "$nb")"
}

# The task producer runs with the default --workers (consumers + 1 = 5) as planned, and with
# --workers 1: with thread consumers the producer is the only task, and the 4 idle workers are
# woken on each of its cooperative yields (pcpu= counts all workers).
async_producer() {
  local nb
  nb=$(by_mib $READ_MIB 4096)
  group "Async producer: ring3-batch 4 KiB x 4, --producer task vs thread, reads and noread" \
    "$(e1 --edge ring3-batch --consumers 4 --numblocks "$nb" --producer thread)" \
    "$(e1 --edge ring3-batch --consumers 4 --numblocks "$nb" --producer task)" \
    "$(e1 --edge ring3-batch --consumers 4 --numblocks "$nb" --producer task --workers 1)" \
    "$(e1 --edge ring3-batch --consumers 4 --noread --numblocks "$(n 12000000)" --producer thread)" \
    "$(e1 --edge ring3-batch --consumers 4 --noread --numblocks "$(n 12000000)" --producer task)" \
    "$(e1 --edge ring3-batch --consumers 4 --noread --numblocks "$(n 12000000)" --producer task --workers 1)"
}

idle() {
  group "H6 idle: CPU while the queue is empty, 4 consumers (metric = idle_cores, lower is better)" \
    "$(e1 --edge ring02 --idle-ms $IDLE_MS --numblocks "$(n 100000)")" \
    "$(e1 --edge ring3 --idle-ms $IDLE_MS --numblocks "$(n 100000)")" \
    "$(e1 --edge ring3 --idle-ms $IDLE_MS --numblocks "$(n 100000)" --park-timeout-us 0)" \
    "$(e1 --edge ring3 --idle-ms $IDLE_MS --numblocks "$(n 100000)" --consumer task)"
}

validity() {
  if [[ ! -x $TM ]]; then
    printf '\n## Validity gate skipped: %s is not built\n' "$TM"
    return
  fi
  local nb
  nb=$(by_mib $READ_MIB 4096)
  if [[ $QUICK == 1 ]]; then
    group "Validity gate: throughput_monitor vs ring02, 4 KiB x 4 reads (must agree within 5%)" \
      "$TM --blocksize 4096 --consumers 4 --numblocks $nb" \
      "$(e1 --edge ring02 --consumers 4 --numblocks "$nb")"
    return
  fi
  group "Validity gate: throughput_monitor vs ring02; 4 KiB x 4 reads must agree within 5%; 4 KiB x 1 noread: ring02 expected faster (no stage lock)" \
    "$TM --blocksize 4096 --consumers 4 --numblocks $nb" \
    "$(e1 --edge ring02 --consumers 4 --numblocks "$nb")" \
    "$TM --blocksize 4096 --consumers 1 --noread --numblocks $(n 8000000)" \
    "$(e1 --edge ring02 --consumers 1 --noread --numblocks "$(n 8000000)")"
}

vpgather=$(command -v objdump >/dev/null &&
  objdump -d --no-show-raw-insn "$BIN" | awk '/bench3sum.*>:$/,/ret/' | grep -c vpgather)
tm_vpgather=n/a
if [[ -x $TM ]] && command -v objdump >/dev/null; then
  tm_vpgather=$(objdump -d --no-show-raw-insn "$TM" | awk '/common3sum.*>:$/,/ret/' | grep -c vpgather)
fi
echo "# e1_edges  $(date -u +%Y-%m-%dT%H:%MZ)  $(git rev-parse --short HEAD)$(git diff --quiet 2>/dev/null || echo +dirty)  $(lscpu 2>/dev/null | sed -n 's/^Model name: *//p')"
echo "# ROUNDS=$ROUNDS QUICK=$QUICK  load: $(cut -d' ' -f1-3 /proc/loadavg)  vpgather in bench::sum: ${vpgather:-?}, in throughput_monitor's sum: $tm_vpgather (both must be 0)"

validity
#           consumers  rings      xbeam     mpsc-thread  mpsc-task  bcast
transport 4 12000000 1500000 150000 500000 4000000
# Extra rows: the plan's literal producer-wake rule, and task consumers with no spare tokio worker
# (the default --workers is consumers + 1; with a thread producer the spare worker is idle, and
# tokio wakes it on every cooperative yield, so this row shows how much of any H5 gap that costs).
reads 4096 4 2048 \
  "$(e1 --edge ring3 --blocksize 4096 --consumers 4 --numblocks "$(by_mib $READ_MIB 4096)" --pwake own)" \
  "$(e1 --edge ring3-batch --blocksize 4096 --consumers 4 --numblocks "$(by_mib $READ_MIB 4096)" --consumer task --spin-us 0 --workers 4)"
transport 1 16000000 10000000 1500000 3000000 7000000
writes 4096
if [[ $QUICK == 1 ]]; then
  reads 65536 4 $READ_MIB
  async_producer
  idle
else
  reads 65536 4 $READ_MIB "$(e1 --edge ring3 --blocksize 65536 --consumers 4 --numblocks "$(by_mib $READ_MIB 65536)" --pwake own)"
  reads 16384 4 6144
  writes 65536
  transport 8 8000000 800000 50000 200000 1000000
  async_producer
  idle
  reads 4096 1 4096
  reads 4096 8 1024
  reads 65536 1 $READ_MIB
  reads 65536 8 4096
  reads 16384 1 $READ_MIB
  reads 16384 8 3072
  reads 8192 4 4096
  reads 8192 1 6144
  reads 8192 8 2048
fi

printf '\n# done: %d group(s) failed\n' "$failed"
((failed == 0))
