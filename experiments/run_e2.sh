#!/usr/bin/env bash
# experiments/run_e2.sh: measurement matrix for E2, execution models.
# Plan: docs/research/04-design-synthesis-and-experiment-plan.md, section 3.2. How to read the
# rows, the models and every deviation from the plan: the doc comment of experiments/e2_exec_models.rs.
#
# Usage:
#   experiments/run_e2.sh | tee bench/exp/e2-$(date +%F).txt   # full matrix, ~7.5 min at ROUNDS=5
#   QUICK=1 experiments/run_e2.sh                                # 1 round, reduced matrix (smoke test)
# Environment: ROUNDS (5; QUICK: 1), SECS (seconds of streaming per run: 0.5; QUICK: 0.15),
#              BIN (default target/release/examples/e2_exec_models).
#
# This script never builds. Build once, before measuring:
#   RUSTFLAGS="-C target-cpu=native" cargo build --release --example e2_exec_models
# It does not check machine load either (the lead does that before starting); it passes --force so
# the binary's own load check does not stop it.
#
# Every group is one interleave.sh call: the commands run round-robin ROUNDS times and each
# variant's median run is printed with its min-max spread. Primary metric: unique= GB/s for block
# rows (higher is better), metric= ns/stage for u64 rows (lower is better). A difference is real only
# if it exceeds max(3%, 2x spread). Rows tagged `oversub` have more runnable pipeline threads than the
# 8 physical cores.
#
# Runs are fixed-time (--secs), so the time budget does not depend on model speed:
# about 149 runs per round x (SECS + ~0.1 s of setup and drain) x ROUNDS = ~7.5 min at the defaults.
#
# Cut from the plan's full matrix (stages 1/4/8 x read/xor/heavy x 4/8/16/64 KiB x every model) to
# fit 10 minutes: heavy at S=1 and S=8, xor at S=1, xor at S=8 except 64 KiB, xor and heavy at
# 8 KiB, heavy at 16 KiB, read at S=1 and S=8 except 4 and 64 KiB. Every hypothesis keeps its rows.
#
# Threaded rows can be bimodal. Smoke runs (busy machine) showed 2-3x swings for ring-threads at
# 64 KiB xor with normal cpu=, and the implementer once saw v02-threads at 0.9 GB/s with cpu=0.57.
# Candidate causes: the v0.2 ring's Block wait strategy (blind 20 us producer sleeps; consumers woken
# per 64 items or after 1 ms), and whether queues settle full (a 1024-slot queue of 64 KiB blocks is
# 64 MiB, so blocks leave L3 before the next stage reads them) or near empty. Rerun any group whose
# spread exceeds 5%, as the plan requires, and read cpu= next to unique=.
set -uo pipefail
cd "$(dirname "$0")/.."

QUICK=${QUICK:-0}
if [[ $QUICK == 1 ]]; then
  ROUNDS=${ROUNDS:-1}
  SECS=${SECS:-0.15}
else
  ROUNDS=${ROUNDS:-5}
  SECS=${SECS:-0.5}
fi
BIN=${BIN:-target/release/examples/e2_exec_models}
IL=experiments/interleave.sh
if [[ ! -x $BIN ]]; then
  echo "missing $BIN; build it first:" >&2
  echo '  RUSTFLAGS="-C target-cpu=native" cargo build --release --example e2_exec_models' >&2
  exit 1
fi

# One command string for interleave.sh. --numblocks is only a cap: --secs ends every run.
r() { echo "$BIN $* --numblocks 1000000000 --secs $SECS --force"; }

failed=0
group() {
  local title=$1
  shift
  echo "## $title"
  if ! "$IL" "$ROUNDS" "$@"; then
    echo "!! FAILED: $title (a run exited non-zero; see stderr above)"
    failed=$((failed + 1))
  fi
}
q() { [[ $QUICK == 1 ]]; } # true in QUICK mode

echo "# E2 execution models  $(date -u +%FT%TZ)  $(git rev-parse --short HEAD 2>/dev/null)  $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2-)"
echo "# ROUNDS=$ROUNDS SECS=$SECS QUICK=$QUICK  binary built $(date -u -r "$BIN" +%FT%TZ)  load1 at start: $(cut -d' ' -f1 /proc/loadavg)"
t_start=$SECONDS

# ---------------------------------------------------------------------------------------------
# 1. H1 / D1 gate: per-stage overhead of a fused segment, u64 pass-through (replicates
#    chain_overhead). Adopt D1 if `segment` saves >= 6 ns/stage over `v02-fused`; keep one
#    Arc<Mutex> per node if < 4. Static seal() if `segment-static` beats `segment` by > 3 ns/stage.
#    Marginal cost per stage = (ns_block(S=32) - ns_block(S=8)) / 24. `--batch 1` = one segment
#    lock per push (a single Inlet::push).
# ---------------------------------------------------------------------------------------------
for s in $(q && echo 8 || echo 1 8 32); do
  u="--payload u64 --work forward --stages $s"
  cmds=("$(r $u --model v02-fused)" "$(r $u --model segment)" "$(r $u --model segment-static)")
  [[ $s != 32 ]] && cmds+=("$(r $u --model segment --batch 1)")
  group "H1 per-stage overhead: u64 forward, S=$s (metric = ns/stage, lower is better)" "${cmds[@]}"
done

# ---------------------------------------------------------------------------------------------
# 2. H5 / take(): a mutating stage (xor) behind thread boundaries. v02-threads and
#    ring-threads --deliver borrow copy every block at each of the K=4 boundaries
#    (copies_per_block=4); take, tokio and fused models copy nothing (owned source).
#    ring-threads borrow vs take isolates the copy on the same ring and threads.
#    The owned pool is sized to hold every queue full, so it never throttles the source:
#    `pool_waits=` must stay near 0 (if it does not, the row is pool-bound, not model-bound).
# ---------------------------------------------------------------------------------------------
for kib in $(q && echo 64 || echo 64 16 4); do
  w="--work xor --stages 4 --blocksize $((kib * 1024))"
  group "H5 owned delivery vs copies: xor, S=4, ${kib} KiB, owned source" \
    "$(r $w --model v02-threads)" \
    "$(r $w --model ring-threads --deliver borrow)" \
    "$(r $w --model ring-threads --deliver take)" \
    "$(r $w --model tokio-tasks)" \
    "$(r $w --model segment)" \
    "$(r $w --model v02-fused)" \
    "$(r $w --model tokio-segment)"
done

# ---------------------------------------------------------------------------------------------
# 2b. Queue-size sensitivity at 64 KiB. --depth 1024 is 64 MiB per queue at 64 KiB (4 queues =
#    16x L3); D7's default is Queue::bytes(4 MiB), i.e. 64 slots at 64 KiB. Smoke runs moved the
#    owned-delivery rows (take, tokio) by up to 2x between the two depths, so H5 (and H2/H3 in 3b)
#    at 64 KiB are also measured at the design's queue size. `segment` has no queue (reference).
# ---------------------------------------------------------------------------------------------
if ! q; then
  w="--work xor --stages 4 --blocksize 65536 --depth 64"
  group "H5 at D7 queue size: xor, S=4, 64 KiB, --depth 64 (4 MiB per queue), owned source" \
    "$(r $w --model v02-threads)" \
    "$(r $w --model ring-threads --deliver borrow)" \
    "$(r $w --model ring-threads --deliver take)" \
    "$(r $w --model tokio-tasks)" \
    "$(r $w --model segment)"
fi

# ---------------------------------------------------------------------------------------------
# 3. H2 / H3 / H4: every stage reads every byte, S=4, 64 MiB pool (reads come from DRAM).
#    H2: segment vs v02-threads / ring-threads, on unique= and gbs_per_core= (cpu= busy cores).
#    H3: tokio-tasks vs v02-threads (stage per thread), at 4 and 64 KiB. mpsc-threads --segments 4
#        runs tokio-tasks' code on 4 dedicated threads: it splits H3's gap into executor vs queue.
#    H4: tokio-segment (one task, one mpsc) vs mpsc-threads --segments 1: the same segment, the same
#        mpsc channel and the same group loop on a dedicated thread, so only the executor differs.
#        ring-threads --segments 1 (the same segment behind the v0.2 ring) and v02-threads
#        --segments 1 (the v0.2 way) are references; against tokio they also change the queue.
# ---------------------------------------------------------------------------------------------
for kib in $(q && echo 4 || echo 4 16 64 8); do
  w="--work read --stages 4 --blocksize $((kib * 1024))"
  group "H2/H3/H4 read, S=4, ${kib} KiB" \
    "$(r $w --model segment)" \
    "$(r $w --model v02-threads)" \
    "$(r $w --model ring-threads)" \
    "$(r $w --model tokio-tasks)" \
    "$(r $w --model tokio-segment)" \
    "$(r $w --model mpsc-threads --segments 1)" \
    "$(r $w --model mpsc-threads --segments 4)" \
    "$(r $w --model ring-threads --segments 1)" \
    "$(r $w --model v02-threads --segments 1)" \
    "$(r $w --model segment-static)" \
    "$(r $w --model v02-fused)"
done

# 3b. The same at D7's queue size (see 2b): read, S=4, 64 KiB, --depth 64.
if ! q; then
  w="--work read --stages 4 --blocksize 65536 --depth 64"
  group "H2/H3/H4 at D7 queue size: read, S=4, 64 KiB, --depth 64 (4 MiB per queue)" \
    "$(r $w --model segment)" \
    "$(r $w --model v02-threads)" \
    "$(r $w --model ring-threads)" \
    "$(r $w --model tokio-tasks)" \
    "$(r $w --model tokio-segment)" \
    "$(r $w --model mpsc-threads --segments 1)"
fi

# ---------------------------------------------------------------------------------------------
# 4. Compute-bound stages (heavy, 4 passes per word), S=4: where stage-per-thread should win on
#    absolute throughput and fusion still wins per core.
# ---------------------------------------------------------------------------------------------
for kib in $(q && echo 4 || echo 4 64); do
  w="--work heavy --stages 4 --blocksize $((kib * 1024))"
  group "compute-bound: heavy, S=4, ${kib} KiB" \
    "$(r $w --model segment)" \
    "$(r $w --model v02-threads)" \
    "$(r $w --model ring-threads)" \
    "$(r $w --model tokio-tasks)" \
    "$(r $w --model tokio-segment)" \
    "$(r $w --model v02-fused)"
done

# ---------------------------------------------------------------------------------------------
# 5. Stage count: S=8 (stage-per-thread is oversub: 9 threads on 8 cores; ring-threads
#    --segments 2 is a non-oversub threaded split), S=1, and xor at S=8.
# ---------------------------------------------------------------------------------------------
for kib in $(q && echo 4 || echo 4 64); do
  w="--work read --stages 8 --blocksize $((kib * 1024))"
  group "stage count: read, S=8, ${kib} KiB" \
    "$(r $w --model segment)" \
    "$(r $w --model v02-threads)" \
    "$(r $w --model ring-threads)" \
    "$(r $w --model ring-threads --segments 2)" \
    "$(r $w --model tokio-tasks)" \
    "$(r $w --model tokio-segment)" \
    "$(r $w --model segment-static)" \
    "$(r $w --model v02-fused)"
done
if ! q; then
  for kib in 4 64; do
    w="--work read --stages 1 --blocksize $((kib * 1024))"
    group "stage count: read, S=1, ${kib} KiB" \
      "$(r $w --model segment)" \
      "$(r $w --model v02-threads)" \
      "$(r $w --model ring-threads)" \
      "$(r $w --model tokio-segment)" \
      "$(r $w --model segment-static)" \
      "$(r $w --model v02-fused)"
  done
  w="--work xor --stages 8 --blocksize 65536"
  group "stage count: xor, S=8, 64 KiB (copies_per_block=8 for borrowed delivery)" \
    "$(r $w --model v02-threads)" \
    "$(r $w --model ring-threads --deliver borrow)" \
    "$(r $w --model ring-threads --deliver take)" \
    "$(r $w --model tokio-tasks)" \
    "$(r $w --model segment)"
fi

# ---------------------------------------------------------------------------------------------
# 6. Sensitivity of the tokio and segment knobs (read, S=4, 4 KiB): one recv per block
#    (--batch 1), tokio's default worker count (one per logical CPU), one segment lock per block.
# ---------------------------------------------------------------------------------------------
w="--work read --stages 4 --blocksize 4096"
group "knobs: read, S=4, 4 KiB" \
  "$(r $w --model tokio-tasks)" \
  "$(r $w --model tokio-tasks --batch 1)" \
  "$(r $w --model tokio-tasks --workers 16)" \
  "$(r $w --model tokio-segment --batch 1)" \
  "$(r $w --model segment --batch 1)"

# ---------------------------------------------------------------------------------------------
# 7. A source that writes every byte (throughput_monitor's recycle). In fused models the same
#    buffer comes straight back, so its writes and reads stay in cache.
# ---------------------------------------------------------------------------------------------
for kib in $(q && echo 4 || echo 4 64); do
  w="--work read --stages 4 --blocksize $((kib * 1024)) --source recycle"
  group "writing source: read, S=4, ${kib} KiB, recycle" \
    "$(r $w --model segment)" \
    "$(r $w --model v02-threads)" \
    "$(r $w --model ring-threads)" \
    "$(r $w --model tokio-tasks)" \
    "$(r $w --model tokio-segment)" \
    "$(r $w --model v02-fused)"
done

echo "# done in $((SECONDS - t_start)) s; load1 at end: $(cut -d' ' -f1 /proc/loadavg); failed groups: $failed"
[[ $failed == 0 ]]
