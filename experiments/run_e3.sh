#!/usr/bin/env bash
# experiments/run_e3.sh: E3 measurement matrix, sync vs async processor call overhead.
# Plan: docs/research/04-design-synthesis-and-experiment-plan.md section 3.3. What each variant,
# flag and output field means is in the doc comment of experiments/e3_async_calls.rs.
#
# Runs the PREBUILT binary and never builds. Build it first:
#   RUSTFLAGS="-C target-cpu=native" cargo build --release --example e3_async_calls
# Usage:
#   experiments/run_e3.sh | tee bench/exp/e3-$(date +%F).txt
#   ROUNDS=5      rounds per group (default 5), run A B C A B C ... by experiments/interleave.sh,
#                 which prints each row's median run and its min-max spread
#   QUICK=1       one round and a reduced matrix, to check the script itself
#   ONLY=REGEX    run only the groups whose title matches (bash regex), e.g. to rerun a group
#                 whose spread exceeded 5%: ONLY='^H1' experiments/run_e3.sh
#   TARGET_MS=600 timed region per process (scales every row's --numblocks)
#   BIN=PATH      another build of the same source. The codegen note in the .rs file says the
#                 async state machines are not fully inlined with the default profile (16 codegen
#                 units, no LTO). To check whether that matters for H1/H3, build a second binary
#                 into its own target dir without touching Cargo.toml:
#                   CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_LTO=fat \
#                   RUSTFLAGS="-C target-cpu=native" cargo build --release \
#                     --example e3_async_calls --target-dir target/e3-lto
#                 then: BIN=target/e3-lto/release/examples/e3_async_calls ONLY='^H1|^H3' ...
# The lead checks machine load before running (plan section 3.0); this script records uptime and
# top in its header but does not refuse to run, and passes --force.
#
# A run that fails a correctness check (or panics) prints no result line. It does not stop the
# matrix (interleave.sh runs under `set -e`, so a bare failing command would abort everything):
# it is listed under "# FAILED" after its group and again at the end, and the script exits 1.
# A row whose every run failed shows "NO RESULT".
#
# Sizing: each run's --numblocks is computed from an estimated ns/block (the first argument of
# `c`, taken from smoke runs on a busy machine) so the timed region is about TARGET_MS (600 ms).
# With warmup (10%) and setup, one process takes about 0.4-0.8 s on a quiet i9-9900K; the full
# matrix (72 rows x 5 rounds) takes about 4 minutes, QUICK=1 (36 rows x 1 round) about 25 s.
#
# Reading the output: metric = ns_stage (ns_block for harness). The hypotheses are stated per
# block, so compare ns_block between rows with the same --stages. A difference is real only if it
# exceeds max(3%, 2x spread); rerun a group whose spread exceeds 5%.
# H1/H3: `async-head` (driver=future) is the gated shape, a driver future boxed once as a Pipe
# would spawn it. `--driver poll` polls the same RPITIT future per block from a plain loop, as
# async-pipe does: LLVM inlines `process` there but not into the driver future, so the gap
# between the two is driver shape and inlining, not RPITIT itself. Report both.
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=${BIN:-target/release/examples/e3_async_calls}
SRC=experiments/e3_async_calls.rs
IL=experiments/interleave.sh
QUICK=${QUICK:-0}
ROUNDS=${ROUNDS:-5}
TARGET_MS=${TARGET_MS:-600}
ONLY=${ONLY:-}
if [[ $QUICK == 1 ]]; then ROUNDS=1; fi
if [[ ! -x $BIN ]]; then
  echo "error: $BIN not found; build it first (see the top of this script)" >&2
  exit 1
fi
FAILS=$(mktemp)
trap 'rm -f "$FAILS"' EXIT
export BIN FAILS

# run1 ARGS...: one process of the binary. interleave.sh runs each command with `bash -c`, which
# inherits this exported function. A failure is recorded in $FAILS (command, exit status and its
# stderr) instead of failing the command, so the rest of the matrix still runs.
run1() {
  local err st=0
  err=$(mktemp)
  "$BIN" --force "$@" 2>"$err" || st=$?
  if [[ $st != 0 ]]; then
    { echo "FAILED (exit $st): $BIN --force $*"; sed 's/^/    /' "$err"; } >>"$FAILS"
  fi
  cat "$err" >&2
  rm -f "$err"
}
export -f run1

# c EST_NS_PER_BLOCK ARGS...: one command, with --numblocks sized from the estimate.
c() {
  local est=$1
  shift
  echo "run1 --numblocks $((TARGET_MS * 1000000 / est)) $*"
}
group() {
  if [[ -n $ONLY && ! $1 =~ $ONLY ]]; then return 0; fi
  echo
  echo "## $1"
  shift
  local before
  before=$(wc -l <"$FAILS")
  "$IL" "$ROUNDS" "$@"
  tail -n +"$((before + 1))" "$FAILS" | sed 's/^/# /'
}
full() { [[ $QUICK != 1 ]]; }

U="--payload u64 --work forward"
K4F="--payload 4k --work forward"
K4R="--payload 4k --work read"
K64R="--payload 64k --work read"

echo "# E3 async calls  $(date -u +%FT%TZ)  rev=$(git rev-parse --short HEAD 2>/dev/null || echo '?')  rounds=$ROUNDS quick=$QUICK target_ms=$TARGET_MS${ONLY:+ only=$ONLY}"
echo "# binary $BIN built $(date -u -r "$BIN" +%FT%TZ)  source $SRC sha256=$(sha256sum "$SRC" | cut -c1-16)"
if [[ $SRC -nt $BIN ]]; then
  echo "# WARNING: $SRC is newer than $BIN; rebuild unless you know the binary is current" | tee /dev/stderr
fi
echo "# uptime:$(uptime)"
if command -v top >/dev/null; then
  # `|| true`: head may close the pipe early, and pipefail would turn top's SIGPIPE into an exit.
  { top -bn1 -o %CPU | head -15 | sed 's/^/# top: /'; } || true
fi
if command -v objdump >/dev/null; then
  # Plan section 3.0 step 3: must print 0 (the vpgatherdq trap capped one core at 21 GB/s).
  sum_dis=$(objdump -d --no-show-raw-insn "$BIN" 2>/dev/null | awk '/bench3sum.*>:$/,/ret/' || true)
  if [[ -z $sum_dis ]]; then
    echo "# vpgather check: bench::sum not found in $BIN"
  else
    echo "# vpgather in bench::sum: $(grep -c vpgather <<<"$sum_dis" || true)"
  fi
fi

# --- D6: can an async processor head a pipe at (almost) sync cost? -------------------------------

group "H1 (D6 gate): RPITIT async head vs sync dyn call, S=1 (u64, forward)" \
  "$(c 14 --variant sync-dyn --stages 1 $U)" \
  "$(c 22 --variant async-head --stages 1 $U)" \
  "$(c 20 --variant async-head --stages 1 --emit inline $U)" \
  "$(c 16 --variant async-head --stages 1 --driver poll $U)" \
  "$(c 15 --variant async-head --stages 1 --driver poll --emit inline $U)" \
  "$(c 12 --variant sync-static --stages 1 $U)" \
  "$(c 28 --variant async-static --stages 1 $U)" \
  "$(c 12 --variant harness $U)"

group "H3: async head + sync dyn tail vs all-sync segment, S=4 (u64, forward)" \
  "$(c 21 --variant sync-dyn --stages 4 $U)" \
  "$(c 30 --variant async-head --stages 4 $U)" \
  "$(c 27 --variant async-head --stages 4 --emit inline $U)" \
  "$(c 23 --variant async-head --stages 4 --driver poll $U)" \
  "$(c 11 --variant sync-static --stages 4 $U)" \
  "$(c 70 --variant async-static --stages 4 $U)"

if full; then
  group "H3: async head + sync dyn tail vs all-sync segment, S=8 (u64, forward)" \
    "$(c 32 --variant sync-dyn --stages 8 $U)" \
    "$(c 44 --variant async-head --stages 8 $U)" \
    "$(c 40 --variant async-head --stages 8 --emit inline $U)" \
    "$(c 34 --variant async-head --stages 8 --driver poll $U)" \
    "$(c 12 --variant sync-static --stages 8 $U)" \
    "$(c 130 --variant async-static --stages 8 $U)"
fi

# --- Async group gate: domain (fused async stages) vs pipe (async stage behind a hop), 4 KiB -----

group "Async group gate: async-domain vs async-pipe, S=1, 4 KiB read (consumer-bound)" \
  "$(c 185 --variant async-domain --stages 1 $K4R)" \
  "$(c 190 --variant async-pipe --stages 1 $K4R)" \
  "$(c 180 --variant async-pipe --stages 1 --emit inline $K4R)" \
  "$(c 180 --variant sync-pipe --stages 1 $K4R)" \
  "$(c 165 --variant sync-dyn --stages 1 $K4R)"

if full; then
  group "Async group gate: async-domain vs async-pipe, S=1, 4 KiB forward (transport-bound)" \
    "$(c 22 --variant async-domain --stages 1 $K4F)" \
    "$(c 50 --variant async-pipe --stages 1 $K4F)" \
    "$(c 45 --variant async-pipe --stages 1 --emit inline $K4F)" \
    "$(c 50 --variant sync-pipe --stages 1 $K4F)" \
    "$(c 14 --variant sync-dyn --stages 1 $K4F)"
fi

# --- H2: boxed future per call (async_trait style) ------------------------------------------------

group "H2: boxed future per call vs sync dyn (u64, forward; see allocs_per_block)" \
  "$(c 33 --variant async-dyn-boxed --stages 1 $U)" \
  "$(c 14 --variant sync-dyn --stages 1 $U)" \
  "$(c 100 --variant async-dyn-boxed --stages 4 $U)" \
  "$(c 21 --variant sync-dyn --stages 4 $U)"
if full; then
  group "H2: boxed future per call vs sync dyn, S=8 (u64, forward)" \
    "$(c 186 --variant async-dyn-boxed --stages 8 $U)" \
    "$(c 32 --variant sync-dyn --stages 8 $U)"
fi

# --- H5: async head behind one ring hop -----------------------------------------------------------

if full; then
  group "H5: async vs sync head behind one ring02 hop, S=1 (u64, forward: may be producer-bound)" \
    "$(c 45 --variant sync-pipe --stages 1 $U)" \
    "$(c 35 --variant async-pipe --stages 1 $U)" \
    "$(c 42 --variant async-pipe --stages 1 --emit inline $U)"
  group "H5 cross-check: both threads spinning (--wait spin), S=1, 4 KiB read" \
    "$(c 170 --variant sync-pipe --stages 1 --wait spin $K4R)" \
    "$(c 190 --variant async-pipe --stages 1 --wait spin $K4R)" \
    "$(c 180 --variant async-pipe --stages 1 --wait spin --emit inline $K4R)"
  group "H5: async head behind a hop, Pending every 64th block (thread waker), S=1, 4 KiB read" \
    "$(c 190 --variant async-pipe --stages 1 $K4R)" \
    "$(c 190 --variant async-pipe --stages 1 --pending-every 64 $K4R)"
fi

# --- H3: an async stage that returns Pending every 64th block -------------------------------------

group "H3: Pending every 64th block vs never, S=4 (u64, forward)" \
  "$(c 30 --variant async-head --stages 4 $U)" \
  "$(c 30 --variant async-head --stages 4 --pending-every 64 $U)" \
  "$(c 70 --variant async-static --stages 4 $U)" \
  "$(c 70 --variant async-static --stages 4 --pending-every 64 $U)"
if full; then
  group "H3: Pending every 64th block in the domain, and every block (stress), S=4 (u64, forward)" \
    "$(c 47 --variant async-domain --stages 4 $U)" \
    "$(c 47 --variant async-domain --stages 4 --pending-every 64 $U)" \
    "$(c 34 --variant async-head --stages 4 --pending-every 1 $U)" \
    "$(c 100 --variant async-domain --stages 4 --pending-every 1 $U)"
fi

# --- H4: B's domain model, per stage --------------------------------------------------------------

group "H4: domain vs fused sync vs static async vs pipe, S=4 (u64, forward)" \
  "$(c 47 --variant async-domain --stages 4 $U)" \
  "$(c 21 --variant sync-dyn --stages 4 $U)" \
  "$(c 70 --variant async-static --stages 4 $U)" \
  "$(c 40 --variant async-pipe --stages 4 $U)" \
  "$(c 12 --variant harness $U)"
if full; then
  group "H4: domain vs fused sync vs static async, S=8 and S=1 (u64, forward)" \
    "$(c 82 --variant async-domain --stages 8 $U)" \
    "$(c 32 --variant sync-dyn --stages 8 $U)" \
    "$(c 130 --variant async-static --stages 8 $U)" \
    "$(c 22 --variant async-domain --stages 1 $U)"
  group "H4: domain batch size, S=4 (u64, forward)" \
    "$(c 49 --variant async-domain --stages 4 --batch 8 $U)" \
    "$(c 47 --variant async-domain --stages 4 --batch 32 $U)" \
    "$(c 47 --variant async-domain --stages 4 --batch 128 $U)"
fi

# --- H4 risk: breadth-first batches lose cache locality --------------------------------------------

group "H4 locality: domain (breadth-first, batch 32) vs depth-first, S=4, 4 KiB read" \
  "$(c 325 --variant async-domain --stages 4 $K4R)" \
  "$(c 300 --variant sync-dyn --stages 4 $K4R)" \
  "$(c 340 --variant async-static --stages 4 $K4R)" \
  "$(c 300 --variant async-head --stages 4 $K4R)"
if full; then
  group "H4 locality: domain (32 x 64 KiB > L2) vs depth-first, S=4, 64 KiB read" \
    "$(c 6000 --variant async-domain --stages 4 $K64R)" \
    "$(c 3900 --variant sync-dyn --stages 4 $K64R)" \
    "$(c 4400 --variant async-static --stages 4 $K64R)" \
    "$(c 3900 --variant async-head --stages 4 $K64R)"
fi

if [[ -s $FAILS ]]; then
  echo
  echo "# FAILED runs: $(grep -c '^FAILED' "$FAILS")"
  sed 's/^/# /' "$FAILS"
  exit 1
fi
