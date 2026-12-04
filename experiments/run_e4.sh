#!/usr/bin/env bash
# experiments/run_e4.sh: the E4 measurement matrix (runtime edits; plan section 3.4).
#
# Uses the PREBUILT binary; it never builds. Build first with:
#   RUSTFLAGS="-C target-cpu=native" cargo build --release --example e4_runtime_edits
# Usage:
#   experiments/run_e4.sh                 # ROUNDS=5, full matrix, about 4-5 min on a quiet machine
#   QUICK=1 experiments/run_e4.sh         # 1 round, reduced matrix, under 1 min
#   ROUNDS=7 STRESS_EDITS=200000 experiments/run_e4.sh
#   RAW_OUT=bench/exp/e4-raw-$(date +%F).txt experiments/run_e4.sh   # also keep every run's line
#
# The script does not check the machine's load (the lead does that first); it passes --force.
# Comparison groups go through experiments/interleave.sh (round-robin, median + spread). The
# stress rows are a correctness gate, not a comparison: each runs once (1 round) with 10^5 edits
# per kind; any violation makes the script exit 1 at the end (it keeps going so every row prints).
# Groups are ordered by decision weight: checker self-test, correctness (hard stop), H3 latency
# and the edit point, storm throughput, then the H1 cost groups.
#
# interleave.sh prints only each variant's median run, so every process run is also logged with
# its exit status (run1 below). The final verdict covers every run, not just the medians: a
# violation, watchdog timeout (exit 3) or crash in any round fails the script.
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=target/release/examples/e4_runtime_edits
IL=experiments/interleave.sh
ROUNDS=${ROUNDS:-5}
QUICK=${QUICK:-0}
STRESS_EDITS=${STRESS_EDITS:-}
if [[ ! -x $BIN ]]; then
  echo "missing $BIN; build it first:" >&2
  echo '  RUSTFLAGS="-C target-cpu=native" cargo build --release --example e4_runtime_edits' >&2
  exit 1
fi
if [[ $QUICK == 1 ]]; then
  ROUNDS=1
  STRESS_EDITS=${STRESS_EDITS:-5000}
else
  STRESS_EDITS=${STRESS_EDITS:-100000}
fi

LOG=$(mktemp)
RAW=$(mktemp)
trap 'rm -f "$LOG" "$RAW"' EXIT

# One process run: passes the result line through to interleave.sh and appends
# "rc=<exit status> args=<flags> :: <result line>" to $RAW. Exported, because interleave.sh runs
# each command in a fresh `bash -c`.
run1() {
  local out rc=0
  out=$("$BIN" "$@" --force) || rc=$?
  if [[ -n $out ]]; then printf '%s\n' "$out"; fi
  printf 'rc=%d args=%s :: %s\n' "$rc" "$*" "${out:-NO OUTPUT}" >> "$RAW"
}
export -f run1
export BIN RAW

# One comparison group: every argument is one variant's flags.
group() {
  local rounds=$1; shift
  local cmds=()
  for v in "$@"; do cmds+=("run1 $v"); done
  "$IL" "$rounds" "${cmds[@]}" | tee -a "$LOG"
}

echo "# E4 runtime edits  $(date -u +%FT%TZ)  $(git rev-parse --short HEAD 2>/dev/null || echo '?')  rounds=$ROUNDS quick=$QUICK stress_edits=$STRESS_EDITS"

# ---------------------------------------------------------------------------------------------
echo "## checker self-test: each deliberate protocol bug must be caught (violations, exit 1)"
selftest_bad=0
for inj in drain-drop drain-reorder tap-late handoff-skip switch-off; do
  rc=0
  "$BIN" --mode stress --kinds all --edits 2000 --inject "$inj" --timeout-s 60 --force \
    > /dev/null 2>&1 || rc=$?
  if [[ $rc == 1 ]]; then
    echo "selftest inject=$inj caught (exit 1)"
  else
    echo "selftest inject=$inj NOT CAUGHT (exit $rc)"
    selftest_bad=1
  fi
done

# ---------------------------------------------------------------------------------------------
echo "## H2 correctness under full load (hard stop: every violations= must be 0), 4 KiB x 4 subscribers"
S="--mode stress --timeout-s 240"
E="--edits $STRESS_EDITS"
group 1 "$S $E --kinds fused,head,tap --seed 1"
group 1 "$S $E --kinds handoff,unhandoff --seed 2"
group 1 "$S $E --kinds all --seed 3"
if [[ $QUICK != 1 ]]; then
  # More blocks per second (no reads) with the bitmask scan; then a small ring with small batches
  # (more full-queue stashes and wraparounds per edit; slower, so a fifth of the edits).
  group 1 "$S $E --kinds all --noread --bitmask --seed 4"
  group 1 "$S --kinds all --depth 64 --batch 16 --e2-depth 8 --seed 5 --edits $((STRESS_EDITS / 5))"
  # The edit-point refinement measured below must be exact too.
  group 1 "$S $E --kinds fused,head,tap --ctl defer --seed 6"
fi

# ---------------------------------------------------------------------------------------------
echo "## H3 edit latency per kind (metric = p99 us; targets fused/head < 50, tap < 20, handoff < 1000; hold_max_us < 5), 4 KiB x 4, 2000 edits/s"
if [[ $QUICK == 1 ]]; then LE=300; else LE=1000; fi
L="--mode latency --edits $LE --rate 2000"
group "$ROUNDS" \
  "$L --kinds fused" \
  "$L --kinds head" \
  "$L --kinds tap" \
  "$L --kinds handoff"

echo "## H3 / D1 edit point: head-edit latency vs the per-batch flag (on = Relaxed load + unlock_fair; defer = on + driver waits for the editor; off = plain unlock)"
group "$ROUNDS" \
  "$L --kinds head --ctl on" \
  "$L --kinds head --ctl defer" \
  "$L --kinds head --ctl off"
if [[ $QUICK != 1 ]]; then
  echo "## H3 / D1 edit point: fused-edit latency vs the per-batch flag"
  group "$ROUNDS" \
    "$L --kinds fused --ctl on" \
    "$L --kinds fused --ctl defer" \
    "$L --kinds fused --ctl off"
fi

# ---------------------------------------------------------------------------------------------
echo "## H3 throughput during an edit storm (target: storm unique >= 95% of steady), 4 KiB x 4"
# Each inserted X / tap / handoff stays until that kind's next edit, so about half of a storm run
# streams through the edited topology (with handoff: an extra X thread and E2 hop on B's path).
# The fused,head,tap row separates the v1 core kinds from the handoff stretch kind.
if [[ $QUICK == 1 ]]; then SN=1000000; else SN=3000000; fi
W="--mode storm --numblocks $SN"
if [[ $QUICK == 1 ]]; then
  group "$ROUNDS" "$W --kinds none" "$W --kinds all --rate 100"
else
  group "$ROUNDS" "$W --kinds none" "$W --kinds all --rate 100" \
    "$W --kinds fused,head,tap --rate 100" "$W --kinds all --rate 1000"
fi

# ---------------------------------------------------------------------------------------------
echo "## H1a segment driver: per-batch flag off vs on (target: on within 1% of off); nolock = reference"
if [[ $QUICK == 1 ]]; then BATCHES="64"; else BATCHES="16 64 256"; fi
for b in $BATCHES; do
  group "$ROUNDS" \
    "--mode cost-segment --payload u64 --batch $b --ctl off" \
    "--mode cost-segment --payload u64 --batch $b --ctl on" \
    "--mode cost-segment --payload u64 --batch $b --ctl nolock"
done
for b in $BATCHES; do
  group "$ROUNDS" \
    "--mode cost-segment --payload block --batch $b --ctl off" \
    "--mode cost-segment --payload block --batch $b --ctl on" \
    "--mode cost-segment --payload block --batch $b --ctl nolock"
done

# ---------------------------------------------------------------------------------------------
echo "## H1b spare cursor slots, transport (no reads), 4 KiB (targets: spare8/16 within 2% of spare0; with -mask within 1%); v02 = unmodified ring"
P="--mode cost-spare"
if [[ $QUICK == 1 ]]; then
  group "$ROUNDS" "$P --ring v02 --consumers 4" "$P --spare 0 --consumers 4" \
    "$P --spare 8 --consumers 4" "$P --spare 8 --bitmask --consumers 4"
else
  for c in 1 4 8; do
    group "$ROUNDS" \
      "$P --ring v02 --consumers $c" \
      "$P --spare 0 --consumers $c" \
      "$P --spare 8 --consumers $c" \
      "$P --spare 16 --consumers $c" \
      "$P --spare 64 --consumers $c" \
      "$P --spare 0 --bitmask --consumers $c" \
      "$P --spare 8 --bitmask --consumers $c" \
      "$P --spare 16 --bitmask --consumers $c" \
      "$P --spare 64 --bitmask --consumers $c"
  done
  echo "## H1b spare cursor slots with reads (DRAM), 4 KiB x 4"
  group "$ROUNDS" \
    "$P --read --numblocks 3000000 --spare 0 --consumers 4" \
    "$P --read --numblocks 3000000 --spare 16 --consumers 4" \
    "$P --read --numblocks 3000000 --spare 16 --bitmask --consumers 4"
fi

# ---------------------------------------------------------------------------------------------
if [[ -n ${RAW_OUT:-} ]]; then cp "$RAW" "$RAW_OUT"; fi
runs=$(wc -l < "$RAW")
# Every run must exit 0 with exactly one result line and violations=0; every stress row must
# have reached its edit target.
bad=$({
  grep -vE '^rc=0 args=.* :: (exp=e4 |consumers=)' "$RAW"
  grep -E 'violations=[1-9]|target_met=0' "$RAW"
  grep -E 'NO RESULT' "$LOG"
} | sort -u || true)
if [[ -n $bad || $selftest_bad == 1 ]]; then
  echo "## FAILED ($runs runs): checker self-test, or runs with violations, a missed edit target, a non-zero exit or no result line:"
  if [[ $selftest_bad == 1 ]]; then echo "a deliberate protocol bug was not caught (see the self-test section)"; fi
  if [[ -n $bad ]]; then echo "$bad"; fi
  exit 1
fi
echo "## all $runs runs: exit 0, violations=0; checker self-test passed"
