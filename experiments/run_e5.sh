#!/usr/bin/env bash
# experiments/run_e5.sh: the E5 (backpressure) measurement matrix. Plan: docs/research/04-...md §3.5.
#
# Uses the PREBUILT binary (never builds). Build first, on a quiet machine:
#   RUSTFLAGS="-C target-cpu=native" cargo build --release --example e5_backpressure
# Then:
#   experiments/run_e5.sh                  # full matrix, ROUNDS=5 (about 4-6 minutes when quiet)
#   QUICK=1 experiments/run_e5.sh          # 1 round, reduced matrix, 1/4 of the blocks
#   RAW=bench/exp/e5-$(date +%F).txt experiments/run_e5.sh   # keep every raw result line
#   ROUNDS=1 DIV=20 experiments/run_e5.sh  # smoke the FULL matrix with 1/20 of the blocks (no numbers)
#
# Every comparison group goes through experiments/interleave.sh (round-robin, median by the
# primary metric: unique= or metric=). The load check is done once here (header): the binary
# gets --force, because its own load1 check would trip on the benchmark's own threads after a
# few runs. Each run prints one line; this script tolerates exit 3 (H1 violated) and 4 (H6
# violated), which are findings recorded in the line and counted in the final summary. Any other
# failure (101: a correctness check failed; 5: hang; 124: the run exceeded TIMEOUT) aborts.
# The script's own exit status is 3 if H1 was violated in any run, else 4 if H6 was, else 0.
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=${BIN:-target/release/examples/e5_backpressure}
ROUNDS=${ROUNDS:-5}
QUICK=${QUICK:-0}
if [[ $QUICK == 1 ]]; then ROUNDS=1; DIV=${DIV:-4}; fi
DIV=${DIV:-1}
TIMEOUT=${TIMEOUT:-60}   # seconds per process; every run is ~0.05-1.5 s on a quiet machine
RAW=${RAW:-$(mktemp -t e5-raw.XXXXXX)}
[[ -x $BIN ]] || { echo "missing $BIN: build it first (see the header of this script)" >&2; exit 1; }

# n BLOCKS: block count for one run, sized for ~0.3-1 s on a quiet i9-9900K (divided by DIV).
n() { local x=$(( $1 / DIV )); (( x < 200 )) && x=200; echo "$x"; }

# c ARGS...: one command string for interleave.sh. It runs the binary, appends its result line to
# $RAW, and passes exit 0/3/4 (aborting on anything else).
c() {
  local q
  q=$(printf '%q ' timeout "$TIMEOUT" "$BIN" --force "$@")
  printf '%s| tee -a %q; rc=${PIPESTATUS[0]}; case $rc in 0|3|4) ;; *) echo "e5: run failed (exit $rc): %s" >&2; exit $rc;; esac' \
    "$q" "$RAW" "$*"
}

# group CMD...: interleave the commands; print the median lines plus a compact comparison
# against the first command of the group (FIELDS lists the extra key= fields to show).
FIELDS="unique"
LAST=""
group() {
  local out
  out=$(experiments/interleave.sh "$ROUNDS" "$@")
  LAST=$out
  echo "$out"
  echo "$out" | awk -v fields="$FIELDS" '
    function val(line, key,   m) {
      if (match(line, "(^| )" key "= *[-0-9.]+")) { m = substr(line, RSTART, RLENGTH); sub(/^ ?[a-z_0-9]+= */, "", m); return m }
      return ""
    }
    { n = split(fields, f, " "); match($0, /variant=[^ ]+/); v = substr($0, RSTART + 8, RLENGTH - 8)
      line = sprintf("    %-58s", v)
      for (i = 1; i <= n; i++) {
        x = val($0, f[i]); if (NR == 1) base[i] = x
        rel = (NR > 1 && base[i] + 0 != 0 && x != "") ? sprintf(" (%+.1f%%)", 100 * (x / base[i] - 1)) : ""
        line = line sprintf("  %s=%s%s", f[i], x, rel)
      }
      print line }'
}

# field KEY: the KEY= value of each line of $LAST, one per line.
field() { echo "$LAST" | awk -v k="$1" 'match($0, "(^| )" k "= *[-0-9.]+") { m = substr($0, RSTART, RLENGTH); sub(/^ ?[a-z_0-9]+= */, "", m); print m }'; }

echo "# E5 backpressure  $(date -u +%FT%TZ)  rev=$(git rev-parse --short HEAD 2>/dev/null || echo ?)  ROUNDS=$ROUNDS QUICK=$QUICK DIV=$DIV"
echo "# raw lines: $RAW"
echo "# uptime: $(uptime)"
echo "# top (nothing may be above 5% CPU, load1 must be < 1.0; see plan §3.0):"
top -bn1 -o %CPU 2>/dev/null | head -15 | sed 's/^/#   /' || true
echo "# codegen: vpgather in bench::sum = $(objdump -d --no-show-raw-insn "$BIN" | awk '/bench3sum.*>:$/{f=1} f&&/^$/{exit} f' | grep -c vpgather || true) (must be 0)"
(( DIV > 1 )) && echo "# DIV=$DIV: block counts divided by $DIV; numbers are not measurements"

# ---------------------------------------------------------------------------------------------
# Liveness of the checks first (a few seconds): if these fail, no number below means anything.
# ---------------------------------------------------------------------------------------------
echo; echo "## Negative control: greedy driver ignores the stash rule (expect h1=VIOLATED, exit 3)"
for p in thread task; do
  set +e
  timeout "$TIMEOUT" "$BIN" --force --mode bound --producer "$p" --driver greedy --sizes 4096 --consumer-delay-us 5 --numblocks 3000 >/dev/null; rc=$?
  set -e
  [[ $rc == 3 ]] && echo "    ok: $p producer -> exit 3" || { echo "    UNEXPECTED exit $rc ($p producer): the H1 check is not working" >&2; exit 1; }
done

echo; echo "## Self-test: a corrupted or dropped block must fail the run (expect exit 101, no result line)"
for args in "--mode bound --fault corrupt" "--mode bound --producer task --fault drop" "--mode proxy --fault corrupt" \
            "--mode proxy --source recycle --fault drop" "--mode hysteresis --fault drop" \
            "--mode tap --tap lossy --fault drop" "--mode tap --tap lockstep --fault corrupt" \
            "--mode pool --pool 100 --fault corrupt"; do
  set +e
  # shellcheck disable=SC2086
  out=$(timeout "$TIMEOUT" "$BIN" --force $args --numblocks 4000 2>/dev/null); rc=$?
  set -e
  if [[ $rc == 101 && -z $out ]]; then echo "    ok: $args -> exit 101"
  else echo "    UNEXPECTED: $args -> exit $rc, output: $out" >&2; exit 1; fi
done

# ---------------------------------------------------------------------------------------------
# H1 (blocks everything else): peak live bytes <= the configured bound, thread vs task producer
# on the same driver + edge code. Slow consumer 0 so the queue is full. h1= must be ok in 100%.
# amplify 5 so outputs do not divide the queue capacity and the stash is really exercised.
# ---------------------------------------------------------------------------------------------
FIELDS="metric bound_mib stash_peak pstalls p99_us"
h1() {  # h1 LABEL ARGS...
  local label=$1; shift
  echo; echo "## H1 bound: $label (metric = peak_mib; thread vs task)"
  group "$(c --mode bound --producer thread "$@")" "$(c --mode bound --producer task "$@")"
}
h1 "64 KiB, bytes:4MiB, k=1"       --sizes 65536 --hwm bytes:4MiB    --consumer-delay-us 5 --numblocks "$(n 70000)"
h1 "mixed 4/64 KiB, bytes:4MiB, k=5" --sizes mixed --hwm bytes:4MiB  --consumer-delay-us 5 --amplify 5 --numblocks "$(n 16000)"
if [[ $QUICK != 1 ]]; then
  h1 "64 KiB, bytes:4MiB, k=5"     --sizes 65536 --hwm bytes:4MiB    --consumer-delay-us 5 --amplify 5 --numblocks "$(n 14000)"
  h1 "64 KiB, blocks:1024, k=1"    --sizes 65536 --hwm blocks:1024   --consumer-delay-us 5 --numblocks "$(n 70000)"
  h1 "mixed, bytes:4MiB, k=1"      --sizes mixed --hwm bytes:4MiB    --consumer-delay-us 5 --numblocks "$(n 80000)"
  h1 "mixed, blocks:1024, k=1"     --sizes mixed --hwm blocks:1024   --consumer-delay-us 5 --numblocks "$(n 80000)"
  h1 "4 KiB, bytes:4MiB, k=1"      --sizes 4096  --hwm bytes:4MiB    --consumer-delay-us 2 --numblocks "$(n 200000)"
  h1 "4 KiB, bytes:4MiB, k=5"      --sizes 4096  --hwm bytes:4MiB    --consumer-delay-us 2 --amplify 5 --numblocks "$(n 40000)"
  h1 "64 KiB, bytes:4MiB, 4 consumers" --sizes 65536 --hwm bytes:4MiB --consumer-delay-us 5 --consumers 4 --numblocks "$(n 70000)"
  h1 "mixed, k=3, 2 consumers, held 4, lossy tap, bursty" --sizes mixed --hwm bytes:4MiB --amplify 3 \
     --consumers 2 --held 4 --tap lossy --burst-ms 2 --numblocks "$(n 60000)"
fi

# ---------------------------------------------------------------------------------------------
# H2 (D7 default): v0.2 ThreadedBuffer, depth 1024 vs depth from a 4 MiB byte HWM (floor 64,
# cap 1024), alloc source, readers read every byte. 4 KiB gives depth 1024 in both: an A/A row.
# ---------------------------------------------------------------------------------------------
FIELDS="unique depth peak_mib p99_us"
h2() {  # h2 SIZE CONSUMERS BLOCKS [extra args]
  local size=$1 cons=$2 blocks=$3; shift 3
  echo; echo "## H2 throughput: proxy, ${size} B x ${cons} readers, depth 1024 vs bytes:4MiB $*"
  group "$(c --mode proxy --sizes "$size" --consumers "$cons" --hwm blocks:1024 --numblocks "$(n "$blocks")" "$@")" \
        "$(c --mode proxy --sizes "$size" --consumers "$cons" --hwm bytes:4MiB --numblocks "$(n "$blocks")" "$@")"
}
h2 65536 4 200000
h2 65536 1 200000
if [[ $QUICK != 1 ]]; then
  h2 16384 4 600000
  h2 16384 1 700000
  h2 4096 4 2000000
  h2 4096 1 2000000
fi

# H2 memory and latency: reader 0 runs 20 ms, then stalls 2 ms. metric = p99_us.
FIELDS="metric mean_us peak_mib gbs depth"
h2b() {  # h2b SIZE CONSUMERS BLOCKS
  local size=$1 cons=$2 blocks=$3
  echo; echo "## H2 memory + latency, bursty reader (2 ms stall every 20 ms): proxy, ${size} B x ${cons} (metric = p99_us)"
  group "$(c --mode proxy --sizes "$size" --consumers "$cons" --hwm blocks:1024 --burst-ms 2 --burst-period-ms 20 --numblocks "$(n "$blocks")")" \
        "$(c --mode proxy --sizes "$size" --consumers "$cons" --hwm bytes:4MiB --burst-ms 2 --burst-period-ms 20 --numblocks "$(n "$blocks")")"
}
h2b 65536 1 200000
if [[ $QUICK != 1 ]]; then
  h2b 65536 4 200000
  h2b 16384 1 600000
  h2b 4096 1 2000000
fi

# ---------------------------------------------------------------------------------------------
# H3 (runtime byte accounting?): mixed 4/64 KiB on the local edge, slow consumer. Peak memory of
# a 1024-slot count limit vs a 4 MiB byte limit (ratio >= 8 expected; >= 4 keeps byte accounting),
# plus the build-time alternatives: slots from the largest block (64) and from the mean (120).
# ---------------------------------------------------------------------------------------------
FIELDS="metric qpeak_blocks gbs p99_us"
echo; echo "## H3 mixed sizes: peak memory, count limit vs byte limit (metric = peak_mib)"
group "$(c --mode bound --sizes mixed --hwm blocks:1024 --consumer-delay-us 5 --numblocks "$(n 80000)")" \
      "$(c --mode bound --sizes mixed --hwm bytes:4MiB  --consumer-delay-us 5 --numblocks "$(n 80000)")" \
      "$(c --mode bound --sizes mixed --hwm blocks:64   --consumer-delay-us 5 --numblocks "$(n 80000)")" \
      "$(c --mode bound --sizes mixed --hwm blocks:120  --consumer-delay-us 5 --numblocks "$(n 80000)")"
field metric | awk 'NR == 1 { a = $1 } NR == 2 { printf "    H3 ratio peak(blocks:1024) / peak(bytes:4MiB) = %.2f  (>= 8 expected; >= 4 keeps runtime byte accounting)\n", (a + 0) / ($1 + 0) }'

# ---------------------------------------------------------------------------------------------
# H4 (default hysteresis): wake the producer as soon as its block fits (every) vs at low water.
# Consumer-bound (consumer 0 spins per block). Gain is bounded by low_water x slots / --batch.
# ---------------------------------------------------------------------------------------------
FIELDS="unique pwakes_per_s pstalls"
h4() {  # h4 LABEL ARGS...
  local label=$1; shift
  echo; echo "## H4 hysteresis: $label (every vs low-water 0.25 / 0.5 / 0.75)"
  if [[ $QUICK == 1 ]]; then
    group "$(c --mode hysteresis --wake every "$@")" "$(c --mode hysteresis --wake low-water --low-water 0.5 "$@")"
  else
    group "$(c --mode hysteresis --wake every "$@")" \
          "$(c --mode hysteresis --wake low-water --low-water 0.25 "$@")" \
          "$(c --mode hysteresis --wake low-water --low-water 0.5 "$@")" \
          "$(c --mode hysteresis --wake low-water --low-water 0.75 "$@")"
  fi
  h4_ratios
}
# For each low-water line of the last group: producer wakeups every/x (>= 10 expected) and the
# throughput change vs every (|change| <= 2% expected).
h4_ratios() {
  paste <(field pwakes_per_s) <(field unique) <(echo "$LAST" | grep -o 'wake=[^ ]*') |
    awk -F'\t' 'NR == 1 { w = $1; u = $2; next }
      { printf "    H4 %-18s wakeups every/x = %s  throughput %+.1f%%\n", $3, ($1 > 0 ? sprintf("%.1f", w / $1) : "inf"), 100 * ($2 / u - 1) }'
}
h4 "4 KiB, thread producer"  --sizes 4096  --consumer-delay-us 1 --producer thread --numblocks "$(n 400000)"
h4 "4 KiB, task producer"    --sizes 4096  --consumer-delay-us 1 --producer task   --numblocks "$(n 400000)"
if [[ $QUICK != 1 ]]; then
  h4 "64 KiB, thread producer" --sizes 65536 --consumer-delay-us 2 --producer thread --numblocks "$(n 110000)"
  h4 "64 KiB, task producer"   --sizes 65536 --consumer-delay-us 2 --producer task   --numblocks "$(n 110000)"
  echo; echo "## H4 hysteresis, 64 KiB, consumers release every block (--batch 1 = literally every freed slot)"
  group "$(c --mode hysteresis --wake every --batch 1 --sizes 65536 --consumer-delay-us 2 --numblocks "$(n 110000)")" \
        "$(c --mode hysteresis --wake low-water --batch 1 --sizes 65536 --consumer-delay-us 2 --numblocks "$(n 110000)")"
  h4_ratios
  echo; echo "## H4 hysteresis, 4 KiB, consumers release every block (--batch 1)"
  group "$(c --mode hysteresis --wake every --batch 1 --sizes 4096 --consumer-delay-us 1 --numblocks "$(n 400000)")" \
        "$(c --mode hysteresis --wake low-water --batch 1 --sizes 4096 --consumer-delay-us 1 --numblocks "$(n 400000)")"
  h4_ratios
fi

# ---------------------------------------------------------------------------------------------
# H5 (ship Lossy?): main-path cost of a slow lossy tap (capacity 64, 20 us per block) on the
# producer. unique= is the main path. The main path is the mutex edge, slower per block than
# ring v3, so the % understates the cost on ring v3: the absolute ns/block delta (budget <= 30 ns
# per tapped block, plan §2.7) is the number that transfers.
# ---------------------------------------------------------------------------------------------
FIELDS="unique tap_delivered tap_dropped"
h5() {  # h5 LABEL ARGS...
  local label=$1; shift
  echo; echo "## H5 lossy tap: $label (none vs lossy 64; unique = main path)"
  group "$(c --mode tap --tap none "$@")" "$(c --mode tap --tap lossy --tap-capacity 64 --tap-delay-us 20 "$@")"
  field src | awk 'NR == 1 { a = $1 } NR == 2 && a > 0 && $1 > 0 { printf "    H5 main path: %+.1f ns/block with the tap (%.1f -> %.1f ns/block; budget <= 30 ns per tapped block)\n", 1000 / $1 - 1000 / a, 1000 / a, 1000 / $1 }'
}
h5 "4 KiB x 4 main consumers"  --sizes 4096  --consumers 4 --numblocks "$(n 1000000)"
h5 "64 KiB x 4 main consumers" --sizes 65536 --consumers 4 --numblocks "$(n 200000)"
if [[ $QUICK != 1 ]]; then
  h5 "4 KiB x 1 main consumer"   --sizes 4096  --consumers 1 --numblocks "$(n 1300000)"
  h5 "64 KiB x 1 main consumer"  --sizes 65536 --consumers 1 --numblocks "$(n 200000)"
  h5 "4 KiB x 4, task producer"  --sizes 4096  --consumers 4 --producer task --numblocks "$(n 1000000)"
fi
FIELDS="unique tap_paced"
# Not divided by DIV: the tap delay bounds each run to ~0.4 s, and with fewer blocks than the
# queue holds (1024 at 4 KiB) the producer is never paced and tap_paced reads >> 1.
echo; echo "## H5 sanity: a slow lockstep tap (20 us per block) paces the producer (tap_paced ~ 1.05)"
group "$(c --mode tap --tap lockstep --tap-delay-us 20 --sizes 4096  --consumers 4 --numblocks 20000)" \
      "$(c --mode tap --tap lockstep --tap-delay-us 20 --sizes 65536 --consumers 4 --numblocks 20000)"

# ---------------------------------------------------------------------------------------------
# H6 (pool-sizing rule at start()): consumer holds its last 8 blocks; 4 KiB; rule_plan = min_slots
# 64 + stash 1 + held 8 = 73. silent: producer waits on the empty pool without waking subscribers;
# publish: it wakes them first (§2.4). metric = detect_ms (0 = no starvation). h6=VIOLATED means
# starvation although pool >= rule_plan (exit 4).
# ---------------------------------------------------------------------------------------------
FIELDS="metric starved rule_wb gbs"
h6() {  # h6 POOL ARGS...
  local p=$1; shift
  echo; echo "## H6 pool=$p held=8 $* (publish vs silent; metric = detect_ms)"
  group "$(c --mode pool --sizes 4096 --held 8 --pool "$p" --pool-wait publish --numblocks "$(n 100000)" "$@")" \
        "$(c --mode pool --sizes 4096 --held 8 --pool "$p" --pool-wait silent  --numblocks "$(n 100000)" "$@")"
}
if [[ $QUICK == 1 ]]; then
  for p in 9 71 73; do h6 "$p"; done
else
  for p in 8 9 40 71 72 73 146; do h6 "$p"; done
  h6 71 --producer task
  h6 72 --producer task
  echo; echo "## H6 which term matters: wake batch 16 (floor stays 64), silent; boundary expected at held + 16 = 24"
  group "$(c --mode pool --sizes 4096 --held 8 --pool 23 --pool-wait silent --wake-batch 16 --numblocks "$(n 100000)")" \
        "$(c --mode pool --sizes 4096 --held 8 --pool 24 --pool-wait silent --wake-batch 16 --numblocks "$(n 100000)")"
  echo; echo "## H6 stash term: amplify 3 (credits for 3 outputs per input), silent; rule_plan = 75"
  group "$(c --mode pool --sizes 4096 --held 8 --pool 73 --pool-wait silent --amplify 3 --numblocks "$(n 50000)")" \
        "$(c --mode pool --sizes 4096 --held 8 --pool 74 --pool-wait silent --amplify 3 --numblocks "$(n 50000)")" \
        "$(c --mode pool --sizes 4096 --held 8 --pool 75 --pool-wait silent --amplify 3 --numblocks "$(n 50000)")"
fi

# ---------------------------------------------------------------------------------------------
# Secondary rows.
# ---------------------------------------------------------------------------------------------
if [[ $QUICK != 1 ]]; then
  FIELDS="unique depth peak_mib allocations"
  echo; echo "## H2 with a recycling source, 64 KiB x 4 (live memory = buffers allocated)"
  group "$(c --mode proxy --source recycle --sizes 65536 --consumers 4 --hwm blocks:1024 --numblocks "$(n 200000)")" \
        "$(c --mode proxy --source recycle --sizes 65536 --consumers 4 --hwm bytes:4MiB --numblocks "$(n 200000)")"
  echo; echo "## H2 with a recycling source, 4 KiB x 4 (same depth in both: an A/A row)"
  group "$(c --mode proxy --source recycle --sizes 4096 --consumers 4 --hwm blocks:1024 --numblocks "$(n 2000000)")" \
        "$(c --mode proxy --source recycle --sizes 4096 --consumers 4 --hwm bytes:4MiB --numblocks "$(n 2000000)")"
fi

# ---------------------------------------------------------------------------------------------
# Summary over every raw line of this run (not just the medians).
# ---------------------------------------------------------------------------------------------
echo; echo "## Summary: H1 over all runs (negative control excluded; must be 0 violations)"
awk '/exp=e5 variant=/ && !/\.greedy/ && / h1=/ { n++; if (/ h1=VIOLATED/) { v++; match($0, /variant=[^ ]+/); bad[substr($0, RSTART + 8, RLENGTH - 8)]++ } }
     END { printf "    runs=%d h1_violations=%d%s\n", n, v, (v > 0 ? "  <-- H1 FAILED" : ""); for (k in bad) printf "    VIOLATED %dx: %s\n", bad[k], k }' "$RAW"
echo; echo "## Summary: H6 per pool configuration over all runs (starved runs / runs; h6_violated must be 0)"
awk '/mode=pool/ { match($0, /variant=[^ ]+/); k = substr($0, RSTART + 8, RLENGTH - 8); n[k]++
       if (/ starved=1/) s[k]++; if (/ h6=VIOLATED/) hv[k]++; match($0, / rule_ok=[01]/); r[k] = substr($0, RSTART + 9, 1)
       match($0, / detect_ms=[0-9]+/); d = substr($0, RSTART + 11, RLENGTH - 11) + 0; if (d > dmax[k]) dmax[k] = d }
     END { for (k in n) printf "    %-58s starved=%d/%d rule_ok=%s max_detect_ms=%d h6_violated=%d\n", k, s[k], n[k], r[k], dmax[k], hv[k] }' "$RAW" | sort
echo; echo "# done; raw lines in $RAW"

# Exit status: 3 if H1 was violated in any run, else 4 if H6 was, else 0.
if awk '!/\.greedy/ && / h1=VIOLATED/ { f = 1 } END { exit !f }' "$RAW"; then echo "# H1 VIOLATED in at least one run" >&2; exit 3; fi
if grep -q ' h6=VIOLATED' "$RAW"; then echo "# H6 VIOLATED in at least one run" >&2; exit 4; fi
