#!/usr/bin/env bash
# experiments/interleave.sh ROUNDS 'cmd A' 'cmd B' ...
#
# Runs the commands round-robin ROUNDS times (A B C A B C ...), so slow drift in machine state
# affects every variant equally. For each command, prints the run whose primary metric
# (`unique=` if present, else `metric=`) is the median, followed by the min-max spread.
# A difference between variants is only treated as real if it exceeds max(3%, 2x spread).
#
# Quiet guard (on by default, QUIET_GUARD=0 to disable): before a group starts, wait until no
# compiler or test run is active and the CPUs are idle; while the group runs, sample for compiler
# or test activity every 0.3 s, and if any appears, discard the whole group and run it again
# (up to QUIET_RETRIES times). This lets measurements share the machine with people who build
# intermittently, without their builds leaking into the numbers. QUIET_PATTERN extends what
# counts as "activity" (an extended regex matched against full command lines).
#
# The regex only sees Rust builds and tests. A second sampler (foreign_cpu.py) measures, once a
# second, the CPU used by every process outside this script's own process tree; a sample above
# FOREIGN_MAX cores (default 1.5, about what an idle desktop with a browser uses) also discards the
# group. This catches load the regex cannot name, such as a Docker build or another user's job.
set -euo pipefail
rounds=$1; shift
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d); trap 'rm -rf "$tmp"; kill ${sampler:-} ${fsampler:-} 2>/dev/null || true' EXIT

guard=${QUIET_GUARD:-1}
retries=${QUIET_RETRIES:-8}
foreign_max=${FOREIGN_MAX:-1.5}
# Test binaries anywhere under target/, examples run from agents' or the default target dirs. Must not
# match this script's own arguments (the commands being measured, e.g. target/bench/release/examples/...).
# Test binaries live in target/<profile>/deps/ (older cargo) or target/<profile>/build/<pkg>/<hash>/out/
# (cargo 1.100's build-dir layout).
pattern=${QUIET_PATTERN:-'target/[a-z0-9_/-]+/deps/|target/[a-z0-9_/-]+/build/[^/ ]+/[0-9a-f]+/out/|target/(agent|loom)[^ ]*/(debug|release)/examples/|target/(debug|release)/examples/flow_'}

busy() {
  pgrep -x cargo >/dev/null 2>&1 || pgrep -x rustc >/dev/null 2>&1 ||
    pgrep -f -- "$pattern" >/dev/null 2>&1
}

# Fraction of all CPUs busy over ~1 s, as an integer percentage.
cpu_busy_pct() {
  local a b
  read -r _ a1 a2 a3 a4 a5 a6 a7 a8 _ < /proc/stat
  sleep 1
  read -r _ b1 b2 b3 b4 b5 b6 b7 b8 _ < /proc/stat
  local total=$(( (b1+b2+b3+b4+b5+b6+b7+b8) - (a1+a2+a3+a4+a5+a6+a7+a8) ))
  local idle=$(( (b4+b5) - (a4+a5) ))
  echo $(( total > 0 ? 100 * (total - idle) / total : 0 ))
}

wait_quiet() {
  local waited=0
  while :; do
    if ! busy && (( $(cpu_busy_pct) < 10 )) && ! busy; then
      if (( waited )); then echo "# quiet-guard: machine quiet again after ${waited}s" >&2; fi
      return 0
    fi
    waited=$((waited + 2)); sleep 1
  done
}

for ((attempt = 0; ; attempt++)); do
  rm -f "$tmp"/out.* "$tmp/dirty"
  if (( guard )); then
    wait_quiet
    ( while :; do busy && touch "$tmp/dirty"; sleep 0.3; done ) &
    sampler=$!
    python3 "$here/foreign_cpu.py" --watch $$ 1 "$foreign_max" "$tmp/foreign" &
    fsampler=$!
  fi
  for ((r = 0; r < rounds; r++)); do
    for ((i = 1; i <= $#; i++)); do bash -c "${!i}" >> "$tmp/out.$i"; done
  done
  if (( guard )); then
    kill "$sampler" "$fsampler" 2>/dev/null || true; wait "$sampler" "$fsampler" 2>/dev/null || true; sampler= fsampler=
    if [[ -s $tmp/foreign ]]; then
      echo "# quiet-guard: foreign CPU load during this group (peak $(sort -rn "$tmp/foreign" | head -1))" >&2
      touch "$tmp/dirty"; rm -f "$tmp/foreign"
    fi
    if [[ -e $tmp/dirty ]] && (( attempt < retries )); then
      echo "# quiet-guard: activity during this group; rerunning (attempt $((attempt + 2)))" >&2
      continue
    fi
    [[ -e $tmp/dirty ]] && echo "# quiet-guard: WARNING: group still disturbed after $retries retries" >&2
  fi
  break
done

for ((i = 1; i <= $#; i++)); do
  awk 'match($0, /(unique|metric)= *[0-9.]+/) { v = substr($0, RSTART, RLENGTH); sub(/^[a-z]+= */, "", v); print v "\t" $0 }' "$tmp/out.$i" |
    sort -n | awk -F'\t' '{ v[NR] = $1; l[NR] = $2 } END { if (NR == 0) { print "NO RESULT"; exit } m = int((NR + 1) / 2); printf "%s  spread=%.1f%%\n", l[m], (v[m] > 0 ? 100 * (v[NR] - v[1]) / v[m] : 0) }'
done
