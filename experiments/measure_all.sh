#!/usr/bin/env bash
# Builds every experiment with -C target-cpu=native into its own target dir (so it never fights
# other builds over RUSTFLAGS), installs the binaries where the run scripts expect them, checks the
# read kernel's codegen, then runs the requested experiments' measurement scripts one after the
# other, saving each to bench/exp/<exp>-<date>.txt.
#
#   experiments/measure_all.sh            # e1..e6
#   experiments/measure_all.sh e2 e5      # a subset
#
# Every comparison group goes through experiments/interleave.sh, which waits for a quiet machine
# and reruns a group that was disturbed by compiler or test activity.
set -euo pipefail
cd "$(dirname "$0")/.."

exps=("$@")
[[ ${#exps[@]} -eq 0 ]] && exps=(e1 e2 e3 e4 e5 e6)
declare -A bin=([e1]=e1_edges [e2]=e2_exec_models [e3]=e3_async_calls [e4]=e4_runtime_edits
                [e5]=e5_backpressure [e6]=e6_device_backend)

export CARGO_TARGET_DIR=target/bench
args=()
for e in "${exps[@]}"; do args+=(--example "${bin[$e]}"); done
RUSTFLAGS="-C target-cpu=native" cargo build --release -q "${args[@]}" \
  --example throughput_monitor --example chain_overhead --example roofline
mkdir -p target/release/examples
for b in "${bin[@]}" throughput_monitor chain_overhead roofline; do
  [[ -x target/bench/release/examples/$b ]] && cp -f "target/bench/release/examples/$b" target/release/examples/
done
unset CARGO_TARGET_DIR

for e in "${exps[@]}"; do
  n=$(objdump -d --no-show-raw-insn "target/release/examples/${bin[$e]}" |
      awk '/bench3sum.*>:$/{f=1} f&&/^$/{f=0} f' | grep -c vpgather || true)
  echo "codegen ${bin[$e]}: vpgather instructions in bench::sum = $n (must be 0)"
done

date=$(date +%Y-%m-%d)
mkdir -p bench/exp
for e in "${exps[@]}"; do
  out=bench/exp/$e-$date.txt
  {
    echo "# $e  $(date -u +%Y-%m-%dT%H:%MZ)  $(git rev-parse --short HEAD)$(git diff --quiet || echo '+dirty')  $(lscpu | sed -n 's/^Model name: *//p')"
    echo "# load: $(cut -d' ' -f1-3 /proc/loadavg); ROUNDS=${ROUNDS:-5}; quiet guard on (groups disturbed by builds are rerun)"
    "experiments/run_$e.sh" || echo "!! run_$e.sh exited with status $?"
  } 2>&1 | tee "$out"
done
