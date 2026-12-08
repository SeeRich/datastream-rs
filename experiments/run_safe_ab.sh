#!/usr/bin/env bash
# What would a strictly safe `src/flow` cost? Interleaved A/B of safe-Rust variants against the
# commit they patch (docs/ARCHITECTURE_EXPERIMENTS.md §9.5).
#
# Variants, each a patch in experiments/safe_variants/ against $BASE:
#   I  inlet-lock.patch      the inlet takes a parking_lot MutexGuard per push (per window for
#                            push_shared_batch): no revocable bias, no membarrier; inline editors
#                            announce themselves and block in the lock
#   A  slots-rwlock.patch    every ring slot is CachePadded<parking_lot::RwLock<Option<SharedBlock>>>
#   B  slots-hybrid.patch    an item only a single owned-delivery subscriber can read goes into a
#                            crossbeam AtomicCell (one swap in, one swap out); others into the RwLock
#   P  pool-arc-mutex.patch  Buf holds Arc<Shared>; the free list is a parking_lot::Mutex<Vec<u32>>
#                            LIFO with the waiters under the same lock
#   S  I + B + P together ("all safe")
#
# Each is built from `git archive $BASE` plus its patch into target/safe-ab-<name>, with the
# benchmark build command of run_parity.sh (never into target/bench). NOBUILD=1 reuses the builds;
# BUILD_ONLY=1 stops after building.
# Every group runs through experiments/interleave.sh (quiet guard and foreign-CPU sampler on);
# INTERLEAVE=path overrides it (the 2026-12-07 run used a copy that ignores stopped processes, §9.5).
# SUFFIX=x builds into target/safe-ab-<name>x instead, EXTRA_RUSTFLAGS adds to the build's flags,
# and ONLY=regex runs only the groups whose titles match it.
#
#   experiments/run_safe_ab.sh | tee bench/exp/safe-ab-$(date +%F).txt
#   # §9.5's rerun with the branches of every build kept clear of 32-byte boundaries (JCC erratum):
#   SUFFIX=-al EXTRA_RUSTFLAGS="-C llvm-args=-x86-branches-within-32B-boundaries" \
#     ONLY='^(reads|transport: 4 KiB x [48])' experiments/run_safe_ab.sh
set -uo pipefail
cd "$(dirname "$0")/.."
BASE=${BASE:-4ef140d}
ROUNDS=${ROUNDS:-5}
SUFFIX=${SUFFIX:-}
P=experiments/safe_variants

declare -A PATCHES=(
  [head]=""
  [inlet]="inlet-lock"
  [slots-a]="slots-rwlock"
  [slots-b]="slots-hybrid"
  [pool]="pool-arc-mutex"
  [all]="inlet-lock slots-hybrid pool-arc-mutex"
)

build() {
  local name=$1 src=target/safe-src/$1$SUFFIX
  rm -rf "$src" && mkdir -p "$src"
  git archive "$BASE" | tar -x -C "$src" || return 1
  # The same dependency versions in every build.
  [[ -f Cargo.lock ]] && cp Cargo.lock "$src/"
  for p in ${PATCHES[$name]}; do
    patch -s -p1 -d "$src" < "$P/$p.patch" || return 1
  done
  (cd "$src" && CARGO_TARGET_DIR="$OLDPWD/target/safe-ab-$name$SUFFIX" \
    RUSTFLAGS="-C target-cpu=native${EXTRA_RUSTFLAGS:+ $EXTRA_RUSTFLAGS}" \
    cargo build --release -q --features tokio \
    --example flow_throughput --example flow_chain --example flow_pool_source)
}

if [[ ${NOBUILD:-0} != 1 ]]; then
  for v in head inlet slots-a slots-b pool all; do
    build "$v" || { echo "!! build of $v failed"; exit 1; }
  done
fi
[[ ${BUILD_ONLY:-0} == 1 ]] && exit 0
H=target/safe-ab-head$SUFFIX/release/examples
I=target/safe-ab-inlet$SUFFIX/release/examples
A=target/safe-ab-slots-a$SUFFIX/release/examples
B=target/safe-ab-slots-b$SUFFIX/release/examples
PL=target/safe-ab-pool$SUFFIX/release/examples
S=target/safe-ab-all$SUFFIX/release/examples

for d in "$H" "$I" "$A" "$B" "$PL" "$S"; do
  n=$(objdump -d --no-show-raw-insn "$d/flow_throughput" | awk '/6common3sum>:$/{f=1} f&&/^$/{f=0} f' | grep -c vpgather || true)
  echo "# codegen $d/flow_throughput: vpgather in the read kernel = $n (must be 0)"
  objdump -d "$d/flow_throughput" | awk '/6common3sum>:$/{f=1} f&&/^$/{f=0} f' |
    python3 experiments/jcc_branches.py --summary "# codegen $d/flow_throughput: read kernel"
done
echo "# safe-ab  $(date -u +%Y-%m-%dT%H:%MZ)  base $(git rev-parse --short "$BASE")  $(lscpu | sed -n 's/^Model name: *//p')"
echo "# load: $(cut -d' ' -f1-3 /proc/loadavg); ROUNDS=$ROUNDS; quiet guard on (FOREIGN_MAX=${FOREIGN_MAX:-1.5})"
echo "# build: SUFFIX='$SUFFIX' EXTRA_RUSTFLAGS='${EXTRA_RUSTFLAGS:-}' ONLY='${ONLY:-}'"

failed=0
group() {
  local title=$1
  shift
  [[ -n ${ONLY:-} && ! $title =~ $ONLY ]] && return 0
  printf '\n## %s\n' "$title"
  "${INTERLEAVE:-experiments/interleave.sh}" "$ROUNDS" "$@" || {
    echo "!! group failed (exit $?): $title"
    failed=$((failed + 1))
  }
}
by_mib() { echo $(($1 * 1048576 / $2)); }
chain_metric="sed -E 's/ +([0-9.]+) ns\\/block/ metric=\\1 ns\\/block/'"

# Transport: 4 KiB, no reads (run_parity.sh's rows; metric = unique GB/s = src Mblk/s x 4096).
for c in 1 4 8; do
  nt=$((c == 1 ? 16000000 : 12000000))
  ft="flow_throughput --blocksize 4096 --consumers $c --noread --numblocks $nt --exec threads"
  group "transport: 4 KiB x $c, --noread (HEAD, inlet-lock, slots-rwlock, slots-hybrid, all-safe)" \
    "$H/$ft" "$I/$ft" "$A/$ft" "$B/$ft" "$S/$ft"
done

# Fused chain behind the inlet (metric = ns/block/stage; lower is better).
for spec in "1 1" "8 1" "1 64"; do
  read -r s b <<<"$spec"
  fc="flow_chain --stages $s --numblocks 5000000 --batch $b"
  group "chain: S=$s, batch $b (HEAD, inlet-lock, all-safe; metric = ns/block/stage)" \
    "$H/$fc | $chain_metric" "$I/$fc | $chain_metric" "$S/$fc | $chain_metric"
done

# Writing source: the producer writes every 4 KiB block (run_parity.sh's rows).
nb=$(by_mib 4096 4096)
for src in alloc recycle; do
  ft="flow_throughput --blocksize 4096 --consumers 4 --numblocks $nb --source $src"
  group "writing source: 4 KiB x 4, $src (HEAD, inlet-lock, slots-rwlock, slots-hybrid, all-safe)" \
    "$H/$ft" "$I/$ft" "$A/$ft" "$B/$ft" "$S/$ft"
done

# Reads (the 3% gate rows).
for spec in "4096 1" "4096 4" "65536 4"; do
  read -r bs c <<<"$spec"
  nb=$(by_mib 8192 "$bs")
  ft="flow_throughput --blocksize $bs --consumers $c --numblocks $nb --exec threads"
  group "reads: $((bs / 1024)) KiB x $c (HEAD, inlet-lock, slots-rwlock, slots-hybrid, all-safe)" \
    "$H/$ft" "$I/$ft" "$A/$ft" "$B/$ft" "$S/$ft"
done

# BlockPool-fed writing source (run_final.sh's rows).
for spec in "4096 1" "4096 4" "65536 4"; do
  read -r bs c <<<"$spec"
  nb=$(by_mib 4096 "$bs")
  ps="flow_pool_source --blocksize $bs --consumers $c --numblocks $nb"
  group "pool source: $((bs / 1024)) KiB x $c (HEAD, pool-arc-mutex, all-safe)" \
    "$H/$ps" "$PL/$ps" "$S/$ps"
done

echo
echo "# done: $failed group(s) failed"
exit $((failed > 0))
