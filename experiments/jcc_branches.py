#!/usr/bin/env python3
"""Jumps in one function that cross or end on a 32-byte boundary (the JCC-erratum condition).

    objdump -d BINARY | awk '/<symbol>:$/{f=1} f&&/^$/{f=0} f' | experiments/jcc_branches.py [--summary LABEL]

On Skylake-derived cores with the JCC-erratum microcode (the i9-9900K here), a jump, or a macro-fused
cmp/test/add/sub/inc/dec/and + jump pair, that crosses or ends on a 32-byte boundary is not cached in
the decoded-uop cache, so a hot loop closed by one runs from the legacy decoders. Prints every jump
(BACK = backward, a loop's back edge; HIT = the erratum condition), or with --summary one line:
LABEL: N jumps, H crossing or ending on a 32-byte boundary (B of them backward).
"""
import re
import sys

FUSABLE = re.compile(r"(cmp|test|add|sub|inc|dec|and)")
summary = sys.argv[2] if len(sys.argv) > 2 and sys.argv[1] == "--summary" else None
jumps = hits = back_hits = 0
prev = None
for line in sys.stdin.read().splitlines()[1:]:
    m = re.match(r"\s*([0-9a-f]+):\t((?:[0-9a-f]{2} )+)\s*\t?(.*)", line)
    if not m:
        continue
    addr, size, ins = int(m.group(1), 16), len(m.group(2).split()), m.group(3)
    if re.match(r"j[a-z]+ ", ins):
        start = addr
        if prev and FUSABLE.match(prev[2]) and prev[0] + prev[1] == addr:
            start = prev[0]  # macro-fused pair
        end = addr + size - 1
        hit = start // 32 != end // 32 or (end + 1) % 32 == 0
        target = re.search(r"([0-9a-f]+) <", ins)
        back = bool(target) and int(target.group(1), 16) < addr
        jumps += 1
        hits += hit
        back_hits += hit and back
        if not summary:
            print(f"{start:x}-{end:x} {ins[:44]:44} {'BACK' if back else '    '} {'HIT' if hit else ''}")
    prev = (addr, size, ins)
if summary:
    print(f"{summary}: {jumps} jumps, {hits} crossing or ending on a 32-byte boundary ({back_hits} of them backward)")
