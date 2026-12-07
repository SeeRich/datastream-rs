#!/usr/bin/env python3
"""Markdown tables from an experiments/run_safe_ab.sh log.

    experiments/safe_ab_tables.py bench/exp/safe-ab-<date>.txt

Each group's first command is HEAD; every other command is compared with it. Δ is
(variant - HEAD) / HEAD; the threshold is max(3%, 2 x the larger of the two spreads), as in
docs/ARCHITECTURE_EXPERIMENTS.md §9. ✘ marks a real loss, ✔ a real gain.
"""
import re
import sys

COLUMNS = {
    "transport": ["HEAD", "inlet-lock", "slots-rwlock", "slots-hybrid", "all-safe"],
    "writing source": ["HEAD", "inlet-lock", "slots-rwlock", "slots-hybrid", "all-safe"],
    "reads": ["HEAD", "inlet-lock", "slots-rwlock", "slots-hybrid", "all-safe"],
    "chain": ["HEAD", "inlet-lock", "all-safe"],
    "pool source": ["HEAD", "pool-arc-mutex", "all-safe"],
}


def value(kind, line):
    """(value, unit, higher_is_better)"""
    if kind == "chain":
        return float(re.search(r"metric=([0-9.]+)", line).group(1)), "ns", False
    if kind == "transport":
        return float(re.search(r"src= *([0-9.]+) Mblk/s", line).group(1)), "Mblk/s", True
    return float(re.search(r"unique= *([0-9.]+) GB/s", line).group(1)), "GB/s", True


def parse(path):
    groups, title = [], None
    for line in open(path, encoding="utf-8"):
        line = line.rstrip("\n")
        if line.startswith("## "):
            title = line[3:]
            groups.append((title, []))
        elif title and "spread=" in line:
            groups[-1][1].append(line)
        elif title and line.startswith("NO RESULT"):
            groups[-1][1].append(None)
    return groups


def main():
    groups = parse(sys.argv[1])
    rows = {}  # variant -> list of table rows
    for title, lines in groups:
        kind = next(k for k in COLUMNS if title.startswith(k))
        row = title.split(" (")[0]
        cols = COLUMNS[kind]
        if not lines or lines[0] is None:
            continue
        hv, unit, up = value(kind, lines[0])
        hs = float(re.search(r"spread=([0-9.]+)%", lines[0]).group(1))
        for name, line in zip(cols[1:], lines[1:]):
            if line is None:
                rows.setdefault(name, []).append(f"| {row} | {hv:g} {unit} | no result | | | |")
                continue
            v, _, _ = value(kind, line)
            s = float(re.search(r"spread=([0-9.]+)%", line).group(1))
            d = 100 * (v - hv) / hv
            thr = max(3.0, 2 * max(hs, s))
            real = abs(d) > thr
            worse = (d < 0) if up else (d > 0)
            mark = ("✘" if worse else "✔") if real else ""
            verdict = f"real {mark}" if real else "noise"
            rows.setdefault(name, []).append(
                f"| {row} | {hv:g} ({hs:.1f}%) | {v:g} ({s:.1f}%) | {d:+.1f}% | ±{thr:.0f}% | {verdict} |"
            )
    for name in ["inlet-lock", "slots-rwlock", "slots-hybrid", "pool-arc-mutex", "all-safe"]:
        if name not in rows:
            continue
        print(f"\n### {name}\n")
        print("| Row | HEAD (spread) | variant (spread) | Δ | threshold | real / noise |")
        print("|---|---|---|---|---|---|")
        print("\n".join(rows[name]))


if __name__ == "__main__":
    main()
