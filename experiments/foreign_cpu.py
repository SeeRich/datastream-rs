#!/usr/bin/env python3
"""Measure CPU load from processes outside a benchmark's process tree.

    foreign_cpu.py ROOT_PID INTERVAL                    print one sample and exit
    foreign_cpu.py --watch ROOT_PID INTERVAL MAX FILE   sample forever; whenever a sample exceeds
                                                        MAX cores, append it to FILE

A sample is the CPU time (user + system, all threads) consumed during INTERVAL seconds by every
process that is not ROOT_PID or one of its descendants, in cores (1.0 = one CPU busy). It
includes kernel threads and processes that start or exit within the interval (an exited
process's last ticks are lost, so short-lived processes are slightly undercounted).

interleave.sh uses this to notice load the compiler/test regex cannot see, such as a Docker
build, a browser tab, or another user's job, starting in the middle of a measurement group.
The output line names the heaviest foreign processes, so a discarded group says why.
"""
import os
import sys
import time

HZ = os.sysconf("SC_CLK_TCK")


def snapshot():
    """pid -> (ppid, comm, cpu_ticks, start_time) for every live process."""
    procs = {}
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        try:
            with open(f"/proc/{name}/stat", "rb") as f:
                raw = f.read().decode("utf-8", "replace")
        except OSError:
            continue
        # comm is in parentheses and may contain spaces or ')'; the fields after the last ')' are fixed.
        lp, rp = raw.find("("), raw.rfind(")")
        comm = raw[lp + 1 : rp]
        rest = raw[rp + 2 :].split()
        # rest[0] is field 3 (state); ppid is field 4, utime 14, stime 15, starttime 22.
        procs[int(name)] = (int(rest[1]), comm, int(rest[11]) + int(rest[12]), int(rest[19]))
    return procs


def tree(procs, root):
    children = {}
    for pid, (ppid, _, _, _) in procs.items():
        children.setdefault(ppid, []).append(pid)
    seen, stack = set(), [root]
    while stack:
        pid = stack.pop()
        if pid in seen:
            continue
        seen.add(pid)
        stack.extend(children.get(pid, ()))
    return seen


def sample(root, interval):
    a = snapshot()
    t0 = time.monotonic()
    time.sleep(interval)
    b = snapshot()
    dt = time.monotonic() - t0
    # A process is ours if it is in the tree in either snapshot (commands start and exit mid-sample).
    ours = tree(a, root) | tree(b, root)
    per = {}
    for pid, (_, comm, ticks, start) in b.items():
        if pid in ours:
            continue
        # Same pid and start time means the same process (kernel threads rename themselves, so
        # comm cannot be the identity); otherwise the pid is new and all its ticks are in the interval.
        before = a[pid][2] if pid in a and a[pid][3] == start else 0
        comm = comm.split("-", 1)[0] if comm.startswith("kworker") else comm
        d = ticks - before
        if d > 0:
            per[comm] = per.get(comm, 0) + d
    total = sum(per.values()) / HZ / dt
    top = sorted(per.items(), key=lambda kv: -kv[1])[:4]
    detail = " ".join(f"{c}={t / HZ / dt:.2f}" for c, t in top)
    return total, detail


def main():
    args = sys.argv[1:]
    if args and args[0] == "--watch":
        root, interval, limit, path = int(args[1]), float(args[2]), float(args[3]), args[4]
        while True:
            total, detail = sample(root, interval)
            if total > limit:
                with open(path, "a") as f:
                    f.write(f"{total:.2f} cores: {detail}\n")
    else:
        total, detail = sample(int(args[0]), float(args[1]))
        print(f"{total:.2f} cores: {detail}")


if __name__ == "__main__":
    main()
