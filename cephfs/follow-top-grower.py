#!/usr/bin/env python3
"""
Follow the fastest-growing subtree down from a CephFS directory, one level per
sampling interval, using recursive directory statistics (rstats).

Samples the ceph.dir.rbytes extended attribute on the immediate children of a
directory at two points in time, ranks them by delta, then descends into the
top grower and repeats, up to --depth levels. Ends with the path followed and
the growth rate of each subtree on it. Cost is O(children per level), not
O(files).

The search is greedy: it never looks inside the other children, so a directory
deep in one of them may be growing faster than any on the path followed. To
compare directories across all branches, use scan-growing-dirs.py.

Requires a CephFS mount (kernel client or ceph-fuse). Read access to the
directories being sampled is sufficient; no MDS admin socket access needed.

Example:
    ./follow-top-grower.py /mnt/cephfs --interval 60 --depth 6
"""

import argparse
import concurrent.futures
import os
import sys
import time

RBYTES = "ceph.dir.rbytes"
RFILES = "ceph.dir.rfiles"
RCTIME = "ceph.dir.rctime"


def getxattr_int(path: str, name: str) -> "int | None":
    """Return an integer-valued Ceph xattr, or None if unavailable."""
    try:
        return int(os.getxattr(path, name))
    except (OSError, ValueError):
        return None


def subdirs(path: str) -> list[str]:
    """Immediate subdirectories of path, not following symlinks."""
    try:
        with os.scandir(path) as it:
            entries = list(it)
    except OSError as exc:
        print(
            f"warning: cannot scan {escape_unprintable(path)}: {exc}", file=sys.stderr
        )
        return []

    result = []
    for e in entries:
        try:
            if e.is_dir(follow_symlinks=False):
                result.append(e.path)
        except OSError as exc:
            print(
                f"warning: cannot stat {escape_unprintable(e.path)}: {exc}",
                file=sys.stderr,
            )
    return sorted(result)


def sample(
    paths: list[str], pool: concurrent.futures.ThreadPoolExecutor
) -> dict[str, int]:
    """Map path -> recursive byte count, skipping paths without rstats."""
    result = {}
    futures = {p: pool.submit(getxattr_int, p, RBYTES) for p in paths}
    for p, fut in futures.items():
        rbytes = fut.result()
        if rbytes is not None:
            result[p] = rbytes
    return result


def escape_unprintable(text: str) -> str:
    """Escape control characters and undecodable bytes: anyone who can create a
    directory chooses its name, which could otherwise drive the terminal."""
    return "".join(c if c.isprintable() else repr(c)[1:-1] for c in text)


def human(n: float) -> str:
    sign = "-" if n < 0 else ""
    n = abs(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if round(n, 2) < 1024 or unit == "PiB":
            return f"{sign}{n:.2f} {unit}"
        n /= 1024


def human_rate(delta: int, elapsed: float) -> str:
    return f"{human(delta / elapsed)}/s" if elapsed > 0 else "n/a"


def measure_level(
    root: str,
    interval: float,
    top: int,
    pool: concurrent.futures.ThreadPoolExecutor,
) -> list[tuple[str, str]]:
    """
    Sample root and its children over `interval` seconds and report the deltas.

    Return (path, growth rate) of root, then of its fastest-growing child if
    any child grew. Return [] if root has no rstats.
    """
    targets = [root] + subdirs(root)
    t0 = time.monotonic()
    before = sample(targets, pool)
    if root not in before:
        print(
            f"error: {escape_unprintable(root)} has no {RBYTES} xattr -- not a CephFS mount?",
            file=sys.stderr,
        )
        return []

    time.sleep(interval)
    after = sample(targets, pool)
    elapsed = time.monotonic() - t0

    root_after = after.get(root, before[root])
    root_delta = root_after - before[root]
    rate = human_rate(root_delta, elapsed)
    print(f"\n{escape_unprintable(root)}")
    print(
        f"  total {human(before[root])} -> {human(root_after)} "
        f"({human(root_delta)} in {elapsed:.0f}s, {rate})"
    )

    deltas = [(after[p] - before[p], p) for p in before if p != root and p in after]
    deltas.sort(key=lambda d: (-d[0], d[1]))

    growers = [d for d in deltas if d[0] > 0]
    if not growers:
        unaccounted = root_delta
        print(
            "  no child subtree grew; growth is in files directly under this "
            f"directory, or rstats have not propagated yet "
            f"(unaccounted: {human(unaccounted)})"
        )
        return [(root, rate)]

    accounted = sum(d for d, _ in growers)
    shown = growers[:top]
    for delta, path in shown:
        share = 100.0 * delta / root_delta if root_delta else float("nan")
        print(f"  {human(delta):>12}  {share:5.1f}%  {escape_unprintable(path)}")
    hidden = growers[top:]
    if hidden:
        hidden_total = sum(d for d, _ in hidden)
        print(
            f"  {human(hidden_total):>12}         "
            f"({len(hidden)} more growing children not shown; raise --top to see them)"
        )
    if root_delta - accounted > 0:
        print(
            f"  {human(root_delta - accounted):>12}         "
            f"(unaccounted: direct children or propagation lag)"
        )

    top_delta, top_path = growers[0]
    return [(root, rate), (top_path, human_rate(top_delta, elapsed))]


def print_trail(trail: list[tuple[str, str]]) -> None:
    """Print each (path, growth rate) followed, and details of the last one."""
    print("\nfollowed (growth rate of each subtree; intervals differ between levels):")
    for path, rate in trail:
        print(f"  {rate:>14}  {escape_unprintable(path)}")
    last = trail[-1][0]
    rfiles = getxattr_int(last, RFILES)
    if rfiles is not None:
        print(f"{'':18}{RFILES}: {rfiles}")
    try:
        print(f"{'':18}{RCTIME}: {os.getxattr(last, RCTIME).decode()}")
    except OSError:
        pass


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("root", help="directory in a CephFS mount to start from")
    parser.add_argument(
        "--interval",
        type=float,
        default=60.0,
        help="seconds between samples at each level (default: 60)",
    )
    parser.add_argument(
        "--depth",
        type=int,
        default=5,
        help="maximum levels to descend, each taking one --interval (default: 5)",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=10,
        help="how many children to list per level (default: 10)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=16,
        help="concurrent xattr lookups per sample (default: 16)",
    )
    args = parser.parse_args()
    if args.interval < 0:
        parser.error("--interval must be non-negative")
    if args.depth < 1:
        parser.error("--depth must be at least 1")
    if args.top < 1:
        parser.error("--top must be at least 1")
    if args.workers < 1:
        parser.error("--workers must be at least 1")

    current = os.path.abspath(args.root)
    trail = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        for _ in range(args.depth):
            measured = measure_level(current, args.interval, args.top, pool)
            # Past the first level, current is already on the trail.
            trail += measured[1:] if trail else measured
            if len(measured) < 2:
                break
            current = trail[-1][0]

    if not trail:  # measure_level() has printed the error
        return 1
    print_trail(trail)
    return 0


if __name__ == "__main__":
    sys.exit(main())
