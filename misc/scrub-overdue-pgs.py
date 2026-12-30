#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
Request a scrub of every PG that triggers the health warning PG_NOT_SCRUBBED or
PG_NOT_DEEP_SCRUBBED.

PGs that trigger PG_NOT_DEEP_SCRUBBED get a deep scrub, which counts as a shallow one
too; the others get a shallow scrub. All such PGs are covered, including those that
'ceph health detail' leaves out (it lists 50 per warning by default). PGs whose scrub is
already running are skipped, since Ceph may drop a request made during a scrub: run this
again later if they still trigger a warning.

--only-shallow and --only-deep restrict this to the PGs that get that kind of scrub. A
PG that triggers both warnings is thus left to --only-deep: a shallow scrub would delay
its scheduled deep scrub.

By default, scrubs are requested with 'ceph pg scrub' and 'ceph pg deep-scrub'. This
puts the PGs first in the scrub queues of their primary OSDs. Each scrub still waits for
a free scrub slot (osd_max_scrubs) on every OSD of the PG, so this does not help if
slots are what the cluster lacks. The warnings persist until the scrubs complete.
Repeating a request is harmless.

Use 'pg-scrub-info.py --queued' to list the PGs (WARNING column), and
'pg-scrub-info.py' to follow the scrubs.
"""

import argparse
import sys
from datetime import UTC, datetime
from importlib import import_module

psi = import_module("pg-scrub-info")  # not a valid name for an import statement

TELL_WARNING = (
    "WARNING: --tell may just hide the problem: on Ceph 17 and 18 it does not request "
    "a scrub, but overwrites the PG's scrub timestamps, which clears the health "
    "warning without scrubbing."
)


def overdue_pgs(
    pgs: list[dict], pools: list[dict], now: datetime, mgr_config: dict[str, float]
) -> list[tuple[dict, bool]]:
    """Return the PGs that trigger a scrub warning, and whether each needs a deep scrub.

    pgs and pools are as in 'ceph pg dump pgs' and 'ceph osd dump', mgr_config is as in
    pg_warning() of pg-scrub-info.py.
    """
    pools_by_id = {pool["pool"]: pool for pool in pools}
    overdue = []
    for pg in pgs:
        pool = pools_by_id.get(int(pg["pgid"].split(".")[0]))
        if pool is None:  # deleted between the two dumps
            continue
        warning = psi.pg_warning(pg, pool, now, mgr_config)
        if warning != "-":
            overdue.append((pg, "deep" in warning))
    return overdue


def is_being_scrubbed(pg: dict) -> bool:
    """True if a scrub of the PG is running or blocked, not if still reserving OSDs."""
    blocked = pg["scrub_schedule"].startswith("Blocked!")
    return blocked or psi.scrub_elapsed(pg) is not None


def scrub_command(pg: dict, deep: bool, tell: bool) -> list[str]:
    """Return the arguments of the ceph command that requests a scrub of the PG."""
    if tell:
        kind = "deep_scrub" if deep else "scrub"
        return ["tell", f"osd.{pg['acting_primary']}", kind, pg["pgid"]]
    return ["pg", "deep-scrub" if deep else "scrub", pg["pgid"]]


def main(argv: list[str] | None = None) -> int:
    """Request the scrubs. Return the exit status: 1 if any command failed."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--tell",
        action="store_true",
        help="use 'ceph tell osd.N scrub' and 'deep_scrub' instead (Ceph 17 and 18 "
        "only). May just hide the problem: it does not request a scrub, but overwrites "
        "the PG's scrub timestamps, which clears the health warning without scrubbing",
    )
    only = parser.add_mutually_exclusive_group()
    only.add_argument(
        "--only-shallow",
        dest="only",
        action="store_const",
        const="shallow",
        help="request only shallow scrubs: of PGs that trigger PG_NOT_SCRUBBED but not "
        "PG_NOT_DEEP_SCRUBBED",
    )
    only.add_argument(
        "--only-deep",
        dest="only",
        action="store_const",
        const="deep",
        help="request only deep scrubs: of PGs that trigger PG_NOT_DEEP_SCRUBBED",
    )
    args = parser.parse_args(argv)
    if args.tell:
        print(TELL_WARNING, file=sys.stderr)

    mgr_config = psi.query_config_values()["mgr"]
    pools = psi.ceph_json("osd", "dump")["pools"]
    pgs = psi.ceph_json("pg", "dump", "pgs")["pg_stats"]
    overdue = overdue_pgs(pgs, pools, datetime.now(UTC), mgr_config)
    if not overdue:
        print("No PG triggers PG_NOT_SCRUBBED or PG_NOT_DEEP_SCRUBBED.")
        return 0
    if args.only:
        overdue = [(pg, deep) for pg, deep in overdue if deep == (args.only == "deep")]
        if not overdue:
            print(f"No PG to request a {args.only} scrub of.")
            return 0

    sent = skipped = failed = 0
    for pg, deep in overdue:
        if is_being_scrubbed(pg):
            print(f"{pg['pgid']}: already being scrubbed, skipped")
            skipped += 1
            continue
        command = scrub_command(pg, deep, args.tell)
        try:
            psi.ceph(*command, timeout=psi.TELL_TIMEOUT)
        except SystemExit as e:  # one bad PG must not cost the others their scrub
            print(e, file=sys.stderr)
            failed += 1
            continue
        if args.tell:  # may not be a request, so do not call it one
            print(f"{pg['pgid']}: sent {command[2]} to {command[1]}")
        else:
            print(f"{pg['pgid']}: requested {'deep' if deep else 'shallow'} scrub")
        sent += 1
    print(f"Commands sent: {sent}, PGs skipped: {skipped}, commands failed: {failed}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
