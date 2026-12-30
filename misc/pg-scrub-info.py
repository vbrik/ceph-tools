#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
Show PGs that are overdue for a scrub or being scrubbed.

STATUS is the first of these that applies:
  blocked       scrub in progress, but stuck on a locked object (Ceph 18 and later)
  shallow       shallow scrub in progress, started before its due date
  shallow-late  shallow scrub in progress, started on or after its due date
  deep-early    deep scrub in progress, started before its due date
  deep-late     deep scrub in progress, started on or after its due date
  due-deep      deep scrub overdue
  due-scrub     shallow scrub overdue
  queued        not overdue, but in Ceph's scrub queue: its scheduled time passed
  clean         none of the above

queued and clean PGs are listed only with --queued and --clean, or if they have a
WARNING.

WARNING shows which health warnings the PG triggers: "scrub" for PG_NOT_SCRUBBED,
"deep" for PG_NOT_DEEP_SCRUBBED, "scrub,deep" for both. A warning persists until
the scrub completes.

A shallow scrub is due osd_scrub_max_interval after the last scrub of either
kind, a deep scrub osd_deep_scrub_interval after the last deep one. Pool options
scrub_max_interval and deep_scrub_interval override these. The health warnings
appear later, once the PG is past due by mon_warn_pg_not_scrubbed_ratio or
mon_warn_pg_not_deep_scrubbed_ratio of the interval (0 disables the warning). The
warnings use the mgr's settings, including its intervals; the due dates use the OSDs'.
PAST DUE is the time since the due date, "-" if it is still ahead, "?" if the PG was
never scrubbed.

OSDS is the pool's size: k+m, or the number of replicas. SIZE is per shard or
replica, including omap (as of the last deep scrub); it largely determines how long
a deep scrub takes. A shallow scrub does not read data or omap, so its duration
depends on OBJECTS instead.

PROGRESS is the share of the PG's objects scrubbed so far. ETA (time left) and AVG
MiB/s extrapolate from it, as if all objects took equally long and were equally
large. AVG MiB/s is what each OSD has read on average since the start; it is "-"
for shallow scrubs, which read no data. AVG OBJ/s is the number of the PG's objects
scrubbed per second on average since the start. All these and ELAPSED are "-" unless
a scrub is running, and while a starting scrub is still reserving its OSDs or a scrub
is blocked.

NEXT SCRUB is "-" while a scrub is running or if none is scheduled. Ceph does not
report the scheduled time of queued PGs.

--queued also adds the PG's PRIMARY OSD, the QUEUE SIZE (number of queued PGs of that
OSD, listed or not) and the PG's QUEUE POS. All are "-" unless NEXT SCRUB is "queued",
and "?" if the OSD did not answer. The primary tries its PGs in queue order: requested
scrubs first, then by scheduled time. Position 1 is not necessarily the next to start:
a PG is passed over while another of its OSDs has no free scrub slot.
"""

import argparse
import json
import re
import signal
import subprocess
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

HEADER = (
    "PGID",
    "OSDS",
    "SIZE",
    "OBJECTS",
    "STATUS",
    "WARNING",
    "PROGRESS",
    "ELAPSED",
    "ETA",
    "AVG MiB/s",
    "AVG OBJ/s",
    "LAST SCRUB",
    "SCRUB AGE",
    "SCRUB PAST DUE",
    "LAST DEEP",
    "DEEP AGE",
    "DEEP PAST DUE",
    "NEXT SCRUB DATE",
    "NEXT SCRUB",
)
QUEUE_HEADER = ("PRIMARY", "QUEUE SIZE", "QUEUE POS")  # only with --queued
DATE_COLUMNS = {"LAST SCRUB", "LAST DEEP", "NEXT SCRUB DATE"}  # only with --timestamps
RIGHT_ALIGNED = {"OSDS", "SIZE", "OBJECTS", "PROGRESS", "AVG MiB/s", "AVG OBJ/s"}
RIGHT_ALIGNED |= set(QUEUE_HEADER)

# WARNING cell, PG timestamp, pool option and mgr options (interval, ratio) of
# PG_NOT_SCRUBBED and PG_NOT_DEEP_SCRUBBED
WARNING_CHECKS = (
    (
        "scrub",
        "last_scrub_stamp",
        "scrub_max_interval",
        "osd_scrub_max_interval",
        "mon_warn_pg_not_scrubbed_ratio",
    ),
    (
        "deep",
        "last_deep_scrub_stamp",
        "deep_scrub_interval",
        "osd_deep_scrub_interval",
        "mon_warn_pg_not_deep_scrubbed_ratio",
    ),
)

POOL_TYPE_ERASURE = 3
QUEUED = "queued"
PARALLEL_TELLS = 16
TELL_TIMEOUT = 30  # seconds


def ceph(*args: str, timeout: float | None = None) -> str:
    """Return the output of a ceph command. Exit if it fails or times out."""
    cmd = ["ceph", *args]
    try:
        return subprocess.run(
            cmd, capture_output=True, text=True, check=True, timeout=timeout
        ).stdout
    except OSError as e:
        sys.exit(f"ERROR: cannot run ceph: {e}")
    except subprocess.CalledProcessError as e:
        sys.exit(f"ERROR: '{' '.join(cmd)}' failed: {e.stderr.strip()}")
    except subprocess.TimeoutExpired:
        sys.exit(f"ERROR: '{' '.join(cmd)}' timed out")


def parse_stamp(stamp: str) -> datetime | None:
    """Parse a Ceph timestamp. None if never set: Ceph prints it as '0.000000'."""
    return datetime.fromisoformat(stamp) if "T" in stamp else None


def is_due(last: datetime | None, interval: timedelta, when: datetime) -> bool:
    """True if a scrub last done at `last` (None: never) was due at `when`."""
    return last is None or last + interval <= when


def scrub_elapsed(pg: dict) -> timedelta | None:
    """Return how long the PG has been scrubbing.

    None if it is not, is still reserving its OSDs (its state is already
    "scrubbing" then), or is blocked (Ceph then reports only for how long).
    """
    running = re.search(r"scrubbing for (\d+)s", pg["scrub_schedule"])
    return timedelta(seconds=int(running[1])) if running else None


def scrub_start(pg: dict) -> datetime:
    """Return when the running or just starting scrub of a PG started."""
    elapsed = scrub_elapsed(pg) or timedelta()
    return datetime.fromisoformat(pg["last_fresh"]) - elapsed


def next_scrub(pg: dict, now: datetime) -> datetime | str | None:
    """Return when the next scrub is scheduled, or QUEUED if that time has passed.

    None if a scrub is running or none is scheduled.
    """
    # Not from scrub_schedule: it still says "queued" when a scrub is just starting.
    if "scrubbing" in pg["state"].split("+"):
        return None
    schedule = pg["scrub_schedule"]
    if schedule.startswith("queued"):
        return QUEUED
    _, scheduled, stamp = schedule.partition(" scheduled @ ")
    if not scheduled:
        return None
    # Never-set and past times: Ceph reports the PG as queued at its next update.
    when = parse_stamp(stamp)
    return when if when and when > now else QUEUED


def pg_status(
    pg: dict, now: datetime, scrub_interval: timedelta, deep_interval: timedelta
) -> str:
    """Return the PG's STATUS, as defined in the module docstring."""
    last_scrub = parse_stamp(pg["last_scrub_stamp"])
    last_deep = parse_stamp(pg["last_deep_scrub_stamp"])
    state = pg["state"].split("+")
    if "scrubbing" in state:
        if pg["scrub_schedule"].startswith("Blocked!"):
            return "blocked"
        start = scrub_start(pg)
        if "deep" in state:
            late = is_due(last_deep, deep_interval, start)
            return "deep-late" if late else "deep-early"
        late = is_due(last_scrub, scrub_interval, start)
        return "shallow-late" if late else "shallow"
    if is_due(last_deep, deep_interval, now):
        return "due-deep"
    if is_due(last_scrub, scrub_interval, now):
        return "due-scrub"
    return QUEUED if next_scrub(pg, now) == QUEUED else "clean"


def pg_warning(
    pg: dict, pool: dict, now: datetime, mgr_config: dict[str, float]
) -> str:
    """Return the PG's WARNING cell, by the rules of PGMap::get_health_checks().

    mgr_config holds the mgr's values of the options in WARNING_CHECKS.
    """
    # Not from 'ceph health detail': it lists only the first mon_health_max_detail PGs.
    warnings = []
    for name, stamp, pool_option, interval_option, ratio_option in WARNING_CHECKS:
        interval = pool["options"].get(pool_option) or mgr_config[interval_option]
        ratio = mgr_config[ratio_option]
        limit = timedelta(seconds=interval * (1 + ratio))
        if ratio and is_due(parse_stamp(pg[stamp]), limit, now):
            warnings.append(name)
    return ",".join(warnings) or "-"


def shard_size(pg: dict, pool: dict, ec_profiles: dict[str, dict]) -> int:
    """Return the bytes one shard or replica of the PG holds, without padding."""
    num_bytes = pg["stat_sum"]["num_bytes"]
    if pool["type"] != POOL_TYPE_ERASURE:
        return num_bytes + pg["stat_sum"]["num_omap_bytes"]
    return num_bytes // int(ec_profiles[pool["erasure_code_profile"]]["k"])


def find_pool(pools: list[dict], name_or_id: str) -> int:
    """Return the ID of the pool with this name, else with this ID. Exit if none."""
    for key in ("pool_name", "pool"):
        for pool in pools:
            if str(pool[key]) == name_or_id:
                return pool["pool"]
    sys.exit(f"ERROR: no pool with name or ID '{name_or_id}'")


def fmt_duration(duration: timedelta) -> str:
    """Format a duration as '19d2h', '5h12m' or '12m'."""
    minutes = max(0, int(duration.total_seconds() // 60))
    hours, minutes = divmod(minutes, 60)
    days, hours = divmod(hours, 24)
    if days:
        return f"{days}d{hours}h"
    return f"{hours}h{minutes}m" if hours else f"{minutes}m"


def fmt_size(num: float) -> str:
    """Format a byte count in binary units."""
    for unit in ("B", "KiB", "MiB", "GiB"):
        if num < 1024:
            break
        num /= 1024
    else:
        unit = "TiB"
    return f"{num:.0f} B" if unit == "B" else f"{num:.1f} {unit}"


def fmt_count(num: float) -> str:
    """Format a count with 3 significant digits: '226', '677k', '3.12M'."""
    for unit in ("", "k", "M"):
        if num < 999.5:
            break
        num /= 1000
    else:
        unit = "G"
    return f"{num:.3g}{unit}"


def fmt_date(when: datetime | None) -> str:
    """Format a time in the local time zone."""
    return f"{when.astimezone():%Y-%m-%d %H:%M}" if when else "-"


def fmt_past_due(last: datetime | None, interval: timedelta, now: datetime) -> str:
    """Format the time since a scrub last done at `last` became due."""
    if last is None:
        return "?"
    return fmt_duration(now - last - interval) if is_due(last, interval, now) else "-"


def progress_cells(pg: dict, pool: dict, size: int) -> list[str]:
    """Return the PG's PROGRESS, ELAPSED, ETA, AVG MiB/s and AVG OBJ/s cells.

    size is the PG's shard size in bytes.
    """
    elapsed = scrub_elapsed(pg)
    # Without a running scrub, objects_scrubbed is left over from the last one.
    if elapsed is None:
        return ["-"] * 5
    num_objects = pg["stat_sum"]["num_objects"]
    # Ceph 17 does not count the scrubbed objects of single-replica PGs.
    uncounted = pool["size"] == 1 and not pg["objects_scrubbed"]
    if not num_objects or uncounted:
        return ["-", fmt_duration(elapsed), "-", "-", "-"]
    # Capped: objects may be deleted during the scrub.
    done = min(1.0, pg["objects_scrubbed"] / num_objects)
    eta = read_rate = object_rate = "-"
    if done and elapsed:
        seconds = elapsed.total_seconds()
        eta = fmt_duration(elapsed / done - elapsed)
        object_rate = fmt_count(pg["objects_scrubbed"] / seconds)
        if "deep" in pg["state"].split("+"):
            read_rate = f"{size * done / 2**20 / seconds:.1f}"
    progress = f"{int(done * 100)}%"
    return [progress, fmt_duration(elapsed), eta, read_rate, object_rate]


def pg_row(
    pg: dict,
    pool: dict,
    ec_profiles: dict[str, dict],
    now: datetime,
    scrub_interval: timedelta,
    deep_interval: timedelta,
    mgr_config: dict[str, float],
) -> list[str]:
    """Return the PG's table cells, in HEADER order."""
    size = shard_size(pg, pool, ec_profiles)
    last_scrub = parse_stamp(pg["last_scrub_stamp"])
    last_deep = parse_stamp(pg["last_deep_scrub_stamp"])
    upcoming = next_scrub(pg, now)
    has_date = isinstance(upcoming, datetime)
    return [
        pg["pgid"],
        str(pool["size"]),
        fmt_size(size),
        fmt_count(pg["stat_sum"]["num_objects"]),
        pg_status(pg, now, scrub_interval, deep_interval),
        pg_warning(pg, pool, now, mgr_config),
        *progress_cells(pg, pool, size),
        fmt_date(last_scrub),
        fmt_duration(now - last_scrub) if last_scrub else "-",
        fmt_past_due(last_scrub, scrub_interval, now),
        fmt_date(last_deep),
        fmt_duration(now - last_deep) if last_deep else "-",
        fmt_past_due(last_deep, deep_interval, now),
        fmt_date(upcoming) if has_date else "-",
        fmt_duration(upcoming - now) if has_date else upcoming or "-",
    ]


def build_rows(
    pgs: list[dict],
    osd_dump: dict,
    now: datetime,
    scrub_interval: float,
    deep_interval: float,
    mgr_config: dict[str, float],
    *,
    hidden: set[str],
    pool_id: int | None = None,
) -> list[list[str]]:
    """Return the table rows, sorted by PG ID.

    The intervals are the cluster-wide ones of the OSDs, in seconds; mgr_config is
    as in pg_warning. hidden holds the statuses to leave out, except for PGs that
    trigger a health warning. pool_id restricts the table to one pool.
    """
    pools = {p["pool"]: p for p in osd_dump["pools"]}
    rows = {}
    for pg in pgs:
        pool_str, seed = pg["pgid"].split(".")
        pool = pools.get(int(pool_str))
        # No pool: it was deleted between the two dumps.
        if pool is None or pool_id not in (None, pool["pool"]):
            continue
        # As in Ceph, a pool option of 0 means unset.
        options = pool["options"]
        row = pg_row(
            pg,
            pool,
            osd_dump["erasure_code_profiles"],
            now,
            timedelta(seconds=options.get("scrub_max_interval") or scrub_interval),
            timedelta(seconds=options.get("deep_scrub_interval") or deep_interval),
            mgr_config,
        )
        cells = dict(zip(HEADER, row, strict=True))
        if cells["STATUS"] not in hidden or cells["WARNING"] != "-":
            rows[pool["pool"], int(seed, 16)] = row
    return [row for _, row in sorted(rows.items())]


def scrub_queue(osd: int) -> list[str] | None:
    """Return the IDs of the PGs an OSD schedules scrubs of, in the order it tries them.

    These include PGs being scrubbed or not due yet. None if the OSD does not answer.
    """
    try:
        output = ceph(
            "tell", f"osd.{osd}", "dump_scrubs", "-f", "json", timeout=TELL_TIMEOUT
        )
    except SystemExit as e:  # one bad OSD must not cost the whole table
        print(e, file=sys.stderr)
        return None

    def scheduled(job: dict) -> datetime:
        # Ceph 19 and later: sched_time includes delays that do not affect the order.
        when = parse_stamp(job.get("orig_sched_time", job["sched_time"]))
        # Requested scrubs have a time near 0, which Ceph prints as '1.000000'.
        return when or datetime.min.replace(tzinfo=UTC)

    # EC PGs have a shard suffix: 2.3a3s0. Ceph 20 may list a PG twice: the first counts.
    jobs = sorted(json.loads(output), key=scheduled)
    return list(dict.fromkeys(job["pgid"].partition("s")[0] for job in jobs))


def queue_cells(
    pgs: list[dict], now: datetime, shown: set[str]
) -> dict[str, list[str]]:
    """Return the QUEUE_HEADER cells of queued PGs, by PG ID.

    Only the primaries of PGs in shown are asked for their queues. PGs that left the
    queue since pgs was dumped are omitted.
    """
    queued = defaultdict(set)
    for pg in pgs:
        if next_scrub(pg, now) == QUEUED:
            queued[pg["acting_primary"]].add(pg["pgid"])
    primaries = [osd for osd, pgids in queued.items() if pgids & shown]
    with ThreadPoolExecutor(PARALLEL_TELLS) as pool:
        queues = list(pool.map(scrub_queue, primaries))
    cells = {}
    for osd, queue in zip(primaries, queues, strict=True):
        if queue is None:
            cells |= {pgid: [str(osd), "?", "?"] for pgid in queued[osd]}
            continue
        waiting = [pgid for pgid in queue if pgid in queued[osd]]
        for position, pgid in enumerate(waiting, 1):
            cells[pgid] = [str(osd), str(len(waiting)), str(position)]
    return cells


def format_table(
    header: tuple[str, ...], rows: list[list[str]], timestamps: bool
) -> str:
    """Return the table as text. Date columns are included only if timestamps is set."""
    columns = [
        column
        for column in zip(header, *rows, strict=True)
        if timestamps or column[0] not in DATE_COLUMNS
    ]
    padded = []
    for column in columns:
        width = max(map(len, column))
        align = str.rjust if column[0] in RIGHT_ALIGNED else str.ljust
        padded.append([align(cell, width) for cell in column])
    return "\n".join("  ".join(line).rstrip() for line in zip(*padded, strict=True))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--pool", metavar="NAME|ID", help="show only PGs of this pool (name or ID)"
    )
    parser.add_argument(
        "--queued",
        action="store_true",
        help="also show queued PGs; add primary OSD, size of its scrub queue and "
        "position in it (queries the primaries of listed queued PGs)",
    )
    parser.add_argument("--clean", action="store_true", help="also show clean PGs")
    parser.add_argument(
        "--timestamps", action="store_true", help="add date columns, in local time"
    )
    args = parser.parse_args(argv)
    signal.signal(signal.SIGPIPE, signal.SIG_DFL)  # no traceback when piped to head

    osd_dump = json.loads(ceph("osd", "dump", "-f", "json"))
    pool_id = find_pool(osd_dump["pools"], args.pool) if args.pool else None
    # shortcut: ignores options set for single daemons or in ceph.conf, query the
    # daemons ('ceph config show') if a cluster has those.
    scrub_interval = float(ceph("config", "get", "osd", "osd_scrub_max_interval"))
    deep_interval = float(ceph("config", "get", "osd", "osd_deep_scrub_interval"))
    mgr_config = {
        option: float(ceph("config", "get", "mgr", option))
        for *_, interval_option, ratio_option in WARNING_CHECKS
        for option in (interval_option, ratio_option)
    }
    pgs = json.loads(ceph("pg", "dump", "pgs", "-f", "json"))["pg_stats"]

    hidden = {
        s for s, shown in ((QUEUED, args.queued), ("clean", args.clean)) if not shown
    }
    now = datetime.now(UTC)
    rows = build_rows(
        pgs,
        osd_dump,
        now,
        scrub_interval,
        deep_interval,
        mgr_config,
        hidden=hidden,
        pool_id=pool_id,
    )
    header = HEADER
    if args.queued:
        header += QUEUE_HEADER
        cells = queue_cells(pgs, now, {row[0] for row in rows})
        rows = [row + cells.get(row[0], ["-"] * len(QUEUE_HEADER)) for row in rows]
    print(format_table(header, rows, args.timestamps))


if __name__ == "__main__":
    main()
