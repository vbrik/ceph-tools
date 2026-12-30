#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
Show scrubs in progress, and with --queued and --clean, the scrub status of other PGs.

STATUS is the first of these that applies:
  blocked          scrub in progress, but stuck on a locked object (Ceph 18 and later)
  shallow          shallow scrub in progress, started before its due date
  shallow-late     shallow scrub in progress, started on or after its due date
  deep             deep scrub in progress, started on or after its due date (as
                   regular ones do)
  deep-early       deep scrub in progress, started before its due date
  overdue-both     shallow and deep scrub overdue
  overdue-deep     only deep scrub overdue
  overdue-shallow  only shallow scrub overdue
  on-schedule      not overdue, but the scheduled time of its next scrub passed: its
                   primary OSD has yet to start it
  clean            none of the above

--running, --queued and --clean select the PGs to list, and can be combined. Together
they list all PGs. The default is --running.
  --running  scrub in progress: blocked, shallow, shallow-late, deep, deep-early
  --queued   waiting for a scrub: overdue-both, overdue-deep, overdue-shallow, on-schedule
  --clean    clean

WARNING shows which health warnings the PG triggers: "scrub" for PG_NOT_SCRUBBED,
"deep" for PG_NOT_DEEP_SCRUBBED, "scrub,deep" for both. A warning persists until
the scrub completes.

A shallow scrub is due osd_scrub_max_interval after the last scrub of either
kind, a deep scrub osd_deep_scrub_interval after the last deep one. Pool options
scrub_max_interval and deep_scrub_interval override these. The health warnings
appear later, once the PG is past due by mon_warn_pg_not_scrubbed_ratio or
mon_warn_pg_not_deep_scrubbed_ratio of the interval (0 disables the warning). The
warnings use the mgr's settings, including its intervals; the due dates use the OSDs'.
SCRUB_PAST_DUE and DEEP_PAST_DUE are the time since the due date, "-" if it is still
ahead, "?" if the PG was never scrubbed.

OSDS is the pool's size: k+m, or the number of replicas. SIZE is per shard or
replica, including omap (as of the last deep scrub); it largely determines how long
a deep scrub takes. A shallow scrub does not read data or omap, so its duration
depends on OBJECTS instead.

PROGRESS is the share of the PG's objects scrubbed so far. ETA (time left) and
AVG_MiB/s extrapolate from it, as if all objects took equally long and were equally
large. AVG_MiB/s is what each OSD has read on average since the start; it is "-"
for shallow scrubs, which read no data. AVG_OBJ/s is the number of the PG's objects
scrubbed per second on average since the start. All these and ELAPSED are "-" unless
a scrub is running, and while a starting scrub is still reserving its OSDs or a scrub
is blocked.

NEXT_SCRUB is the time until the next scheduled scrub, "queued" if that time has
passed (whether or not the PG is overdue; Ceph does not report since when), and "-"
while a scrub is running or if none is scheduled.

--queued also adds Q_SIZE, the number of queued PGs that have the same primary OSD
(listed or not), and Q_POS, the PG's position among them. Both are "-" unless
NEXT_SCRUB is "queued", and "?" if the OSD did not answer. The primary tries its PGs in
queue order: requested scrubs first, then by scheduled time. Position 1 is not
necessarily the next to start: a PG is passed over while another of its OSDs has no
free scrub slot.

--sort takes any column name above, including the date columns when they are not shown;
Q_SIZE and Q_POS require --queued. The order is ascending, or descending with --reverse;
PGs with the same cell are in PG ID order. "queued" sorts as the shortest NEXT_SCRUB, and
"?" (never scrubbed) as the longest SCRUB_PAST_DUE or DEEP_PAST_DUE. "-", and "?" in Q_SIZE
and Q_POS, are always last.

--config prints the scrub configuration instead of the table: the main options, any
other scrub option that is set for the OSDs, and what is set for single pools, daemons,
hosts or device classes. DEFAULT is blank if VALUE is the default. Options set in
ceph.conf or with 'ceph tell' are not seen.

--save-state captures what all other options need, including the scrub queues of the
primaries of all queued PGs, for --load-state. Ages, due dates and NEXT_SCRUB are then
relative to the time of the capture. The capture also has the PGs' acting sets, which show
what scrub slots are in use. It is safe to share: only fields relevant to scrubs are
saved, pools are renamed to pool<ID>, and names of hosts and daemons are hashed. Names of
erasure code profiles are kept.
"""

import argparse
import hashlib
import json
import re
import signal
import subprocess
import sys
from collections import defaultdict
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

HEADER = (
    "PGID",
    "OSDS",
    "SIZE",
    "OBJECTS",
    "WARNING",
    "STATUS",
    "NEXT_SCRUB_DATE",
    "NEXT_SCRUB",
    "PROGRESS",
    "ELAPSED",
    "ETA",
    "AVG_MiB/s",
    "AVG_OBJ/s",
    "LAST_SCRUB",
    "SCRUB_AGE",
    "SCRUB_PAST_DUE",
    "LAST_DEEP",
    "DEEP_AGE",
    "DEEP_PAST_DUE",
)
QUEUE_HEADER = ("Q_SIZE", "Q_POS")  # after NEXT_SCRUB, only with --queued
DATE_COLUMNS = {"LAST_SCRUB", "LAST_DEEP", "NEXT_SCRUB_DATE"}  # only with --timestamps
RIGHT_ALIGNED = {"OSDS", "SIZE", "OBJECTS", "PROGRESS", "AVG_MiB/s", "AVG_OBJ/s"}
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

CONFIG_HEADER = ("OPTION", "VALUE", "DEFAULT", "MEANING")  # with --config
WARNING_CODES = {"scrub": "PG_NOT_SCRUBBED", "deep": "PG_NOT_DEEP_SCRUBBED"}
SCRUB_FLAGS = {
    "noscrub": "Stops scheduled shallow scrubs; in Ceph 17, deep ones too",
    "nodeep-scrub": "Stops scheduled deep scrubs",
}
POOL_INTERVALS = ("scrub_min_interval", "scrub_max_interval", "deep_scrub_interval")
SCRUB_OPTION = re.compile("(osd|mon_warn)_.*scrub")
WEEK_DAYS = ("Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat")

POOL_TYPE_ERASURE = 3
QUEUED = "queued"  # NEXT_SCRUB cell
# STATUS values, by the option that lists them
STATUS_GROUPS = {
    "running": {"blocked", "shallow", "shallow-late", "deep", "deep-early"},
    "queued": {"overdue-both", "overdue-deep", "overdue-shallow", "on-schedule"},
    "clean": {"clean"},
}
PARALLEL_TELLS = 16
TELL_TIMEOUT = 30  # seconds

# The only fields --save-state keeps: those this tool reads, and "acting".
KEPT_POOL_KEYS = (
    "pool",
    "pool_name",
    "type",
    "size",
    "erasure_code_profile",
    "flags_names",
    "options",
)
KEPT_POOL_OPTIONS = (*POOL_INTERVALS, "scrub_priority")
KEPT_PG_KEYS = (
    "pgid",
    "state",
    "acting_primary",
    # Not read yet. Each running scrub takes a slot on all acting OSDs, so this tells
    # which OSDs have no free slot, and which PGs hold the slots a queued PG waits for.
    "acting",
    "last_fresh",
    "last_scrub_stamp",
    "last_deep_scrub_stamp",
    "scrub_schedule",
    "objects_scrubbed",
    "stat_sum",
)
KEPT_STAT_SUM_KEYS = ("num_bytes", "num_omap_bytes", "num_objects")
KEPT_OPTION_KEYS = ("value", "default", "desc")
KEPT_CONFIG_DUMP_KEYS = ("section", "mask", "name", "value")
KEPT_SCRUB_JOB_KEYS = ("pgid", "sched_time", "orig_sched_time")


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


def ceph_json(*args: str, timeout: float | None = None) -> Any:
    """Return the parsed JSON output of a ceph command. Exit as ceph() does."""
    return json.loads(ceph(*args, "-f", "json", timeout=timeout))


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
            return "deep" if late else "deep-early"
        late = is_due(last_scrub, scrub_interval, start)
        return "shallow-late" if late else "shallow"
    deep_due = is_due(last_deep, deep_interval, now)
    shallow_due = is_due(last_scrub, scrub_interval, now)
    if deep_due and shallow_due:
        return "overdue-both"
    if deep_due:
        return "overdue-deep"
    if shallow_due:
        return "overdue-shallow"
    return "on-schedule" if next_scrub(pg, now) == QUEUED else "clean"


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


def fmt_interval(seconds: str | float) -> str:
    """Format the value of an option in seconds as a duration."""
    return fmt_duration(timedelta(seconds=float(seconds)))


def fmt_percent(ratio: str | float) -> str:
    """Format the value of a ratio option: '15%'."""
    return f"{float(ratio) * 100:.3g}%"


def fmt_number(value: str | float) -> str:
    """Format the value of a numeric option without trailing zeros."""
    return f"{float(value):g}"


def fmt_bool(value: str | bool) -> str:
    """Format the value of a boolean option as 'yes' or 'no'."""
    return "yes" if str(value).lower() == "true" else "no"


def fmt_range(low: str | int, high: str | int) -> str:
    """Format the values of a pair of min and max options."""
    return f"{low}-{high}"


def fmt_hours(begin: str | int, end: str | int) -> str:
    """Format the hours scrubs may start in. Ceph takes begin == end as no limit."""
    begin, end = int(begin), int(end)
    return "any" if begin == end else f"{begin:02}:00-{end:02}:00"


def fmt_week_days(begin: str | int, end: str | int) -> str:
    """Format the days scrubs may start on, inclusive (Ceph's end day is exclusive)."""
    begin, end = int(begin), int(end)
    if begin == end:
        return "any"
    first, last = WEEK_DAYS[begin % 7], WEEK_DAYS[(end - 1) % 7]
    return first if first == last else f"{first}-{last}"


def fmt_date(when: datetime | None) -> str:
    """Format a time in the local time zone."""
    return f"{when.astimezone():%Y-%m-%d %H:%M}" if when else "-"


def fmt_past_due(last: datetime | None, interval: timedelta, now: datetime) -> str:
    """Format the time since a scrub last done at `last` became due."""
    if last is None:
        return "?"
    return fmt_duration(now - last - interval) if is_due(last, interval, now) else "-"


def progress_cells(pg: dict, pool: dict, size: int) -> list[str]:
    """Return the PG's PROGRESS, ELAPSED, ETA, AVG_MiB/s and AVG_OBJ/s cells.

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
        pg_warning(pg, pool, now, mgr_config),
        pg_status(pg, now, scrub_interval, deep_interval),
        fmt_date(upcoming) if has_date else "-",
        fmt_duration(upcoming - now) if has_date else upcoming or "-",
        *progress_cells(pg, pool, size),
        fmt_date(last_scrub),
        fmt_duration(now - last_scrub) if last_scrub else "-",
        fmt_past_due(last_scrub, scrub_interval, now),
        fmt_date(last_deep),
        fmt_duration(now - last_deep) if last_deep else "-",
        fmt_past_due(last_deep, deep_interval, now),
    ]


def build_rows(
    pgs: list[dict],
    osd_dump: dict,
    now: datetime,
    scrub_interval: float,
    deep_interval: float,
    mgr_config: dict[str, float],
    *,
    shown: set[str],
    pool_id: int | None = None,
) -> list[list[str]]:
    """Return the table rows, sorted by PG ID.

    The intervals are the cluster-wide ones of the OSDs, in seconds; mgr_config is
    as in pg_warning. shown holds the statuses to list. pool_id restricts the
    table to one pool.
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
        if row[HEADER.index("STATUS")] in shown:
            rows[pool["pool"], int(seed, 16)] = row
    return [row for _, row in sorted(rows.items())]


def query_scrubs(osds: Iterable[int]) -> dict[str, list[dict] | None]:
    """Return the output of dump_scrubs, by OSD ID. None if the OSD does not answer.

    The keys are strings, as in a --save-state capture.
    """

    def query(osd: int) -> list[dict] | None:
        try:
            return ceph_json("tell", f"osd.{osd}", "dump_scrubs", timeout=TELL_TIMEOUT)
        except SystemExit as e:  # one bad OSD must not cost the whole table
            print(e, file=sys.stderr)
            return None

    osds = list(osds)
    with ThreadPoolExecutor(PARALLEL_TELLS) as pool:
        return dict(zip(map(str, osds), pool.map(query, osds), strict=True))


def scrub_queue(jobs: list[dict]) -> list[str]:
    """Return the IDs of the PGs in an OSD's dump_scrubs, in the order it tries them.

    These include PGs being scrubbed or not due yet.
    """

    def scheduled(job: dict) -> datetime:
        # Ceph 19 and later: sched_time includes delays that do not affect the order.
        when = parse_stamp(job.get("orig_sched_time", job["sched_time"]))
        # Requested scrubs have a time near 0, which Ceph prints as '1.000000'.
        return when or datetime.min.replace(tzinfo=UTC)

    # EC PGs have a shard suffix: 2.3a3s0. Ceph 20 may list a PG twice: the first counts.
    jobs = sorted(jobs, key=scheduled)
    return list(dict.fromkeys(job["pgid"].partition("s")[0] for job in jobs))


def queued_by_primary(pgs: list[dict], now: datetime) -> dict[int, set[str]]:
    """Return the IDs of the PGs whose next scrub is queued, by primary OSD."""
    queued = defaultdict(set)
    for pg in pgs:
        if next_scrub(pg, now) == QUEUED:
            queued[pg["acting_primary"]].add(pg["pgid"])
    return queued


def queue_cells(
    pgs: list[dict],
    now: datetime,
    shown: set[str],
    get_scrubs: Callable[[Iterable[int]], dict[str, list[dict] | None]],
) -> dict[str, list[str]]:
    """Return the QUEUE_HEADER cells of queued PGs, by PG ID.

    get_scrubs is query_scrubs or a substitute. It is asked only for the primaries of
    PGs in shown. PGs that left the queue since pgs was dumped are omitted.
    """
    queued = queued_by_primary(pgs, now)
    primaries = [osd for osd, pgids in queued.items() if pgids & shown]
    scrubs = get_scrubs(primaries)
    cells = {}
    for osd in primaries:
        jobs = scrubs.get(str(osd))
        if jobs is None:
            cells |= {pgid: ["?", "?"] for pgid in queued[osd]}
            continue
        waiting = [pgid for pgid in scrub_queue(jobs) if pgid in queued[osd]]
        for position, pgid in enumerate(waiting, 1):
            cells[pgid] = [str(len(waiting)), str(position)]
    return cells


# Units of fmt_duration (in minutes), fmt_count, fmt_size and percentages
UNITS = {"m": 1, "h": 60, "d": 1440, "k": 1e3, "M": 1e6, "G": 1e9, "%": 1, "": 1}
UNITS |= {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "TiB": 2**40}


def sort_value(column: str, cell: str) -> Any:
    """Return what to sort the cell by. None if it has no value."""
    if cell == "-" or (cell == "?" and column in QUEUE_HEADER):
        return None
    if column == "PGID":
        pool, seed = cell.split(".")
        return int(pool), int(seed, 16)
    if column in {"WARNING", "STATUS"} | DATE_COLUMNS:
        return cell
    if cell == QUEUED:
        return -1
    if cell == "?":  # never scrubbed
        return float("inf")
    # shortcut: PGs whose cells differ only before rounding count as equal, sort by raw
    # values if that matters.
    parts = re.findall(r"([\d.]+(?:e[-+]\d+)?) ?([A-Za-z%]*)", cell)
    return sum(float(number) * UNITS[unit] for number, unit in parts)


def sort_rows(
    header: tuple[str, ...], rows: list[list[str]], column: str, *, reverse: bool
) -> list[list[str]]:
    """Return the rows sorted by a column, those without a value last.

    Rows with equal cells keep their order, also with reverse.
    """
    at = header.index(column)
    values = [(sort_value(column, row[at]), row) for row in rows]
    present = [entry for entry in values if entry[0] is not None]
    present.sort(key=lambda entry: entry[0], reverse=reverse)
    return [row for _, row in present] + [row for value, row in values if value is None]


# Sections of --config: options shown in one row, formatter of their values, meaning.
# Options that the cluster's Ceph version does not have are left out.
CONFIG_SECTIONS = {
    "SCHEDULE": (
        (
            ("osd_scrub_min_interval",),
            fmt_interval,
            "Time from the last scrub of either kind to the next scheduled one",
        ),
        (
            ("osd_scrub_max_interval",),
            fmt_interval,
            "Shallow scrub is due; before Ceph 20, ignores hours, days and load",
        ),
        (
            ("osd_deep_scrub_interval",),
            fmt_interval,
            "Deep scrub is due: the next scrub is a deep one",
        ),
        (
            ("osd_deep_scrub_interval_cv",),
            fmt_percent,
            "Random spread of the deep scrub interval; unused before Ceph 20",
        ),
        (
            ("osd_scrub_interval_randomize_ratio",),
            fmt_percent,
            "Random delay added to osd_scrub_min_interval, up to this share of it",
        ),
        (
            ("osd_deep_scrub_randomize_ratio",),
            fmt_percent,
            "Share of shallow scrubs turned into deep ones; unused in Ceph 20",
        ),
    ),
    "WHEN SCRUBS MAY START": (
        (
            ("osd_max_scrubs",),
            fmt_number,
            "Scrub slots per OSD; a scrub takes one on every OSD of the PG",
        ),
        (
            ("osd_scrub_begin_hour", "osd_scrub_end_hour"),
            fmt_hours,
            "Hours scheduled scrubs may start in, in the OSD's local time",
        ),
        (
            ("osd_scrub_begin_week_day", "osd_scrub_end_week_day"),
            fmt_week_days,
            "Days scheduled scrubs may start on",
        ),
        (
            ("osd_scrub_load_threshold",),
            fmt_number,
            "Maximum load per CPU, unless load is falling and below average",
        ),
        (
            ("osd_scrub_during_recovery",),
            fmt_bool,
            "Scrub on OSDs that are recovering or backfilling PGs",
        ),
        (
            ("osd_scrub_backoff_ratio",),
            fmt_percent,
            "Share of attempts (about one per second) skipped at random",
        ),
    ),
    "SPEED AND CLIENT IMPACT": (
        (
            ("osd_scrub_sleep",),
            fmt_number,
            "Pause between chunks, in seconds; 0 with the mClock scheduler",
        ),
        (
            ("osd_scrub_extended_sleep",),
            fmt_number,
            "Same, outside the allowed hours and days, if longer",
        ),
        (
            ("osd_scrub_chunk_min", "osd_scrub_chunk_max"),
            fmt_range,
            "Objects per chunk; writes to a chunk wait while it is scrubbed",
        ),
        (
            ("osd_shallow_scrub_chunk_min", "osd_shallow_scrub_chunk_max"),
            fmt_range,
            "Same, for shallow scrubs",
        ),
        (
            ("osd_deep_scrub_stride",),
            lambda value: fmt_size(int(value)),
            "Bytes a deep scrub reads at a time",
        ),
        (
            ("osd_scrub_priority",),
            fmt_number,
            "Priority of scheduled scrubs in the OSD's work queue",
        ),
    ),
    "ERRORS FOUND": (
        (
            ("osd_scrub_auto_repair",),
            fmt_bool,
            "Repair errors automatically",
        ),
        (
            ("osd_scrub_auto_repair_num_errors",),
            fmt_number,
            "Do not repair if a scrub finds more errors than this",
        ),
        (
            ("osd_deep_scrub_large_omap_object_key_threshold",),
            lambda value: fmt_count(int(value)),
            "Omap keys of an object that trigger LARGE_OMAP_OBJECTS",
        ),
        (
            ("osd_deep_scrub_large_omap_object_value_sum_threshold",),
            lambda value: fmt_size(int(value)),
            "Omap bytes of an object that trigger LARGE_OMAP_OBJECTS",
        ),
    ),
}


def query_scrub_options() -> dict[str, dict]:
    """Return the "value", "default" and "desc" of scrub options, by option name.

    Covers the options in CONFIG_SECTIONS that this Ceph version has, the other scrub
    options that are set for the OSDs, and the health warning ratios (without "value").
    """
    osd_config = ceph_json("config", "get", "osd")
    known = set(ceph("config", "ls").split())
    names = [
        name
        for section in CONFIG_SECTIONS.values()
        for options, *_ in section
        for name in options
        if name in known
    ]
    names += [name for name in osd_config if re.match("osd_.*scrub", name)]
    names += [ratio_option for *_, ratio_option in WARNING_CHECKS]
    names = list(dict.fromkeys(names))
    with ThreadPoolExecutor(PARALLEL_TELLS) as pool:
        infos = pool.map(lambda name: ceph_json("config", "help", name), names)
        options = {info["name"]: info for info in infos}
    for name, option in options.items():
        if not name.startswith("mon_"):
            option["value"] = osd_config.get(name, {}).get("value", option["default"])
    return options


def config_rows(
    osd_dump: dict,
    options: dict[str, dict],
    config_dump: list[dict],
    mgr_config: dict[str, float],
) -> list[list[str]]:
    """Return the rows of --config, in CONFIG_HEADER order.

    options is as returned by query_scrub_options, config_dump the output of
    'ceph config dump', mgr_config as in pg_warning.
    """
    rows = []

    def add_section(title: str, section_rows: list[list[str]]) -> None:
        if section_rows:
            rows.extend([[""] * 4] * bool(rows) + [[title, "", "", ""], *section_rows])

    def option_row(names: tuple[str, ...], fmt: Callable, meaning: str) -> list[str]:
        value = fmt(*(options[name]["value"] for name in names))
        default = fmt(*(options[name]["default"] for name in names))
        shown_default = default if default != value else ""
        return [" / ".join(names), value, shown_default, meaning]

    formatters = {}
    listed = set()
    for title, section in CONFIG_SECTIONS.items():
        present = [entry for entry in section if options.keys() >= set(entry[0])]
        add_section(title, [option_row(*entry) for entry in present])
        for names, fmt, _ in present:
            listed.update(names)
            if len(names) == 1:
                formatters[names[0]] = fmt

    warnings = []
    for name, _, _, interval_option, ratio_option in WARNING_CHECKS:
        interval, ratio = mgr_config[interval_option], mgr_config[ratio_option]
        value, default = map(fmt_percent, (ratio, options[ratio_option]["default"]))
        kind = "scrub" if name == "scrub" else "deep scrub"
        limit = fmt_interval(interval * (1 + ratio))
        meaning = f"{limit} after the last {kind} ({value} past due)"
        meaning = f"{WARNING_CODES[name]}: {meaning if ratio else 'disabled'}"
        warnings.append(
            [ratio_option, value, default if default != value else "", meaning]
        )
    add_section("HEALTH WARNINGS", warnings)

    others = [
        option_row((name,), lambda value: str(value).lower(), option["desc"])
        for name, option in options.items()
        if name not in listed and "value" in option
    ]
    add_section("OTHER OPTIONS SET", others)

    flags = [
        [flag, "set" if flag in osd_dump["flags_set"] else "not set", "", meaning]
        for flag, meaning in SCRUB_FLAGS.items()
    ]
    add_section("CLUSTER FLAGS", flags)

    pool_rows = []
    for pool in osd_dump["pools"]:
        name = pool["pool_name"]
        pool_flags = pool["flags_names"].split(",")
        for flag, meaning in SCRUB_FLAGS.items():
            if flag in pool_flags:
                pool_rows.append([f"{name}: {flag}", "set", "", meaning])
        # As in Ceph, a pool option of 0 means unset.
        for option, fmt in (
            *((option, fmt_interval) for option in POOL_INTERVALS),
            ("scrub_priority", fmt_number),
        ):
            if value := pool["options"].get(option):
                meaning = f"Overrides osd_{option}"
                pool_rows.append([f"{name}: {option}", fmt(value), "", meaning])
    add_section(
        "POOLS", pool_rows or [["none", "", "", "No pool has its own settings"]]
    )

    # 'ceph config get osd' and 'mgr' leave out what is set for only some daemons.
    partial = []
    for entry in config_dump:
        name, section, mask = entry["name"], entry["section"], entry["mask"]
        if SCRUB_OPTION.match(name) and (mask or "." in section):
            target = f"{section} {mask}".rstrip()
            value = formatters.get(name, str)(entry["value"])
            meaning = "Overrides the value above for these daemons"
            partial.append([f"{target}: {name}", value, "", meaning])
    add_section("SINGLE DAEMONS, HOSTS OR DEVICE CLASSES", partial)
    return rows


def query_config_values() -> dict[str, dict[str, float]]:
    """Return the options in WARNING_CHECKS: the OSDs' intervals, and all of the mgr's."""
    # shortcut: ignores options set for single daemons or in ceph.conf, query the
    # daemons ('ceph config show') if a cluster has those.
    intervals = [interval_option for *_, interval_option, _ in WARNING_CHECKS]
    ratios = [ratio_option for *_, ratio_option in WARNING_CHECKS]
    return {
        who: {option: float(ceph("config", "get", who, option)) for option in options}
        for who, options in (("osd", intervals), ("mgr", intervals + ratios))
    }


# The cluster state: file name in a --save-state capture (without .json), and query. A
# capture also has dump_scrubs: the result of query_scrubs for all primaries of queued PGs.
QUERIES: dict[str, Callable[[], Any]] = {
    "osd_dump": lambda: ceph_json("osd", "dump"),
    "config_values": query_config_values,
    "config_dump": lambda: ceph_json("config", "dump"),
    "scrub_options": query_scrub_options,
    "pg_dump_pgs": lambda: ceph_json("pg", "dump", "pgs")["pg_stats"],
    # After pg_dump_pgs, which it is compared with.
    "captured_at": lambda: datetime.now(UTC).isoformat(),
}


def get_state(key: str, load_dir: Path | None) -> Any:
    """Return an item of the cluster state from a capture, or live if load_dir is None."""
    if load_dir is None:
        return QUERIES[key]()
    path = load_dir / f"{key}.json"
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError) as e:
        sys.exit(f"ERROR: cannot read --load-state capture: {path}: {e}")


def pick(entry: dict, keys: Iterable[str]) -> dict:
    """Return the entry with only these keys, as far as it has them."""
    return {key: entry[key] for key in keys if key in entry}


def anonymize(state: dict[str, Any]) -> dict[str, Any]:
    """Return the state with only the KEPT_* fields, without identifying names.

    The rest must not be saved: 'ceph config dump' contains passwords and keys.
    """

    def fake(name: str) -> str:
        return "anon-" + hashlib.sha256(name.encode()).hexdigest()[:8]

    def fake_section(section: str) -> str:
        """Hash the daemon name in 'mgr.host1', but keep 'osd.5'."""
        kind, dot, name = section.partition(".")
        return section if not dot or name.isdigit() else f"{kind}.{fake(name)}"

    def fake_mask(mask: str) -> str:
        """Hash the CRUSH name in 'host:host1/class:hdd'."""
        return re.sub(
            r"(?<![^/])(?!class:)([^:/]+):([^/]+)",
            lambda match: f"{match[1]}:{fake(match[2])}",
            mask,
        )

    osd_dump = state["osd_dump"]
    return {
        "osd_dump": {
            "flags_set": osd_dump["flags_set"],
            "erasure_code_profiles": {
                name: pick(profile, ["k"])
                for name, profile in osd_dump["erasure_code_profiles"].items()
            },
            "pools": [
                pick(pool, KEPT_POOL_KEYS)
                | {
                    "pool_name": f"pool{pool['pool']}",
                    "options": pick(pool["options"], KEPT_POOL_OPTIONS),
                }
                for pool in osd_dump["pools"]
            ],
        },
        "config_values": state["config_values"],
        "config_dump": [
            pick(entry, KEPT_CONFIG_DUMP_KEYS)
            | {
                "section": fake_section(entry["section"]),
                "mask": fake_mask(entry["mask"]),
            }
            for entry in state["config_dump"]
            if SCRUB_OPTION.match(entry["name"])
        ],
        "scrub_options": {
            name: pick(option, KEPT_OPTION_KEYS)
            for name, option in state["scrub_options"].items()
        },
        "pg_dump_pgs": [
            pick(pg, KEPT_PG_KEYS)
            | {"stat_sum": pick(pg["stat_sum"], KEPT_STAT_SUM_KEYS)}
            for pg in state["pg_dump_pgs"]
        ],
        "captured_at": state["captured_at"],
        "dump_scrubs": {
            osd: jobs and [pick(job, KEPT_SCRUB_JOB_KEYS) for job in jobs]
            for osd, jobs in state["dump_scrubs"].items()
        },
    }


def save_state(save_dir: Path) -> None:
    """Write the live cluster's state, anonymized, to save_dir, for --load-state.

    save_dir is created if missing. Exit if it is not empty or a query fails; nothing is
    written then.
    """
    try:
        save_dir.mkdir(parents=True, exist_ok=True)
        if any(save_dir.iterdir()):
            sys.exit(f"ERROR: directory is not empty: {save_dir}")
    except OSError as e:
        sys.exit(f"ERROR: --save-state directory: {e}")
    state = {key: query() for key, query in QUERIES.items()}
    now = datetime.fromisoformat(state["captured_at"])
    pgs = state["pg_dump_pgs"]
    state["dump_scrubs"] = query_scrubs(queued_by_primary(pgs, now))
    for key, item in anonymize(state).items():
        text = json.dumps(item, separators=(",", ":"))
        (save_dir / f"{key}.json").write_text(text)
    print(
        f"Saved {len(pgs)} PGs and the scrub queues of {len(state['dump_scrubs'])} OSDs "
        f"to {save_dir}.",
        file=sys.stderr,
    )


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
        "--running",
        action="store_true",
        help="show PGs being scrubbed (default without --queued and --clean)",
    )
    parser.add_argument(
        "--queued",
        action="store_true",
        help="show PGs waiting for a scrub, overdue or not; add size of the primary "
        "OSD's scrub queue and position in it (queries the primaries of listed queued "
        "PGs)",
    )
    parser.add_argument("--clean", action="store_true", help="show clean PGs")
    parser.add_argument(
        "--timestamps", action="store_true", help="add date columns, in local time"
    )
    parser.add_argument(
        "--sort",
        choices=(*HEADER, *QUEUE_HEADER),
        metavar="COLUMN",
        help="sort by this column, e.g. DEEP_PAST_DUE, in ascending order (default: PGID)",
    )
    parser.add_argument(
        "--reverse", action="store_true", help="sort in descending order"
    )
    parser.add_argument(
        "--config",
        action="store_true",
        help="print the cluster's scrub configuration instead of the table "
        "(not with the options above)",
    )
    parser.add_argument(
        "--save-state",
        metavar="DIR",
        type=Path,
        help="save the cluster state, anonymized, to DIR (created if missing, must be "
        "empty) for --load-state, and exit (not with other options)",
    )
    parser.add_argument(
        "--load-state",
        metavar="DIR",
        type=Path,
        help="read the cluster state from a --save-state capture instead of the live "
        "cluster; pools are named pool<ID>",
    )
    args = parser.parse_args(argv)
    selected = [name for name in STATUS_GROUPS if getattr(args, name)]
    sorting = args.sort or args.reverse
    table_options = args.pool or selected or args.timestamps or sorting
    if args.save_state and (table_options or args.config or args.load_state):
        parser.error("--save-state cannot be combined with other options")
    if args.config and table_options:
        parser.error("--config cannot be combined with table options")
    if args.sort in QUEUE_HEADER and not args.queued:
        parser.error(f"--sort {args.sort} requires --queued")
    signal.signal(signal.SIGPIPE, signal.SIG_DFL)  # no traceback when piped to head

    if args.save_state:
        save_state(args.save_state)
        return
    load_dir = args.load_state
    osd_dump = get_state("osd_dump", load_dir)
    pool_id = find_pool(osd_dump["pools"], args.pool) if args.pool else None
    config_values = get_state("config_values", load_dir)
    osd_config, mgr_config = config_values["osd"], config_values["mgr"]
    if args.config:
        config_dump = get_state("config_dump", load_dir)
        options = get_state("scrub_options", load_dir)
        rows = config_rows(osd_dump, options, config_dump, mgr_config)
        print(format_table(CONFIG_HEADER, rows, args.timestamps))
        return
    pgs = get_state("pg_dump_pgs", load_dir)
    now = datetime.fromisoformat(get_state("captured_at", load_dir))

    groups = [STATUS_GROUPS[name] for name in selected or ["running"]]
    rows = build_rows(
        pgs,
        osd_dump,
        now,
        osd_config["osd_scrub_max_interval"],
        osd_config["osd_deep_scrub_interval"],
        mgr_config,
        shown=set().union(*groups),
        pool_id=pool_id,
    )
    header = HEADER
    if args.queued:
        get_scrubs = query_scrubs
        if load_dir:
            scrubs = get_state("dump_scrubs", load_dir)
            get_scrubs = lambda _: scrubs
        cells = queue_cells(pgs, now, {row[0] for row in rows}, get_scrubs)
        no_cells = ["-"] * len(QUEUE_HEADER)
        at = HEADER.index("NEXT_SCRUB") + 1
        header = HEADER[:at] + QUEUE_HEADER + HEADER[at:]
        rows = [r[:at] + cells.get(r[0], no_cells) + r[at:] for r in rows]
    rows = sort_rows(header, rows, args.sort or "PGID", reverse=args.reverse)
    print(format_table(header, rows, args.timestamps))


if __name__ == "__main__":
    main()
