"""Unit tests for misc/pg-scrub-info.py."""

import contextlib
import hashlib
import importlib.util
import io
import json
import re
import signal
import subprocess
import tempfile
import threading
import unittest
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[2] / "misc" / "pg-scrub-info.py"
TEST_DATA = Path(__file__).resolve().parent / "test-data"

spec = importlib.util.spec_from_file_location("pg_scrub_info", SCRIPT)
psi = importlib.util.module_from_spec(spec)
spec.loader.exec_module(psi)

NOW = datetime(2026, 12, 29, 12, tzinfo=UTC)
DAY = 86400
SCRUB_INTERVAL, DEEP_INTERVAL = 7 * DAY, 14 * DAY
NEVER = "0.000000"
MGR_CONFIG = {
    "osd_scrub_max_interval": SCRUB_INTERVAL,
    "osd_deep_scrub_interval": DEEP_INTERVAL,
    "mon_warn_pg_not_scrubbed_ratio": 0.5,
    "mon_warn_pg_not_deep_scrubbed_ratio": 0.75,
}


def stamp(days_ago):
    """Format a time relative to NOW as Ceph does."""
    return f"{NOW - timedelta(days=days_ago):%Y-%m-%dT%H:%M:%S.%f%z}"


def make_pg(
    pgid="1.0",
    state="active+clean",
    schedule=None,
    scrub=1,
    deep=1,
    scrubbed=676000,
    primary=0,
):
    """Return a pg_stats entry last scrubbed `scrub` and deep-scrubbed `deep` days ago."""
    return {
        "pgid": pgid,
        "state": state,
        "acting_primary": primary,
        "acting": [primary, 101, 102],
        "last_fresh": stamp(0),
        "last_scrub_stamp": scrub if isinstance(scrub, str) else stamp(scrub),
        "last_deep_scrub_stamp": deep if isinstance(deep, str) else stamp(deep),
        "scrub_schedule": schedule or f"periodic scrub scheduled @ {stamp(-1.5)}",
        "objects_scrubbed": scrubbed,
        "stat_sum": {
            "num_bytes": 80 * 2**30,
            "num_omap_bytes": 0,
            "num_objects": 676000,
        },
    }


OSD_DUMP = {
    "flags_set": [],
    "pools": [
        {"pool": 1, "pool_name": "rep", "type": 1, "size": 3, "options": {}}
        | {"erasure_code_profile": "", "flags_names": ""},
        {"pool": 2, "pool_name": "ec", "type": 3, "size": 10, "options": {}}
        | {"erasure_code_profile": "k8m2", "flags_names": ""},
        # Named like another pool's ID.
        {"pool": 10, "pool_name": "2", "type": 1, "size": 2, "options": {}}
        | {"erasure_code_profile": "", "flags_names": ""},
    ],
    "erasure_code_profiles": {"k8m2": {"k": "8", "m": "2"}},
}


def rows(pgs, shown=None, osd_dump=OSD_DUMP, mgr_config=MGR_CONFIG, **kw):
    """Return build_rows' rows as {column: cell} dicts; shown=None: any status."""
    built = psi.build_rows(
        pgs,
        osd_dump,
        NOW,
        SCRUB_INTERVAL,
        DEEP_INTERVAL,
        mgr_config,
        shown=set().union(*psi.STATUS_GROUPS.values()) if shown is None else shown,
        **kw,
    )
    return [dict(zip(psi.HEADER, row, strict=True)) for row in built]


def parse_table(lines):
    """Return the rows of a printed table as {PGID: {column: cell}}."""
    # Cells may contain single spaces.
    header, *body = [re.split("  +", line) for line in lines]
    return {row[0]: dict(zip(header, row, strict=True)) for row in body}


class StatusTest(unittest.TestCase):
    def check(self, expected, **kw):
        status = psi.pg_status(
            make_pg(**kw),
            NOW,
            timedelta(seconds=SCRUB_INTERVAL),
            timedelta(seconds=DEEP_INTERVAL),
        )
        self.assertEqual(status, expected)

    def test_clean(self):
        self.check("clean")
        self.check("clean", schedule="no scrub is scheduled")
        self.check("clean", schedule="--")

    def test_on_schedule(self):
        self.check("on-schedule", schedule="queued for scrub")
        self.check("on-schedule", schedule="queued for deep scrub")  # user-requested

    def test_on_schedule_if_scheduled_time_passed(self):
        self.check("on-schedule", schedule=f"periodic scrub scheduled @ {stamp(0.01)}")

    def test_due_on_the_due_date(self):
        self.check("clean", scrub=6.99, deep=13.99)
        self.check("overdue-shallow", scrub=7, deep=13.99)
        self.check("overdue-deep", scrub=1, deep=14)
        self.check("overdue-deep", scrub=6.99, deep=14)
        self.check("overdue-both", scrub=7, deep=14)

    def test_overdue_takes_precedence_over_on_schedule(self):
        self.check("overdue-shallow", scrub=8, deep=8, schedule="queued for scrub")
        self.check("overdue-deep", scrub=1, deep=20, schedule="queued for deep scrub")
        self.check("overdue-both", scrub=20, deep=20, schedule="queued for deep scrub")

    def test_never_scrubbed_is_due(self):
        self.check("overdue-both", scrub=NEVER, deep=NEVER)
        self.check("overdue-deep", deep=NEVER)
        self.check("overdue-shallow", scrub=NEVER)

    def test_shallow(self):
        state = "active+clean+scrubbing"
        day_long = f"scrubbing for {DAY}s"
        self.check("shallow", state=state, schedule=day_long, scrub=7.99, deep=9)
        self.check("shallow-late", state=state, schedule=day_long, scrub=8, deep=9)
        # An overdue deep scrub does not make a shallow one late.
        self.check("shallow", state=state, schedule=day_long, scrub=2, deep=30)

    def test_deep(self):
        state = "active+clean+scrubbing+deep"
        day_long = f"deep scrubbing for {DAY}s"
        self.check("deep-early", state=state, schedule=day_long, scrub=9, deep=14.99)
        self.check("deep", state=state, schedule=day_long, scrub=1, deep=15)
        self.check("deep", state=state, schedule=day_long, deep=NEVER)

    def test_blocked(self):
        blocked = "Blocked! locked objects (for 60s)"
        for state in ("active+scrubbing", "active+scrubbing+deep"):
            self.check("blocked", state=state, schedule=blocked, scrub=20, deep=20)

    def test_starting_scrub_whose_schedule_still_says_queued(self):
        state = "active+clean+scrubbing+deep"
        queued = "queued for deep scrub"
        self.check("deep-early", state=state, schedule=queued, deep=13.99)
        self.check("deep", state=state, schedule=queued, deep=14)


class RowsTest(unittest.TestCase):
    def test_osds_and_shard_size(self):
        rep, ec = rows([make_pg("1.0"), make_pg("2.0")])
        self.assertEqual((rep["OSDS"], rep["SIZE"]), ("3", "80.0 GiB"))
        self.assertEqual((ec["OSDS"], ec["SIZE"]), ("10", "10.0 GiB"))
        self.assertEqual(ec["OBJECTS"], "676k")

    def test_size_includes_omap_of_replicated_pools(self):
        pg = make_pg(
            state="active+scrubbing+deep",
            schedule="deep scrubbing for 1024s",
            scrubbed=338000,
        )
        pg["stat_sum"] |= {"num_bytes": 0, "num_omap_bytes": 2 * 2**30}
        [row] = rows([pg])
        self.assertEqual((row["SIZE"], row["AVG_MiB/s"]), ("2.0 GiB", "1.0"))

    def test_ages(self):
        [row] = rows([make_pg(scrub=0.5, deep=2.25)])
        self.assertEqual(row["SCRUB_AGE"], "12h0m")
        self.assertEqual(row["DEEP_AGE"], "2d6h")
        [row] = rows([make_pg(scrub=NEVER, deep=NEVER)])
        self.assertEqual((row["SCRUB_AGE"], row["LAST_SCRUB"]), ("-", "-"))

    def test_past_due(self):
        def past_due(**kw):
            [row] = rows([make_pg(**kw)])
            return row["SCRUB_PAST_DUE"], row["DEEP_PAST_DUE"]

        self.assertEqual(past_due(scrub=6.99, deep=13.99), ("-", "-"))
        self.assertEqual(past_due(scrub=7, deep=14), ("0m", "0m"))
        self.assertEqual(past_due(scrub=8.5, deep=16), ("1d12h", "2d0h"))
        self.assertEqual(past_due(scrub=NEVER, deep=NEVER), ("?", "?"))
        # An overdue scrub stays overdue until it completes.
        running = {"state": "active+scrubbing+deep", "deep": 16}
        self.assertEqual(past_due(**running), ("-", "2d0h"))

    def test_past_due_uses_pool_options(self):
        pool = OSD_DUMP["pools"][0] | {"options": {"deep_scrub_interval": 15 * DAY}}
        [row] = rows([make_pg(deep=16)], osd_dump=OSD_DUMP | {"pools": [pool]})
        self.assertEqual(row["DEEP_PAST_DUE"], "1d0h")

    def progress(self, pgid="2.0", **kw):
        """Return the progress cells of a PG."""
        [row] = rows([make_pg(pgid, **kw)])
        columns = ("PROGRESS", "ELAPSED", "ETA", "AVG_MiB/s", "AVG_OBJ/s")
        return [row[c] for c in columns]

    def test_progress_of_deep_scrub(self):
        kw = {"state": "active+scrubbing+deep", "schedule": "deep scrubbing for 1000s"}
        quarter = 676000 // 4
        # A quarter of a 10 GiB shard in 1000 s, or of an 80 GiB replica.
        self.assertEqual(
            self.progress(scrubbed=quarter, **kw), ["25%", "16m", "50m", "2.6", "169"]
        )
        # The object rate does not depend on the shard size.
        self.assertEqual(
            self.progress("1.0", scrubbed=quarter, **kw)[3:], ["20.5", "169"]
        )

    def test_progress_of_shallow_scrub_has_no_read_rate(self):
        kw = {"state": "active+scrubbing", "schedule": "scrubbing for 60s"}
        cells = self.progress(scrubbed=676000 // 2, **kw)
        self.assertEqual(cells, ["50%", "1m", "1m", "-", "5.63k"])

    def test_progress_at_the_extremes(self):
        kw = {"state": "active+scrubbing+deep"}
        self.assertEqual(
            self.progress(scrubbed=0, schedule="deep scrubbing for 0s", **kw),
            ["0%", "0m", "-", "-", "-"],
        )
        # Objects deleted during the scrub.
        over = self.progress(scrubbed=700_000, schedule="deep scrubbing for 60s", **kw)
        self.assertEqual(over[:3], ["100%", "1m", "0m"])
        self.assertEqual(over[4], "11.7k")  # they were scrubbed, so they count
        # 99.9% is not done yet.
        almost = self.progress(
            scrubbed=675_900, schedule="deep scrubbing for 60s", **kw
        )
        self.assertEqual(almost[0], "99%")

    def test_progress_of_empty_pg(self):
        pg = make_pg(state="active+scrubbing", schedule="scrubbing for 1s", scrubbed=0)
        pg["stat_sum"] = {"num_bytes": 0, "num_omap_bytes": 0, "num_objects": 0}
        [row] = rows([pg])
        self.assertEqual((row["PROGRESS"], row["AVG_OBJ/s"]), ("-", "-"))

    def test_progress_of_single_replica_pg(self):
        """Ceph 17 leaves objects_scrubbed at 0 for these, later releases count."""
        pool = OSD_DUMP["pools"][0] | {"size": 1}
        kw = {"state": "active+scrubbing+deep", "schedule": "deep scrubbing for 60s"}

        def progress(scrubbed):
            pg = make_pg(scrubbed=scrubbed, **kw)
            [row] = rows([pg], osd_dump=OSD_DUMP | {"pools": [pool]})
            return row["PROGRESS"], row["ELAPSED"], row["ETA"]

        self.assertEqual(progress(0), ("-", "1m", "-"))
        self.assertEqual(progress(338000), ("50%", "1m", "1m"))

    def test_no_progress_of_blocked_scrub(self):
        blocked = {
            "state": "active+scrubbing+deep",
            "schedule": "Blocked! locked objects (for 60s)",
        }
        self.assertEqual(self.progress(**blocked), ["-"] * 5)

    def test_no_progress_unless_scrubbing(self):
        self.assertEqual(self.progress(), ["-"] * 5)
        # Still reserving OSDs: objects_scrubbed is left over from the last scrub.
        reserving = {"state": "active+scrubbing+deep", "schedule": "queued for scrub"}
        self.assertEqual(self.progress(**reserving), ["-"] * 5)

    def test_next_scrub(self):
        def upcoming(**kw):
            [row] = rows([make_pg(**kw)])
            return row["NEXT_SCRUB"], row["NEXT_SCRUB_DATE"] != "-"

        self.assertEqual(upcoming(), ("1d12h", True))
        self.assertEqual(upcoming(schedule="queued for scrub"), ("queued", False))
        self.assertEqual(upcoming(schedule="no scrub is scheduled"), ("-", False))
        running = {"state": "active+scrubbing", "schedule": "queued for scrub"}
        self.assertEqual(upcoming(**running), ("-", False))

    def test_pool_options_override_intervals(self):
        pool = OSD_DUMP["pools"][0]

        def status(options, **kw):
            dump = OSD_DUMP | {"pools": [pool | {"options": options}]}
            [row] = rows([make_pg(**kw)], osd_dump=dump)
            return row["STATUS"]

        self.assertEqual(status({"deep_scrub_interval": 30 * DAY}, deep=20), "clean")
        self.assertEqual(
            status({"scrub_max_interval": 2 * DAY}, scrub=3), "overdue-shallow"
        )
        self.assertEqual(status({"deep_scrub_interval": 0}, deep=20), "overdue-deep")

    def test_shown_statuses_and_pool(self):
        pgs = [
            make_pg("1.0"),
            make_pg("1.1", schedule="queued for scrub"),
            make_pg("1.2", deep=20),
            make_pg("2.0", deep=20),
        ]

        def pgids(**kw):
            return [r["PGID"] for r in rows(pgs, **kw)]

        self.assertEqual(pgids(shown={"overdue-deep"}), ["1.2", "2.0"])
        self.assertEqual(
            pgids(shown={"on-schedule", "overdue-deep"}), ["1.1", "1.2", "2.0"]
        )
        self.assertEqual(pgids(shown={"clean"}), ["1.0"])
        self.assertEqual(pgids(pool_id=1), ["1.0", "1.1", "1.2"])

    def test_sorted_numerically_and_deleted_pool_skipped(self):
        pgs = [make_pg(p) for p in ("10.0", "2.10", "2.f", "2.2", "99.0")]
        self.assertEqual([r["PGID"] for r in rows(pgs)], ["2.2", "2.f", "2.10", "10.0"])


class WarningTest(unittest.TestCase):
    """The scrub warning appears after 10.5 days, the deep scrub one after 24.5."""

    def check(self, expected, options=None, mgr_config=None, **kw):
        pool = OSD_DUMP["pools"][0] | {"options": options or {}}
        [row] = rows(
            [make_pg(**kw)],
            osd_dump=OSD_DUMP | {"pools": [pool]},
            mgr_config=MGR_CONFIG | (mgr_config or {}),
        )
        self.assertEqual(row["WARNING"], expected)

    def test_thresholds(self):
        self.check("-", scrub=10.49, deep=24.49)
        self.check("scrub", scrub=10.51, deep=24.49)
        self.check("deep", scrub=10.49, deep=24.51)
        self.check("scrub,deep", scrub=10.51, deep=24.51)

    def test_never_scrubbed(self):
        self.check("scrub,deep", scrub=NEVER, deep=NEVER)

    def test_warning_persists_while_scrubbing(self):
        running = {
            "state": "active+scrubbing+deep",
            "schedule": "deep scrubbing for 9s",
        }
        self.check("deep", deep=25, **running)

    def test_ratio_of_0_disables_the_warning(self):
        kw = {"scrub": 100, "deep": NEVER}
        self.check("deep", mgr_config={"mon_warn_pg_not_scrubbed_ratio": 0}, **kw)
        self.check("scrub", mgr_config={"mon_warn_pg_not_deep_scrubbed_ratio": 0}, **kw)

    def test_pool_options_override_intervals(self):
        self.check("scrub", options={"scrub_max_interval": 2 * DAY}, scrub=3.01)
        self.check("-", options={"deep_scrub_interval": 30 * DAY}, deep=52)
        self.check("deep", options={"deep_scrub_interval": 0}, deep=25)

    def test_uses_intervals_of_the_mgr_not_of_the_osds(self):
        self.check("deep", mgr_config={"osd_deep_scrub_interval": 2 * DAY}, deep=4)
        self.check("-", mgr_config={"osd_deep_scrub_interval": 90 * DAY}, deep=25)

    def test_warning_does_not_affect_which_pgs_are_shown(self):
        mgr_config = MGR_CONFIG | {"osd_deep_scrub_interval": 2 * DAY}
        pgs = [make_pg(deep=4)]
        self.assertEqual(rows(pgs, shown={"on-schedule"}, mgr_config=mgr_config), [])
        [row] = rows(pgs, shown={"clean"}, mgr_config=mgr_config)
        self.assertEqual(row["WARNING"], "deep")


def make_job(pgid, days_ago):
    """Return a dump_scrubs entry scheduled `days_ago`, or at a literal timestamp."""
    when = days_ago if isinstance(days_ago, str) else stamp(days_ago)
    return {"pgid": pgid, "sched_time": when, "deadline": stamp(-9), "forced": False}


class ScrubQueueTest(unittest.TestCase):
    def queue(self, *jobs):
        """Return scrub_queue's result for an OSD with these dump_scrubs entries."""
        return psi.scrub_queue(list(jobs))

    def test_oldest_first(self):
        jobs = [make_job("1.a", 1), make_job("1.b", 3), make_job("1.c", 2)]
        self.assertEqual(self.queue(*jobs), ["1.b", "1.c", "1.a"])

    def test_requested_scrubs_come_first(self):
        jobs = [make_job("1.a", 30), make_job("1.b", "1.000000")]
        self.assertEqual(self.queue(*jobs), ["1.b", "1.a"])

    def test_shard_is_stripped(self):
        self.assertEqual(self.queue(make_job("2.3a3s0", 1)), ["2.3a3"])

    def test_times_with_different_utc_offsets(self):
        jobs = [
            make_job("1.a", "2026-12-29T01:00:00.000000+0000"),
            make_job("1.b", "2026-12-28T20:00:00.000000-0600"),  # 02:00 UTC
        ]
        self.assertEqual(self.queue(*jobs), ["1.a", "1.b"])

    def test_original_time_takes_precedence(self):
        """Ceph 19 and later delay sched_time after a failure, but do not sort by it."""
        delayed = make_job("1.a", 1) | {"orig_sched_time": stamp(9)}
        other = make_job("1.b", 2) | {"orig_sched_time": stamp(2)}
        self.assertEqual(self.queue(other, delayed), ["1.a", "1.b"])

    def test_pg_listed_twice(self):
        """Ceph 20 has separate entries for the shallow and the deep scrub."""
        jobs = [make_job("1.a", 1), make_job("1.b", 2), make_job("1.a", 3)]
        self.assertEqual(self.queue(*jobs), ["1.a", "1.b"])


class QueueCellsTest(unittest.TestCase):
    def cells(self, pgs, queues, shown=None):
        """Return (queue_cells' result, IDs of the OSDs asked).

        queues maps OSD IDs to the PG IDs in their queues, in order, or to None if the
        OSD does not answer; shown defaults to all PGs.
        """
        asked = []

        def get_scrubs(osds):
            asked.extend(osds)
            return {
                str(osd): queues[osd]
                and [make_job(pgid, -i) for i, pgid in enumerate(queues[osd])]
                for osd in osds
            }

        shown = shown or {pg["pgid"] for pg in pgs}
        return psi.queue_cells(pgs, NOW, shown, get_scrubs), sorted(asked)

    def queued(self, pgid, primary, **kw):
        return make_pg(pgid, schedule="queued for scrub", primary=primary, **kw)

    def test_position_and_size(self):
        pgs = [self.queued("1.0", 5), self.queued("1.1", 5), self.queued("1.2", 6)]
        cells, asked = self.cells(pgs, {5: ["1.1", "1.0"], 6: ["1.2"]})
        self.assertEqual(
            cells,
            {"1.0": ["2", "2"], "1.1": ["2", "1"], "1.2": ["1", "1"]},
        )
        self.assertEqual(asked, [5, 6])

    def test_overdue_pg_is_queued_only_if_its_time_passed(self):
        pgs = [self.queued("1.0", 5, deep=20), make_pg("1.1", deep=20, primary=5)]
        cells, _ = self.cells(pgs, {5: ["1.0", "1.1"]})
        self.assertEqual(cells, {"1.0": ["1", "1"]})

    def test_scrubbing_pgs_do_not_count(self):
        """dump_scrubs lists running and future scrubs too."""
        pgs = [
            make_pg("1.0", state="active+scrubbing", primary=5),
            make_pg("1.1", primary=5),
            self.queued("1.2", 5),
        ]
        cells, _ = self.cells(pgs, {5: ["1.0", "1.2", "1.1"]})
        self.assertEqual(cells, {"1.2": ["1", "1"]})

    def test_hidden_pgs_count_but_their_primaries_are_not_asked(self):
        pgs = [self.queued("1.0", 5), self.queued("2.0", 5), self.queued("1.1", 6)]
        cells, asked = self.cells(pgs, {5: ["1.0", "2.0"]}, shown={"2.0"})
        self.assertEqual(cells["2.0"], ["2", "2"])
        self.assertEqual(asked, [5])

    def test_no_queued_pgs(self):
        self.assertEqual(self.cells([make_pg()], {}), ({}, []))

    def test_pg_that_left_the_queue_after_pg_dump(self):
        pgs = [self.queued("1.0", 5), self.queued("1.1", 5)]
        cells, _ = self.cells(pgs, {5: ["1.1"]})
        self.assertEqual(cells, {"1.1": ["1", "1"]})

    def test_osd_without_answer(self):
        pgs = [self.queued("1.0", 5), self.queued("1.1", 6)]
        cells, _ = self.cells(pgs, {5: None, 6: ["1.1"]})
        self.assertEqual(cells, {"1.0": ["?", "?"], "1.1": ["1", "1"]})


class SortTest(unittest.TestCase):
    def check(self, column, *expected, last=()):
        """Check that cells sort in this order, and `last` at the end even if reversed."""
        for reverse in (False, True):
            ordered = [*(expected[::-1] if reverse else expected), *last]
            shuffled = [[cell] for cell in sorted(ordered)]
            with self.subTest(column, reverse=reverse):
                result = psi.sort_rows((column,), shuffled, column, reverse=reverse)
                self.assertEqual([cell for [cell] in result], ordered)

    def test_pg_ids(self):
        self.check("PGID", "2.9", "2.a", "2.10", "10.0")

    def test_durations(self):
        self.check("ETA", "0m", "59m", "1h0m", "9h59m", "2d3h", "19d2h", last=["-"])
        self.check("ETA", "00h59m", "01h00m", "2d03h", "19d02h", last=["-"])

    def test_queued_comes_before_future_scrubs(self):
        self.check("NEXT_SCRUB", "queued", "0m", "1d2h", last=["-"])

    def test_never_scrubbed_is_most_past_due(self):
        self.check("DEEP_PAST_DUE", "0m", "100d0h", "?", last=["-"])

    def test_numbers(self):
        self.check(
            "SIZE", "0 B", "1023 B", "1.0 KiB", "900.0 MiB", "1.5 GiB", "1.0 TiB"
        )
        self.check("OBJECTS", "0", "999", "1k", "677k", "3.12M", "1G")
        self.check("PROGRESS", "0%", "9%", "42%", "100%", last=["-"])
        self.check("AVG_OBJ/s", "1e-05", "0.5", "21.6", "1.2k", last=["-"])

    def test_queue_position_of_silent_osd_is_unknown(self):
        self.check("Q_POS", "1", "2", "10", last=["-"])
        self.check("Q_POS", "1", "2", "10", last=["?"])

    def test_text_and_dates(self):
        self.check("WARNING", "deep", "scrub", "scrub,deep", last=["-"])
        self.check("LAST_DEEP", "2026-09-30 10:00", "2026-12-01 09:00", last=["-"])

    def test_ties_keep_their_order(self):
        rows = [["1.0", "5"], ["1.1", "-"], ["1.2", "7"], ["1.3", "5"], ["1.4", "-"]]
        for reverse, expected in (
            (False, ["1.0", "1.3", "1.2", "1.1", "1.4"]),
            (True, ["1.2", "1.0", "1.3", "1.1", "1.4"]),
        ):
            result = psi.sort_rows(("PGID", "OSDS"), rows, "OSDS", reverse=reverse)
            self.assertEqual([pgid for pgid, _ in result], expected)


class QueryScrubsTest(unittest.TestCase):
    def test_no_osds(self):
        self.assertEqual(psi.query_scrubs([]), {})

    def test_16_osds_are_asked_at_a_time(self):
        barrier = threading.Barrier(16)
        lock = threading.Lock()
        active = peak = 0

        def fake_ceph(*args, **_):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            barrier.wait(timeout=10)  # broken unless 16 calls run at once
            with lock:
                active -= 1
            return json.dumps(args)

        with mock.patch.object(psi, "ceph", fake_ceph):
            scrubs = psi.query_scrubs(range(32))
        self.assertEqual((len(scrubs), peak), (32, 16))
        self.assertEqual(scrubs["7"], ["tell", "osd.7", "dump_scrubs", "-f", "json"])

    def test_unresponsive_osd_is_reported_but_not_fatal(self):
        hung = subprocess.TimeoutExpired("ceph", 30)
        down = subprocess.CalledProcessError(6, "ceph", stderr="ENXIO\n")
        for error, message in ((hung, "timed out"), (down, "ENXIO")):
            err = io.StringIO()
            with (
                self.subTest(message),
                mock.patch.object(psi.subprocess, "run", side_effect=error),
                contextlib.redirect_stderr(err),
            ):
                self.assertEqual(psi.query_scrubs([5]), {"5": None})
                self.assertIn(message, err.getvalue())
                self.assertIn("osd.5", err.getvalue())


class FindPoolTest(unittest.TestCase):
    def test_name_before_id(self):
        pools = OSD_DUMP["pools"]
        self.assertEqual(psi.find_pool(pools, "ec"), 2)
        self.assertEqual(psi.find_pool(pools, "1"), 1)
        self.assertEqual(psi.find_pool(pools, "2"), 10)

    def test_unknown(self):
        with self.assertRaisesRegex(SystemExit, "nope"):
            psi.find_pool(OSD_DUMP["pools"], "nope")


class FormatTest(unittest.TestCase):
    def test_duration(self):
        for seconds, text in ((59, "0m"), (3599, "59m"), (3600, "1h0m")):
            self.assertEqual(psi.fmt_duration(timedelta(seconds=seconds)), text)
        self.assertEqual(psi.fmt_duration(timedelta(days=1, seconds=-1)), "23h59m")
        self.assertEqual(psi.fmt_duration(timedelta(days=30, hours=15)), "30d15h")
        self.assertEqual(psi.fmt_duration(timedelta(seconds=-5)), "0m")

    def test_size(self):
        self.assertEqual(psi.fmt_size(0), "0 B")
        self.assertEqual(psi.fmt_size(1023), "1023 B")
        self.assertEqual(psi.fmt_size(1024), "1.0 KiB")
        self.assertEqual(psi.fmt_size(3 * 2**40), "3.0 TiB")
        self.assertEqual(psi.fmt_size(2**50), "1024.0 TiB")

    def test_count(self):
        for num, text in (
            (0, "0"),
            (999, "999"),
            (6841, "6.84k"),
            (999_499, "999k"),
            (999_500, "1M"),
            (3_118_914, "3.12M"),
            (2_000_000_000, "2G"),
        ):
            self.assertEqual(psi.fmt_count(num), text)


def make_options(**values):
    """Return query_scrub_options' result for a Ceph with the given OSD options.

    Each value is the option's value, or a tuple of its value and default.
    """
    options = {
        "mon_warn_pg_not_scrubbed_ratio": {"default": 0.5, "desc": ""},
        "mon_warn_pg_not_deep_scrubbed_ratio": {"default": 0.75, "desc": ""},
    }
    for name, value in values.items():
        value, default = value if isinstance(value, tuple) else (value, value)
        options[name] = {"value": value, "default": default, "desc": f"{name}?"}
    return options


class ConfigTest(unittest.TestCase):
    def config(
        self, options=None, pools=(), flags=(), config_dump=(), mgr_config=MGR_CONFIG
    ):
        """Return config_rows' rows as {option: [value, default, meaning]}."""
        osd_dump = {
            "flags_set": flags,
            "pools": [{"flags_names": "", "options": {}} | pool for pool in pools],
        }
        built = psi.config_rows(
            osd_dump, options or make_options(), config_dump, mgr_config
        )
        return {option: cells for option, *cells in built}

    def test_value_and_default(self):
        rows = self.config(
            make_options(
                osd_scrub_min_interval=("259200.000000", 86400),
                osd_scrub_max_interval=("604800.000000", 604800),
                osd_scrub_auto_repair=("true", False),
                osd_scrub_during_recovery=("false", False),
            )
        )
        self.assertEqual(rows["osd_scrub_min_interval"][:2], ["3d0h", "1d0h"])
        self.assertEqual(rows["osd_scrub_max_interval"][:2], ["7d0h", ""])
        self.assertEqual(rows["osd_scrub_auto_repair"][:2], ["yes", "no"])
        self.assertEqual(rows["osd_scrub_during_recovery"][:2], ["no", ""])

    def test_options_unknown_to_this_ceph_are_left_out(self):
        rows = self.config(make_options(osd_scrub_sleep="0"))
        options = [option for option in rows if option.startswith("osd_")]
        self.assertEqual(options, ["osd_scrub_sleep"])
        self.assertNotIn("SCHEDULE", rows)  # no empty sections

    def test_hours(self):
        self.assertEqual(psi.fmt_hours("0", "0"), "any")
        self.assertEqual(psi.fmt_hours("22", "6"), "22:00-06:00")

    def test_week_days_end_is_exclusive(self):
        self.assertEqual(psi.fmt_week_days("0", "0"), "any")
        self.assertEqual(psi.fmt_week_days("1", "6"), "Mon-Fri")
        self.assertEqual(psi.fmt_week_days("6", "1"), "Sat-Sun")
        self.assertEqual(psi.fmt_week_days("6", "0"), "Sat")

    def test_health_warnings(self):
        mgr_config = MGR_CONFIG | {"mon_warn_pg_not_deep_scrubbed_ratio": 0.0}
        rows = self.config(mgr_config=mgr_config)
        value, default, meaning = rows["mon_warn_pg_not_scrubbed_ratio"]
        self.assertEqual([value, default], ["50%", ""])
        self.assertIn("PG_NOT_SCRUBBED: 10d12h after", meaning)
        self.assertEqual(
            rows["mon_warn_pg_not_deep_scrubbed_ratio"],
            ["0%", "75%", "PG_NOT_DEEP_SCRUBBED: disabled"],
        )

    def test_other_options_use_the_description_of_ceph(self):
        rows = self.config(make_options(osd_scrub_cost=("10", "52428800")))
        self.assertEqual(rows["osd_scrub_cost"], ["10", "52428800", "osd_scrub_cost?"])

    def test_flags(self):
        rows = self.config(flags=["noscrub", "sortbitwise"])
        self.assertEqual(rows["noscrub"][0], "set")
        self.assertEqual(rows["nodeep-scrub"][0], "not set")

    def test_pools(self):
        options = {"deep_scrub_interval": 1209600.0, "scrub_max_interval": 0}
        rows = self.config(
            pools=[
                {"pool_name": "a", "options": options | {"pg_num_min": 1}},
                {"pool_name": "b", "flags_names": "hashpspool,nodeep-scrub"},
            ]
        )
        self.assertEqual(rows["a: deep_scrub_interval"][0], "14d0h")
        self.assertEqual(rows["b: nodeep-scrub"][0], "set")
        self.assertEqual(sum(": " in option for option in rows), 2)
        self.assertNotIn("none", rows)
        self.assertIn("none", self.config(pools=[{"pool_name": "a"}]))

    def test_partial_overrides(self):
        entries = [
            ("osd", "", "osd_scrub_min_interval", "1.000000"),
            ("osd.5", "", "osd_deep_scrub_interval", "86400.000000"),
            ("osd", "class:hdd", "osd_scrub_begin_hour", "3"),
            ("osd.5", "", "osd_memory_target", "1"),
        ]
        rows = self.config(
            make_options(osd_deep_scrub_interval="604800.000000"),
            config_dump=[
                dict(zip(("section", "mask", "name", "value"), entry, strict=True))
                for entry in entries
            ],
        )
        self.assertEqual(rows["osd.5: osd_deep_scrub_interval"][0], "1d0h")
        self.assertEqual(rows["osd class:hdd: osd_scrub_begin_hour"][0], "3")
        self.assertEqual(sum(": " in option for option in rows), 2)


class FixedDatetime(datetime):
    """datetime whose now() is NOW."""

    @classmethod
    def now(cls, tz=None):
        return NOW


class MainTest(unittest.TestCase):
    def run_main(self, *argv):
        """Run main() on canned ceph output; return the printed lines."""
        pgs = [
            make_pg("1.0"),
            make_pg("1.1", deep=20, schedule="queued for deep scrub", primary=5),
            make_pg("2.0", deep=20),
            make_pg(
                "2.1", state="active+clean+scrubbing", schedule="scrubbing for 60s"
            ),
        ]
        outputs = {
            ("osd", "dump", "-f", "json"): json.dumps(OSD_DUMP),
            ("pg", "dump", "pgs", "-f", "json"): json.dumps({"pg_stats": pgs}),
            ("config", "get", "osd", "osd_scrub_max_interval"): f"{SCRUB_INTERVAL}.0\n",
            ("config", "get", "osd", "osd_deep_scrub_interval"): f"{DEEP_INTERVAL}.0\n",
        }
        for option, value in MGR_CONFIG.items():
            # The mgr's deep scrub interval is shorter: 1.75 * 11 days < 20 days.
            if option == "osd_deep_scrub_interval":
                value = 11 * DAY
            outputs["config", "get", "mgr", option] = f"{value:.6f}\n"
        if "--queued" in argv:  # otherwise, asking an OSD is a KeyError
            tell = ("tell", "osd.5", "dump_scrubs", "-f", "json")
            outputs[tell] = json.dumps([make_job("1.1", 3)])
        self.addCleanup(signal.signal, signal.SIGPIPE, signal.getsignal(signal.SIGPIPE))
        out = io.StringIO()
        with (
            mock.patch.object(psi, "ceph", lambda *args, **_: outputs[args]),
            mock.patch.object(psi, "datetime", FixedDatetime),
            contextlib.redirect_stdout(out),
        ):
            psi.main(argv)
        return out.getvalue().splitlines()

    def test_default(self):
        lines = self.run_main()
        self.assertEqual([line.split()[0] for line in lines], ["PGID", "2.1"])
        self.assertNotIn("LAST_SCRUB", lines[0])
        self.assertNotIn("NEXT_SCRUB_DATE", lines[0])

    def test_status_options_select_pgs(self):
        for argv, expected in (
            (["--running"], ["2.1"]),
            (["--queued"], ["1.1", "2.0"]),
            (["--clean"], ["1.0"]),
            (["--running", "--queued"], ["1.1", "2.0", "2.1"]),
            (["--running", "--clean"], ["1.0", "2.1"]),
            (["--queued", "--clean"], ["1.0", "1.1", "2.0"]),
            (["--running", "--queued", "--clean"], ["1.0", "1.1", "2.0", "2.1"]),
        ):
            with self.subTest(argv):
                _, *lines = self.run_main(*argv)
                self.assertEqual([line.split()[0] for line in lines], expected)

    def test_warnings_use_the_config_of_the_mgr(self):
        table = parse_table(self.run_main("--queued", "--clean"))
        self.assertEqual(
            [row["WARNING"] for row in table.values()], ["-", "deep", "deep"]
        )

    def test_options(self):
        lines = self.run_main("--pool", "rep", "--queued", "--clean", "--timestamps")
        self.assertEqual(len(lines), 3)
        for column in psi.HEADER:
            self.assertIn(column, lines[0])

    def test_queued_adds_queue_columns(self):
        lines = self.run_main("--queued")
        self.assertIn(
            "WARNING  STATUS        NEXT_SCRUB  Q_SIZE  Q_POS  PROGRESS",
            lines[0],
        )
        table = parse_table(lines)
        for pgid, expected in (("1.1", ("1", "1")), ("2.0", ("-", "-"))):
            row = table[pgid]
            self.assertEqual((row["Q_SIZE"], row["Q_POS"]), expected)

    def test_no_queue_columns_by_default(self):
        self.assertNotIn("Q_", self.run_main()[0])

    def test_no_matching_pgs_prints_header(self):
        self.assertEqual(len(self.run_main("--pool", "10")), 1)

    def test_config(self):
        osd_config = {
            "osd_max_scrubs": {"value": "3"},
            "osd_scrub_cost": {"value": "10"},
            "osd_memory_target": {"value": "1"},
        }
        outputs = {
            ("osd", "dump", "-f", "json"): json.dumps(OSD_DUMP),
            ("config", "ls"): "osd_max_scrubs\nosd_scrub_sleep\nosd_scrub_cost\n",
            ("config", "get", "osd", "-f", "json"): json.dumps(osd_config),
            ("config", "dump", "-f", "json"): "[]",
        }

        def fake_ceph(*args, **_):
            if args[:2] == ("config", "help"):
                return json.dumps({"name": args[2], "default": 1, "desc": "?"})
            if args[:2] == ("config", "get") and len(args) == 4 and "-f" not in args:
                return "1.0\n"
            return outputs[args]  # KeyError if the PGs are dumped

        self.addCleanup(signal.signal, signal.SIGPIPE, signal.getsignal(signal.SIGPIPE))
        out = io.StringIO()
        with (
            mock.patch.object(psi, "ceph", fake_ceph),
            contextlib.redirect_stdout(out),
        ):
            psi.main(["--config"])
        options = [line.split()[:2] for line in out.getvalue().splitlines()]
        self.assertIn(["osd_max_scrubs", "3"], options)
        self.assertIn(["osd_scrub_sleep", "1"], options)
        self.assertIn(["osd_scrub_cost", "10"], options)
        self.assertNotIn("osd_memory_target", out.getvalue())

    def test_sort(self):
        def pgids(*argv):
            lines = self.run_main("--running", "--queued", "--clean", *argv)
            return [line.split()[0] for line in lines[1:]]

        self.assertEqual(pgids("--sort", "DEEP_AGE"), ["1.0", "2.1", "1.1", "2.0"])
        self.assertEqual(
            pgids("--sort", "DEEP_AGE", "--reverse"), ["1.1", "2.0", "1.0", "2.1"]
        )
        self.assertEqual(pgids("--sort", "Q_POS"), ["1.1", "1.0", "2.0", "2.1"])
        # A column that is not shown.
        self.assertEqual(pgids("--sort", "LAST_DEEP"), ["1.1", "2.0", "1.0", "2.1"])
        self.assertEqual(pgids("--reverse"), ["2.1", "2.0", "1.1", "1.0"])

    def test_sort_rejects_columns_the_table_does_not_have(self):
        for column, message in (
            ("NOPE", "invalid choice"),
            ("Q_POS", "requires --queued"),
        ):
            err = io.StringIO()
            with (
                self.subTest(column),
                contextlib.redirect_stderr(err),
                self.assertRaises(SystemExit),
            ):
                psi.main(["--sort", column])
            self.assertIn(message, err.getvalue())

    def test_config_rejects_other_options(self):
        for argv in (["--running"], ["--sort", "PGID"], ["--reverse"]):
            err = io.StringIO()
            with (
                self.subTest(argv),
                contextlib.redirect_stderr(err),
                self.assertRaises(SystemExit),
            ):
                psi.main(["--config", *argv])
            self.assertIn("cannot be combined", err.getvalue())

    def test_ceph_failure_exits(self):
        with (
            mock.patch.object(psi.subprocess, "run", side_effect=FileNotFoundError),
            self.assertRaisesRegex(SystemExit, "cannot run ceph"),
        ):
            psi.ceph("status")


class StateTest(unittest.TestCase):
    """--save-state and --load-state on a canned cluster."""

    # Must not appear in a capture.
    PRIVATE = (
        "hunter2",
        "secret-pool",
        "10.1.2.3",
        "real-fsid",
        "real-host",
        "real-rack",
    )

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name) / "new" / "capture"
        self.addCleanup(signal.signal, signal.SIGPIPE, signal.getsignal(signal.SIGPIPE))

    def fake_ceph(self, *args, **_):
        """Stand in for psi.ceph. osd.6 does not answer."""
        pool = {"pool": 1, "pool_name": "pool1", "type": 1, "size": 3}
        pool |= {"erasure_code_profile": "", "flags_names": "nodeep-scrub"}
        pool |= {"options": {"deep_scrub_interval": 15 * DAY, "pg_num_min": 1}}
        queued = "queued for scrub"
        osd_config = {"osd_scrub_cost": "10", "osd_max_scrubs": "3", "osd_x": "hunter2"}
        config_dump = [
            ("mgr", "", "mgr/dashboard/PASSWORD", "hunter2"),
            ("osd", "host:real-host/class:hdd", "osd_max_scrubs", "2"),
            ("osd", "rack:real-rack", "osd_max_scrubs", "1"),
            ("osd.5", "", "osd_deep_scrub_interval", "86400.000000"),
        ]
        outputs = {
            "osd dump": OSD_DUMP
            | {
                "fsid": "real-fsid",
                "osds": [{"osd": 5, "public_addr": "10.1.2.3:6800/1"}],
                "pools": [
                    pool,
                    OSD_DUMP["pools"][1] | {"pool_name": "secret-pool"},
                ],
            },
            "pg dump pgs": {
                "pg_stats": [
                    make_pg("1.0"),
                    make_pg("1.1", deep=20, schedule=queued, primary=5),
                    make_pg("1.2", schedule=queued, primary=5) | {"x": "hunter2"},
                    make_pg("2.0", schedule=queued, primary=6),
                    make_pg(
                        "2.1",
                        state="active+scrubbing+deep",
                        schedule="deep scrubbing for 999s",
                    ),
                ]
            },
            "tell osd.5 dump_scrubs": [make_job("1.1", 1), make_job("1.2", 2)],
            "config dump": [
                dict(zip(("section", "mask", "name", "value"), entry, strict=True))
                for entry in config_dump
            ],
            "config get osd": {k: {"value": v} for k, v in osd_config.items()},
        }
        if args == ("config", "ls"):
            return "osd_max_scrubs osd_scrub_sleep osd_x"
        if args[:2] == ("config", "help"):
            return json.dumps({"name": args[2], "default": 1, "desc": "?", "min": ""})
        if args[-2:] != ("-f", "json"):
            return f"{MGR_CONFIG[args[3]]}\n"  # config get WHO OPTION
        command = " ".join(args[:-2])
        if command == "tell osd.6 dump_scrubs":
            raise SystemExit("ERROR: timed out")
        return json.dumps(outputs[command])

    def run_main(self, *argv, ceph=None):
        """Run main() with psi.ceph replaced by ceph, or unusable if None."""
        out, self.err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(
                psi, "ceph", ceph or mock.Mock(side_effect=AssertionError)
            ),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(self.err),
        ):
            psi.main(list(map(str, argv)))
        return out.getvalue()

    def save(self):
        with mock.patch.object(psi, "datetime", FixedDatetime):
            return self.run_main("--save-state", self.dir, ceph=self.fake_ceph)

    def test_replay_equals_live_run(self):
        self.assertEqual(self.save(), "")
        self.assertIn("5 PGs and the scrub queues of 2 OSDs", self.err.getvalue())
        for argv in (
            [],
            ["--queued"],
            ["--running", "--queued", "--clean", "--timestamps"],
            ["--pool", "1", "--queued"],
            ["--config"],
        ):
            with self.subTest(argv):
                with mock.patch.object(psi, "datetime", FixedDatetime):
                    live = self.run_main(*argv, ceph=self.fake_ceph)
                # On the real clock: the time of the capture must be used.
                replayed = self.run_main(*argv, "--load-state", self.dir)
                for name in ("real-host", "real-rack"):
                    digest = hashlib.sha256(name.encode()).hexdigest()
                    live = live.replace(name, f"anon-{digest[:8]}")
                # Not the padding: the hashed names are longer.
                self.assertEqual(
                    [line.split() for line in replayed.splitlines()],
                    [line.split() for line in live.splitlines()],
                )

    def test_captures_the_scrub_queues(self):
        self.save()
        table = self.run_main("--queued", "--load-state", self.dir)
        cells = {
            pgid: (row["Q_SIZE"], row["Q_POS"])
            for pgid, row in parse_table(table.splitlines()).items()
        }
        self.assertEqual(
            cells, {"1.1": ("2", "2"), "1.2": ("2", "1"), "2.0": ("?", "?")}
        )

    def test_captures_the_acting_sets(self):
        self.save()
        pgs = json.loads((self.dir / "pg_dump_pgs.json").read_text())
        self.assertIn([5, 101, 102], [pg["acting"] for pg in pgs])

    def test_nothing_private_is_saved(self):
        self.save()
        saved = "".join(path.read_text() for path in self.dir.iterdir())
        for text in self.PRIVATE:
            self.assertNotIn(text, saved)
        self.assertIn("class:hdd", saved)

    def test_names_in_config_dump_are_hashed(self):
        def anonymized(section, mask):
            entry = {"section": section, "mask": mask, "name": "osd_max_scrubs"}
            state = {
                "osd_dump": OSD_DUMP,
                "config_values": {},
                "config_dump": [entry | {"value": "1"}],
                "scrub_options": {},
                "pg_dump_pgs": [],
                "captured_at": "",
                "dump_scrubs": {},
            }
            [entry] = psi.anonymize(state)["config_dump"]
            return entry["section"], entry["mask"]

        for unchanged in (("osd", ""), ("osd.5", ""), ("osd", "class:hdd")):
            self.assertEqual(anonymized(*unchanged), unchanged)
        section, mask = anonymized("mgr.real-host.abc", "rack:real-rack")
        self.assertRegex(section, r"^mgr\.anon-[0-9a-f]{8}$")
        self.assertRegex(mask, r"^rack:anon-[0-9a-f]{8}$")
        _, mask = anonymized("osd", "host:real-host/class:hdd")
        self.assertRegex(mask, r"^host:anon-[0-9a-f]{8}/class:hdd$")

    def test_pools_are_renamed(self):
        dump = OSD_DUMP | {
            "pools": [OSD_DUMP["pools"][0] | {"pool_name": "secret-pool"}]
        }

        def ceph(*args, **kw):
            if args[:2] == ("osd", "dump"):
                return json.dumps(dump)
            return self.fake_ceph(*args, **kw)

        with mock.patch.object(psi, "datetime", FixedDatetime):
            self.run_main("--save-state", self.dir, ceph=ceph)
        [pool] = json.loads((self.dir / "osd_dump.json").read_text())["pools"]
        self.assertEqual(pool["pool_name"], "pool1")

    def test_directory_must_be_empty(self):
        self.dir.mkdir(parents=True)
        (self.dir / "file").touch()
        with self.assertRaisesRegex(SystemExit, "not empty"):
            self.run_main("--save-state", self.dir)  # without querying the cluster
        with self.assertRaisesRegex(SystemExit, "--save-state directory"):
            self.run_main("--save-state", self.dir / "file")

    def test_failed_query_leaves_no_partial_capture(self):
        def ceph(*args, **kw):
            if args[0] == "pg":
                raise SystemExit("ERROR: failed")
            return self.fake_ceph(*args, **kw)

        with self.assertRaisesRegex(SystemExit, "failed"):
            self.run_main("--save-state", self.dir, ceph=ceph)
        self.assertEqual(list(self.dir.iterdir()), [])

    def test_unreadable_capture(self):
        with self.assertRaisesRegex(SystemExit, "cannot read --load-state capture"):
            self.run_main("--load-state", self.dir)
        self.save()
        (self.dir / "pg_dump_pgs.json").write_text("[{")
        with self.assertRaisesRegex(SystemExit, "pg_dump_pgs.json"):
            self.run_main("--load-state", self.dir)

    def test_save_state_rejects_other_options(self):
        for argv in (
            ["--running"],
            ["--queued"],
            ["--pool", "1"],
            ["--config"],
            ["--sort", "PGID"],
            ["--reverse"],
            ["--load-state", "x"],
        ):
            with self.subTest(argv), self.assertRaises(SystemExit):
                self.run_main("--save-state", self.dir, *argv)
            self.assertIn("cannot be combined", self.err.getvalue())
            self.assertFalse(self.dir.exists())


class CaptureTest(unittest.TestCase):
    """Replay of a Ceph 17.2.5 cluster with 217 overdue deep scrubs, mostly in one pool."""

    CAPTURE = TEST_DATA / "pg-scrub-info-ceph1-deep-scrubs-overdue"

    def replay(self, *argv):
        """Return the printed lines."""
        self.addCleanup(signal.signal, signal.SIGPIPE, signal.getsignal(signal.SIGPIPE))
        out = io.StringIO()
        with (
            mock.patch.object(psi, "ceph", side_effect=AssertionError),
            contextlib.redirect_stdout(out),
        ):
            psi.main([*argv, "--load-state", str(self.CAPTURE)])
        return out.getvalue().splitlines()

    def statuses(self, *argv):
        """Return the number of PGs by STATUS."""
        header, *lines = self.replay(*argv)
        start = header.index("STATUS")
        return Counter(line[start:].split()[0] for line in lines)

    def test_statuses(self):
        running = {"deep-early": 54, "deep": 21, "shallow": 5}
        queued = {"overdue-both": 199, "overdue-deep": 18, "on-schedule": 386}
        self.assertEqual(self.statuses(), running)
        self.assertEqual(self.statuses("--running"), running)
        self.assertEqual(self.statuses("--queued"), queued)
        self.assertEqual(self.statuses("--running", "--queued"), running | queued)
        self.assertEqual(self.statuses("--clean").keys(), {"clean"})
        everything = self.statuses("--running", "--queued", "--clean")
        self.assertEqual(everything.total(), 7238)

    def test_scrub_queues(self):
        table = parse_table(self.replay("--queued"))
        columns = ("NEXT_SCRUB", "Q_SIZE", "Q_POS")
        cells = {pgid: [row[c] for c in columns] for pgid, row in table.items()}
        self.assertEqual(cells["18.1a"], ["queued", "5", "2"])
        self.assertEqual(cells["18.4a"], ["queued", "4", "1"])
        # All asked OSDs answered; each queue has a first PG.
        pgs = json.loads((self.CAPTURE / "pg_dump_pgs.json").read_text())
        queued = {pgid for pgid, c in cells.items() if c[0] == "queued"}
        primaries = {pg["acting_primary"] for pg in pgs if pg["pgid"] in queued}
        self.assertEqual(len(primaries), sum(cells[p][2] == "1" for p in queued))

    def test_sort_by_every_column(self):
        everything = ("--running", "--queued", "--clean", "--timestamps")
        unsorted = self.replay(*everything)
        self.assertEqual(self.replay(*everything, "--sort", "PGID"), unsorted)
        for column in unsorted[0].split():
            with self.subTest(column):
                lines = self.replay(*everything, "--sort", column)
                self.assertEqual(lines[0], unsorted[0])
                self.assertCountEqual(lines, unsorted)

    def test_sort_finds_the_most_overdue_pg(self):
        argv = ("--queued", "--sort", "DEEP_PAST_DUE", "--reverse")
        pgs = json.loads((self.CAPTURE / "pg_dump_pgs.json").read_text())
        stamps = {pg["pgid"]: pg["last_deep_scrub_stamp"] for pg in pgs}
        # No pool of the capture has its own interval: the oldest is the most overdue.
        table = parse_table(self.replay(*argv))
        self.assertEqual(next(iter(table)), min(table, key=stamps.get))

    def test_acting_sets_explain_the_queue(self):
        """Every queued PG has an OSD whose osd_max_scrubs (3) slots are all in use."""
        pgs = json.loads((self.CAPTURE / "pg_dump_pgs.json").read_text())
        slots = Counter(
            osd for pg in pgs if psi.scrub_elapsed(pg) for osd in pg["acting"]
        )
        full = {osd for osd, used in slots.items() if used == 3}
        self.assertEqual((max(slots.values()), len(full)), (3, 130))
        queued = [
            pg
            for pg in pgs
            if pg["scrub_schedule"].startswith("queued")
            and "scrubbing" not in pg["state"]
        ]
        self.assertEqual(len(queued), 603)
        self.assertTrue(all(full & set(pg["acting"]) for pg in queued))

    def test_config(self):
        lines = [line.split() for line in self.replay("--config")]
        self.assertIn(["osd_max_scrubs", "3", "1"], [line[:3] for line in lines])
        self.assertIn(
            ["osd_deep_scrub_interval", "17d12h", "7d0h"], [line[:3] for line in lines]
        )


if __name__ == "__main__":
    unittest.main()
