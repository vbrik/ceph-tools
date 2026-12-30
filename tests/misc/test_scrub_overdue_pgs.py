"""Unit tests for misc/scrub-overdue-pgs.py."""

import contextlib
import io
import json
import sys
import unittest
from datetime import UTC, datetime, timedelta
from importlib import import_module
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "misc"))
sop = import_module("scrub-overdue-pgs")

CAPTURE = (
    Path(__file__).resolve().parent
    / "test-data"
    / "pg-scrub-info-ceph1-deep-scrubs-overdue"
)
DAY = 86400
# The warnings appear 10.5 days after the last scrub, and 24.5 after the last deep one.
CONFIG = {
    "osd_scrub_max_interval": 7 * DAY,
    "osd_deep_scrub_interval": 14 * DAY,
    "mon_warn_pg_not_scrubbed_ratio": 0.5,
    "mon_warn_pg_not_deep_scrubbed_ratio": 0.75,
}
POOLS = [{"pool": 1, "options": {}}]
NOW = datetime.now(UTC)
NEVER = "0.000000"


def make_pg(pgid="1.0", scrub=1, deep=1, schedule="queued for scrub", primary=3):
    """Return a pg_stats entry last scrubbed `scrub` and deep-scrubbed `deep` days ago."""

    def stamp(days_ago):
        if days_ago is None:
            return NEVER
        return f"{NOW - timedelta(days=days_ago):%Y-%m-%dT%H:%M:%S.%f%z}"

    return {
        "pgid": pgid,
        "acting_primary": primary,
        "last_scrub_stamp": stamp(scrub),
        "last_deep_scrub_stamp": stamp(deep),
        "scrub_schedule": schedule,
    }


def overdue(*pgs):
    """Return the (PG ID, deep) pairs of overdue_pgs."""
    found = sop.overdue_pgs(list(pgs), POOLS, NOW, CONFIG)
    return [(pg["pgid"], deep) for pg, deep in found]


class OverduePgsTest(unittest.TestCase):
    def test_kind_of_scrub(self):
        for name, scrub, deep, expected in (
            ("neither", 1, 1, []),
            ("due, but no warning yet", 10, 24, []),
            ("shallow", 11, 11, [("1.0", False)]),
            ("deep", 1, 25, [("1.0", True)]),
            ("both", 25, 25, [("1.0", True)]),
            ("never scrubbed", None, None, [("1.0", True)]),
        ):
            with self.subTest(name):
                self.assertEqual(overdue(make_pg(scrub=scrub, deep=deep)), expected)

    def test_pg_of_deleted_pool_is_ignored(self):
        self.assertEqual(overdue(make_pg("9.0", deep=25)), [])

    def test_more_pgs_than_health_detail_lists(self):
        pgs = [make_pg(f"1.{seed:x}", deep=25) for seed in range(120)]
        self.assertEqual(len(overdue(*pgs)), 120)

    def test_replay_of_real_cluster(self):
        def load(name):
            return json.loads((CAPTURE / f"{name}.json").read_text())

        found = sop.overdue_pgs(
            load("pg_dump_pgs"),
            load("osd_dump")["pools"],
            datetime.fromisoformat(load("captured_at")),
            load("config_values")["mgr"],
        )
        self.assertEqual(len(found), 27)
        self.assertEqual(sum(deep for _, deep in found), 12)
        self.assertEqual(sum("scrubbing" in pg["state"] for pg, _ in found), 4)


class ScrubCommandTest(unittest.TestCase):
    def test_commands(self):
        for deep, tell, expected in (
            (False, False, "pg scrub 1.0"),
            (True, False, "pg deep-scrub 1.0"),
            (False, True, "tell osd.3 scrub 1.0"),
            (True, True, "tell osd.3 deep_scrub 1.0"),
        ):
            with self.subTest(expected):
                command = sop.scrub_command(make_pg(), deep, tell)
                self.assertEqual(command, expected.split())


class MainTest(unittest.TestCase):
    def run_main(self, pgs, *argv, failing=()):
        """Run main with `ceph` faked. Requests for PGs in `failing` fail.

        Return the exit status, stdout, stderr and the scrub requests sent.
        """
        requests = []
        out, err = io.StringIO(), io.StringIO()

        def fake_ceph(*args, timeout=None):
            if args[:2] == ("osd", "dump"):
                return json.dumps({"pools": POOLS})
            if args[:3] == ("pg", "dump", "pgs"):
                return json.dumps({"pg_stats": pgs})
            if args[:2] == ("config", "get"):
                return str(CONFIG[args[3]])
            if not requests:
                self.stderr_before_requests = err.getvalue()
            requests.append(" ".join(args))
            if args[-1] in failing:
                sys.exit(f"ERROR: {args[-1]} has no primary osd")
            return ""

        with (
            mock.patch.object(sop.psi, "ceph", fake_ceph),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            status = sop.main(argv)
        return status, out.getvalue(), err.getvalue(), requests

    def test_requests(self):
        pgs = [make_pg("1.0", 25, 25), make_pg("1.1", 11, 11), make_pg("1.2")]
        status, out, err, requests = self.run_main(pgs)
        self.assertEqual((status, err), (0, ""))
        self.assertEqual(requests, ["pg deep-scrub 1.0", "pg scrub 1.1"])
        self.assertEqual(
            out.splitlines(),
            [
                "1.0: requested deep scrub",
                "1.1: requested shallow scrub",
                "Commands sent: 2, PGs skipped: 0, commands failed: 0",
            ],
        )

    def test_only_one_kind(self):
        both, shallow = make_pg("1.0", 25, 25), make_pg("1.1", 11, 11)
        deep = make_pg("1.2", 1, 25)
        for argv, expected in (
            (["--only-shallow"], ["pg scrub 1.1"]),
            (["--only-deep"], ["pg deep-scrub 1.0", "pg deep-scrub 1.2"]),
            (["--only-shallow", "--tell"], ["tell osd.3 scrub 1.1"]),
        ):
            with self.subTest(argv):
                status, out, _, requests = self.run_main([both, shallow, deep], *argv)
                self.assertEqual((status, requests), (0, expected))
                self.assertIn(f"sent: {len(expected)}, PGs skipped: 0,", out)

    def test_only_one_kind_with_none_of_it(self):
        for option, pg, kind in (
            ("--only-shallow", make_pg(deep=25), "shallow"),
            ("--only-deep", make_pg(scrub=11), "deep"),
        ):
            with self.subTest(option):
                status, out, _, requests = self.run_main([pg], option)
                self.assertEqual((status, requests), (0, []))
                self.assertEqual(out, f"No PG to request a {kind} scrub of.\n")

    def test_only_options_exclude_each_other(self):
        err = io.StringIO()
        with (
            mock.patch.object(sop.psi, "ceph") as ceph,
            contextlib.redirect_stderr(err),
            self.assertRaises(SystemExit),
        ):
            sop.main(["--only-shallow", "--only-deep"])
        self.assertIn("not allowed with argument", err.getvalue())
        ceph.assert_not_called()

    def test_only_running_scrubs_are_skipped(self):
        running = make_pg("1.0", deep=25, schedule="deep scrubbing for 60s")
        reserving = make_pg("1.1", deep=25, schedule="queued for deep scrub")
        blocked = make_pg("1.2", deep=25, schedule="Blocked! locked objects for 9s")
        status, out, _, requests = self.run_main([running, reserving, blocked])
        self.assertEqual((status, requests), (0, ["pg deep-scrub 1.1"]))
        self.assertIn("1.0: already being scrubbed, skipped\n", out)
        self.assertIn("1.2: already being scrubbed, skipped\n", out)
        self.assertIn("sent: 1, PGs skipped: 2,", out)

    def test_tell_warns_before_the_first_request(self):
        _, out, err, requests = self.run_main([make_pg(deep=25)], "--tell")
        self.assertEqual(requests, ["tell osd.3 deep_scrub 1.0"])
        self.assertIn("WARNING: --tell may just hide the problem", err)
        self.assertEqual(self.stderr_before_requests, err)
        self.assertEqual(out.splitlines()[0], "1.0: sent deep_scrub to osd.3")

    def test_failed_request_does_not_stop_the_rest(self):
        pgs = [make_pg("1.0", deep=25), make_pg("1.1", deep=25)]
        status, out, err, requests = self.run_main(pgs, failing={"1.0"})
        self.assertEqual((status, len(requests)), (1, 2))
        self.assertIn("1.0 has no primary osd", err)
        self.assertNotIn("1.0:", out)
        self.assertIn("sent: 1, PGs skipped: 0, commands failed: 1", out)

    def test_nothing_to_do(self):
        status, out, _, requests = self.run_main([make_pg()])
        self.assertEqual((status, requests), (0, []))
        self.assertIn("No PG", out)


if __name__ == "__main__":
    unittest.main()
