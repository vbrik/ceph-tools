"""Unit tests for follow-top-grower.py."""

import contextlib
import importlib.util
import io
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SCRIPT = os.path.join(REPO_ROOT, "cephfs", "follow-top-grower.py")

spec = importlib.util.spec_from_file_location("follow_top_grower", SCRIPT)
ftg = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ftg)


class HumanTest(unittest.TestCase):
    def test_units(self):
        self.assertEqual(ftg.human(0), "0.00 B")
        self.assertEqual(ftg.human(1536), "1.50 KiB")
        self.assertEqual(ftg.human(-1536), "-1.50 KiB")

    def test_rounds_up_to_next_unit(self):
        # 1023.995 rounds to "1024.00" at 2dp, which must roll over
        # to the next unit rather than displaying "1024.00 B".
        self.assertEqual(ftg.human(1023.995), "1.00 KiB")
        self.assertEqual(ftg.human(1048575.6), "1.00 MiB")


class SubdirsTest(unittest.TestCase):
    def test_skips_entry_that_fails_stat_but_keeps_others(self):
        with tempfile.TemporaryDirectory() as d:
            good = os.path.join(d, "good")
            bad = os.path.join(d, "bad")
            os.mkdir(good)
            os.mkdir(bad)

            real_scandir = os.scandir

            class FlakyEntry:
                def __init__(self, entry):
                    self._entry = entry
                    self.path = entry.path

                def is_dir(self, follow_symlinks=False):
                    if self._entry.path == bad:
                        raise OSError("stat race")
                    return self._entry.is_dir(follow_symlinks=follow_symlinks)

            class FlakyScandirIter:
                def __init__(self, path):
                    self._it = real_scandir(path)

                def __iter__(self):
                    return (FlakyEntry(e) for e in self._it)

                def __enter__(self):
                    return self

                def __exit__(self, *a):
                    self._it.close()
                    return False

            with mock.patch.object(os, "scandir", side_effect=FlakyScandirIter):
                result = ftg.subdirs(d)

            self.assertEqual(result, [good])

    def test_returns_empty_on_unreadable_dir(self):
        result = ftg.subdirs("/nonexistent/path/for/testing")
        self.assertEqual(result, [])


class MeasureLevelTest(unittest.TestCase):
    def _run(self, before, after, top=10, subdir_list=None):
        calls = {"n": 0}

        def fake_sample(paths, pool):
            calls["n"] += 1
            d = before if calls["n"] == 1 else after
            return {p: d[p] for p in paths if p in d}

        with (
            mock.patch.object(
                ftg, "subdirs", return_value=subdir_list or list(before)[1:]
            ),
            mock.patch.object(ftg, "sample", side_effect=fake_sample),
            mock.patch.object(ftg.time, "sleep", return_value=None),
        ):
            return [path for path, _ in ftg.measure_level("/r", 1.0, top, None)]

    def test_picks_largest_grower(self):
        before = {"/r": 1000, "/r/a": 100, "/r/b": 100}
        after = {"/r": 1300, "/r/a": 250, "/r/b": 150}
        self.assertEqual(self._run(before, after), ["/r", "/r/a"])

    def test_no_growers_returns_only_root(self):
        before = {"/r": 1000, "/r/a": 100}
        after = {"/r": 1000, "/r/a": 100}
        self.assertEqual(self._run(before, after), ["/r"])

    def test_root_without_rstats_returns_nothing(self):
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(self._run({}, {}, subdir_list=["/r/a"]), [])

    def test_root_missing_from_second_sample_treated_as_unchanged(self):
        # Root vanishing from the "after" sample must not be reported as a
        # drop to zero bytes; it should read as no measurable change.
        before = {"/r": 1000, "/r/a": 100}
        after = {"/r/a": 100}
        result = self._run(before, after)
        self.assertEqual(result, ["/r"])

    def test_top_truncation_does_not_lose_the_extra_bytes(self):
        before = {"/r": 1000, "/r/a": 100, "/r/b": 100, "/r/c": 100}
        after = {"/r": 1300, "/r/a": 250, "/r/b": 150, "/r/c": 100}
        # With top=1, "/r/b"'s growth must still be counted; it should not
        # silently vanish from accounting entirely.
        result = self._run(before, after, top=1)
        self.assertEqual(result, ["/r", "/r/a"])


# What measure_level() returns for each dir.
TRAIL_LEVELS = {
    "/r": [("/r", "9 B/s"), ("/r/a", "8 B/s")],
    "/r/a": [("/r/a", "7 B/s"), ("/r/a/b", "6 B/s")],
    "/r/a/b": [("/r/a/b", "5 B/s")],  # no child grew
}


class TrailTest(unittest.TestCase):
    def _main(self, depth, levels, status=0):
        """The (rate, path) rows and the whole stdout of a run from /r."""
        out = io.StringIO()
        with (
            mock.patch.object(sys, "argv", ["x", "/r", "--depth", str(depth)]),
            mock.patch.object(
                ftg, "measure_level", side_effect=lambda root, *_: levels[root]
            ),
            contextlib.redirect_stdout(out),
        ):
            self.assertEqual(ftg.main(), status)
        rows = [line.split() for line in out.getvalue().splitlines() if "B/s" in line]
        return [(row[0], row[-1]) for row in rows], out.getvalue()

    def test_lists_each_dir_once_with_the_rate_that_selected_it(self):
        rows, _ = self._main(9, TRAIL_LEVELS)
        self.assertEqual(rows, [("9", "/r"), ("8", "/r/a"), ("6", "/r/a/b")])

    def test_stops_at_depth(self):
        rows, _ = self._main(1, TRAIL_LEVELS)
        self.assertEqual(rows, [("9", "/r"), ("8", "/r/a")])

    def test_nothing_grew(self):
        rows, _ = self._main(9, {"/r": [("/r", "0 B/s")]})
        self.assertEqual(rows, [("0", "/r")])

    def test_nothing_measured_fails_without_a_trail(self):
        self.assertEqual(self._main(9, {"/r": []}, status=1), ([], ""))


class EscapeTest(unittest.TestCase):
    def test_hostile_names_are_escaped_everywhere(self):
        root, child = "/r\x1b[31m", "/r\x1b[31m/\r\udcff"
        samples = [{root: 0, child: 0}, {root: 9, child: 9}]
        out = io.StringIO()
        with (
            mock.patch.object(ftg, "subdirs", return_value=[child]),
            mock.patch.object(ftg, "sample", side_effect=samples),
            mock.patch.object(ftg.time, "sleep"),
            contextlib.redirect_stdout(out),
        ):
            trail = ftg.measure_level(root, 1.0, 10, None)
            ftg.print_trail(trail)
        # The raw path is kept for filesystem calls.
        self.assertEqual(trail[1][0], child)
        text = out.getvalue()
        self.assertTrue(text.replace("\n", "").isprintable())
        self.assertEqual(text.count(r"/r\x1b[31m/\r\udcff"), 2)

    def test_ordinary_names_are_unchanged(self):
        self.assertEqual(ftg.escape_unprintable("/m/données 1"), "/m/données 1")


class CliValidationTest(unittest.TestCase):
    def _run_cli(self, *args):
        return subprocess.run(
            [sys.executable, SCRIPT, "/tmp", *args],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )

    def test_negative_interval_rejected(self):
        result = self._run_cli("--interval", "-1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--interval must be non-negative", result.stderr)

    def test_zero_depth_rejected(self):
        result = self._run_cli("--depth", "0")
        self.assertEqual(result.returncode, 2)
        self.assertIn("--depth must be at least 1", result.stderr)

    def test_negative_top_rejected(self):
        result = self._run_cli("--top", "-1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--top must be at least 1", result.stderr)

    def test_negative_workers_rejected(self):
        result = self._run_cli("--workers", "0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--workers must be at least 1", result.stderr)


if __name__ == "__main__":
    unittest.main()
