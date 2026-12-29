"""Unit tests for cephfs/cephfs-mds-client-session-stats.py."""

import contextlib
import importlib.util
import io
import os
import stat
import tempfile
import unittest
from unittest import mock

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SCRIPT = os.path.join(REPO_ROOT, "cephfs", "cephfs-mds-client-session-stats.py")

spec = importlib.util.spec_from_file_location("cephfs_mds_client_session_stats", SCRIPT)
session_stats = importlib.util.module_from_spec(spec)
spec.loader.exec_module(session_stats)

CAPS_GROUP = ("recall_caps", "release_caps")
COMPLETED_GROUP = ("num_completed_requests", "num_completed_flushes")
NOTED_COLUMNS = [name for names in session_stats.COLUMN_NOTES for name in names]


def notes_output(hidden):
    """Return (stdout, stderr) of print_column_notes with `hidden` columns removed."""
    columns = [c for c in session_stats.build_columns() if c.name not in hidden]
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        session_stats.print_column_notes(columns)
    return out.getvalue(), err.getvalue()


def defines(text, name):
    return any(line.startswith(f"  {name}: ") for line in text.splitlines())


class ColumnNotesTest(unittest.TestCase):
    def test_groups_cover_real_columns(self):
        self.assertLessEqual(set(NOTED_COLUMNS), set(session_stats.COLUMN_NAMES))

    def test_each_noted_column_defined_on_its_own(self):
        for names, text in session_stats.COLUMN_NOTES.items():
            for name in names:
                self.assertTrue(defines(text, name), f"{name} has no definition line")

    def test_fits_80_columns(self):
        for text in session_stats.COLUMN_NOTES.values():
            for line in text.splitlines():
                self.assertLessEqual(len(line), 80, line)

    def test_all_groups_printed_to_stderr_only(self):
        out, err = notes_output(hidden=set())
        self.assertEqual(out, "")
        self.assertIn("Column notes:", err)
        for name in NOTED_COLUMNS:
            self.assertTrue(defines(err, name), name)

    def test_group_printed_while_one_of_its_columns_shown(self):
        _, err = notes_output(hidden={"recall_caps"})
        self.assertTrue(defines(err, "release_caps"))

    def test_group_omitted_when_its_columns_hidden(self):
        _, err = notes_output(hidden=set(CAPS_GROUP))
        self.assertFalse(any(defines(err, name) for name in CAPS_GROUP))
        self.assertTrue(all(defines(err, name) for name in COMPLETED_GROUP))

    def test_nothing_printed_when_all_noted_columns_hidden(self):
        self.assertEqual(notes_output(hidden=set(NOTED_COLUMNS)), ("", ""))


class DefaultCacheTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = tmp.name

    def cache_path(self, rank, xdg):
        env = {"HOME": self.home, "XDG_CACHE_HOME": xdg}
        with mock.patch.dict(os.environ, env):
            return session_stats.default_cache_path(rank)

    def test_path_in_user_cache_dir(self):
        name = "cephfs-mds-client-session-stats"
        self.assertEqual(
            self.cache_path(None, xdg=""),
            os.path.join(self.home, ".cache", name, "all-ranks.json"),
        )
        self.assertEqual(
            self.cache_path(0, xdg="/xdg"), os.path.join("/xdg", name, "rank0.json")
        )

    def test_created_private_and_reused(self):
        entries = [{"rank": 0, "session": {"id": 1}}]
        base = os.path.join(self.home, "missing", "cache")
        with (
            mock.patch.dict(os.environ, {"XDG_CACHE_HOME": base}),
            mock.patch.object(session_stats, "get_cluster_fsid", return_value="f"),
            mock.patch.object(session_stats, "query_live", return_value=entries) as q,
        ):
            for _ in range(2):
                self.assertEqual(
                    session_stats.load_session_entries(0, 60, None), entries
                )
            q.assert_called_once_with(0)
            cache_dir = os.path.dirname(session_stats.default_cache_path(0))
        self.assertEqual(stat.S_IMODE(os.stat(cache_dir).st_mode), 0o700)


if __name__ == "__main__":
    unittest.main()
