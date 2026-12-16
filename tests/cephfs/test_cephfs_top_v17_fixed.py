"""Unit tests for cephfs-top-v17.2.5-fixed."""

import argparse
import importlib.machinery
import importlib.util
import os
import subprocess
import sys
import threading
import unittest
from unittest import mock

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SCRIPT = os.path.join(REPO_ROOT, "cephfs", "cephfs-top-v17.2.5-fixed")

_loader = importlib.machinery.SourceFileLoader("cephfs_top_v17_fixed", SCRIPT)
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
ct = importlib.util.module_from_spec(_spec)
_loader.exec_module(ct)

MB = 1024 * 1024
ALL_METRICS = [c.lower() for c in ct.MGR_STATS_COUNTERS]


def metrics(read_bytes=0, write_bytes=0):
    """A global_metrics entry in MGR_STATS_COUNTERS order with the given IO byte totals."""
    m = [[0, 0] for _ in ct.MGR_STATS_COUNTERS]
    m[ct.MGR_STATS_COUNTERS.index("READ_IO_SIZES")] = [1, read_bytes]
    m[ct.MGR_STATS_COUNTERS.index("WRITE_IO_SIZES")] = [1, write_bytes]
    return m


def session_meta(bits="0x000000000080ffff", **extra):
    """A 'session ls' client_metadata with the given metric feature_bits."""
    meta = {"hostname": "h1", "root": "/r", **extra}
    if bits is not None:
        meta["metric_spec"] = {"metric_flags": {"feature_bits": bits}}
    return meta


class CalcIoSpeedsTest(unittest.TestCase):
    def test_first_sample_is_zero(self):
        speeds, sizes = ct.calc_io_speeds(
            {"client.1": metrics(5 * MB, 7 * MB)}, ct.MGR_STATS_COUNTERS, {}, 1.0
        )
        self.assertEqual(speeds, {"client.1": (0.0, 0.0)})
        self.assertEqual(sizes, {"client.1": (5 * MB, 7 * MB)})

    def test_speed_is_delta_over_duration(self):
        prev = {"client.1": (MB, 2 * MB)}
        speeds, _ = ct.calc_io_speeds(
            {"client.1": metrics(5 * MB, 8 * MB)}, ct.MGR_STATS_COUNTERS, prev, 2.0
        )
        self.assertEqual(speeds["client.1"], (2.0, 3.0))

    def test_every_client_advances_so_none_spikes_when_it_comes_into_view(self):
        clients = {f"client.{i}": metrics(i * MB, 0) for i in range(100)}
        _, sizes = ct.calc_io_speeds(clients, ct.MGR_STATS_COUNTERS, {}, 1.0)
        self.assertEqual(set(sizes), set(clients))

    def test_departed_clients_are_dropped(self):
        _, sizes = ct.calc_io_speeds(
            {"client.2": metrics()}, ct.MGR_STATS_COUNTERS, {"client.1": (1, 1)}, 1.0
        )
        self.assertEqual(set(sizes), {"client.2"})

    def test_follows_reported_counter_order(self):
        counters = list(reversed(ct.MGR_STATS_COUNTERS))
        m = list(reversed(metrics(4 * MB, 6 * MB)))
        speeds, _ = ct.calc_io_speeds(
            {"client.1": m}, counters, {"client.1": (0, 0)}, 1.0
        )
        self.assertEqual(speeds["client.1"], (4.0, 6.0))

    def test_counter_reset_does_not_go_negative(self):
        speeds, _ = ct.calc_io_speeds(
            {"client.1": metrics(0, 0)},
            ct.MGR_STATS_COUNTERS,
            {"client.1": (MB, MB)},
            1.0,
        )
        self.assertEqual(speeds["client.1"], (1.0, 1.0))

    def test_zero_duration(self):
        speeds, _ = ct.calc_io_speeds(
            {"client.1": metrics(MB, MB)},
            ct.MGR_STATS_COUNTERS,
            {"client.1": (0, 0)},
            0,
        )
        self.assertEqual(speeds["client.1"], (0.0, 0.0))


class ScrollTest(unittest.TestCase):
    def test_steps(self):
        c = ct.curses
        expected = {
            c.KEY_UP: (-1, 0),
            c.KEY_DOWN: (1, 0),
            c.KEY_PPAGE: (-20, 0),
            c.KEY_NPAGE: (20, 0),
            c.KEY_LEFT: (0, -1),
            c.KEY_RIGHT: (0, 1),
            ct.WHEEL_UP: (-3, 0),
            ct.WHEEL_DOWN: (3, 0),
            c.KEY_MOUSE: (0, 0),
            -1: (0, 0),
            ord("x"): (0, 0),
            c.KEY_RESIZE: (0, 0),
        }
        for key, step in expected.items():
            with self.subTest(key=key):
                self.assertEqual(ct.scroll_steps(key, 20), step)

    def test_home_end_reach_first_and_last_column(self):
        _, home = ct.scroll_steps(ct.curses.KEY_HOME, 20)
        _, end = ct.scroll_steps(ct.curses.KEY_END, 20)
        self.assertEqual(ct.scroll(37, home, 300, 80), 0)
        self.assertEqual(ct.scroll(37, end, 300, 80), 220)

    def test_content_that_fits_does_not_scroll(self):
        self.assertEqual(ct.scroll(0, 1, 5, 10), 0)
        self.assertEqual(ct.scroll(0, 1, 10, 10), 0)

    def test_stops_at_the_last_line(self):
        self.assertEqual(ct.scroll(89, 1, 100, 10), 90)
        self.assertEqual(ct.scroll(90, 1, 100, 10), 90)
        self.assertEqual(ct.scroll(85, 10, 100, 10), 90)

    def test_stops_at_the_first_line(self):
        self.assertEqual(ct.scroll(0, -1, 100, 10), 0)
        self.assertEqual(ct.scroll(5, -10, 100, 10), 0)

    def test_reclamped_when_content_shrinks_or_view_grows(self):
        self.assertEqual(ct.scroll(90, 0, 50, 10), 40)
        self.assertEqual(ct.scroll(90, 0, 100, 60), 40)


class MouseKeyTest(unittest.TestCase):
    def test_wheel_events(self):
        c = ct.curses
        expected = {
            c.BUTTON4_PRESSED: ct.WHEEL_UP,
            ct.BUTTON5_PRESSED: ct.WHEEL_DOWN,
            c.BUTTON4_PRESSED | c.BUTTON_SHIFT: ct.WHEEL_UP,
            c.BUTTON1_PRESSED: c.KEY_MOUSE,
        }
        for bstate, key in expected.items():
            with self.subTest(bstate=bstate):
                with mock.patch.object(c, "getmouse", return_value=(0, 1, 2, 0, bstate)):
                    self.assertEqual(ct.mouse_key(), key)

    def test_no_event_queued(self):
        with mock.patch.object(ct.curses, "getmouse", side_effect=ct.curses.error):
            self.assertEqual(ct.mouse_key(), ct.curses.KEY_MOUSE)


class RunDisplayTest(unittest.TestCase):
    def test_keys_redraw_the_last_sample_and_queries_keep_their_interval(self):
        top = ct.FSTop(
            argparse.Namespace(id="admin", cluster="ceph", conffile=None, delay=10)
        )
        now = [1000.0]
        c = ct.curses
        # (getch result, seconds that pass while getch waits)
        events = [(c.KEY_DOWN, 1), (c.KEY_NPAGE, 2), (c.KEY_MOUSE, 1), (-1, 6), (c.KEY_RESIZE, 1)]

        def getch():
            if not events:
                top.exit_ev.set()
                return -1
            key, waited = events.pop(0)
            now[0] += waited
            return key

        top.stdscr = mock.Mock()
        top.stdscr.getch.side_effect = getch
        stats = {"version": ct.FS_TOP_SUPPORTED_VER}
        with (
            mock.patch.object(ct.time, "monotonic", lambda: now[0]),
            mock.patch.object(top, "perf_stats_query", return_value=stats) as query,
            mock.patch.object(top, "add_mds_client_metadata"),
            mock.patch.object(top, "update_io_speeds", return_value={}) as speeds,
            mock.patch.object(top, "draw") as draw,
            mock.patch.object(c, "getmouse", return_value=(0, 1, 2, 0, ct.BUTTON5_PRESSED)),
        ):
            top.run_display()
        self.assertEqual(query.call_count, 2)
        self.assertEqual(speeds.call_count, 2)
        self.assertEqual(
            [call.args[2] for call in draw.call_args_list],
            [-1, c.KEY_DOWN, c.KEY_NPAGE, ct.WHEEL_DOWN, -1, c.KEY_RESIZE],
        )
        # getch waits only until the next query is due
        self.assertEqual(
            [call.args[0] for call in top.stdscr.timeout.call_args_list],
            [10000, 9000, 7000, 6000, 10000, 9000],
        )


class MountPointHostAddrTest(unittest.TestCase):
    def test_joins_mount_point_host_and_addr(self):
        meta = {"mount_point": "/mnt", "hostname": "h1", "IP": "10.0.0.1"}
        self.assertEqual(ct.mount_point_host_addr(meta), "/mnt@h1/10.0.0.1")

    def test_any_missing_key_is_na(self):
        meta = {"mount_point": "/mnt", "hostname": "h1", "IP": "10.0.0.1"}
        for key in meta:
            with self.subTest(missing=key):
                partial = {k: v for k, v in meta.items() if k != key}
                self.assertEqual(ct.mount_point_host_addr(partial), "N/A")


class ClientMetaFromSessionTest(unittest.TestCase):
    def test_all_metrics(self):
        entry = ct.client_meta_from_session(session_meta(kernel_version="5.14"))
        self.assertEqual(entry["valid_metrics"], ALL_METRICS)
        self.assertEqual(entry["kernel_version"], "5.14")
        self.assertEqual(
            (entry["hostname"], entry["root"], entry["mount_point"]),
            ("h1", "/r", "N/A"),
        )

    def test_bits_map_to_counters_in_order(self):
        entry = ct.client_meta_from_session(session_meta("0x00000000000003ff"))
        self.assertEqual(entry["valid_metrics"], ALL_METRICS[:10])

    def test_bad_feature_bits_mean_no_metrics(self):
        for bits in ("0x", "", "zz", "0xzz", None, 5):
            with self.subTest(bits=bits):
                entry = ct.client_meta_from_session(session_meta(bits))
                self.assertEqual(entry["valid_metrics"], [])

    def test_fuse_client_has_no_kernel_version(self):
        entry = ct.client_meta_from_session(session_meta(mount_point="/mnt"))
        self.assertNotIn("kernel_version", entry)
        self.assertEqual(entry["mount_point"], "/mnt")

    def test_missing_keys_are_na(self):
        entry = ct.client_meta_from_session({})
        self.assertEqual(entry["hostname"], "N/A")
        self.assertEqual(entry["root"], "N/A")


class AddMdsClientMetadataTest(unittest.TestCase):
    def setUp(self):
        self.top = ct.FSTop(
            argparse.Namespace(id="admin", cluster="ceph", conffile=None, delay=1)
        )
        self.now = 1000.0
        patcher = mock.patch.object(ct.time, "monotonic", lambda: self.now)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.fetches = 0
        self.result = ({}, None)

    def fetch(self):
        self.fetches += 1
        return self.result

    def stats(self, *clients, metadata=None):
        return {
            "global_metrics": {c: metrics() for c in clients},
            "client_metadata": metadata
            if metadata is not None
            else {c: {"IP": "v1:1.2.3.4"} for c in clients},
        }

    def test_merges_over_mgr_metadata(self):
        self.result = (
            {"client.1": {"hostname": "h1", "valid_metrics": ["cap_hit"]}},
            None,
        )
        stats = self.stats("client.1")
        with mock.patch.object(self.top, "fetch_mds_client_metadata", self.fetch):
            self.top.add_mds_client_metadata(stats)
        self.assertEqual(
            stats["client_metadata"]["client.1"],
            {"IP": "v1:1.2.3.4", "hostname": "h1", "valid_metrics": ["cap_hit"]},
        )

    def test_creates_entry_mgr_has_not_reported_yet(self):
        self.result = ({"client.1": {"hostname": "h1"}}, None)
        stats = self.stats("client.1", "client.2", metadata={})
        with mock.patch.object(self.top, "fetch_mds_client_metadata", self.fetch):
            self.top.add_mds_client_metadata(stats)
        self.assertEqual(
            stats["client_metadata"], {"client.1": {"hostname": "h1"}, "client.2": {}}
        )

    def test_known_clients_do_not_refetch(self):
        with mock.patch.object(self.top, "fetch_mds_client_metadata", self.fetch):
            self.top.add_mds_client_metadata(self.stats("client.1"))
            self.now += 3600
            self.top.add_mds_client_metadata(self.stats("client.1"))
        self.assertEqual(self.fetches, 1)

    def test_new_client_refetches_after_interval_only(self):
        with mock.patch.object(self.top, "fetch_mds_client_metadata", self.fetch):
            self.top.add_mds_client_metadata(self.stats("client.1"))
            self.now += ct.MDS_META_FETCH_INTERVAL - 1
            self.top.add_mds_client_metadata(self.stats("client.1", "client.2"))
            self.assertEqual(self.fetches, 1)
            self.now += 1
            self.top.add_mds_client_metadata(self.stats("client.1", "client.2"))
        self.assertEqual(self.fetches, 2)

    def test_failed_fetch_is_shown_and_retried_after_interval(self):
        self.result = ({}, "MDS session ls failed (gid 7: busy)")
        with mock.patch.object(self.top, "fetch_mds_client_metadata", self.fetch):
            self.top.add_mds_client_metadata(self.stats("client.1"))
            self.assertEqual(
                self.top.mds_meta_error, "MDS session ls failed (gid 7: busy)"
            )
            self.top.add_mds_client_metadata(self.stats("client.1"))
            self.assertEqual(self.fetches, 1)
            self.result = ({}, None)
            self.now += ct.MDS_META_FETCH_INTERVAL
            self.top.add_mds_client_metadata(self.stats("client.1"))
        self.assertEqual(self.fetches, 2)
        self.assertIsNone(self.top.mds_meta_error)

    def test_slow_fetch_does_not_block_and_lands_later(self):
        release = threading.Event()

        def slow_fetch():
            release.wait()
            return {"client.1": {"hostname": "h1"}}, None

        with (
            mock.patch.object(self.top, "fetch_mds_client_metadata", slow_fetch),
            mock.patch.object(ct, "MDS_META_FETCH_WAIT", 0.01),
        ):
            stats = self.stats("client.1")
            self.top.add_mds_client_metadata(stats)
            self.assertNotIn("hostname", stats["client_metadata"]["client.1"])
            self.assertIn("no answer", self.top.mds_meta_error)
            release.set()
            self.top.mds_meta_fetch[0].result(timeout=5)
            stats = self.stats("client.1")
            self.top.add_mds_client_metadata(stats)
        self.assertEqual(stats["client_metadata"]["client.1"]["hostname"], "h1")
        self.assertIsNone(self.top.mds_meta_error)

    def test_permission_error_propagates(self):
        def denied():
            raise ct.FSTopException("denied")

        with (
            mock.patch.object(self.top, "fetch_mds_client_metadata", denied),
            self.assertRaises(ct.FSTopException),
        ):
            self.top.add_mds_client_metadata(self.stats("client.1"))


class FetchMdsClientMetadataTest(unittest.TestCase):
    def setUp(self):
        self.top = ct.FSTop(
            argparse.Namespace(id="fstop", cluster="ceph", conffile=None, delay=1)
        )
        fs_dump = {
            "filesystems": [
                {
                    "mdsmap": {
                        "info": {
                            "gid_1": {"gid": 1, "state": "up:active"},
                            "gid_2": {"gid": 2, "state": "up:active"},
                            "gid_3": {"gid": 3, "state": "up:standby-replay"},
                        }
                    }
                }
            ]
        }
        self.top.rados = mock.Mock()
        self.top.rados.mon_command.return_value = (
            0,
            ct.json.dumps(fs_dump).encode(),
            "",
        )
        self.top.cephfs = mock.Mock()

    def test_merges_active_mdses_and_reports_failures(self):
        sessions = ct.json.dumps([{"id": 5, "client_metadata": session_meta("0x")}])
        self.top.cephfs.mds_command.side_effect = [
            (0, sessions.encode(), ""),
            (-2, b"", ""),
        ]
        entries, error = self.top.fetch_mds_client_metadata()
        self.assertEqual(list(entries), ["client.5"])
        self.assertEqual(entries["client.5"]["valid_metrics"], [])
        self.assertEqual(error, f"MDS session ls failed (gid 2: {os.strerror(2)})")
        self.assertEqual(
            [c.args[0] for c in self.top.cephfs.mds_command.call_args_list], ["1", "2"]
        )

    def test_denied_raises(self):
        self.top.cephfs.mds_command.return_value = (-ct.errno.EACCES, b"", "")
        with self.assertRaisesRegex(ct.FSTopException, "client.fstop"):
            self.top.fetch_mds_client_metadata()


class CliTest(unittest.TestCase):
    def test_delay_requires_a_value(self):
        r = subprocess.run(
            [sys.executable, SCRIPT, "-d"],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(r.returncode, 2)
        self.assertIn("expected one argument", r.stderr)


if __name__ == "__main__":
    unittest.main()
