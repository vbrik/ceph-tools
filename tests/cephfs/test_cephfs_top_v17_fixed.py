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


class UpdateIoSpeedsTest(unittest.TestCase):
    def setUp(self):
        self.top = ct.FSTop(
            argparse.Namespace(id="admin", cluster="ceph", conffile=None, delay=1)
        )

    def speeds(self, at, write_bytes):
        stats = {
            ct.GLOBAL_COUNTERS_KEY: ALL_METRICS,
            ct.GLOBAL_METRICS_KEY: {"client.1": metrics(0, write_bytes)},
        }
        with mock.patch.object(ct.time, "monotonic", return_value=at):
            return self.top.update_io_speeds(stats)["client.1"][1]

    def test_speed_is_held_between_mgr_updates(self):
        # mgr/stats updates every 5s (the default period), polled every second
        self.assertEqual(self.speeds(0, 0), 0.0)  # startup sample
        self.assertEqual(self.speeds(1, 0), 0.0)
        self.assertEqual(self.speeds(2, 10 * MB), 2.0)  # 10 MB in one 5s period
        for t in range(3, 7):
            self.assertEqual(self.speeds(t, 10 * MB), 2.0)
        # seen 6s after the last change, still one 5s period of bytes
        self.assertEqual(self.speeds(8, 30 * MB), 4.0)

    def test_speed_drops_to_zero_when_updates_stop(self):
        self.speeds(0, 0)
        self.speeds(2, 5 * MB)
        self.assertEqual(self.speeds(12, 5 * MB), 1.0)  # within two periods
        self.assertEqual(self.speeds(13, 5 * MB), 0.0)
        self.assertEqual(self.speeds(14, 5 * MB), 0.0)

    def test_change_after_idle_counts_one_period_and_goes_stale_on_time(self):
        self.speeds(0, 0)
        self.speeds(2, MB)
        self.assertEqual(self.speeds(62, 51 * MB), 10.0)  # not 50 MB over 60s
        self.assertEqual(self.speeds(72, 51 * MB), 10.0)
        self.assertEqual(self.speeds(73, 51 * MB), 0.0)

    def test_divides_by_mgr_stats_period(self):
        self.top.mgr_stats_period = 2
        self.speeds(0, 0)
        self.assertEqual(self.speeds(1, 10 * MB), 5.0)


class ReadMgrStatsPeriodTest(unittest.TestCase):
    def period(self, **mon_command):
        top = ct.FSTop(
            argparse.Namespace(id="admin", cluster="ceph", conffile=None, delay=1)
        )
        top.rados = mock.Mock()
        top.rados.mon_command.configure_mock(**mon_command)
        return top.read_mgr_stats_period()

    def test_reads_config(self):
        self.assertEqual(self.period(return_value=(0, b"2\n", "")), 2)

    def test_falls_back_to_default(self):
        default = ct.DEFAULT_MGR_STATS_PERIOD
        self.assertEqual(self.period(return_value=(-13, b"", "denied")), default)
        self.assertEqual(self.period(return_value=(0, b"junk", "")), default)
        self.assertEqual(self.period(return_value=(0, b"0", "")), default)
        self.assertEqual(self.period(side_effect=ct.rados.Error("down")), default)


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
            with (
                self.subTest(bstate=bstate),
                mock.patch.object(c, "getmouse", return_value=(0, 1, 2, 0, bstate)),
            ):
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
        events = [
            (c.KEY_DOWN, 1),
            (c.KEY_NPAGE, 2),
            (c.KEY_MOUSE, 1),
            (-1, 6),
            (c.KEY_RESIZE, 1),
        ]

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
            mock.patch.object(
                c, "getmouse", return_value=(0, 1, 2, 0, ct.BUTTON5_PRESSED)
            ),
        ):
            top.run_display()
        self.assertEqual(query.call_count, 2)
        self.assertEqual(speeds.call_count, 2)
        self.assertEqual(
            [call.args[2] for call in draw.call_args_list],
            [-1, c.KEY_DOWN, c.KEY_NPAGE, ct.WHEEL_DOWN, -1, c.KEY_RESIZE],
        )
        self.assertEqual(
            [call.args[3] for call in draw.call_args_list],
            [True, False, False, False, True, False],
        )
        # getch waits only until the next query is due
        self.assertEqual(
            [call.args[0] for call in top.stdscr.timeout.call_args_list],
            [10000, 9000, 7000, 6000, 10000, 9000],
        )


class DrawTest(unittest.TestCase):
    def draw(self, key, fresh):
        top = ct.FSTop(
            argparse.Namespace(id="admin", cluster="ceph", conffile=None, delay=1)
        )
        top.table_size = (10, 10)
        with (
            mock.patch.object(top, "draw_screen") as screen,
            mock.patch.object(top, "show_table") as show,
            mock.patch.object(ct.curses, "doupdate"),
        ):
            top.draw({}, {}, key, fresh)
        show.assert_called_once_with(key)
        return screen.called

    def test_scroll_key_only_moves_the_view(self):
        self.assertFalse(self.draw(ct.curses.KEY_DOWN, fresh=False))

    def test_scroll_key_with_a_fresh_sample_redraws_the_table(self):
        self.assertTrue(self.draw(ct.curses.KEY_DOWN, fresh=True))


class SortMenuKeysTest(unittest.TestCase):
    def setUp(self):
        self.top = ct.FSTop(
            argparse.Namespace(id="admin", cluster="ceph", conffile=None, delay=10)
        )

    def press(self, *keys):
        for key in keys:
            self.top.handle_sort_key(key)

    def test_defaults_to_cap_hit(self):
        self.assertEqual(self.top.sort_column, "CAP_HIT")
        self.assertIsNone(self.top.sort_row)

    def test_only_s_opens_the_menu_at_the_current_column(self):
        c = ct.curses
        self.press(c.KEY_DOWN, ord("q"), c.KEY_ENTER, -1)
        self.assertIsNone(self.top.sort_row)
        self.top.sort_column = "WRITE_IO_SPEED"
        self.press(ord("s"))
        self.assertEqual(ct.SORT_MENU[self.top.sort_row][0], "WRITE_IO_SPEED")

    def test_enter_sorts_by_the_selected_column_and_scrolls_to_the_top(self):
        self.top.voff = 40
        self.press(ord("s"), ct.curses.KEY_DOWN, ct.curses.KEY_DOWN, ord("\n"))
        self.assertEqual(self.top.sort_column, "OPENED_FILES")
        self.assertIsNone(self.top.sort_row)
        self.assertEqual(self.top.voff, 0)

    def test_q_closes_without_changing_the_sort(self):
        self.top.voff = 40
        self.press(ord("s"), ct.curses.KEY_DOWN, ord("q"))
        self.assertEqual(self.top.sort_column, "CAP_HIT")
        self.assertIsNone(self.top.sort_row)
        self.assertEqual(self.top.voff, 40)

    def test_selection_stays_in_the_menu(self):
        c = ct.curses
        self.press(ord("s"), c.KEY_UP)
        self.assertEqual(self.top.sort_row, 0)
        self.press(c.KEY_NPAGE, ct.WHEEL_DOWN)
        self.assertEqual(self.top.sort_row, len(ct.SORT_MENU) - 1)

    def test_default_entry_sorts_by_cap_hit(self):
        self.top.sort_column = "OPENED_FILES"
        self.press(ord("s"), ct.curses.KEY_NPAGE, ct.curses.KEY_ENTER)
        self.assertEqual(self.top.sort_column, "CAP_HIT")

    def test_run_display_feeds_keys_to_the_menu_and_draws_it(self):
        keys = [ord("s"), ct.curses.KEY_DOWN]
        top = self.top
        top.stdscr = mock.Mock()
        top.stdscr.getch.side_effect = lambda: (
            keys.pop(0) if keys else top.exit_ev.set()
        )
        stats = {"version": ct.FS_TOP_SUPPORTED_VER}
        with (
            mock.patch.object(top, "perf_stats_query", return_value=stats),
            mock.patch.object(top, "add_mds_client_metadata"),
            mock.patch.object(top, "update_io_speeds", return_value={}),
            mock.patch.object(top, "draw_sort_menu") as menu,
            mock.patch.object(top, "draw_screen") as screen,
            mock.patch.object(ct.curses, "doupdate"),
        ):
            top.run_display()
        self.assertEqual(top.sort_row, 1)
        # the table before 's'; the menu, not the table, after it
        self.assertEqual(screen.call_count, 1)
        self.assertEqual(menu.call_count, 2)


class ClientValuesTest(unittest.TestCase):
    def setUp(self):
        self.meta = {"valid_metrics": ALL_METRICS}

    def test_columns_are_the_shown_metric_columns(self):
        top = ct.FSTop(
            argparse.Namespace(id="admin", cluster="ceph", conffile=None, delay=10)
        )
        _, x_coord_map = top.top_line_and_coord()
        text_columns = (
            ct.MAIN_WINDOW_TOP_LINE_ITEMS_START + ct.MAIN_WINDOW_TOP_LINE_ITEMS_END
        )
        values = ct.client_values(metrics(), ct.MGR_STATS_COUNTERS, self.meta, (0, 0))
        self.assertEqual(set(values), set(x_coord_map) - set(text_columns))
        self.assertLessEqual({col for col, _ in ct.SORT_MENU}, set(values))

    def test_values(self):
        m = metrics(6 * MB, 9 * MB)
        m[ct.MGR_STATS_COUNTERS.index("CAP_HIT")] = [3, 1]
        m[ct.MGR_STATS_COUNTERS.index("OPENED_FILES")] = [12, 40]
        m[ct.MGR_STATS_COUNTERS.index("WRITE_IO_SIZES")] = [3, 9 * MB]
        values = ct.client_values(m, ct.MGR_STATS_COUNTERS, self.meta, (1.5, 2.5))
        self.assertEqual(values["CAP_HIT"], 75.0)
        self.assertEqual(values["OPENED_FILES"], 12)
        self.assertEqual(
            [values[c] for c in ("READ_IO_SIZES", "READ_IO_AVG", "READ_IO_SPEED")],
            [6.0, 6.0, 1.5],
        )
        self.assertEqual(
            [values[c] for c in ("WRITE_IO_SIZES", "WRITE_IO_AVG", "WRITE_IO_SPEED")],
            [9.0, 3.0, 2.5],
        )

    def test_unreported_metric_and_its_derived_columns_are_none(self):
        meta = {
            "valid_metrics": [
                m for m in ALL_METRICS if m not in ("cap_hit", "read_io_sizes")
            ]
        }
        values = ct.client_values(metrics(MB, MB), ct.MGR_STATS_COUNTERS, meta, (1, 1))
        none = {col for col, value in values.items() if value is None}
        self.assertEqual(
            none, {"CAP_HIT", "READ_IO_SIZES", "READ_IO_AVG", "READ_IO_SPEED"}
        )
        self.assertTrue(
            all(
                v is None
                for v in ct.client_values(
                    metrics(), ct.MGR_STATS_COUNTERS, {}, (0, 0)
                ).values()
            )
        )

    def test_follows_reported_counter_order(self):
        counters = list(reversed(ct.MGR_STATS_COUNTERS))
        m = metrics()
        m[ct.MGR_STATS_COUNTERS.index("OPENED_FILES")] = [12, 0]
        values = ct.client_values(list(reversed(m)), counters, self.meta, (0, 0))
        self.assertEqual(values["OPENED_FILES"], 12)


class RefreshClientsTest(unittest.TestCase):
    def test_rows_follow_the_sort_column(self):
        top = ct.FSTop(
            argparse.Namespace(id="admin", cluster="ceph", conffile=None, delay=10)
        )
        chit, ofiles = (
            ct.MGR_STATS_COUNTERS.index(c) for c in ("CAP_HIT", "OPENED_FILES")
        )
        clients = {}
        for i, (hits, files) in enumerate([(10, 3), (90, 1), (50, 2)], 1):
            clients[f"client.{i}"] = m = metrics()
            m[chit], m[ofiles] = [hits, 100 - hits], [files, 0]
        stats = {
            "global_counters": [c.lower() for c in ct.MGR_STATS_COUNTERS],
            "global_metrics": clients,
            "client_metadata": {c: {"valid_metrics": ALL_METRICS} for c in clients},
        }
        speeds = {c: (0.0, 0.0) for c in clients}
        _, x_coord_map = top.top_line_and_coord()
        x_client_id = x_coord_map[ct.FS_TOP_MAIN_WINDOW_COL_CLIENT_ID][0]
        for column, order in (
            ("CAP_HIT", ["2", "3", "1"]),
            ("OPENED_FILES", ["1", "3", "2"]),
        ):
            with self.subTest(column=column):
                top.sort_column = column
                top.mainw = mock.Mock()
                top.mainw.getyx.return_value = (0, 0)
                top.refresh_clients(x_coord_map, stats, speeds)
                drawn = {
                    call.args[0]: call.args[2]
                    for call in top.mainw.addnstr.call_args_list
                    if call.args[1] == x_client_id
                }
                self.assertEqual([drawn[y] for y in range(3)], order)


class SortClientsTest(unittest.TestCase):
    def test_highest_first_none_last_ties_in_order(self):
        values = {
            "client.1": {"CAP_HIT": 10.0},
            "client.2": {"CAP_HIT": None},
            "client.3": {"CAP_HIT": 90.0},
            "client.4": {"CAP_HIT": 0.0},
            "client.5": {"CAP_HIT": 10.0},
        }
        self.assertEqual(
            ct.sort_clients(values, "CAP_HIT"),
            ["client.3", "client.1", "client.5", "client.4", "client.2"],
        )

    def test_column_the_mgr_does_not_report_sorts_as_na(self):
        counters = [c for c in ct.MGR_STATS_COUNTERS if c != "STDEV_METADATA_LATENCY"]
        meta = {"valid_metrics": ALL_METRICS}
        values = {
            c: ct.client_values(metrics()[: len(counters)], counters, meta, (0, 0))
            for c in ("client.1", "client.2")
        }
        self.assertEqual(
            ct.sort_clients(values, "STDEV_METADATA_LATENCY"), ["client.1", "client.2"]
        )

    def test_no_clients(self):
        self.assertEqual(ct.sort_clients({}, "CAP_HIT"), [])

    def test_column_name(self):
        self.assertEqual(ct.sort_column_name("CAP_HIT"), "chit")
        self.assertEqual(ct.sort_column_name("READ_IO_AVG"), "raio")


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
