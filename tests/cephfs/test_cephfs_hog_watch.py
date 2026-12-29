"""Unit tests for cephfs-hog-watch."""

import argparse
import contextlib
import importlib.machinery
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import Future
from pathlib import Path
from unittest import mock

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SCRIPT = os.path.join(REPO_ROOT, "cephfs", "cephfs-hog-watch")
TEST_DATA = Path(REPO_ROOT, "tests", "cephfs", "test-data")  # captures

_loader = importlib.machinery.SourceFileLoader("cephfs_hog_watch", SCRIPT)
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
ct = importlib.util.module_from_spec(_spec)
_loader.exec_module(ct)

MB = 1024 * 1024
ALL_METRICS = [c.lower() for c in ct.MGR_STATS_COUNTERS]


def metrics(read_bytes=0, write_bytes=0, **pairs):
    """A global_metrics entry in MGR_STATS_COUNTERS order with the given IO byte totals,
    and pairs as {counter: pair}."""
    m = [[0, 0] for _ in ct.MGR_STATS_COUNTERS]
    m[ct.MGR_STATS_COUNTERS.index("READ_IO_SIZES")] = [1, read_bytes]
    m[ct.MGR_STATS_COUNTERS.index("WRITE_IO_SIZES")] = [1, write_bytes]
    for counter, pair in pairs.items():
        m[ct.MGR_STATS_COUNTERS.index(counter)] = pair
    return m


def value_series(*samples, duration=1.0):
    """calc_values() of one client through the metrics samples, an entry per sample."""
    state, out = {}, []
    for m in samples:
        r, state = ct.calc_values({"c": m}, state, duration)
        out.append(r["c"])
    return out


def values_after(prev, cur, duration=1.0):
    """calc_values() of one client going from metrics prev to cur."""
    return value_series(prev, cur, duration=duration)[-1]


def sample_values(m=None, **columns):
    """A client's calc_values() entry after two samples m (default metrics()), so of no
    change, with columns overridden."""
    m = metrics() if m is None else m
    return {**values_after(m, m), **columns}


def make_collector(id="admin"):
    """A Collector for --id id, not connected to a cluster."""
    return ct.Collector(id)


def mock_collector():
    """A mock Collector whose next_wait() is the live one's."""
    collector = mock.Mock()
    collector.next_wait.side_effect = lambda default: default
    return collector


def make_tui(delay=1, sort="caps_hit", filter_text=None, hidden=frozenset()):
    """A Tui for --delay delay, --sort sort, --filter filter_text and hidden columns,
    over a mock Collector and a Deriver."""
    return ct.Tui(
        argparse.Namespace(delay=delay, sort=sort, filter=filter_text, hidden=hidden),
        mock_collector(),
        ct.Deriver(ct.DEFAULT_MGR_STATS_PERIOD),
        threading.Event(),
    )


def make_batch(
    delay=1, sort="caps_hit", json=False, filter_text=None, hidden=frozenset()
):
    """A Batch for --delay delay, --sort sort, --json, --filter filter_text and hidden
    columns, over a mock Collector and a Deriver."""
    return ct.Batch(
        argparse.Namespace(
            delay=delay, sort=sort, json=json, filter=filter_text, hidden=hidden
        ),
        mock_collector(),
        ct.Deriver(ct.DEFAULT_MGR_STATS_PERIOD),
        threading.Event(),
    )


def raw_sample(stats, errors=(), clock=0.0):
    """A RawSample of stats at Unix time 1000."""
    return ct.RawSample(1000.0, clock, stats, errors)


def snapshot(client_metadata, values=None, errors=(), interval=None):
    """build_snapshot() of clients with client_metadata ({client_id: metadata}) and
    values ({client_id: calc_values() entry}, default sample_values() each)."""
    stats = {
        ct.GLOBAL_METRICS_KEY: dict.fromkeys(client_metadata, metrics()),
        ct.CLIENT_METADATA_KEY: client_metadata,
    }
    if values is None:
        values = dict.fromkeys(client_metadata, sample_values())
    return ct.build_snapshot(raw_sample(stats, errors), values, interval)


def session_meta(bits="0x000000000080ffff", **extra):
    """A 'session ls' client_metadata with the given metric feature_bits."""
    meta = {"hostname": "h1", "root": "/r", **extra}
    if bits is not None:
        meta["metric_spec"] = {"metric_flags": {"feature_bits": bits}}
    return meta


class CalcValuesTest(unittest.TestCase):
    def test_first_sample_has_no_rates_yet(self):
        r, state = ct.calc_values(
            {"client.1": metrics(5 * MB, 7 * MB, CAP_HIT=[9, 1])},
            {},
            1.0,
        )
        self.assertEqual(
            r["client.1"],
            {
                "READ_IO_SPEED": ct.PENDING,
                "WRITE_IO_SPEED": ct.PENDING,
                "READ_IO_OPS": ct.PENDING,
                "WRITE_IO_OPS": ct.PENDING,
                "METADATA_OPS": ct.PENDING,
                "CAP_HIT": ct.PENDING,
                "DENTRY_LEASE": ct.PENDING,
                "READ_IO_AVG": ct.PENDING,
                "WRITE_IO_AVG": ct.PENDING,
                "AVG_READ_LATENCY": ct.PENDING,
                "AVG_WRITE_LATENCY": ct.PENDING,
                "AVG_METADATA_LATENCY": ct.PENDING,
                "OPENED_FILES": 0,
                "PINNED_ICAPS": 0,
                "OPENED_INODES": 0,
                "TOTAL_INODES": 0,
                "READ_IO_SIZES": 5.0,
                "WRITE_IO_SIZES": 7.0,
            },
        )
        self.assertEqual(set(state), {"client.1"})

    def test_current_values_are_of_the_sample(self):
        values = sample_values(
            metrics(
                6 * MB,
                9 * MB,
                CAP_HIT=[3, 1],  # since session start: not shown
                OPENED_FILES=[12, 40],
                PINNED_ICAPS=[7, 0],
                OPENED_INODES=[5, 40],
            )
        )
        self.assertEqual(
            [
                values[c]
                for c in (
                    "OPENED_FILES",
                    "PINNED_ICAPS",
                    "OPENED_INODES",
                    "TOTAL_INODES",
                    "READ_IO_SIZES",
                    "WRITE_IO_SIZES",
                )
            ],
            [12, 7, 5, 40, 6.0, 9.0],
        )
        self.assertIs(values["CAP_HIT"], ct.IDLE)

    def test_total_inodes_is_signed(self):
        # the client sends a signed sum as u64
        for sent, shown in (
            (2**63 - 1, 2**63 - 1),
            (2**63, -(2**63)),
            (2**64 - 12465, -12465),
        ):
            with self.subTest(sent=sent):
                values = sample_values(metrics(OPENED_INODES=[5, sent]))
                self.assertEqual(values["TOTAL_INODES"], shown)

    def test_data_since_mount_is_held_over_a_lacking_report(self):
        series = value_series(
            metrics(READ_IO_SIZES=[4, 2 * MB]),
            metrics(READ_IO_SIZES=[0, 0]),
            metrics(READ_IO_SIZES=[5, 3 * MB]),
        )
        self.assertEqual([r["READ_IO_SIZES"] for r in series], [2.0, 2.0, 3.0])

    def test_rates_are_change_over_duration(self):
        prev = metrics(
            READ_IO_SIZES=[10, MB],
            WRITE_IO_SIZES=[20, 2 * MB],
            STDEV_METADATA_LATENCY=[5, 100],
        )
        cur = metrics(
            READ_IO_SIZES=[30, 5 * MB],
            WRITE_IO_SIZES=[24, 8 * MB],
            STDEV_METADATA_LATENCY=[9, 107],
        )
        r = values_after(prev, cur, 2.0)
        self.assertEqual(
            [
                r[c]
                for c in (
                    "READ_IO_SPEED",
                    "WRITE_IO_SPEED",
                    "READ_IO_OPS",
                    "WRITE_IO_OPS",
                    "METADATA_OPS",
                )
            ],
            [2.0, 3.0, 10.0, 2.0, 3.5],
        )

    def test_hit_perc_is_of_the_change_not_since_session_start(self):
        prev = metrics(CAP_HIT=[900, 100], DENTRY_LEASE=[50, 1])
        cur = metrics(CAP_HIT=[910, 130], DENTRY_LEASE=[51, 1])
        r = values_after(prev, cur)
        self.assertEqual((r["CAP_HIT"], r["DENTRY_LEASE"]), (25.0, 100.0))

    def test_no_lookups_is_idle_and_all_misses_is_zero(self):
        prev = metrics(CAP_HIT=[900, 100], DENTRY_LEASE=[50, 1])
        cur = metrics(CAP_HIT=[900, 100], DENTRY_LEASE=[50, 5])
        r = values_after(prev, cur)
        self.assertEqual((r["CAP_HIT"], r["DENTRY_LEASE"]), (ct.IDLE, 0.0))

    def test_zero_totals_keep_the_previous_totals_and_value(self):
        # mgr/stats alternates cap_hit between a client's totals and [0, 0]
        series = value_series(
            *(
                metrics(CAP_HIT=pair)
                for pair in ([900, 100], [920, 100], [0, 0], [930, 130])
            )
        )
        self.assertEqual(
            [r["CAP_HIT"] for r in series], [ct.PENDING, 100.0, 100.0, 25.0]
        )

    def test_a_held_zero_stays_zero(self):
        # all misses is 0.0, not IDLE, and a lacking report must not turn it into IDLE
        series = value_series(
            *(
                metrics(CAP_HIT=pair)
                for pair in ([900, 100], [900, 120], [0, 0], [900, 125])
            )
        )
        self.assertEqual([r["CAP_HIT"] for r in series], [ct.PENDING, 0.0, 0.0, 0.0])

    def test_a_column_keeps_its_value_while_one_of_its_counters_lacks_a_report(self):
        series = value_series(
            metrics(READ_LATENCY=[1, 0], STDEV_READ_LATENCY=[0, 10]),
            metrics(READ_LATENCY=[2, 0], STDEV_READ_LATENCY=[0, 20]),
            metrics(READ_LATENCY=[0, 0], STDEV_READ_LATENCY=[0, 30]),
            # the sum's change spans two updates, as does the op count's
            metrics(READ_LATENCY=[4, 0], STDEV_READ_LATENCY=[0, 40]),
        )
        self.assertEqual(
            [r["AVG_READ_LATENCY"] for r in series], [ct.PENDING, 100.0, 100.0, 200.0]
        )

    def test_a_pair_starts_over_as_a_whole(self):
        # read ops going down restarts the [ops, bytes] pair, bytes too
        r = values_after(
            metrics(READ_IO_SIZES=[5, MB]), metrics(READ_IO_SIZES=[2, 3 * MB])
        )
        self.assertEqual((r["READ_IO_SPEED"], r["READ_IO_OPS"]), (0.0, 0.0))

    def test_first_nonzero_totals_are_a_start_not_a_change(self):
        series = value_series(
            *(metrics(CAP_HIT=pair) for pair in ([0, 0], [900, 100], [910, 130]))
        )
        self.assertEqual([r["CAP_HIT"] for r in series], [ct.PENDING, ct.PENDING, 25.0])

    def test_pending_is_a_word_in_the_table(self):
        # not blank: that reads as a fault, and shifts columns split on whitespace
        self.assertEqual(ct.cell_text(ct.PENDING), "wait")

    def test_counters_all_zero_in_two_samples_are_no_change(self):
        # a client that never reads: 0 reads/s, not unknown for good
        first, second = value_series(*[metrics(READ_IO_SIZES=[0, 0])] * 2)
        self.assertIs(first["READ_IO_OPS"], ct.PENDING)
        self.assertEqual(second["READ_IO_OPS"], 0.0)
        self.assertIs(second["READ_IO_AVG"], ct.IDLE)

    def test_a_lacking_report_does_not_make_a_pending_value_known(self):
        series = value_series(
            *(metrics(CAP_HIT=pair) for pair in ([900, 100], [0, 0], [910, 130]))
        )
        self.assertEqual([r["CAP_HIT"] for r in series], [ct.PENDING, ct.PENDING, 25.0])

    def test_totals_that_go_down_start_over(self):
        series = value_series(
            metrics(MB, MB, CAP_HIT=[900, 100]),
            metrics(MB // 2, 2 * MB, CAP_HIT=[5, 1]),
            metrics(MB, 3 * MB, CAP_HIT=[8, 1]),
        )
        self.assertEqual(
            [(r["READ_IO_SPEED"], r["WRITE_IO_SPEED"], r["CAP_HIT"]) for r in series],
            [(ct.PENDING,) * 3, (0.0, 1.0, ct.IDLE), (0.5, 1.0, 100.0)],
        )

    def test_stdev_sum_of_squares_is_ignored(self):
        # the sum of squares in stdev_metadata_latency can wrap; only its count is used
        r = values_after(
            metrics(STDEV_METADATA_LATENCY=[2**63, 10]),
            metrics(STDEV_METADATA_LATENCY=[5, 14]),
        )
        self.assertEqual(r["METADATA_OPS"], 4.0)

    def test_latency_is_the_change_in_sum_over_the_change_in_ops(self):
        # *_latency is a [sec, nsec] sum; stdev_*_latency[1] counts its ops
        r = values_after(
            metrics(READ_LATENCY=[3, 0], STDEV_READ_LATENCY=[0, 10]),
            metrics(READ_LATENCY=[3, 500_000_000], STDEV_READ_LATENCY=[0, 15]),
        )
        self.assertEqual(r["AVG_READ_LATENCY"], 100.0)

    def test_latency_sum_whose_nsec_rolls_over_did_not_go_down(self):
        # [0 s, 0.9 s] -> [1 s, 0.1 s] is +0.2 s, not a restart
        r = values_after(
            metrics(METADATA_LATENCY=[0, 900_000_000], STDEV_METADATA_LATENCY=[0, 6]),
            metrics(METADATA_LATENCY=[1, 100_000_000], STDEV_METADATA_LATENCY=[0, 10]),
        )
        self.assertEqual(r["AVG_METADATA_LATENCY"], 50.0)

    def test_every_client_advances_so_none_spikes_when_it_comes_into_view(self):
        clients = {f"client.{i}": metrics(i * MB, 0) for i in range(100)}
        _, state = ct.calc_values(clients, {}, 1.0)
        self.assertEqual(set(state), set(clients))

    def test_departed_clients_are_dropped(self):
        _, state = ct.calc_values({"client.1": metrics()}, {}, 1.0)
        _, state = ct.calc_values({"client.2": metrics()}, state, 1.0)
        self.assertEqual(set(state), {"client.2"})


class NormaliseMetricsTest(unittest.TestCase):
    def test_pairs_become_the_values_columns_read(self):
        m = ct.normalise_metrics(
            metrics(
                READ_LATENCY=[2, 5],
                STDEV_READ_LATENCY=[2**64 - 1, 7],
                OPENED_INODES=[3, 2**64 - 4],
                AVG_READ_LATENCY=[1, 1],
                CAP_HIT=[9, 1],
            )
        )
        self.assertEqual(m["READ_LATENCY"], (2_000_000_005,))
        self.assertEqual(m["STDEV_READ_LATENCY"], (7,))
        self.assertEqual(m["OPENED_INODES"], (3, -4))
        self.assertEqual(m["AVG_READ_LATENCY"], ())
        self.assertEqual(m["CAP_HIT"], (9, 1))

    def test_names_match_values(self):
        m = ct.normalise_metrics(metrics())
        for counter, (names, _) in ct.NORMALISED.items():
            with self.subTest(counter=counter):
                self.assertEqual(len(m[counter]), len(names))

    def test_in_counter_order(self):
        self.assertEqual(list(ct.NORMALISED), ct.MGR_STATS_COUNTERS)


class UpdateValuesTest(unittest.TestCase):
    def setUp(self):
        self.deriver = ct.Deriver(ct.DEFAULT_MGR_STATS_PERIOD)

    def values(self, at, write_bytes, cap_hit=(1, 1)):
        # nonzero totals: calc_values() takes all-zero totals for a lacking report
        m = metrics(0, MB + write_bytes, CAP_HIT=list(cap_hit))
        stats = {
            ct.GLOBAL_COUNTERS_KEY: ALL_METRICS,
            ct.GLOBAL_METRICS_KEY: {"client.1": m},
        }
        return self.deriver.update_values(stats, at)[0]["client.1"]

    def speeds(self, at, write_bytes):
        return self.values(at, write_bytes)["WRITE_IO_SPEED"]

    def test_speed_is_held_between_mgr_updates(self):
        # mgr/stats updates every 5s (the default period), polled every second
        self.assertIs(self.speeds(0, 0), ct.PENDING)  # startup sample
        self.assertIs(self.speeds(1, 0), ct.PENDING)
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

    def test_hit_perc_goes_idle_when_updates_stop(self):
        self.values(0, 0)
        self.assertEqual(self.values(2, 0, (4, 2))["CAP_HIT"], 75.0)
        self.assertEqual(self.values(12, 0, (4, 2))["CAP_HIT"], 75.0)
        self.assertIs(self.values(13, 0, (4, 2))["CAP_HIT"], ct.IDLE)

    def test_change_after_idle_counts_one_period_and_goes_stale_on_time(self):
        self.speeds(0, 0)
        for t in range(2, 62):
            self.speeds(t, MB)
        self.assertEqual(self.speeds(62, 51 * MB), 10.0)  # not 50 MB over 60s
        self.assertEqual(self.speeds(72, 51 * MB), 10.0)
        self.assertEqual(self.speeds(73, 51 * MB), 0.0)

    def test_divides_by_mgr_stats_period(self):
        self.deriver.mgr_stats_period = 2
        self.speeds(0, 0)
        self.assertEqual(self.speeds(1, 10 * MB), 5.0)

    def test_refresh_longer_than_period_divides_by_time_since_last_query(self):
        # -d 10 over 5s mgr updates: each sample holds two updates of 10 MB/s
        self.speeds(0, 0)
        self.assertEqual(self.speeds(10, 100 * MB), 10.0)
        self.assertEqual(self.speeds(20, 200 * MB), 10.0)

    def interval(self, at, write_bytes):
        stats = {ct.GLOBAL_METRICS_KEY: {"client.1": metrics(0, MB + write_bytes)}}
        return self.deriver.update_values(stats, at)[1]

    def test_interval_is_of_the_values_returned(self):
        self.assertIsNone(self.interval(0, 0))  # nothing to change from yet
        self.assertIsNone(self.interval(1, 0))  # the same sample: the same values
        self.assertEqual(self.interval(2, MB), 5)  # at least one mgr period
        self.assertEqual(self.interval(3, MB), 5)
        self.assertEqual(self.interval(20, 2 * MB), 17)  # since the query at 3
        # stale: no change for two periods
        self.assertEqual(self.interval(39, 2 * MB), ct.DEFAULT_MGR_STATS_PERIOD)


class AwaitingClientsTest(unittest.TestCase):
    def awaiting(self, *samples):
        """awaiting_clients() of samples (clock, has clients, silent ranks), with a 5 s
        mgr_stats_period."""
        deriver = ct.Deriver(5)
        return [
            deriver.awaiting_clients(
                ct.RawSample(
                    0.0,
                    clock,
                    {ct.GLOBAL_METRICS_KEY: {"client.1": []} if clients else {}},
                    (),
                    silent,
                )
            )
            for clock, clients, silent in samples
        ]

    def test_cold_start_waits_for_every_rank(self):
        # as seen live: rank 0 alone in the first mgr update, all ranks in the next
        self.assertEqual(
            self.awaiting(
                (1, False, (0, 1, 2)),
                (6, True, (1, 2)),
                (11, True, (1, 2)),
                (12, True, ()),
                (17, True, (1,)),  # e.g. failed over since: not waited for again
            ),
            [True, True, True, False, False],
        )

    def test_rank_that_stays_silent_is_waited_for_two_periods(self):
        self.assertEqual(
            self.awaiting(
                (1, False, (0, 1)), (6, True, (1,)), (15, True, (1,)), (16, True, (1,))
            ),
            [True, True, True, False],
        )

    def test_warm_start_does_not_wait(self):
        self.assertEqual(self.awaiting((1, True, (1,)), (2, True, (1,))), [False] * 2)

    def test_first_clients_after_the_wait_ended_show_at_once(self):
        self.assertEqual(
            self.awaiting((0, False, (0,)), (10, False, (0,)), (20, True, (1,))),
            [True, False, False],
        )


class ReadMgrStatsPeriodTest(unittest.TestCase):
    def period(self, **mon_command):
        app = make_collector()
        app.rados = mock.Mock()
        app.rados.mon_command.configure_mock(**mon_command)
        return app.read_mgr_stats_period()

    def test_reads_config(self):
        self.assertEqual(self.period(return_value=(0, b"2\n", "")), 2)

    def test_falls_back_to_default(self):
        default = ct.DEFAULT_MGR_STATS_PERIOD
        self.assertEqual(self.period(return_value=(-13, b"", "denied")), default)
        self.assertEqual(self.period(return_value=(0, b"junk", "")), default)
        self.assertEqual(self.period(return_value=(0, b"0", "")), default)
        self.assertEqual(self.period(side_effect=ct.rados.Error("down")), default)


class InitTest(unittest.TestCase):
    def init(self, ceph_conf, conf_error=None):
        """Collector.connect() with CEPH_CONF=ceph_conf (unset if None), stopped at
        rados connect();
        returns the Rados mock and the error."""
        app = make_collector()
        env = {k: v for k, v in os.environ.items() if k != "CEPH_CONF"}
        if ceph_conf is not None:
            env["CEPH_CONF"] = ceph_conf
        with (
            mock.patch.dict(os.environ, env, clear=True),
            mock.patch.object(ct.rados, "Rados") as rados_cls,
        ):
            r = rados_cls.return_value
            r.conf_read_file.side_effect = conf_error
            r.connect.side_effect = ct.rados.Error("down")
            with self.assertRaises(ct.ToolError) as cm:
                app.connect()
        return r, str(cm.exception)

    def test_bounds_mon_and_mgr_commands(self):
        r, _ = self.init(None)
        r.conf_set.assert_called_once_with(
            "rados_mon_op_timeout", str(ct.COMMAND_TIMEOUT)
        )

    def test_reads_the_config_once_by_default_search(self):
        r, err = self.init("/etc/ceph/ceph2.conf")
        r.conf_read_file.assert_called_once_with()
        self.assertEqual(err, "error connecting to cluster: down")

    def test_config_error_names_the_file(self):
        _, err = self.init("/x.conf", conf_error=ct.rados.Error("nope"))
        self.assertEqual(err, "error reading config file /x.conf: nope")
        _, err = self.init(None, conf_error=ct.rados.Error("nope"))
        self.assertEqual(err, "error reading config file /etc/ceph/ceph.conf: nope")


class JsonCommandTest(unittest.TestCase):
    def test_sends_json_format_and_parses_answer(self):
        send = mock.Mock(return_value=(0, b'{"a": 1}', ""))
        self.assertEqual(ct.json_command(send, prefix="fs dump"), {"a": 1})
        self.assertEqual(
            ct.json.loads(send.call_args.args[0]),
            {"prefix": "fs dump", "format": "json"},
        )

    def test_failures_raise_with_prefix_and_reason(self):
        for send, reason in (
            (mock.Mock(return_value=(-13, b"", "denied")), "denied"),
            (mock.Mock(return_value=(-13, b"", "")), os.strerror(13)),
            (mock.Mock(side_effect=ct.rados.Error("down")), "down"),
        ):
            with (
                self.subTest(reason=reason),
                self.assertRaisesRegex(
                    ct.CommandError, f"^'fs dump' failed: {reason}$"
                ),
            ):
                ct.json_command(send, prefix="fs dump")

    def test_answer_that_is_not_json_is_a_command_error(self):
        # e.g. the empty answer of an mgr failing over
        send = mock.Mock(return_value=(0, b"", ""))
        with self.assertRaisesRegex(ct.CommandError, "^'fs dump' failed: answer is"):
            ct.json_command(send, prefix="fs dump")


def perf_stats(**overrides):
    """A valid 'fs perf stats' answer with one client, with top-level keys overridden."""
    return {
        "version": ct.MGR_STATS_VERSION,
        "global_counters": [c.lower() for c in ct.MGR_STATS_COUNTERS],
        "global_metrics": {"client.1": metrics()},
        "client_metadata": {"client.1": {}},
        **overrides,
    }


class CheckPerfStatsTest(unittest.TestCase):
    def test_valid_answer_passes(self):
        ct.check_perf_stats(perf_stats())

    def test_incompatible_answers_raise(self):
        counters = [c.lower() for c in ct.MGR_STATS_COUNTERS]
        for what, stats in (
            ("not an object", []),
            ("version", perf_stats(version=3)),
            ("counters not a list", perf_stats(global_counters={})),
            ("counters reordered", perf_stats(global_counters=counters[::-1])),
            ("metrics not an object", perf_stats(global_metrics=[])),
            ("metrics short", perf_stats(global_metrics={"client.1": [[0, 0]]})),
            ("not a pair", perf_stats(global_metrics={"client.1": [[0]] * 16})),
            ("not ints", perf_stats(global_metrics={"client.1": [["0", 0]] * 16})),
            ("metadata not an object", perf_stats(client_metadata={"client.1": []})),
        ):
            with (
                self.subTest(what),
                self.assertRaisesRegex(ct.ToolError, "incompatible 'fs perf stats'"),
            ):
                ct.check_perf_stats(stats)

    def test_every_query_is_checked(self):
        app = make_collector()
        app.rados = mock.Mock()
        app.rados.mgr_command.return_value = (
            0,
            ct.json.dumps(perf_stats(version=3)).encode(),
            "",
        )
        with self.assertRaisesRegex(ct.ToolError, "version 3, expected 1"):
            app.perf_stats_query()

    def test_version_2_is_flattened(self):
        # v17.2.6 nests clients under each file system name
        v2 = perf_stats(
            version=2,
            global_metrics={
                "a": {"client.1": metrics()},
                "b": {"client.2": metrics()},
            },
            client_metadata={"a": {"client.1": {}}, "b": {"client.2": {"IP": "x"}}},
        )
        app = make_collector()
        app.rados = mock.Mock()
        app.rados.mgr_command.return_value = (0, ct.json.dumps(v2).encode(), "")
        self.assertEqual(
            app.perf_stats_query(),
            perf_stats(
                global_metrics={"client.1": metrics(), "client.2": metrics()},
                client_metadata={"client.1": {}, "client.2": {"IP": "x"}},
            ),
        )

    def test_version_2_not_nested_by_file_system_raises(self):
        with self.assertRaisesRegex(ct.ToolError, "incompatible 'fs perf stats'"):
            ct.check_perf_stats(ct.v1_perf_stats(perf_stats(version=2)))

    def test_version_1_is_kept(self):
        self.assertEqual(ct.v1_perf_stats(perf_stats()), perf_stats())


class CheckSessionLsTest(unittest.TestCase):
    def test_valid_answers_pass(self):
        ct.check_session_ls([])
        ct.check_session_ls([{"id": 1, "client_metadata": session_meta()}])
        # clients that predate metrics send no metric_spec
        ct.check_session_ls([{"id": 1, "client_metadata": session_meta(None)}])

    def test_incompatible_answers_raise(self):
        for what, sessions in (
            ("not a list", {}),
            ("not an object", [1]),
            ("id not int", [{"id": "1", "client_metadata": {}}]),
            ("no client_metadata", [{"id": 1}]),
            ("metric_spec", [{"id": 1, "client_metadata": {"metric_spec": []}}]),
            ("feature_bits", [{"id": 1, "client_metadata": session_meta(5)}]),
        ):
            with (
                self.subTest(what),
                self.assertRaisesRegex(ct.ToolError, "incompatible MDS 'session ls'"),
            ):
                ct.check_session_ls(sessions)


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
        app = make_tui(delay=10)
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
                app.exit_ev.set()
                return -1
            key, waited = events.pop(0)
            now[0] += waited
            return key

        app.stdscr = mock.Mock()
        app.stdscr.getch.side_effect = getch
        stats = {ct.GLOBAL_METRICS_KEY: {"client.1": []}}
        with (
            mock.patch.object(ct.time, "monotonic", lambda: now[0]),
            mock.patch.object(
                app.collector, "collect", return_value=raw_sample(stats)
            ) as query,
            mock.patch.object(app.deriver, "snapshot", return_value={}) as derive,
            mock.patch.object(app, "draw") as draw,
            mock.patch.object(
                c, "getmouse", return_value=(0, 1, 2, 0, ct.BUTTON5_PRESSED)
            ),
        ):
            app.run_display()
        self.assertEqual(query.call_count, 2)
        self.assertEqual(derive.call_count, 2)
        self.assertEqual(
            [call.args[1] for call in draw.call_args_list],
            [-1, c.KEY_DOWN, c.KEY_NPAGE, ct.WHEEL_DOWN, -1, c.KEY_RESIZE],
        )
        self.assertEqual(
            [call.args[2] for call in draw.call_args_list],
            [True, False, False, False, True, False],
        )
        # getch waits only until the next query is due
        self.assertEqual(
            [call.args[0] for call in app.stdscr.timeout.call_args_list],
            [10000, 9000, 7000, 6000, 10000, 9000],
        )


class RunDisplayQueryTest(unittest.TestCase):
    NONE = "none"

    def run_display(self, *answers):
        """run_display() over perf_stats_query() answers, a query per getch(): n is a
        sample with a client, derived as n; NONE a sample with no clients; an exception is
        raised. Return the Tui and the (snapshot, fresh) of each draw."""
        app = make_tui(delay=7)
        app.stdscr = mock.Mock()
        answers = list(answers)
        now = [1000.0]  # advanced by each getch() to its timeout

        def query():
            answer = answers.pop(0)
            if not answers:
                app.exit_ev.set()
            if isinstance(answer, Exception):
                raise answer
            clients = {} if answer == self.NONE else {"client.1": []}
            return raw_sample(
                {"n": answer, ct.GLOBAL_METRICS_KEY: clients}, clock=now[0]
            )

        def getch():
            now[0] += app.stdscr.timeout.call_args.args[0] / 1000
            return -1

        app.stdscr.getch.side_effect = getch
        with (
            mock.patch.object(ct.time, "monotonic", lambda: now[0]),
            mock.patch.object(app.collector, "collect", side_effect=query),
            mock.patch.object(
                app.deriver, "snapshot", side_effect=lambda r: r.stats["n"]
            ),
            mock.patch.object(app, "draw") as draw,
        ):
            app.run_display()
        return app, [(call.args[0], call.args[2]) for call in draw.call_args_list]

    def waits(self, app):
        """The seconds each getch() waited."""
        return [call.args[0] / 1000 for call in app.stdscr.timeout.call_args_list]

    def test_first_sample_without_clients_is_asked_again_until_it_has_some(self):
        app, drawn = self.run_display(self.NONE, self.NONE, 1, 2)
        self.assertEqual(drawn, [(None, True), (None, True), (1, True), (2, True)])
        self.assertEqual(self.waits(app), [ct.EMPTY_FIRST_SAMPLE_RETRY] * 2 + [7] * 2)

    def test_no_clients_shows_after_two_mgr_periods(self):
        retries = int(2 * ct.DEFAULT_MGR_STATS_PERIOD / ct.EMPTY_FIRST_SAMPLE_RETRY)
        app, drawn = self.run_display(*[self.NONE] * (retries + 1))
        self.assertEqual(drawn, [(None, True)] * retries + [(self.NONE, True)])
        self.assertEqual(self.waits(app), [ct.EMPTY_FIRST_SAMPLE_RETRY] * retries + [7])

    def test_later_samples_without_clients_show_at_once(self):
        app, drawn = self.run_display(1, self.NONE)
        self.assertEqual(drawn, [(1, True), (self.NONE, True)])
        self.assertEqual(self.waits(app), [7, 7])

    def test_failed_query_before_any_clients_ends_the_tool(self):
        with self.assertRaisesRegex(ct.CommandError, "down"):
            self.run_display(self.NONE, ct.CommandError("down"))

    def test_failed_query_keeps_the_last_sample_and_shows_why(self):
        down = ct.CommandError("'fs perf stats' failed: Connection timed out")
        app, drawn = self.run_display(1, down)
        self.assertEqual(drawn, [(1, True), (1, False)])
        self.assertEqual(
            app.query_error,
            "'fs perf stats' failed: Connection timed out (showing the last sample)",
        )

    def test_next_good_query_clears_the_error(self):
        down = ct.CommandError("down")
        app, drawn = self.run_display(1, down, 2)
        self.assertEqual(drawn[-1], (2, True))
        self.assertIsNone(app.query_error)

    def test_failed_first_query_ends_the_tool(self):
        with self.assertRaisesRegex(ct.CommandError, "denied"):
            self.run_display(ct.CommandError("denied"))

    def test_incompatible_answer_ends_the_tool(self):
        with self.assertRaisesRegex(ct.ToolError, "incompatible"):
            self.run_display(1, ct.ToolError("incompatible"))


class DrawTest(unittest.TestCase):
    def draw(self, key, fresh, height=24):
        """Draw with a built table; return the table_size draw_screen() saw, or False if
        it was not called, and whether the table was shown."""
        app = make_tui()
        app.height, app.table_size, app.heading_height = height, (10, 10), 3
        seen = []
        with (
            mock.patch.object(
                app, "draw_screen", side_effect=lambda *_: seen.append(app.table_size)
            ),
            mock.patch.object(app, "show_table") as show,
            mock.patch.object(ct.curses, "doupdate"),
        ):
            app.draw({}, key, fresh)
        return (seen[0] if seen else False), show.called

    def test_scroll_key_only_moves_the_view(self):
        self.assertEqual(self.draw(ct.curses.KEY_DOWN, fresh=False), (False, True))

    def test_fresh_sample_rebuilds_the_table(self):
        self.assertEqual(self.draw(ct.curses.KEY_DOWN, fresh=True)[0], None)

    def test_other_keys_redraw_around_the_built_table(self):
        # building every row is slow on a large cluster; resize and menu keys need not
        for key in (ct.curses.KEY_RESIZE, ord("q"), ord("x"), -1):
            with self.subTest(key=key):
                self.assertEqual(self.draw(key, fresh=False), ((10, 10), True))

    def test_no_table_in_a_terminal_too_short_for_it(self):
        # the first row is below the header and a 3-line heading
        fits = ct.HEADER_LINES + 3 + 1
        for height, shown in ((3, False), (fits - 1, False), (fits, True)):
            with self.subTest(height=height):
                drawn = self.draw(ct.curses.KEY_RESIZE, fresh=False, height=height)
                self.assertEqual(drawn[1], shown)


class ShowTableTest(unittest.TestCase):
    def test_rows_are_shown_below_every_heading_line(self):
        app = make_tui()
        app.height, app.width = 24, 80
        app.heading_height, app.table_size = 3, (100, 200)
        app.heading_pad, app.rows_pad = mock.Mock(), mock.Mock()
        app.show_table(ct.curses.KEY_NPAGE)
        top = ct.HEADER_LINES
        app.heading_pad.noutrefresh.assert_called_once_with(0, 0, top, 0, top + 2, 78)
        # a page is the 19 rows that fit
        app.rows_pad.noutrefresh.assert_called_once_with(19, 0, top + 3, 0, 23, 78)


class DrawScreenTest(unittest.TestCase):
    def draw_screen(self, table_size, snapshot):
        app = make_tui()
        app.stdscr = mock.Mock()
        app.stdscr.getmaxyx.return_value = (24, 80)
        app.table_size = table_size
        with (
            mock.patch.object(ct.curses, "newwin"),
            mock.patch.object(app, "draw_header"),
            mock.patch.object(app, "build_table") as build,
        ):
            app.draw_screen(snapshot, -1)
        return build.called

    def test_builds_the_table_only_if_not_built(self):
        self.assertTrue(self.draw_screen(None, {}))
        self.assertFalse(self.draw_screen((10, 10), {}))

    def test_no_table_before_the_first_snapshot(self):
        self.assertFalse(self.draw_screen(None, None))


class RefreshHeaderTest(unittest.TestCase):
    def test_header_fills_its_lines_starting_with_client_counts(self):
        app = make_tui()
        app.width, app.header = 80, mock.MagicMock()
        app.draw_header(
            snapshot(
                {
                    "client.1": {"kernel_version": "4.19"},
                    "client.2": {"mount_point": "/mnt"},
                    "client.3": {},
                }
            )
        )
        lines = [c.args[:3] for c in app.header.addnstr.call_args_list]
        self.assertEqual([y for y, _, _ in lines], list(range(ct.HEADER_LINES)))
        self.assertTrue(
            lines[0][2].startswith("Client(s): 3 - 1 FUSE, 1 kclient, 1 libcephfs")
        )

    def test_header_says_what_it_waits_for_before_the_first_snapshot(self):
        app = make_tui()
        app.width, app.header = 80, mock.MagicMock()
        app.deriver.mgr_stats_period = 2
        app.draw_header(None)
        lines = [c.args[2] for c in app.header.addnstr.call_args_list]
        self.assertEqual(
            lines[0], "Waiting for the first client stats from the MDSes (about 2-4 s)"
        )
        self.assertIn("q - quit", lines[1])
        self.assertTrue(
            app.header.addnstr.call_args_list[0].args[4] & ct.curses.A_BLINK
        )
        app.query_error = "end of the capture"
        app.draw_header(None)
        line = app.header.addnstr.call_args_list[2].args
        self.assertEqual((line[2], line[4]), ("end of the capture", ct.curses.A_NORMAL))

    def test_header_shows_query_and_mds_errors(self):
        app = make_tui()
        app.width, app.header = 200, mock.MagicMock()
        app.query_error = "mgr down"
        app.draw_header(snapshot({}, errors=("mds slow",)))
        self.assertTrue(
            app.header.addnstr.call_args_list[0]
            .args[2]
            .endswith(" - mgr down - mds slow")
        )


class SortMenuKeysTest(unittest.TestCase):
    def setUp(self):
        self.app = make_tui(delay=10)

    def press(self, *keys):
        for key in keys:
            self.app.handle_sort_key(key)

    def test_defaults_to_cap_hit(self):
        self.assertEqual(self.app.sort_column, "CAP_HIT")
        self.assertIsNone(self.app.sort_row)

    def test_sort_option_picks_the_column_by_name(self):
        self.assertEqual(make_tui(sort="read_speed").sort_column, "READ_IO_SPEED")

    def test_only_s_opens_the_menu_at_the_current_column(self):
        c = ct.curses
        self.press(c.KEY_DOWN, ord("q"), c.KEY_ENTER, -1)
        self.assertIsNone(self.app.sort_row)
        self.app.sort_column = "WRITE_IO_SPEED"
        self.press(ord("s"))
        self.assertEqual(ct.COLUMN_KEYS[self.app.sort_row], "WRITE_IO_SPEED")

    def test_enter_sorts_by_the_selected_column_and_scrolls_to_the_top(self):
        self.app.voff = 40
        self.press(ord("s"), ct.curses.KEY_DOWN, ct.curses.KEY_DOWN, ord("\n"))
        self.assertEqual(self.app.sort_column, "OPENED_FILES")
        self.assertIsNone(self.app.sort_row)
        self.assertEqual(self.app.voff, 0)

    def test_enter_drops_the_table_built_in_the_old_order(self):
        self.app.table_size = (10, 10)
        self.press(ord("s"), ct.curses.KEY_ENTER)
        self.assertIsNone(self.app.table_size)

    def test_escape_keeps_the_built_table(self):
        self.app.table_size = (10, 10)
        self.press(ord("s"), ct.curses.KEY_DOWN, ord("q"))
        self.assertEqual(self.app.table_size, (10, 10))

    def test_q_and_esc_close_without_changing_the_sort(self):
        for key in ct.QUIT_KEYS:
            self.app.voff = 40
            self.press(ord("s"), ct.curses.KEY_DOWN, key)
            self.assertEqual(self.app.sort_column, "CAP_HIT")
            self.assertIsNone(self.app.sort_row)
            self.assertEqual(self.app.voff, 40)

    def test_selection_stays_in_the_menu(self):
        c = ct.curses
        self.press(ord("s"), c.KEY_UP)
        self.assertEqual(self.app.sort_row, 0)
        self.press(c.KEY_NPAGE, ct.WHEEL_DOWN)
        self.assertEqual(self.app.sort_row, len(ct.COLUMNS) - 1)

    def run_keys(self, *keys):
        """Run run_display() on keys; return how many keys were left unread."""
        keys = list(keys)
        app = self.app
        app.stdscr = mock.Mock()
        app.stdscr.getch.side_effect = lambda: (
            keys.pop(0) if keys else app.exit_ev.set()
        )
        stats = {ct.GLOBAL_METRICS_KEY: {"client.1": []}}
        with (
            mock.patch.object(app.collector, "collect", return_value=raw_sample(stats)),
            mock.patch.object(app.deriver, "snapshot", return_value={}),
            mock.patch.object(app, "draw"),
        ):
            app.run_display()
        return len(keys)

    def test_quit_keys_quit_from_the_table_but_close_the_menu_first(self):
        for key in ct.QUIT_KEYS:
            self.assertEqual(self.run_keys(key, ord("s")), 1)
            self.assertEqual(self.run_keys(ord("s"), key, key, ord("s")), 1)
            self.assertIsNone(self.app.sort_row)

    def test_run_display_feeds_keys_to_the_menu_and_draws_it(self):
        keys = [ord("s"), ct.curses.KEY_DOWN]
        app = self.app
        app.stdscr = mock.Mock()
        app.stdscr.getch.side_effect = lambda: (
            keys.pop(0) if keys else app.exit_ev.set()
        )
        stats = {ct.GLOBAL_METRICS_KEY: {"client.1": []}}
        with (
            mock.patch.object(app.collector, "collect", return_value=raw_sample(stats)),
            mock.patch.object(app.deriver, "snapshot", return_value={}),
            mock.patch.object(app, "draw_sort_menu") as menu,
            mock.patch.object(app, "draw_screen") as screen,
            mock.patch.object(ct.curses, "doupdate"),
        ):
            app.run_display()
        self.assertEqual(app.sort_row, 1)
        # the table before 's'; the menu, not the table, after it
        self.assertEqual(screen.call_count, 1)
        self.assertEqual(menu.call_count, 2)


class ColumnMenuTest(unittest.TestCase):
    def setUp(self):
        self.app = make_tui(delay=10)

    def press(self, *keys):
        for key in keys:
            self.app.handle_column_key(key)

    def open_menu(self):
        self.app.column_row = 0

    def test_space_toggles_the_selected_column_and_drops_the_built_table(self):
        self.open_menu()
        self.app.table_size = (10, 10)
        self.press(ct.curses.KEY_DOWN, ord(" "))
        self.assertEqual(self.app.hidden, {"DENTRY_LEASE"})
        self.assertIsNone(self.app.table_size)
        self.press(ord(" "))
        self.assertEqual(self.app.hidden, set())

    def test_toggling_leaves_the_options_alone(self):
        hidden = frozenset({ct.COL_MOUNT_ROOT})
        app = make_tui(hidden=hidden)
        app.column_row = len(ct.SELECTABLE_COLUMNS) - 1
        app.handle_column_key(ord(" "))
        self.assertEqual(app.hidden, set())
        self.assertEqual(hidden, {ct.COL_MOUNT_ROOT})

    def test_selection_stays_in_the_menu(self):
        self.open_menu()
        self.press(ct.curses.KEY_UP)
        self.assertEqual(self.app.column_row, 0)
        self.press(ct.curses.KEY_NPAGE, ct.WHEEL_DOWN)
        self.assertEqual(self.app.column_row, len(ct.SELECTABLE_COLUMNS) - 1)

    def test_enter_and_quit_keys_close_it(self):
        for key in (*ct.ENTER_KEYS, *ct.QUIT_KEYS):
            self.open_menu()
            self.press(key)
            self.assertIsNone(self.app.column_row)

    def run_keys(self, *keys):
        """Run run_display() on keys; return how many keys were left unread."""
        keys = list(keys)
        app = self.app
        app.stdscr = mock.Mock()
        app.stdscr.getch.side_effect = lambda: (
            keys.pop(0) if keys else app.exit_ev.set()
        )
        stats = {ct.GLOBAL_METRICS_KEY: {"client.1": []}}
        with (
            mock.patch.object(app.collector, "collect", return_value=raw_sample(stats)),
            mock.patch.object(app.deriver, "snapshot", return_value={}),
            mock.patch.object(app, "draw"),
        ):
            app.run_display()
        return len(keys)

    def test_c_opens_it_and_quit_keys_close_it_before_quitting(self):
        for key in ct.QUIT_KEYS:
            self.assertEqual(self.run_keys(ord("c"), key, key, ord("c")), 1)
            self.assertIsNone(self.app.column_row)

    def test_other_menus_do_not_open_over_it(self):
        self.run_keys(ord("c"), ord("s"), ord("/"))
        self.assertEqual(self.app.column_row, 0)
        self.assertIsNone(self.app.sort_row)
        self.assertIsNone(self.app.filter_input)

    def test_c_does_not_open_it_over_the_sort_menu(self):
        self.run_keys(ord("s"), ord("c"))
        self.assertIsNone(self.app.column_row)

    def drawn(self, draw):
        """Return {y: (text, attr)} that draw (a Tui method taking a key) draws."""
        app = self.app
        app.stdscr = mock.Mock()
        app.stdscr.getmaxyx.return_value = (100, 200)
        draw(-1)
        return {
            c.args[0]: (c.args[2], c.args[4]) for c in app.stdscr.addnstr.mock_calls
        }

    def test_menu_checks_the_shown_columns_and_reverses_the_selected_one(self):
        self.app.hidden = {"READ_IO_SPEED"}
        self.app.column_row = 1
        lines = self.drawn(self.app.draw_column_menu)
        items = [lines[3 + i] for i in range(len(ct.SELECTABLE_COLUMNS))]
        self.assertTrue(items[0][0].startswith("[x] caps_hit "))
        self.assertTrue(items[8][0].startswith("[ ] read_speed "))
        self.assertTrue(items[-1][0].startswith("[x] mount_root "))
        self.assertNotIn("host", " ".join(t.split()[2] for t, _ in items))
        self.assertEqual([attr for _, attr in items].index(ct.curses.A_REVERSE), 1)
        self.assertIn("host is always shown", lines[4 + len(items)][0])

    def test_sort_menu_keeps_its_layout(self):
        self.app.sort_row = 2
        lines = self.drawn(self.app.draw_sort_menu)
        n = len(ct.COLUMNS)
        self.assertEqual(lines[0][0], "Sort clients by (highest first)")
        self.assertEqual(lines[3][0], "")
        self.assertTrue(lines[4][0].startswith("caps_hit "))
        self.assertEqual(lines[6][1], ct.curses.A_REVERSE)
        self.assertTrue(lines[5 + n][0].startswith("open_files = "))


class ColumnOptionsTest(unittest.TestCase):
    def test_parse_column_list(self):
        self.assertEqual(
            ct.parse_column_list("read_speed,host,mount_root"),
            ["read_speed", "host", "mount_root"],
        )
        for text, bad in (
            ("read_speed,CAP_HIT", "'CAP_HIT'"),
            ("read_speed,", "''"),
            ("", "''"),
        ):
            with (
                self.subTest(text=text),
                self.assertRaisesRegex(argparse.ArgumentTypeError, bad),
            ):
                ct.parse_column_list(text)

    def test_columns_hide_the_others_but_host(self):
        hidden = ct.hidden_columns(["read_speed", "host"], None)
        self.assertEqual(
            hidden, set(ct.SELECTABLE_COLUMNS.values()) - {"READ_IO_SPEED"}
        )
        self.assertNotIn(ct.COL_HOST, hidden)

    def test_hide_columns_hide_those(self):
        self.assertEqual(
            ct.hidden_columns(None, ["read_speed", "client_id"]),
            {"READ_IO_SPEED", ct.COL_CLIENT_ID},
        )
        self.assertEqual(ct.hidden_columns(None, None), set())

    def test_heading_leaves_hidden_columns_out(self):
        heading, spans = ct.table_heading(
            {}, ct.hidden_columns(["read_speed", "mount_root"], None)
        )
        self.assertEqual(
            [line.split() for line in heading],
            [["read_"], ["speed"], ["MiB/s", "host", "mount_root"]],
        )
        self.assertEqual(
            list(spans),
            [ct.COLUMN_GAP, "READ_IO_SPEED", ct.COL_HOST, ct.COL_MOUNT_ROOT],
        )

    def test_heading_has_only_the_lines_the_shown_columns_need(self):
        # a blank line would look like the separator of --batch tables
        for names, height in (
            (["host"], 1),
            (["caps"], 1),
            (["caps", "open_files"], 2),
            (["caps", "read_ops"], 3),
        ):
            with self.subTest(names=names):
                heading, _ = ct.table_heading({}, ct.hidden_columns(names, None))
                self.assertEqual(len(heading), height)
                self.assertTrue(all(line.strip() for line in heading))

    def test_heading_lines_are_bottom_aligned_in_their_column(self):
        heading, spans = ct.table_heading({"CAP_HIT": 7})
        self.assertEqual(len({len(line) for line in heading}), 1)
        self.assertEqual(spans["CAP_HIT"][1], 7 + len(ct.COLUMN_GAP))
        for col in ct.COLUMNS:
            with self.subTest(col.name):
                x, width = spans[col.key]
                cells = [line[x : x + width].strip() for line in heading]
                padding = [""] * (len(heading) - len(col.heading))
                self.assertEqual(cells, padding + list(col.heading))


class ColumnsTest(unittest.TestCase):
    def test_keys_are_unique_and_needs_are_counters(self):
        self.assertEqual(len(set(ct.COLUMN_KEYS)), len(ct.COLUMNS))
        self.assertEqual(len(ct.SORT_KEYS), len(ct.COLUMNS))  # names are unique too

    def test_unit_shares_the_third_name_line(self):
        col = next(c for c in ct.COLUMNS if c.key == "DENTRY_LEASE")
        self.assertEqual(col.heading, ("dentry_", "lease_", "hit %"))
        self.assertEqual(col.name, "dentry_lease_hit")

    def test_headings_are_compact(self):
        for col in ct.COLUMNS:
            with self.subTest(col.name):
                self.assertLessEqual(len(col.heading), 3)
                self.assertLessEqual(max(map(len, col.heading)), 9)
        self.assertIn(ct.DEFAULT_SORT_COLUMN, ct.COLUMN_KEYS)
        for col in ct.COLUMNS:
            with self.subTest(col.key):
                self.assertTrue(col.needs)
                self.assertLessEqual(set(col.needs), set(ct.MGR_STATS_COUNTERS))
                self.assertIn(col.when, (ct.NOW, ct.SINCE_MOUNT, ct.LAST_UPDATE))

    def test_changes_are_only_of_cumulative_counters(self):
        # calc_values() keeps and restarts only CUMULATIVE counters
        for col in ct.COLUMNS:
            if col.when != ct.NOW:
                with self.subTest(col.key):
                    self.assertLessEqual(set(col.needs), set(ct.CUMULATIVE))

    def test_read_size_columns_warn_of_kernel_undercount(self):
        warned = {c.name for c in ct.COLUMNS if "kernel bug" in c.desc}
        self.assertEqual(warned, {"read_total", "read_avg_size", "read_speed"})


class ClientValuesTest(unittest.TestCase):
    def setUp(self):
        self.meta = {"valid_metrics": ALL_METRICS}

    def test_columns_are_the_shown_metric_columns(self):
        _, column_spans = ct.table_heading({})
        text_columns = ct.LEADING_COLUMNS + ct.TRAILING_COLUMNS
        values = ct.client_values(self.meta, sample_values())
        self.assertEqual(
            list(values), [c for c in column_spans if c not in text_columns]
        )
        self.assertEqual(ct.COLUMN_KEYS, list(values))

    def test_reported_values_pass_through(self):
        values = sample_values(CAP_HIT=10.0, READ_IO_SPEED=1.5)
        self.assertEqual(ct.client_values(self.meta, values), values)

    def test_unreported_metric_and_its_derived_columns_are_none(self):
        unreported = (
            "cap_hit",
            "opened_inodes",
            "read_io_sizes",
            "stdev_metadata_latency",
        )
        meta = {"valid_metrics": [m for m in ALL_METRICS if m not in unreported]}
        values = ct.client_values(meta, sample_values(CAP_HIT=50.0, READ_IO_OPS=1.0))
        none = {col for col, value in values.items() if value is None}
        self.assertEqual(
            none,
            {
                "CAP_HIT",
                "OPENED_INODES",
                "TOTAL_INODES",
                "READ_IO_SIZES",
                "READ_IO_AVG",
                "READ_IO_SPEED",
                "READ_IO_OPS",
                "AVG_METADATA_LATENCY",
                "METADATA_OPS",
            },
        )
        self.assertTrue(
            all(v is None for v in ct.client_values({}, sample_values()).values())
        )


class RefreshClientsTest(unittest.TestCase):
    def test_rows_follow_the_sort_column(self):
        app = make_tui(delay=10)
        clients = {
            f"client.{i}": metrics(OPENED_FILES=[files, 0])
            for i, files in enumerate((3, 1, 2), 1)
        }
        meta = {"valid_metrics": ALL_METRICS}
        snap = snapshot(
            dict.fromkeys(clients, meta),
            {
                c: sample_values(m, CAP_HIT=hits)
                for (c, m), hits in zip(clients.items(), (10.0, 90.0, 50.0))
            },
        )
        _, column_spans = ct.table_heading({})
        x_client_id = column_spans[ct.COL_CLIENT_ID][0]
        for column, order in (
            ("CAP_HIT", ["2", "3", "1"]),
            ("OPENED_FILES", ["1", "3", "2"]),
        ):
            with self.subTest(column=column):
                app.sort_column = column
                app.rows_pad = mock.Mock()
                app.rows_pad.getyx.return_value = (0, 0)
                texts = ct.table_texts(
                    snap, app.sort_column, None, set(), app.col_width
                )
                app.draw_rows(column_spans, texts)
                drawn = {
                    call.args[0]: call.args[2]
                    for call in app.rows_pad.addnstr.call_args_list
                    if call.args[1] == x_client_id
                }
                self.assertEqual([drawn[y] for y in range(3)], order)

    def test_idle_draws_a_dash_and_unreported_na(self):
        app = make_tui(delay=10)
        meta = {"valid_metrics": [m for m in ALL_METRICS if m != "dentry_lease"]}
        _, column_spans = ct.table_heading({})
        app.rows_pad = mock.Mock()
        app.rows_pad.getyx.return_value = (0, 0)
        texts = ct.table_texts(
            snapshot({"client.1": meta}), app.sort_column, None, set(), {}
        )
        app.draw_rows(column_spans, texts)
        drawn = {
            call.args[1]: call.args[2] for call in app.rows_pad.addnstr.call_args_list
        }
        self.assertEqual(drawn[column_spans["CAP_HIT"][0]], "-")
        self.assertEqual(drawn[column_spans["DENTRY_LEASE"][0]], "N/A")


class BuildTableTest(unittest.TestCase):
    ROOT = "/volumes/csi/csi-vol-e28ab21a-7aa5-4c04-a50a-aa30d5386b72/30bec677"

    def build_table(self, client_metadata):
        """build_table() of clients with client_metadata; return the Tui, the
        {x: text} drawn into each row and the pad widths."""
        app = make_tui()
        meta = {"valid_metrics": ALL_METRICS}
        snap = snapshot({c: meta | m for c, m in client_metadata.items()})
        rows = {}
        with mock.patch.object(ct.curses, "newpad") as newpad:
            pad = newpad.return_value
            pad.getyx.return_value = (0, 0)
            pad.addnstr.side_effect = lambda y, x, text, n: rows.setdefault(
                y, {}
            ).update({x: text[:n]})
            app.build_table(snap)
        return app, rows, [c.args[1] for c in newpad.call_args_list]

    def test_columns_fit_their_longest_text(self):
        # live client ids have 10 digits, one more than the client_id heading
        app, rows, _ = self.build_table(
            {
                "client.1000307152": {"root": self.ROOT, "hostname": "h1"},
                "client.7": {"root": "/npx", "hostname": "n-gpu-55.icecube"},
            }
        )
        self.assertEqual(app.col_width[ct.COL_CLIENT_ID], 10)
        drawn = {text for row in rows.values() for text in row.values()}
        self.assertLessEqual({"1000307152", self.ROOT, "n-gpu-55"}, drawn)

    def test_mount_root_is_the_last_column_and_sizes_the_pads(self):
        app, rows, widths = self.build_table({"client.1": {"root": self.ROOT}})
        _, column_spans = ct.table_heading(app.col_width)
        last = max(column_spans, key=lambda c: column_spans[c][0])
        self.assertEqual(last, ct.COL_MOUNT_ROOT)
        x = column_spans[ct.COL_MOUNT_ROOT][0]
        self.assertEqual(rows[0][x], self.ROOT)
        self.assertEqual(widths, [x + len(self.ROOT) + 1] * 2)


class BuildTableHiddenTest(unittest.TestCase):
    def test_hidden_columns_are_not_drawn_and_narrow_the_pads(self):
        meta = {"valid_metrics": ALL_METRICS, "hostname": "h1", "root": "/r"}
        snap = snapshot({"client.1": meta})
        widths = {}
        for hidden in (frozenset(), frozenset({ct.COL_CLIENT_ID, ct.COL_MOUNT_ROOT})):
            app = make_tui(hidden=hidden)
            with mock.patch.object(ct.curses, "newpad") as newpad:
                pad = newpad.return_value
                pad.getyx.return_value = (0, 0)
                app.build_table(snap)
            drawn = [c.args[2] for c in pad.addnstr.mock_calls]
            widths[hidden] = newpad.call_args_list[0].args[1]
            self.assertIn("h1", drawn)
            self.assertEqual("/r" in drawn, not hidden)
            self.assertEqual("1" in drawn, not hidden)
        self.assertLess(widths[max(widths, key=len)], widths[frozenset()])


class BatchTableTest(unittest.TestCase):
    def test_rows_sort_by_column_and_line_up_under_the_heading(self):
        app = make_batch(sort="read_speed")
        meta = {"valid_metrics": ALL_METRICS, "hostname": "h", "root": "/r"}
        snap = snapshot(
            # client.3 reports no valid_metrics: its values are N/A, sorted last
            {"client.1": meta, "client.22": meta, "client.3": {}},
            {
                "client.1": sample_values(READ_IO_SPEED=1.5),
                "client.22": sample_values(READ_IO_SPEED=30.25),
                "client.3": sample_values(),
            },
            errors=("mds slow",),
        )
        lines = app.batch_table(snap)
        self.assertEqual(
            lines[0], "Client(s): 3 - 0 FUSE, 0 kclient, 3 libcephfs - mds slow"
        )
        names, heading, rows = lines[2], lines[3], lines[4:]
        x = heading.index(ct.COL_CLIENT_ID)
        self.assertEqual([r[x:].split()[0] for r in rows], ["22", "1", "3"])
        x = names.index("speed")
        self.assertEqual([r[x:].split()[0] for r in rows], ["30.25", "1.5", "N/A"])
        x = heading.index(ct.COL_MOUNT_ROOT)
        self.assertEqual([r[x:] for r in rows], ["/r", "/r", "N/A"])
        self.assertEqual(heading[x:], ct.COL_MOUNT_ROOT)
        self.assertEqual(lines, [line.rstrip() for line in lines])

    def test_hidden_columns_are_not_printed(self):
        app = make_batch(
            sort="read_speed", hidden=frozenset({"READ_IO_SPEED", "mount_root"})
        )
        meta = {"valid_metrics": ALL_METRICS, "hostname": "h", "root": "/r"}
        snap = snapshot(
            {"client.1": meta, "client.22": meta},
            {
                "client.1": sample_values(READ_IO_SPEED=1.5),
                "client.22": sample_values(READ_IO_SPEED=30.25),
            },
        )
        _, names, heading, *rows = app.batch_table(snap)[1:]
        self.assertEqual(names.split().count("speed"), 1)  # write_speed
        self.assertNotIn(ct.COL_MOUNT_ROOT, heading)
        # still sorted by the hidden read_speed, and lined up
        x = heading.index(ct.COL_CLIENT_ID)
        self.assertEqual([r[x:].split()[0] for r in rows], ["22", "1"])
        self.assertEqual(heading.split()[-2:], [ct.COL_HOST, ct.COL_CLIENT_ID])


class BuildSnapshotTest(unittest.TestCase):
    def test_rows_are_of_clients_with_metrics_counts_of_all(self):
        stats = {
            ct.GLOBAL_METRICS_KEY: {"client.4305": metrics()},
            ct.CLIENT_METADATA_KEY: {
                "client.4305": {"valid_metrics": ["cap_hit"], "mount_point": "/m"},
                "client.9": {"kernel_version": "5.14"},
            },
        }
        values = {"client.4305": sample_values()}
        snap = ct.build_snapshot(raw_sample(stats, ("mds slow",)), values, 5.0)
        self.assertEqual((snap.time, snap.interval), (1000.0, 5.0))
        self.assertEqual(snap.counts, ct.ClientCounts(2, 1, 1, 0))
        self.assertEqual(snap.errors, ("mds slow",))
        (row,) = snap.clients
        self.assertEqual((row.client_id, row.host, row.mount_root), (4305, None, None))
        self.assertEqual((row.hostname, row.ip), (None, None))
        # IDLE: no cap lookups yet; None: not reported
        self.assertIs(row.values["CAP_HIT"], ct.IDLE)
        self.assertIsNone(row.values["READ_IO_SPEED"])


class TotalTextTest(unittest.TestCase):
    def test_totals_are_gib_with_a_decimal_if_it_fits_5_characters(self):
        for gib, text in (
            (0, "0.0"),
            (0.04, "0.0"),
            (0.26, "0.3"),
            (9.96, "10.0"),
            (77.22, "77.2"),
            (777.8, "777.8"),
            (999.94, "999.9"),
            (999.96, "1000"),  # not 1000.0
            (3957.4, "3957"),
            (82331.3, "82331"),
        ):
            for column in ("READ_IO_SIZES", "WRITE_IO_SIZES"):
                with self.subTest(column=column, gib=gib):
                    values = sample_values(metrics(**{column: [1, int(gib * 2**30)]}))
                    self.assertEqual(ct.cell_text(values[column], column), text)
        self.assertEqual(ct.cell_text(None, "READ_IO_SIZES"), "N/A")

    def test_table_is_in_gib_json_in_mib(self):
        snap = snapshot(
            {"client.1": {"valid_metrics": ALL_METRICS}},
            {"client.1": sample_values(metrics(READ_IO_SIZES=[1, 3000 * MB + 5000]))},
        )
        self.assertEqual(ct.row_texts(snap.clients[0])["READ_IO_SIZES"], "2.9")
        row = json.loads(ct.json_line(snap, "CAP_HIT", None))["rows"][0]
        self.assertEqual(row["read_total"], 3000.0)
        heading, _ = ct.table_heading({}, ct.hidden_columns(["read_total"], None))
        self.assertEqual(
            [line.split() for line in heading], [["read_"], ["total"], ["GiB", "host"]]
        )

    def test_other_columns_keep_decimals(self):
        self.assertEqual(ct.cell_text(437.75, "READ_IO_SPEED"), "437.75")


class HitTextTest(unittest.TestCase):
    def test_hit_percentages_have_decimals_only_below_1(self):
        for column in ("CAP_HIT", "DENTRY_LEASE"):
            for value, text in (
                (0.0, "0.00"),
                (0.5, "0.50"),
                (0.99, "0.99"),
                (1.0, "1"),
                (1.49, "1"),
                (98.76, "99"),
                (100.0, "100"),
                (ct.IDLE, "-"),
                (ct.PENDING, "wait"),
                (None, "N/A"),
            ):
                with self.subTest(column=column, value=value):
                    self.assertEqual(ct.cell_text(value, column), text)


class JsonLineTest(unittest.TestCase):
    def line(self, sort="READ_IO_SPEED"):
        meta = {"valid_metrics": ALL_METRICS, "hostname": "h\x1b.x", "root": "/r"}
        snap = snapshot(
            {
                "client.1": meta,
                "client.2": {"valid_metrics": ["read_io_sizes"]},
                "client.3": meta,
            },
            {
                "client.1": sample_values(READ_IO_SPEED=1.5),
                "client.2": sample_values(READ_IO_SPEED=30.25),
                "client.3": sample_values(
                    READ_IO_SPEED=ct.IDLE, WRITE_IO_SPEED=ct.PENDING
                ),
            },
            errors=("mds slow",),
        )
        return ct.json_line(snap, sort, None)

    def test_one_line_of_the_sample_rows_by_the_sort_column(self):
        line = self.line()
        self.assertNotIn("\n", line)
        doc = json.loads(line)
        self.assertEqual(
            {k: v for k, v in doc.items() if k != "rows"},
            {
                "time": 1000.0,
                "interval": None,
                "sort": "read_speed",
                "filter": None,
                "clients": {"total": 3, "fuse": 0, "kclient": 0, "libcephfs": 3},
                "errors": ["mds slow"],
            },
        )
        self.assertEqual([r["client_id"] for r in doc["rows"]], [2, 1, 3])

    def test_unreported_and_unknown_are_absent_idle_is_null(self):
        rows = {r["client_id"]: r for r in json.loads(self.line())["rows"]}
        self.assertEqual(
            rows[2],
            {
                "client_id": 2,
                "read_total": 0.0,
                "read_avg_size": None,
                "read_speed": 30.25,
                "read_ops": 0.0,
            },
        )
        self.assertIsNone(rows[3]["read_speed"])
        self.assertNotIn("write_speed", rows[3])
        self.assertEqual(
            set(rows[1]), {"client_id", "host", "mount_root", *ct.SORT_KEYS}
        )

    def test_text_is_raw_and_json_escaped(self):
        line = self.line()
        self.assertTrue(line.isprintable())
        rows = json.loads(line)["rows"]
        self.assertEqual(rows[1]["host"], "h\x1b")

    def test_column_names_do_not_clash_with_identity_fields(self):
        self.assertFalse({"client_id", "host", "mount_root"} & set(ct.SORT_KEYS))


class RunBatchTest(unittest.TestCase):
    def run_batch(self, *answers, iterations=None, json=False):
        """run_batch() over perf_stats_query() answers, ending when they run out: n is a
        sample with a client, printed as table tn (JSON line {"n": n} with json); NONE a
        sample with no clients; an exception is raised. Return (stdout, stderr,
        [seconds of each exit_ev.wait()])."""
        app = make_batch(delay=7, json=json)
        answers = list(answers)
        now = [1000.0]  # advanced by each exit_ev.wait()

        def query():
            answer = answers.pop(0)
            if not answers:
                app.exit_ev.set()
            if isinstance(answer, Exception):
                raise answer
            clients = {} if answer == self.NONE else {"client.1": []}
            return raw_sample(
                {"n": answer, ct.GLOBAL_METRICS_KEY: clients}, clock=now[0]
            )

        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(app.collector, "collect", side_effect=query),
            mock.patch.object(app.deriver, "snapshot", side_effect=lambda r: r.stats),
            mock.patch.object(
                app, "batch_table", side_effect=lambda s: [f"t{s['n']}", "row"]
            ),
            mock.patch.object(
                ct, "json_line", side_effect=lambda s, *_: f'{{"n": {s["n"]}}}'
            ),
            mock.patch.object(ct.time, "monotonic", lambda: now[0]),
            mock.patch.object(
                app.exit_ev,
                "wait",
                side_effect=lambda t: now.__setitem__(0, now[0] + t),
            ) as wait,
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            app.run(iterations)
        return out.getvalue(), err.getvalue(), [c.args[0] for c in wait.call_args_list]

    NONE = "none"

    def test_tables_are_blank_line_separated_until_a_signal(self):
        out, err, waits = self.run_batch(1, 2, 3)
        self.assertEqual(out, "t1\nrow\n\nt2\nrow\n\nt3\nrow\n")
        self.assertEqual((err, waits), ("", [7, 7, 7]))

    def test_stops_after_iterations_tables_without_waiting(self):
        out, _, waits = self.run_batch(1, 2, 3, iterations=2)
        self.assertEqual(out, "t1\nrow\n\nt2\nrow\n")
        self.assertEqual(waits, [7])

    def test_first_sample_without_clients_is_asked_again_until_it_has_some(self):
        out, _, waits = self.run_batch(self.NONE, self.NONE, 1, iterations=1)
        self.assertEqual(out, "t1\nrow\n")
        self.assertEqual(waits, [ct.EMPTY_FIRST_SAMPLE_RETRY] * 2)

    def test_no_clients_prints_after_two_mgr_periods(self):
        retries = int(2 * ct.DEFAULT_MGR_STATS_PERIOD / ct.EMPTY_FIRST_SAMPLE_RETRY)
        out, _, waits = self.run_batch(*[self.NONE] * (retries + 2), iterations=1)
        self.assertEqual(out, "tnone\nrow\n")
        self.assertEqual(waits, [ct.EMPTY_FIRST_SAMPLE_RETRY] * retries)

    def test_later_samples_without_clients_print_at_once(self):
        out, _, waits = self.run_batch(1, self.NONE, iterations=2)
        self.assertEqual(out, "t1\nrow\n\ntnone\nrow\n")
        self.assertEqual(waits, [7])

    def test_later_query_errors_go_to_stderr_and_skip_the_table(self):
        out, err, _ = self.run_batch(
            1, ct.CommandError("'fs perf stats' failed: down"), 3, iterations=2
        )
        self.assertEqual(out, "t1\nrow\n\nt3\nrow\n")
        self.assertEqual(err, "'fs perf stats' failed: down\n")

    def test_first_query_error_ends_the_tool(self):
        with self.assertRaises(ct.CommandError):
            self.run_batch(ct.CommandError("no mgr"), 2)

    def test_json_prints_a_line_per_sample_and_errors_to_stderr(self):
        out, err, _ = self.run_batch(
            1, ct.CommandError("'fs perf stats' failed: down"), 3, json=True
        )
        self.assertEqual(out, '{"n": 1}\n{"n": 3}\n')
        self.assertEqual(err, "'fs perf stats' failed: down\n")


class SortRowsTest(unittest.TestCase):
    def test_highest_first_none_last_ties_in_order(self):
        hits = (10.0, None, 90.0, 0.0, 10.0, ct.IDLE, ct.PENDING)
        rows = [
            ct.ClientRow(i, None, None, None, None, {"CAP_HIT": v})
            for i, v in enumerate(hits, 1)
        ]
        self.assertEqual(
            [r.client_id for r in ct.sort_rows(rows, "CAP_HIT")], [3, 1, 5, 4, 6, 7, 2]
        )

    def test_no_clients(self):
        self.assertEqual(ct.sort_rows((), "CAP_HIT"), [])

    def test_column_name(self):
        self.assertEqual(ct.sort_column_name("CAP_HIT"), "caps_hit")
        self.assertEqual(ct.sort_column_name("READ_IO_AVG"), "read_avg_size")


class FilterRowsTest(unittest.TestCase):
    SNAP = snapshot(
        {
            "client.4305": {"hostname": "Node7.Example.org", "IP": "10.1.2.3"},
            "client.12": {"hostname": "localhost", "IP": "10.9.9.9"},
            "client.99": {},
        }
    )

    def matches(self, text):
        return [r.client_id for r in ct.matching_rows(self.SNAP, text)]

    def test_matches_full_hostname_ip_or_client_id_case_insensitively(self):
        for text, ids in (
            ("node7", [4305]),
            ("EXAMPLE.ORG", [4305]),  # the domain host_name() drops
            ("10.1.2", [4305]),  # an IP the host column does not show
            ("10.", [4305, 12]),
            ("local", [12]),
            ("43", [4305]),
            ("9", [12, 99]),
            ("nomatch", []),
        ):
            with self.subTest(text=text):
                self.assertEqual(self.matches(text), ids)

    def test_none_matches_all(self):
        self.assertEqual(self.matches(None), [4305, 12, 99])

    def test_json_line_has_the_matching_rows_and_the_filter(self):
        doc = json.loads(ct.json_line(self.SNAP, "CAP_HIT", "10.1"))
        self.assertEqual(doc["filter"], "10.1")
        self.assertEqual([r["client_id"] for r in doc["rows"]], [4305])

    def test_batch_table_has_the_matching_rows(self):
        lines = make_batch(filter_text="node").batch_table(self.SNAP)
        # counts stay of every client
        self.assertTrue(lines[0].startswith("Client(s): 3 - "))
        self.assertEqual(len(lines), 5)  # 3 of the heading
        self.assertIn("Node7", lines[4])


class FilterKeysTest(unittest.TestCase):
    def setUp(self):
        self.app = make_tui(filter_text="old")

    def press(self, *keys):
        for key in keys:
            self.app.handle_filter_key(key)

    def test_prompt_edits_and_enter_applies_it_from_the_top(self):
        self.app.filter_input, self.app.voff, self.app.table_size = "", 40, (10, 10)
        self.press(*map(ord, "nOde7x"), ct.curses.KEY_BACKSPACE, 127, ord("\n"))
        self.assertEqual(self.app.filter, "nOde")
        self.assertIsNone(self.app.filter_input)
        self.assertEqual((self.app.voff, self.app.table_size), (0, None))

    def test_enter_on_empty_clears(self):
        self.app.filter_input = ""
        self.press(ct.curses.KEY_ENTER)
        self.assertIsNone(self.app.filter)

    def test_esc_cancels(self):
        self.app.filter_input, self.app.table_size = "new", (10, 10)
        self.press(ct.ESC)
        self.assertEqual(self.app.filter, "old")
        self.assertIsNone(self.app.filter_input)
        self.assertEqual(self.app.table_size, (10, 10))

    def test_ignores_non_printable_keys(self):
        self.app.filter_input = "a"
        self.press(ct.curses.KEY_DOWN, -1, 9, 200)
        self.assertEqual(self.app.filter_input, "a")

    def test_header_shows_the_filter_and_the_matches(self):
        self.app.width, self.app.header = 200, mock.MagicMock()
        self.app.filter = "node"
        self.app.draw_header(FilterRowsTest.SNAP)
        line = self.app.header.addnstr.call_args_list[1].args[2]
        self.assertIn("| Filter - node (1 shown) |", line)
        self.assertIn("/ - filter", line)

    def test_header_shows_the_prompt(self):
        self.app.width, self.app.header = 200, mock.MagicMock()
        self.app.filter_input = "ab"
        self.app.draw_header(None)
        line = self.app.header.addnstr.call_args_list[1].args[2]
        self.assertTrue(line.startswith("Filter by host"))
        self.assertTrue(line.endswith(": ab_"))

    def test_run_display_opens_the_prompt_with_the_filter_and_types_q(self):
        keys = [ord("/"), ord("q"), ord("\r"), ord("q"), ord("s")]
        app = self.app
        app.stdscr = mock.Mock()
        app.stdscr.getch.side_effect = lambda: (
            keys.pop(0) if keys else app.exit_ev.set()
        )
        stats = {ct.GLOBAL_METRICS_KEY: {"client.1": []}}
        with (
            mock.patch.object(app.collector, "collect", return_value=raw_sample(stats)),
            mock.patch.object(app.deriver, "snapshot", return_value={}),
            mock.patch.object(app, "draw"),
        ):
            app.run_display()
        # q is typed into the prompt; the q after Enter quits
        self.assertEqual(app.filter, "oldq")
        self.assertEqual(keys, [ord("s")])

    def test_slash_in_the_sort_menu_does_not_open_the_prompt(self):
        app = self.app
        app.sort_row = 0
        keys = [ord("/"), ord("q"), ord("q")]
        app.stdscr = mock.Mock()
        app.stdscr.getch.side_effect = lambda: keys.pop(0)
        stats = {ct.GLOBAL_METRICS_KEY: {"client.1": []}}
        with (
            mock.patch.object(app.collector, "collect", return_value=raw_sample(stats)),
            mock.patch.object(app.deriver, "snapshot", return_value={}),
            mock.patch.object(app, "draw"),
        ):
            app.run_display()
        self.assertIsNone(app.filter_input)
        self.assertEqual(keys, [])


class TextCellsTest(unittest.TestCase):
    def test_printable_ascii_takes_a_cell_per_character(self):
        self.assertEqual(ct.text_cells("N/A@h1/v1:10.0.0.1"), 18)

    def test_anything_else_may_take_four(self):
        for text in ("/mnt/caf\u00e9", "/mnt/\u65e5", "/mnt/a\tb", "/mnt/\x01"):
            with self.subTest(text=text):
                self.assertEqual(ct.text_cells(text), 4 * len(text))


class HostNameTest(unittest.TestCase):
    def test_hostname_loses_its_domain(self):
        for hostname, shown in (("h1.icecube.wisc.edu", "h1"), ("h1", "h1")):
            with self.subTest(hostname=hostname):
                meta = {"hostname": hostname, "IP": "10.0.0.1", "mount_point": "/m"}
                self.assertEqual(ct.host_name(meta), shown)

    def test_ip_stands_in_for_no_or_a_localhost_hostname(self):
        for hostname in ("", "localhost", "localhost.localdomain", "LOCALHOST6.x"):
            with self.subTest(hostname=hostname):
                meta = {"hostname": hostname, "IP": "10.0.0.1"}
                self.assertEqual(ct.host_name(meta), "10.0.0.1")
        self.assertEqual(ct.host_name({"IP": "10.0.0.1"}), "10.0.0.1")

    def test_ip_hostname_is_kept_whole(self):
        self.assertEqual(ct.host_name({"hostname": "10.0.0.2"}), "10.0.0.2")

    def test_nothing_known_is_none(self):
        self.assertIsNone(ct.host_name({"hostname": "localhost"}))
        self.assertIsNone(ct.host_name({"valid_metrics": []}))


class EscapeUnprintableTest(unittest.TestCase):
    def test_client_metadata_cannot_drive_the_terminal(self):
        # an OSC title change and a screen clear, as a malicious client could send
        meta = {"hostname": "h\x1b]0;pwned\x07", "root": "/r\x1b[2J\n\u200b"}
        texts = ct.row_texts(snapshot({"client.1": meta}).clients[0])
        self.assertEqual(texts[ct.COL_HOST], "h\\x1b]0;pwned\\x07")
        self.assertEqual(texts[ct.COL_MOUNT_ROOT], "/r\\x1b[2J\\n\\u200b")
        self.assertTrue(all(t.isprintable() for t in texts.values()))

    def test_printable_text_is_kept(self):
        for text in ("/mnt/caf\u00e9 x", "/mnt/\u65e5", "a\\b'\""):
            with self.subTest(text=text):
                self.assertEqual(ct.escape_unprintable(text), text)

    def test_clients_line_escapes_errors(self):
        line = ct.clients_line(
            ct.ClientCounts(0, 0, 0, 0), ("MDS said\x1b[31m\nno", None)
        )
        self.assertEqual(
            line,
            "Client(s): 0 - 0 FUSE, 0 kclient, 0 libcephfs - MDS said\\x1b[31m\\nno",
        )


class ClientMetaFromSessionTest(unittest.TestCase):
    def test_all_metrics(self):
        entry = ct.client_meta_from_session(session_meta(kernel_version="5.14"))
        self.assertEqual(entry["valid_metrics"], ALL_METRICS)
        self.assertEqual(entry["kernel_version"], "5.14")
        self.assertEqual((entry["hostname"], entry["root"]), ("h1", "/r"))
        self.assertNotIn("mount_point", entry)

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

    def test_missing_keys_are_absent(self):
        entry = ct.client_meta_from_session({})
        self.assertEqual(set(entry), {"valid_metrics"})


class SessionIpTest(unittest.TestCase):
    def test_address_without_port(self):
        for addr, ip in (("10.0.0.1:0", "10.0.0.1"), ("[::1]:0", "[::1]")):
            with self.subTest(addr=addr):
                session = {"entity": {"addr": {"type": "v1", "addr": addr}}}
                self.assertEqual(ct.session_ip(session), {"IP": ip})

    def test_no_address_is_empty(self):
        self.assertEqual(ct.session_ip({"id": 1}), {})


class AddMdsClientMetadataTest(unittest.TestCase):
    def setUp(self):
        self.app = make_collector()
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
        with mock.patch.object(self.app, "fetch_mds_client_metadata", self.fetch):
            self.app.add_mds_client_metadata(stats)
        self.assertEqual(
            stats["client_metadata"]["client.1"],
            {"IP": "v1:1.2.3.4", "hostname": "h1", "valid_metrics": ["cap_hit"]},
        )

    def test_drops_fields_mgr_marks_missing(self):
        stats = self.stats(
            "client.1",
            metadata={
                "client.1": {"hostname": "h1", "mount_point": "N/A"},
                "client.9": {"mount_point": "N/A"},
            },
        )
        with mock.patch.object(self.app, "fetch_mds_client_metadata", self.fetch):
            self.app.add_mds_client_metadata(stats)
        self.assertEqual(
            stats["client_metadata"], {"client.1": {"hostname": "h1"}, "client.9": {}}
        )

    def test_creates_entry_mgr_has_not_reported_yet(self):
        self.result = ({"client.1": {"hostname": "h1"}}, None)
        stats = self.stats("client.1", "client.2", metadata={})
        with mock.patch.object(self.app, "fetch_mds_client_metadata", self.fetch):
            self.app.add_mds_client_metadata(stats)
        self.assertEqual(
            stats["client_metadata"], {"client.1": {"hostname": "h1"}, "client.2": {}}
        )

    def test_known_clients_do_not_refetch(self):
        with mock.patch.object(self.app, "fetch_mds_client_metadata", self.fetch):
            self.app.add_mds_client_metadata(self.stats("client.1"))
            self.now += 3600
            self.app.add_mds_client_metadata(self.stats("client.1"))
        self.assertEqual(self.fetches, 1)

    def test_new_client_refetches_after_interval_only(self):
        with mock.patch.object(self.app, "fetch_mds_client_metadata", self.fetch):
            self.app.add_mds_client_metadata(self.stats("client.1"))
            self.now += ct.MDS_META_FETCH_INTERVAL - 1
            self.app.add_mds_client_metadata(self.stats("client.1", "client.2"))
            self.assertEqual(self.fetches, 1)
            self.now += 1
            self.app.add_mds_client_metadata(self.stats("client.1", "client.2"))
        self.assertEqual(self.fetches, 2)

    def test_client_fetched_before_perf_stats_reports_it_does_not_refetch(self):
        self.result = (
            {"client.1": {"hostname": "h1"}, "client.2": {"hostname": "h2"}},
            None,
        )
        with mock.patch.object(self.app, "fetch_mds_client_metadata", self.fetch):
            self.app.add_mds_client_metadata(self.stats("client.1"))
            self.now += ct.MDS_META_FETCH_INTERVAL
            stats = self.stats("client.1", "client.2")
            self.app.add_mds_client_metadata(stats)
        self.assertEqual(self.fetches, 1)
        self.assertEqual(stats["client_metadata"]["client.2"]["hostname"], "h2")

    def test_failed_fetch_is_shown_and_retried_after_interval(self):
        self.result = ({}, "MDS session ls failed (gid 7: busy)")
        with mock.patch.object(self.app, "fetch_mds_client_metadata", self.fetch):
            self.app.add_mds_client_metadata(self.stats("client.1"))
            self.assertEqual(
                self.app.mds_meta_error, "MDS session ls failed (gid 7: busy)"
            )
            self.app.add_mds_client_metadata(self.stats("client.1"))
            self.assertEqual(self.fetches, 1)
            self.result = ({}, None)
            self.now += ct.MDS_META_FETCH_INTERVAL
            self.app.add_mds_client_metadata(self.stats("client.1"))
        self.assertEqual(self.fetches, 2)
        self.assertIsNone(self.app.mds_meta_error)

    def test_slow_fetch_does_not_block_and_lands_later(self):
        release = threading.Event()

        def slow_fetch():
            release.wait()
            return {"client.1": {"hostname": "h1"}}, None

        with (
            mock.patch.object(self.app, "fetch_mds_client_metadata", slow_fetch),
            mock.patch.object(self.app, "mds_meta_fetch_wait", 0.01),
        ):
            stats = self.stats("client.1")
            self.app.add_mds_client_metadata(stats)
            self.assertNotIn("hostname", stats["client_metadata"]["client.1"])
            self.assertIn("no answer", self.app.mds_meta_error)
            release.set()
            self.app.mds_meta_fetch[0].result(timeout=5)
            stats = self.stats("client.1")
            self.app.add_mds_client_metadata(stats)
        self.assertEqual(stats["client_metadata"]["client.1"]["hostname"], "h1")
        self.assertIsNone(self.app.mds_meta_error)

    def test_next_collect_is_soon_while_the_first_fetch_runs(self):
        future = Future()
        self.assertEqual(self.app.next_wait(99), 99)
        with (
            mock.patch.object(ct, "run_in_daemon_thread", return_value=future),
            mock.patch.object(self.app, "mds_meta_fetch_wait", 0),
        ):
            self.app.add_mds_client_metadata(self.stats("client.1"))
            self.assertEqual(self.app.next_wait(99), ct.MIN_REFRESH_INTERVAL)
            # as long as --batch waits for it: an MDS may never answer
            self.now += ct.BATCH_MDS_META_FETCH_WAIT
            self.assertEqual(self.app.next_wait(99), 99)
            self.now -= 1
            self.assertEqual(self.app.next_wait(99), ct.MIN_REFRESH_INTERVAL)
            future.set_result(({"client.1": {"hostname": "h1"}}, None))
            self.app.add_mds_client_metadata(self.stats("client.1"))
        self.assertEqual(self.app.next_wait(99), 99)

    def test_later_fetch_does_not_hurry_the_next_collect(self):
        self.app.mds_client_meta = {"client.1": {"hostname": "h1"}}
        with mock.patch.object(ct, "run_in_daemon_thread", return_value=Future()):
            self.app.add_mds_client_metadata(self.stats("client.1", "client.2"))
        self.assertEqual(self.app.next_wait(99), 99)

    def test_later_fetch_is_not_waited_for(self):
        self.app.mds_client_meta = {"client.1": {"hostname": "h1"}}
        self.app.mds_meta_seen = {"client.1"}
        release = threading.Event()

        def slow_fetch():
            release.wait()
            return {"client.2": {"hostname": "h2"}}, None

        with (
            mock.patch.object(self.app, "fetch_mds_client_metadata", slow_fetch),
            mock.patch.object(self.app, "mds_meta_fetch_wait", 30),
            mock.patch.object(ct, "wait") as wait,
        ):
            self.app.add_mds_client_metadata(self.stats("client.1", "client.2"))
            wait.assert_not_called()
            release.set()
            self.app.mds_meta_fetch[0].result(timeout=5)
            stats = self.stats("client.1", "client.2")
            self.app.add_mds_client_metadata(stats)
        self.assertEqual(stats["client_metadata"]["client.2"]["hostname"], "h2")

    def test_fetch_that_raises_is_shown_and_stops_fetching(self):
        def denied():
            self.fetches += 1
            raise ct.ToolError("'session ls' denied")

        with mock.patch.object(self.app, "fetch_mds_client_metadata", denied):
            self.app.add_mds_client_metadata(self.stats("client.1"))
            self.assertEqual(
                self.app.mds_meta_error, "no more MDS metadata: 'session ls' denied"
            )
            self.now += 3600
            self.app.add_mds_client_metadata(self.stats("client.1", "client.2"))
        self.assertEqual(self.fetches, 1)

    def test_clients_that_left_are_forgotten(self):
        self.result = ({"client.1": {}, "client.2": {}}, None)
        with mock.patch.object(self.app, "fetch_mds_client_metadata", self.fetch):
            self.app.add_mds_client_metadata(self.stats("client.1", "client.2"))
            self.result = ({"client.2": {}, "client.3": {}}, None)
            self.now += ct.MDS_META_FETCH_INTERVAL
            self.app.add_mds_client_metadata(self.stats("client.2", "client.3"))
        self.assertEqual(set(self.app.mds_client_meta), {"client.2", "client.3"})
        self.assertEqual(self.app.mds_meta_seen, {"client.2", "client.3"})

    def test_failed_mds_keeps_its_clients(self):
        self.result = ({"client.1": {"hostname": "h1"}}, None)
        with mock.patch.object(self.app, "fetch_mds_client_metadata", self.fetch):
            self.app.add_mds_client_metadata(self.stats("client.1"))
            # client.1's MDS fails while client.2 connects to another
            self.result = ({"client.2": {}}, "MDS session ls failed (gid 1: busy)")
            self.now += ct.MDS_META_FETCH_INTERVAL
            self.app.add_mds_client_metadata(self.stats("client.1", "client.2"))
        self.assertEqual(self.app.mds_client_meta["client.1"], {"hostname": "h1"})
        self.assertEqual(self.app.mds_meta_seen, {"client.1"})


class CollectTest(unittest.TestCase):
    def test_query_with_mds_metadata_and_its_error(self):
        collector = make_collector()
        stats = {
            ct.GLOBAL_METRICS_KEY: {"client.1": metrics()},
            ct.CLIENT_METADATA_KEY: {"client.1": {}},
        }

        def add_mds_client_metadata(stats_json):
            stats_json[ct.CLIENT_METADATA_KEY]["client.1"]["hostname"] = "h1"
            collector.mds_meta_error = "mds slow"

        with (
            mock.patch.object(collector, "perf_stats_query", return_value=stats),
            mock.patch.object(
                collector, "add_mds_client_metadata", add_mds_client_metadata
            ),
            mock.patch.object(ct.time, "time", return_value=5.0),
            mock.patch.object(ct.time, "monotonic", return_value=7.0),
        ):
            raw = collector.collect()
        self.assertEqual(raw, ct.RawSample(5.0, 7.0, stats, ("mds slow",)))
        self.assertEqual(
            raw.stats[ct.CLIENT_METADATA_KEY]["client.1"]["hostname"], "h1"
        )

    def test_no_error_is_no_errors(self):
        collector = make_collector()
        stats = {ct.GLOBAL_METRICS_KEY: {}, ct.CLIENT_METADATA_KEY: {}}
        with mock.patch.object(collector, "perf_stats_query", return_value=stats):
            self.assertEqual(collector.collect().errors, ())

    def test_active_ranks_without_metrics_are_silent(self):
        collector = make_collector()
        collector.active_ranks = (0, 1, 2)
        for reported, silent in (
            ({}, (0, 1, 2)),
            ({"metrics": {"delayed_ranks": [], "mds.0": {}, "mds.2": {}}}, (1,)),
        ):
            with self.subTest(reported):
                stats = whole_stats({}, {}, **reported)
                with mock.patch.object(
                    collector, "perf_stats_query", return_value=stats
                ):
                    self.assertEqual(collector.collect().silent_ranks, silent)


class FetchMdsClientMetadataTest(unittest.TestCase):
    def setUp(self):
        self.app = make_collector(id="watcher")
        fs_dump = {
            "filesystems": [
                {
                    "mdsmap": {
                        "info": {
                            "gid_1": {"gid": 1, "rank": 0, "state": "up:active"},
                            "gid_2": {"gid": 2, "rank": 1, "state": "up:active"},
                            "gid_3": {
                                "gid": 3,
                                "rank": 0,
                                "state": "up:standby-replay",
                            },
                        }
                    }
                }
            ]
        }
        self.app.rados = mock.Mock()
        self.app.rados.mon_command.return_value = (
            0,
            ct.json.dumps(fs_dump).encode(),
            "",
        )
        self.app.cephfs = mock.Mock()

    def test_merges_active_mdses_and_reports_failures(self):
        session = {
            "id": 5,
            "entity": {"addr": {"addr": "10.0.0.5:0"}},
            "client_metadata": session_meta("0x"),
        }
        sessions = ct.json.dumps([session])
        answers = {"1": (0, sessions.encode(), ""), "2": (-2, b"", "")}
        self.app.cephfs.mds_command.side_effect = lambda gid, *_: answers[gid]
        entries, error = self.app.fetch_mds_client_metadata()
        self.assertEqual(list(entries), ["client.5"])
        self.assertEqual(entries["client.5"]["valid_metrics"], [])
        self.assertEqual(entries["client.5"]["IP"], "10.0.0.5")
        self.assertEqual(error, f"MDS session ls failed (gid 2: {os.strerror(2)})")
        self.assertEqual(
            sorted(c.args[0] for c in self.app.cephfs.mds_command.call_args_list),
            ["1", "2"],
        )

    def test_connect_reads_the_active_ranks_and_survives_without(self):
        for answer, ranks in (
            (self.app.rados.mon_command.return_value, (0, 1)),
            ((-1, b"", "denied"), ()),
        ):
            app = make_collector()
            with (
                self.subTest(ranks),
                mock.patch.object(ct.rados, "Rados") as rados_cls,
                mock.patch.object(ct.cephfs, "LibCephFS"),
                mock.patch.object(app, "verify_perf_stats_support"),
                mock.patch.object(app, "read_mgr_stats_period", return_value=5),
            ):
                rados_cls.return_value.mon_command.return_value = answer
                app.connect()
                self.assertEqual(app.active_ranks, ranks)

    def test_mdses_are_asked_in_parallel(self):
        # each answer waits until both MDSes were asked: sequential asks break it
        both_asked = threading.Barrier(2, timeout=5)

        def mds_command(gid, *_):
            both_asked.wait()
            return 0, ct.json.dumps([{"id": int(gid), "client_metadata": {}}]), ""

        self.app.cephfs.mds_command.side_effect = mds_command
        entries, error = self.app.fetch_mds_client_metadata()
        self.assertEqual(set(entries), {"client.1", "client.2"})
        self.assertIsNone(error)

    def test_failed_fs_dump_is_an_error_not_a_raise(self):
        self.app.rados.mon_command.side_effect = ct.rados.Error("down")
        self.assertEqual(
            self.app.fetch_mds_client_metadata(), ({}, "'fs dump' failed: down")
        )

    def test_incompatible_answer_raises(self):
        self.app.cephfs.mds_command.return_value = (0, b"{}", "")
        with self.assertRaisesRegex(ct.ToolError, "incompatible MDS 'session ls'"):
            self.app.fetch_mds_client_metadata()

    def test_denied_raises(self):
        self.app.cephfs.mds_command.return_value = (-ct.errno.EACCES, b"", "")
        with self.assertRaisesRegex(ct.ToolError, "client.watcher"):
            self.app.fetch_mds_client_metadata()


def whole_stats(metrics_by_client, client_metadata, **extra):
    """A whole 'fs perf stats' answer, extra its other top-level keys."""
    return {
        "version": ct.MGR_STATS_VERSION,
        ct.GLOBAL_COUNTERS_KEY: ALL_METRICS,
        ct.GLOBAL_METRICS_KEY: metrics_by_client,
        ct.CLIENT_METADATA_KEY: client_metadata,
        **extra,
    }


def done_future(fn):
    """run_in_daemon_thread() run at once, so MDS fetches finish when started."""
    future = Future()
    future.set_result(fn())
    return future


class AnonymizerTest(unittest.TestCase):
    def test_pseudonyms_are_consistent_and_keep_what_host_name_reads(self):
        a = ct.Anonymizer()
        self.assertEqual(
            a.client_meta(
                {
                    "hostname": "node1.example.com",
                    "IP": "192.168.1.5",
                    "root": "/volumes/csi/v1",
                    "mount_point": "/",
                    "kernel_version": "4.19",
                    "valid_metrics": ["cap_hit"],
                    "foo": "unread",
                }
            ),
            {
                "IP": "10.0.0.1",
                "hostname": "h1.h2.h3",
                "root": "/d1/d2/d3",
                "mount_point": "/",
                "kernel_version": "k1",
                "valid_metrics": ["cap_hit"],
            },
        )
        # the short form shares its short name, a path its prefix; absent stays absent
        self.assertEqual(
            a.client_meta({"hostname": "node1", "root": "/volumes/csi/v2"}),
            {"hostname": "h1", "root": "/d1/d2/d4"},
        )
        # an address hostname stays an address, the same one as the IP field's
        self.assertEqual(
            a.client_meta({"hostname": "192.168.1.5"}), {"hostname": "10.0.0.1"}
        )
        self.assertEqual(
            a.client_meta({"hostname": "localhost.localdomain"}),
            {"hostname": "localhost.h4"},
        )
        self.assertEqual(
            ct.host_name({"hostname": "localhost", "IP": a.ip("1.2.3.4")}), "10.0.0.2"
        )

    def test_identifying_fields_that_are_not_text_are_dropped(self):
        self.assertEqual(ct.Anonymizer().client_meta({"hostname": 5, "root": None}), {})

    def test_stats_keep_only_what_the_tool_reads(self):
        stats = whole_stats(
            {"client.1": metrics()},
            {"client.1": {"hostname": "n", "foo": 1}},
            metrics={"mds.0": {}},
            delayed_ranks=[],
        )
        kept = ct.Anonymizer().stats(stats)
        self.assertEqual(set(kept), set(ct.KEPT_STATS_KEYS))
        self.assertEqual(kept[ct.CLIENT_METADATA_KEY], {"client.1": {"hostname": "h1"}})
        self.assertEqual(stats[ct.CLIENT_METADATA_KEY]["client.1"]["hostname"], "n")


class CaptureErrorTextTest(unittest.TestCase):
    def test_keeps_the_tools_prefix_of_every_error_it_makes(self):
        for text, kept in (
            (
                "'fs perf stats' failed: mgr on mgr1.corp (10.1.1.1) down",
                "'fs perf stats' failed",
            ),
            ("'fs dump' failed: answer is not JSON: x", "'fs dump' failed"),
            ("MDS session ls failed (gid 4: mds1.corp: down)", "MDS session ls failed"),
            (
                "no more MDS metadata: 'session ls' denied for client.x: ...",
                "no more MDS metadata",
            ),
            ("MDS session ls: no answer for 12s", "MDS session ls"),
        ):
            with self.subTest(text=text):
                self.assertEqual(
                    ct.capture_error_text(text), f"{kept}: reason not saved"
                )


class CollectorForTest(unittest.TestCase):
    def collector(self, batch=False, load_state=None):
        args = argparse.Namespace(
            id="admin", batch=batch, load_state=load_state, no_delay=True
        )
        return ct.collector_for(args)

    def test_batch_waits_longer_for_the_first_mds_metadata(self):
        self.assertEqual(self.collector().mds_meta_fetch_wait, ct.MDS_META_FETCH_WAIT)
        self.assertEqual(
            self.collector(batch=True).mds_meta_fetch_wait,
            ct.BATCH_MDS_META_FETCH_WAIT,
        )
        self.assertGreater(ct.BATCH_MDS_META_FETCH_WAIT, ct.MDS_META_FETCH_WAIT)

    def test_load_state_replays(self):
        collector = self.collector(load_state="dir")
        self.assertIsInstance(collector, ct.ReplayCollector)
        self.assertFalse(collector.realtime)


class CaptureTest(unittest.TestCase):
    """A live --save-state run, replayed."""

    PERIOD = 5

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)

    def run_batch(self, collector, deriver, iterations=None, advance=True):
        """Batch --json run by collector; return (JSON lines, stderr, waits). With
        advance, each wait moves the fake clocks on."""
        app = make_batch(delay=self.PERIOD, json=True)
        app.collector, app.deriver = collector, deriver
        out, err, waits = io.StringIO(), io.StringIO(), []

        def wait(t):
            waits.append(t)
            if advance:
                self.now += t

        with (
            mock.patch.object(app.exit_ev, "wait", side_effect=wait),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            app.run(iterations)
        lines = [json.loads(line) for line in out.getvalue().splitlines()]
        return lines, err.getvalue(), waits

    def live(self):
        """Capture a live run: an empty first answer (retried), a client, a failed query,
        a second client whose metadata only the MDS has; return its run_batch()."""
        valid = {"valid_metrics": ALL_METRICS}
        meta1 = {
            "hostname": "node1.example.com",
            "IP": "192.168.1.5",
            "root": "/volumes/csi/v1",
            "mount_point": "/mnt/a",
            **valid,
        }
        mds = {
            "client.2": {
                "hostname": "node2",
                "root": "/volumes/csi/v2",
                "kernel_version": "4.19",
                **valid,
            }
        }
        answers = [
            whole_stats({}, {}),
            whole_stats(
                {"client.1": metrics(MB, 0, CAP_HIT=[1, 1])}, {"client.1": meta1}
            ),
            ct.CommandError("'fs perf stats' failed: mgr on 192.168.1.5 down"),
            whole_stats(
                {
                    "client.1": metrics(11 * MB, 0, CAP_HIT=[4, 2]),
                    "client.2": metrics(0, 5 * MB, CAP_HIT=[1, 1]),
                },
                {"client.1": meta1, "client.2": {"hostname": "N/A"}},
                metrics={"mds.0": {}},
            ),
            whole_stats(
                {
                    "client.1": metrics(31 * MB, 0, CAP_HIT=[9, 2]),
                    "client.2": metrics(0, 15 * MB, CAP_HIT=[1, 1]),
                },
                {"client.1": meta1, "client.2": {}},
            ),
        ]

        def query():
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        collector = ct.Collector("admin")
        collector.capture = ct.CaptureWriter(self.dir, self.PERIOD)
        self.now = 100.0
        with (
            mock.patch.object(collector, "perf_stats_query", side_effect=query),
            mock.patch.object(
                collector, "fetch_mds_client_metadata", return_value=(mds, None)
            ),
            mock.patch.object(ct, "run_in_daemon_thread", done_future),
            mock.patch.object(ct.time, "monotonic", lambda: self.now),
            mock.patch.object(ct.time, "time", lambda: 1e9 + self.now),
        ):
            return self.run_batch(collector, ct.Deriver(self.PERIOD), iterations=3)

    def replay(self, iterations=None):
        collector = ct.ReplayCollector(self.dir, realtime=False)
        collector.connect()
        return self.run_batch(
            collector, ct.Deriver(collector.mgr_stats_period), iterations, advance=False
        )

    def test_replay_prints_what_the_live_run_did_with_pseudonyms(self):
        live, live_err, _ = self.live()
        replayed, err, waits = self.replay()
        self.assertEqual(len(live), 3)
        self.assertEqual(live_err, "'fs perf stats' failed: mgr on 192.168.1.5 down\n")
        self.assertEqual(err, "'fs perf stats' failed: reason not saved\n")
        self.assertEqual(waits, [0] * len(waits))
        pseudonyms = {
            "node1": "h1",
            "node2": "h4",
            "/volumes/csi/v1": "/d1/d2/d3",
            "/volumes/csi/v2": "/d1/d2/d6",
        }
        for line in live:
            for row in line["rows"]:
                row["host"] = pseudonyms[row["host"]]
                row["mount_root"] = pseudonyms[row["mount_root"]]
        self.assertEqual(replayed, live)
        # rates come from the captured clock: 10 MiB over the 10 s since the previous
        # sample (the failed query between does not count), then 20 MiB over 5 s
        self.assertEqual([line["interval"] for line in replayed], [None, 10.0, 5.0])
        self.assertEqual(
            [
                r.get("read_speed")
                for line in replayed
                for r in line["rows"]
                if r["client_id"] == 1
            ],
            [None, 1.0, 4.0],
        )

    def test_capture_holds_every_query_trimmed(self):
        self.live()
        meta = json.loads((self.dir / ct.CAPTURE_META_FILE).read_text())
        self.assertEqual(meta, {"mgr_stats_period": self.PERIOD})
        lines = [
            json.loads(x)
            for x in (self.dir / ct.CAPTURE_SAMPLES_FILE).read_text().splitlines()
        ]
        self.assertEqual(
            [("error" in x, x["clock"]) for x in lines],
            [(False, 0), (False, 1), (True, 6), (False, 11), (False, 16)],
        )
        self.assertNotIn("metrics", lines[3]["stats"])
        self.assertEqual(
            lines[3]["stats"][ct.CLIENT_METADATA_KEY]["client.2"]["kernel_version"],
            "k1",
        )

    def test_sample_errors_keep_only_the_tools_prefix(self):
        writer = ct.CaptureWriter(self.dir, self.PERIOD)
        writer.sample(
            raw_sample(
                whole_stats({}, {}),
                errors=("MDS session ls failed (gid 1: mds1.corp down)",),
            )
        )
        line = json.loads((self.dir / ct.CAPTURE_SAMPLES_FILE).read_text())
        self.assertEqual(line["errors"], ["MDS session ls failed: reason not saved"])

    def test_replay_waits_for_silent_ranks_as_the_live_run_did(self):
        writer = ct.CaptureWriter(self.dir, self.PERIOD)
        client = whole_stats({"client.1": metrics()}, {"client.1": {}})
        for clock, stats, silent in (
            (0, whole_stats({}, {}), (0, 1)),
            (5, client, (1,)),
            (10, client, ()),
        ):
            writer.sample(ct.RawSample(1000.0 + clock, clock, stats, (), silent))
        lines, _, _ = self.replay()
        self.assertEqual([line["time"] for line in lines], [1010.0])

    def test_iterations_stop_a_replay_early(self):
        self.live()
        self.assertEqual(len(self.replay(iterations=2)[0]), 2)

    def write_capture(self, *clocks):
        writer = ct.CaptureWriter(self.dir, self.PERIOD)
        for clock in clocks:
            writer.sample(raw_sample(whole_stats({}, {}), clock=clock))

    def test_realtime_replay_waits_until_each_sample_is_due(self):
        self.write_capture(50, 55, 62)
        collector = ct.ReplayCollector(self.dir, realtime=True)
        collector.connect()
        self.now = 100.0
        with mock.patch.object(ct.time, "monotonic", lambda: self.now):
            self.assertEqual(collector.collect().clock, 0)
            self.assertEqual(collector.next_wait(99), 5)
            self.now = 105.5  # late: the next one is still due on time
            self.assertEqual(collector.collect().clock, 5)
            self.assertEqual(collector.next_wait(99), 6.5)
            self.now = 120
            collector.collect()
            self.assertEqual(collector.next_wait(99), 0)
            with self.assertRaises(ct.CaptureEnd):
                collector.collect()

    def test_empty_or_malformed_capture_ends_the_tool(self):
        self.write_capture()
        with self.assertRaisesRegex(ct.ToolError, "capture has no samples"):
            ct.ReplayCollector(self.dir, False).connect()
        (self.dir / ct.CAPTURE_SAMPLES_FILE).write_text(
            '{"time": 1, "clock": 0, "error": "x"}\n{"time": 1}\n'
        )
        collector = ct.ReplayCollector(self.dir, False)
        with self.assertRaisesRegex(ct.ToolError, r"samples.jsonl:2: not a sample"):
            collector.connect()
            collector.collect()
        (self.dir / ct.CAPTURE_META_FILE).write_text("{}")
        with self.assertRaisesRegex(ct.ToolError, "no positive mgr_stats_period"):
            ct.ReplayCollector(self.dir, False).connect()
        with self.assertRaisesRegex(ct.ToolError, "cannot read --load-state capture"):
            ct.ReplayCollector(self.dir / "missing", False).connect()

    def test_tui_keeps_the_last_sample_at_the_end_of_the_capture(self):
        app = make_tui()
        app.stdscr = mock.Mock()
        keys = [-1, ord("q")]
        app.stdscr.getch.side_effect = lambda: keys.pop(0)
        with (
            mock.patch.object(
                app.collector,
                "collect",
                side_effect=[
                    raw_sample({ct.GLOBAL_METRICS_KEY: {"client.1": []}}),
                    ct.CaptureEnd,
                ],
            ),
            mock.patch.object(app.collector, "next_wait", return_value=0),
            mock.patch.object(app.deriver, "snapshot", return_value={"n": 1}),
            mock.patch.object(app, "draw") as draw,
        ):
            app.run_display()
        self.assertEqual(
            [(c.args[0], c.args[2]) for c in draw.call_args_list],
            [({"n": 1}, True), ({"n": 1}, False)],
        )
        self.assertEqual(app.query_error, "end of the capture")
        self.assertEqual(app.stdscr.timeout.call_args_list[-1].args, (-1,))


class RealCaptureTest(unittest.TestCase):
    """A live-cluster capture of 257 kernel clients (see its README.txt)."""

    CAPTURE = TEST_DATA / "hog-watch-ceph1-257-kclients"

    def test_replay_prints_what_the_live_run_did(self):
        collector = ct.ReplayCollector(self.CAPTURE, realtime=False)
        collector.connect()
        app = make_batch(json=True)
        app.collector, app.deriver = collector, ct.Deriver(collector.mgr_stats_period)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            app.run(None)
        self.assertEqual(out.getvalue(), (self.CAPTURE / "expected.jsonl").read_text())


class CliTest(unittest.TestCase):
    def run_script(self, *args, env=None):
        return subprocess.run(
            [sys.executable, SCRIPT, *args],
            env=env,
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )

    def test_options_require_a_value(self):
        for option in ("-d", "--id", "--sort", "-n"):
            with self.subTest(option=option):
                r = self.run_script(option)
                self.assertEqual(r.returncode, 2)
                self.assertIn("expected one argument", r.stderr)

    def test_sort_must_name_a_column(self):
        r = self.run_script("--sort", "CAP_HIT")
        self.assertEqual(r.returncode, 2)
        self.assertIn("invalid choice: 'CAP_HIT'", r.stderr)
        self.assertIn("'read_speed'", r.stderr)

    def test_iterations_need_batch_and_a_positive_count(self):
        for args, message in (
            (("-n", "2"), "-n/--iterations requires -b/--batch"),
            (("--json",), "--json requires -b/--batch"),
            (("-b", "-n", "0"), "argument -n/--iterations: 0 is not a positive"),
        ):
            with self.subTest(args=args):
                r = self.run_script(*args)
                self.assertEqual(r.returncode, 2)
                self.assertIn(message, r.stderr)

    def test_state_options_need_their_mode(self):
        for args, message in (
            (
                ("-b", "--save-state", "x"),
                "--save-state requires -b/--batch and -n/--iterations",
            ),
            (
                ("--load-state", "x", "-d", "5"),
                "-d/--delay does not apply to --load-state",
            ),
            (("--load-state", "x", "--id", "a"), "--id does not apply to --load-state"),
            (("--load-state", "x", "--save-state", "y"), "not allowed with argument"),
            (("--no-delay",), "--no-delay requires --load-state"),
        ):
            with self.subTest(args=args):
                r = self.run_script(*args)
                self.assertEqual(r.returncode, 2)
                self.assertIn(message, r.stderr)

    def test_save_state_dir_in_use_fails_before_connecting(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "x").touch()
            r = self.run_script(
                "-b",
                "-n",
                "1",
                "--save-state",
                tmp,
                env={**os.environ, "CEPH_CONF": "/nonexistent/ceph.conf"},
            )
        self.assertEqual(r.returncode, 1)
        self.assertEqual(r.stderr, f"--save-state directory is not empty: {tmp}\n")

    def test_load_state_replays_without_a_cluster(self):
        with tempfile.TemporaryDirectory() as tmp:
            writer = ct.CaptureWriter(Path(tmp), 5)
            for clock in (0, 5):
                stats = whole_stats(
                    {"client.1": metrics()}, {"client.1": {"hostname": "n1"}}
                )
                writer.sample(raw_sample(stats, clock=clock))
            r = self.run_script("--load-state", tmp, "-b", "--json", "--no-delay")
        self.assertEqual(r.returncode, 0, r.stderr)
        lines = [json.loads(x) for x in r.stdout.splitlines()]
        self.assertEqual([x["interval"] for x in lines], [None, None])
        self.assertEqual([x["rows"][0]["host"] for x in lines], ["h1", "h1"])

    def test_filter_option(self):
        with tempfile.TemporaryDirectory() as tmp:
            writer = ct.CaptureWriter(Path(tmp), 5)
            stats = whole_stats(
                {"client.1": metrics(), "client.2": metrics()},
                {"client.1": {"hostname": "n1"}, "client.2": {"hostname": "n2"}},
            )
            writer.sample(raw_sample(stats))
            r = self.run_script(
                "--load-state", tmp, "-b", "--json", "--no-delay", "--filter", "2"
            )
        self.assertEqual(r.returncode, 0, r.stderr)
        (line,) = [json.loads(x) for x in r.stdout.splitlines()]
        self.assertEqual(line["filter"], "2")
        self.assertEqual([x["client_id"] for x in line["rows"]], [2])

    def test_column_options(self):
        for args, message in (
            (
                ("--columns", "read_speed", "--hide-columns", "write_speed"),
                "not allowed with argument",
            ),
            (
                ("--hide-columns", "read_speed,host"),
                "--hide-columns: host cannot be hidden",
            ),
            (
                ("--columns", "read_speed,nope"),
                "invalid column(s) 'nope' (choose from caps_hit,",
            ),
        ):
            with self.subTest(args=args):
                r = self.run_script(*args)
                self.assertEqual(r.returncode, 2)
                self.assertIn(message, r.stderr)

    def test_columns_select_the_table_but_not_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            writer = ct.CaptureWriter(Path(tmp), 5)
            stats = whole_stats(
                {"client.1": metrics()},
                {"client.1": {"hostname": "n1", "valid_metrics": ALL_METRICS}},
            )
            writer.sample(raw_sample(stats))
            replay = (
                "--load-state",
                tmp,
                "-b",
                "--no-delay",
                "--columns",
                "read_speed,host",
            )
            table = self.run_script(*replay)
            js = self.run_script(*replay, "--json")
            all_js = self.run_script(*replay[:-2], "--json")
        self.assertEqual(table.returncode, 0, table.stderr)
        self.assertEqual(
            [line.split() for line in table.stdout.splitlines()[1:4]],
            [["read_"], ["speed"], ["MiB/s", "host"]],
        )
        self.assertEqual(js.returncode, 0, js.stderr)
        self.assertEqual(js.stdout, all_js.stdout)

    def test_error_exits_1_with_message(self):
        r = self.run_script(env={**os.environ, "CEPH_CONF": "/nonexistent/ceph.conf"})
        self.assertEqual(r.returncode, 1)
        self.assertTrue(
            r.stderr.startswith("error reading config file /nonexistent/ceph.conf: "),
            r.stderr,
        )


if __name__ == "__main__":
    unittest.main()
