"""Unit tests for mds-ops-pretty.py inode resolution and path display."""

import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

import mds_common

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SCRIPT = os.path.join(REPO_ROOT, "cephfs", "mds-ops-pretty.py")

spec = importlib.util.spec_from_file_location("mds_ops_pretty", SCRIPT)
mop = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mop)

META, DATA = "meta", "data"
KEY = f"{META}:{DATA}:0xabc"  # inode 0xabc's cache key under make_cfg()


def make_cfg(**kw):
    defaults = {
        "meta_pool": META,
        "data_pool": DATA,
        "mds_dump_inode": False,
        "mds_dump_inode_interval": 0,
        "resolve": True,
        "cache_ttl": 3600,
    }
    return mop.Config(**(defaults | kw))


def make_stats():
    return {
        "dirty": False,
        "mds_queries": 0,
        "mds_last_query": float("-inf"),
        "seen": {},
        "mds_tried": {},
    }


class FmtTimestampTest(unittest.TestCase):
    """The timestamp column: local time, fractional seconds dropped."""

    def setUp(self):
        self.addCleanup(time.tzset)  # runs after the TZ patch is undone
        env = mock.patch.dict(os.environ, {"TZ": "CST6CDT,M3.2.0,M11.1.0"})
        env.start()
        self.addCleanup(env.stop)
        time.tzset()

    def test_local_time_truncated_to_second(self):
        for initiated_at, expected in {
            "2026-12-22T15:00:59.999999+0000": "2026-12-22 09:00:59",
            "2026-12-22T21:00:00.000000+0000": "2026-12-22 15:00:00",
            "2026-06-22T15:00:07.344809+0000": "2026-06-22 10:00:07",  # DST
            "2026-12-22T05:59:45.000000+0000": "2026-12-21 23:59:45",
            # MDS not on UTC
            "2026-12-22T15:00:07.344809+0100": "2026-12-22 08:00:07",
        }.items():
            with self.subTest(initiated_at):
                self.assertEqual(mop.fmt_timestamp(initiated_at), expected)

    def test_unparseable(self):
        self.assertEqual(mop.fmt_timestamp(""), "?")
        self.assertEqual(mop.fmt_timestamp("0.000000"), "0.000000")


class ResolveInodeTest(unittest.TestCase):
    """Lookup order: cache, metadata pool, data pool, stale cache, MDS."""

    def setUp(self):
        self.rados = mock.patch.object(mop, "_rados_inode_path").start()
        self.mds = mock.patch.object(mop, "_mds_inode_path").start()
        self.addCleanup(mock.patch.stopall)

    def resolve(self, cfg, cache=None, stats=None, rank=0):
        self.cache = {} if cache is None else cache
        self.stats = stats or make_stats()
        path, self.stale = mop.resolve_inode("0xabc", rank, cfg, self.cache, self.stats)
        return path

    def test_meta_pool_hit_skips_data_pool_and_mds(self):
        self.rados.side_effect = lambda ino, pool: "/dir" if pool == META else None
        self.assertEqual(self.resolve(make_cfg(mds_dump_inode=True)), "/dir")
        self.rados.assert_called_once_with("0xabc", META)
        self.mds.assert_not_called()
        self.assertTrue(self.stats["dirty"])

    def test_data_pool_used_for_files(self):
        self.rados.side_effect = lambda ino, pool: "/f" if pool == DATA else None
        self.assertEqual(self.resolve(make_cfg(mds_dump_inode=True)), "/f")
        self.assertEqual(
            self.rados.call_args_list,
            [mock.call("0xabc", META), mock.call("0xabc", DATA)],
        )
        self.mds.assert_not_called()

    def test_data_pool_skipped_when_unknown(self):
        self.rados.return_value = None
        self.assertIsNone(self.resolve(make_cfg(data_pool=None)))
        self.rados.assert_called_once_with("0xabc", META)

    def test_root_needs_no_lookup(self):
        cfg, stats = make_cfg(mds_dump_inode=True), make_stats()
        self.assertEqual(mop.resolve_inode("0x1", 0, cfg, {}, stats), ("/", False))
        self.rados.assert_not_called()
        self.mds.assert_not_called()

    def test_mds_not_asked_unless_opted_in(self):
        self.rados.return_value = None
        self.assertIsNone(self.resolve(make_cfg()))
        self.mds.assert_not_called()
        self.assertEqual(self.stats["mds_queries"], 0)
        self.assertFalse(self.stats["dirty"])

    def test_mds_asked_on_ops_rank_when_rados_misses(self):
        self.rados.return_value = None
        self.mds.return_value = "/new"
        self.assertEqual(self.resolve(make_cfg(mds_dump_inode=True), rank=2), "/new")
        self.mds.assert_called_once_with("0xabc", 2)
        self.assertEqual(self.stats["mds_queries"], 1)
        self.assertTrue(self.stats["dirty"])  # MDS answers are cached like rados ones

    def test_mds_not_asked_when_rank_unknown(self):
        self.rados.return_value = None
        self.assertIsNone(self.resolve(make_cfg(mds_dump_inode=True), rank=None))
        self.mds.assert_not_called()

    def test_stale_cache_entry_preferred_over_mds(self):
        self.rados.return_value = None
        cache = {KEY: {"path": "/old", "ts": 0}}  # expired
        self.assertEqual(self.resolve(make_cfg(mds_dump_inode=True), cache), "/old")
        self.mds.assert_not_called()

    def test_stale_entry_marked_and_not_restamped(self):
        self.rados.return_value = None
        cache = {KEY: {"path": "/old", "ts": 5}}  # expired
        self.assertEqual(self.resolve(make_cfg(), cache), "/old")
        self.assertTrue(self.stale)
        # Left expired, so the next run re-checks it, and nothing new to save.
        self.assertEqual(cache[KEY], {"path": "/old", "ts": 5})
        self.assertFalse(self.stats["dirty"])

    def test_fresh_entry_needs_no_lookup(self):
        cache = {KEY: {"path": "/c", "ts": time.time()}}
        self.assertEqual(self.resolve(make_cfg(), cache), "/c")
        self.assertFalse(self.stale)
        self.rados.assert_not_called()

    def test_expired_entry_refreshed_by_rados(self):
        self.rados.return_value = "/new"
        cache = {KEY: {"path": "/old", "ts": 5}}
        self.assertEqual(self.resolve(make_cfg(), cache), "/new")
        self.assertFalse(self.stale)
        self.assertGreater(cache[KEY]["ts"], 5)
        self.assertTrue(self.stats["dirty"])

    def test_each_inode_looked_up_once_per_run(self):
        self.rados.return_value = None
        cfg, cache, stats = (
            make_cfg(),
            {KEY: {"path": "/o", "ts": 5}},
            make_stats(),
        )
        for _ in range(3):
            self.assertEqual(
                mop.resolve_inode("0xabc", 0, cfg, cache, stats), ("/o", True)
            )
        self.assertEqual(self.rados.call_count, 2)  # meta + data pool, once

    def test_cache_key_includes_data_pool(self):
        # A path read from another data pool must not be served for this one.
        self.rados.return_value = None
        cache = {f"{META}:other.data:0xabc": {"path": "/elsewhere", "ts": time.time()}}
        self.assertIsNone(self.resolve(make_cfg(), cache))
        self.assertEqual(mop.inode_cache_key(make_cfg(), "0xabc"), KEY)

    def test_other_ranks_asked_after_a_miss(self):
        # Ops on one inode from several ranks: only the rank caching it can answer.
        self.rados.return_value = None
        self.mds.side_effect = lambda ino, rank: "/on1" if rank == 1 else None
        cfg, cache, stats = make_cfg(mds_dump_inode=True), {}, make_stats()
        resolve = lambda rank: mop.resolve_inode("0xabc", rank, cfg, cache, stats)
        self.assertEqual(resolve(0), (None, False))
        self.assertEqual(resolve(0), (None, False))  # rank 0 not asked twice
        self.assertEqual(resolve(1), ("/on1", False))
        self.assertEqual(resolve(0), ("/on1", False))  # answered, no more queries
        self.assertEqual(
            self.mds.call_args_list, [mock.call("0xabc", 0), mock.call("0xabc", 1)]
        )
        self.assertEqual(self.rados.call_count, 2)  # meta + data pool, once
        self.assertEqual(cache[KEY]["path"], "/on1")
        self.assertTrue(stats["dirty"])

    def test_mds_queries_rate_limited(self):
        self.rados.return_value = None
        self.mds.return_value = None
        clock = [100.0]
        sleeps = []

        def sleep(secs):
            sleeps.append(secs)
            clock[0] += secs

        cfg, stats = (
            make_cfg(mds_dump_inode=True, mds_dump_inode_interval=1.0),
            make_stats(),
        )
        with (
            mock.patch.object(mop.time, "monotonic", side_effect=lambda: clock[0]),
            mock.patch.object(mop.time, "sleep", side_effect=sleep),
        ):
            mop.resolve_inode("0xa", 0, cfg, {}, stats)  # first query: no wait
            clock[0] += 0.25
            mop.resolve_inode("0xb", 0, cfg, {}, stats)  # 0.25 s later: waits 0.75 s
            clock[0] += 5
            mop.resolve_inode("0xc", 0, cfg, {}, stats)  # long after: no wait
            mop.resolve_inode("0xc", 0, cfg, {}, stats)  # no query, so no wait
        self.assertEqual(sleeps, [0.75])
        self.assertEqual(stats["mds_queries"], 3)

    def test_failed_mds_lookup_not_repeated_within_run(self):
        self.rados.return_value = None
        self.mds.return_value = None
        cfg, cache, stats = make_cfg(mds_dump_inode=True), {}, make_stats()
        for _ in range(3):
            self.assertEqual(
                mop.resolve_inode("0xabc", 0, cfg, cache, stats), (None, False)
            )
        self.mds.assert_called_once()
        self.assertEqual(stats["mds_queries"], 1)


class MdsInodePathTest(unittest.TestCase):
    def run_with(self, stdout, returncode=0):
        result = subprocess.CompletedProcess([], returncode, stdout=stdout, stderr=b"")
        with mock.patch.object(mop.subprocess, "run", return_value=result) as run:
            path = mop._mds_inode_path("0x10", 1)
        self.assertEqual(
            run.call_args.args[0], ["ceph", "tell", "mds.1", "dump", "inode", "0x10"]
        )
        return path

    def test_path_from_dump(self):
        self.assertEqual(self.run_with(json.dumps({"path": "/a/b"}).encode()), "/a/b")

    def test_non_utf8_xattr_values_tolerated(self):
        raw = b'{"path": "/a", "xattrs": [{"val": "\x81\x84"}]}'
        self.assertEqual(self.run_with(raw), "/a")

    def test_not_cached_on_this_rank(self):
        msg = b"dump inode failed, wrong inode number or the inode is not cached"
        self.assertIsNone(self.run_with(msg))

    def test_nonzero_exit(self):
        self.assertIsNone(self.run_with(b"", returncode=1))

    def test_empty_or_missing_path(self):
        self.assertIsNone(self.run_with(b'{"path": ""}'))
        self.assertIsNone(self.run_with(b"[]"))

    def test_timeout_is_a_miss(self):
        timeout = subprocess.TimeoutExpired("ceph", mds_common.LOOKUP_TIMEOUT)
        with mock.patch.object(mop.subprocess, "run", side_effect=timeout) as run:
            self.assertIsNone(mop._mds_inode_path("0x10", 1))
        self.assertEqual(run.call_args.kwargs["timeout"], mds_common.LOOKUP_TIMEOUT)


def backtrace_json(*ancestors):
    """ceph-dencoder output for a backtrace; ancestors as (dirino, dname), innermost first."""
    items = [{"dirino": d, "dname": n, "version": 1} for d, n in ancestors]
    return json.dumps({"ino": 0xABC, "ancestors": items, "pool": 20}).encode()


class RadosInodePathTest(unittest.TestCase):
    """Backtrace lookup: `rados getxattr` piped into `ceph-dencoder`."""

    def run_with(self, dencoder_stdout, rados_rc=0):
        results = [
            subprocess.CompletedProcess([], rados_rc, stdout=b"raw", stderr=b""),
            subprocess.CompletedProcess([], 0, stdout=dencoder_stdout, stderr=b""),
        ]
        with mock.patch.object(mop.subprocess, "run", side_effect=results) as run:
            path = mop._rados_inode_path("0xabc", "pool")
        self.run = run
        return path

    def test_path_under_root(self):
        bt = backtrace_json((0x10, "f.db"), (0x20, "dir"), (0x1, "top"))
        self.assertEqual(self.run_with(bt), "/top/dir/f.db")
        self.assertEqual(
            self.run.call_args_list[0].args[0],
            ["rados", "-p", "pool", "getxattr", "abc.00000000", "parent"],
        )

    def test_non_utf8_name(self):
        bt = backtrace_json((0x1, "caf@")).replace(b"@", b"\xe9")
        self.assertEqual(self.run_with(bt), "/caf\ufffd")

    def test_stray_shown_like_dump_inode(self):
        # An unlinked but still open file: rank 0's stray3 (0x603) in its mdsdir (0x100).
        bt = backtrace_json((0x603, "10000abc"), (0x100, "stray3"))
        self.assertEqual(self.run_with(bt), "~mds0/stray3/10000abc")
        bt = backtrace_json((0x60A, "10000abc"), (0x101, "stray0"))
        self.assertEqual(self.run_with(bt), "~mds1/stray0/10000abc")

    def test_unknown_base_inode(self):
        self.assertIsNone(self.run_with(backtrace_json((0x5000, "x"))))

    def test_no_ancestors(self):
        self.assertIsNone(self.run_with(backtrace_json()))

    def test_no_backtrace(self):
        self.assertIsNone(self.run_with(b"", rados_rc=2))
        self.assertEqual(self.run.call_count, 1)

    def test_timeout_is_a_miss(self):
        timeout = subprocess.TimeoutExpired("rados", mds_common.LOOKUP_TIMEOUT)
        with mock.patch.object(mop.subprocess, "run", side_effect=timeout) as run:
            self.assertIsNone(mop._rados_inode_path("0xabc", "pool"))
        self.assertEqual(run.call_args.kwargs["timeout"], mds_common.LOOKUP_TIMEOUT)


class DefaultDataPoolTest(unittest.TestCase):
    FS_LS = json.dumps(
        [
            {"name": "a", "metadata_pool": "a.meta", "data_pools": ["a.data", "a.ec"]},
            {"name": "b", "metadata_pool": "b.meta", "data_pools": ["b.data"]},
        ]
    )

    def run_with(self, meta_pool, stdout=FS_LS, returncode=0):
        result = subprocess.CompletedProcess([], returncode, stdout=stdout, stderr="")
        with mock.patch.object(mop.subprocess, "run", return_value=result):
            return mop.default_data_pool(meta_pool)

    def test_first_data_pool_of_matching_fs(self):
        self.assertEqual(self.run_with("b.meta"), "b.data")
        self.assertEqual(self.run_with("a.meta"), "a.data")

    def test_no_matching_fs(self):
        self.assertIsNone(self.run_with("cephfs.default.meta"))

    def test_command_fails(self):
        self.assertIsNone(self.run_with("a.meta", stdout="", returncode=1))


class OpRowPathTest(unittest.TestCase):
    """The path column: parent dir + entry, or target inode + xattr name."""

    def path_for(self, action_args, resolved, rank=0, cfg=None, stale=False):
        op = {
            "description": f"client_request(client.7:1 {action_args} "
            "2026-12-02T19:16:15.048+0000 caller_uid=1, caller_gid=2{})",
            "type_data": {},
        }
        with mock.patch.object(
            mop, "resolve_inode", return_value=(resolved, stale)
        ) as res:
            row = mop.op_row(op, rank, {}, {}, cfg or make_cfg(), None, make_stats())
        self.res = res
        return row[-1]

    def test_entry_in_directory(self):
        self.assertEqual(self.path_for("create #0x10/f.db", "/d"), "/d/f.db")

    def test_setxattr_names_xattr_not_entry(self):
        self.assertEqual(
            self.path_for("setxattr #0x10 user.XrdCks.adler32", "/d/file"),
            "/d/file [xattr user.XrdCks.adler32]",
        )

    def test_unresolved_label(self):
        self.assertEqual(self.path_for("create #0x10/f.db", None), "(unresolved)/f.db")
        self.assertEqual(
            self.path_for("rmxattr #0x10 user.a", None), "(unresolved) [xattr user.a]"
        )
        self.assertEqual(self.path_for("getattr AsXsFs #0x10", None), "(unresolved)")

    def test_name_with_spaces(self):
        self.assertEqual(
            self.path_for("create #0x10/my file.txt", "/d"), "/d/my file.txt"
        )
        # rename: the second path starts at " #0x"
        self.assertEqual(
            self.path_for("rename #0x10/new name #0x20/old", "/d"), "/d/new name"
        )

    def test_stale_mark(self):
        self.assertEqual(
            self.path_for("create #0x10/f.db", "/d", stale=True), "/d/f.db (stale)"
        )
        self.assertEqual(
            self.path_for("setxattr #0x10 user.a", "/d/f", stale=True),
            "/d/f (stale) [xattr user.a]",
        )
        self.assertEqual(
            self.path_for("getattr AsXsFs #0x10", "/d/f", stale=True), "/d/f (stale)"
        )

    def test_entry_in_root_has_single_slash(self):
        self.assertEqual(self.path_for("lookup #0x1/home", "/"), "/home")

    def test_resolution_disabled(self):
        path = self.path_for("create #0x10/f.db", "/d", cfg=make_cfg(resolve=False))
        self.assertEqual(path, "(unresolved)/f.db")
        self.res.assert_not_called()

    def test_unknown_rank_passed_as_none(self):
        self.path_for("create #0x10/f.db", "/d", rank=None)
        self.assertIsNone(self.res.call_args.args[1])


class OpRowTest(unittest.TestCase):
    def row_for(self, description, flag):
        op = {
            "description": description,
            "type_data": {"flag_point": flag, "op_type": "internal_op"},
        }
        return mop.op_row(op, 0, {}, {}, make_cfg(resolve=False), None, make_stats())

    def test_internal_op_gets_action_and_reqid(self):
        row = self.row_for("internal op fragmentdir:mds.0:2", "dispatched")
        self.assertEqual(
            row,
            (
                "0",
                "?",
                "0ms",
                "0ms",
                "internal_op",
                "fragmentdir",
                "dispatched",
                "-",
                "-",
                "mds.0:2",
                "-",
                "n/a",
                "-",
                "-",
            ),
        )

    def test_client_op_has_a_cell_per_column(self):
        row = self.row_for(
            "client_request(client.7:1 lookup #0x10/f "
            "2026-12-02T19:16:15.048+0000 caller_uid=1, caller_gid=2{})",
            "submit entry: getattr",
        )
        cells = dict(zip(mop.COLUMNS, row, strict=True))
        self.assertEqual(cells["flag_point"], "getattr")
        self.assertEqual(cells["inode"], "0x10")

    def test_unparseable_op_is_free_text_after_age(self):
        self.assertEqual(
            self.row_for("gibberish", "dispatched"),
            (
                "0",
                "?",
                "0ms",
                "0ms",
                "internal_op  dispatched  [unparseable: gibberish]",
            ),
        )


class ClientHostTest(unittest.TestCase):
    """The host column: reverse DNS name, else IP, never the reported hostname."""

    def setUp(self):
        mop._client_host.cache_clear()
        self.addCleanup(mop._client_host.cache_clear)
        patcher = mock.patch.object(mop.socket, "gethostbyaddr")
        self.lookup = patcher.start()
        self.addCleanup(patcher.stop)

    def host_cell(self, clients):
        op = {
            "description": "client_request(client.7:1 lookup #0x10/f "
            "2026-12-02T19:16:15.048+0000 caller_uid=1, caller_gid=2{})"
        }
        cfg = make_cfg(resolve=False)
        row = mop.op_row(op, 0, clients, {}, cfg, None, make_stats())
        cells = dict(zip(mop.COLUMNS, row, strict=True))
        self.assertEqual(cells["client"], "7")
        return cells["host"]

    def test_dns_name_wins_over_reported_hostname(self):
        self.lookup.return_value = ("node1.example.org", [], ["10.0.0.1"])
        clients = {7: {"ip": "10.0.0.1", "hostname": "reported"}}
        self.assertEqual(self.host_cell(clients), "node1")

    def test_unresolvable_ip_is_shown_and_looked_up_once(self):
        clients = {7: {"ip": "10.0.0.1", "hostname": "reported"}}
        for exc in (mop.socket.herror, mop.socket.gaierror):
            with self.subTest(exc=exc):
                mop._client_host.cache_clear()
                self.lookup.reset_mock()
                self.lookup.side_effect = exc
                self.assertEqual(self.host_cell(clients), "10.0.0.1")
                self.assertEqual(self.host_cell(clients), "10.0.0.1")
                self.lookup.assert_called_once_with("10.0.0.1")

    def test_unknown_client_or_ip_is_not_looked_up(self):
        for clients in ({}, {7: {"ip": "", "hostname": "reported"}}):
            with self.subTest(clients=clients):
                self.assertEqual(self.host_cell(clients), "?")
        self.lookup.assert_not_called()


class ColumnWidthsTest(unittest.TestCase):
    TITLES = tuple(mop.COLUMNS)
    ROW = tuple(f"v{i}" for i in range(len(TITLES)))

    def assert_aligned(self, header, line, row):
        for title, cell in zip(self.TITLES, row, strict=True):
            start, at = header.index(title), line.index(cell)
            if title in ("dur", "age"):  # right-aligned
                start += len(title)
                at += len(cell)
            self.assertEqual(at, start, title)

    def dynamic_table(self, *rows):
        widths = mop.dynamic_widths(rows)
        return [mop.format_row(row, widths) for row in (self.TITLES, *rows)]

    def test_fixed_widths_align_short_cells(self):
        widths = mop.COLUMNS.values()
        self.assert_aligned(
            mop.format_row(self.TITLES, widths),
            mop.format_row(self.ROW, widths),
            self.ROW,
        )

    def test_dynamic_widths_align_cells_of_any_length(self):
        for i, title in enumerate(self.TITLES[:-1]):
            with self.subTest(column=title):
                wide = (*self.ROW[:i], "x" * 60, *self.ROW[i + 1 :])
                header, *lines = self.dynamic_table(wide, self.ROW)
                self.assert_aligned(header, lines[0], wide)
                self.assert_aligned(header, lines[1], self.ROW)

    def test_dynamic_widths_shrink_to_content(self):
        header, _ = self.dynamic_table(self.ROW)
        self.assertEqual(header, "  ".join(self.TITLES))

    def test_last_cell_does_not_widen_columns(self):
        free_text = ("0", "?", "0ms", "0ms", "y" * 200)
        header, _, line = self.dynamic_table(self.ROW, free_text)
        self.assertEqual(header, "  ".join(self.TITLES))
        self.assertEqual(line.index("y"), header.index("type"))

    def test_hidden_column_is_left_out(self):
        widths = mop.dynamic_widths([self.ROW])
        free_text = ("0", "?", "1ms", "2ms", "text")
        header, line, free = (
            mop.format_row(row, widths, hidden={"age"}).split()
            for row in (self.TITLES, self.ROW, free_text)
        )
        self.assertEqual(header, [t for t in self.TITLES if t != "age"])
        self.assertEqual(line, [*self.ROW[:3], *self.ROW[4:]])
        self.assertEqual(free, ["0", "?", "1ms", "text"])


class ExtraInfoTest(unittest.TestCase):
    def info(self, rule, type_, wait, action="setfilelock"):
        return mop.extra_info(
            action,
            f"rule {rule}, type {type_}, owner 15026360541095561132, pid 1944832, "
            f"start 0, length 0, wait {wait} #0xabc",
        )

    def test_lock_requests(self):
        for codes, expected in {
            (2, 2, 1): "flock exclusive blocking pid=1944832",
            (1, 1, 0): "fcntl shared nonblocking pid=1944832",
            (2, 4, 0): "flock unlock pid=1944832",
            (3, 4, 0): "fcntl-intr unlock pid=1944832",
            (4, 4, 0): "flock-intr unlock pid=1944832",
            (9, 8, 1): "rule=9 type=8 blocking pid=1944832",
        }.items():
            with self.subTest(codes=codes):
                self.assertEqual(self.info(*codes), expected)

    def test_unparseable_lock_request(self):
        self.assertEqual(mop.extra_info("setfilelock", "#0xabc"), "?")

    def test_other_actions(self):
        mtime = "mtime=2026-06-23T10:00:00.000000+0000"
        for (action, args), expected in {
            ("getattr", "pAsLsXsFs #0xabc"): "pAsLsXsFs",
            ("getattr", "- #0xabc"): "-",
            ("setattr", f"mode=0100644 size=0 {mtime} #0xabc"): (
                f"mode=0100644 size=0 {mtime}"
            ),
            ("setattr", "#0xabc"): "-",
            ("setattr", "#0xabc/size=1 uid=2"): "-",
            ("lookup", "#0xabc/name"): "n/a",
            ("create", "#0xabc/owner_uid=1"): "n/a",
            ("create", "owner_uid=1, owner_gid=2 #0xabc/f"): "not-implemented",
        }.items():
            with self.subTest(action=action, args=args):
                self.assertEqual(mop.extra_info(action, args), expected)
        self.assertEqual(self.info(2, 2, 1, action="getfilelock"), "not-implemented")

    def test_setattr_time_not_taken_for_the_op_timestamp(self):
        m = mop.DESC_RE.match(
            "client_request(client.5:6 setattr size=0 "
            "mtime=2026-06-23T10:00:00.000000+0000 #0xabc "
            "2026-06-23T10:00:01.000000+0000 caller_uid=1, caller_gid=1{1,})"
        )
        self.assertEqual(
            mop.extra_info(m["action"], m["args"]),
            "size=0 mtime=2026-06-23T10:00:00.000000+0000",
        )


class FmtDurTest(unittest.TestCase):
    def test_units(self):
        self.assertEqual(mop.fmt_dur(0.5), "500ms")
        self.assertEqual(mop.fmt_dur(42.399), "42.4s")
        self.assertEqual(mop.fmt_dur(61.25), "1m1s")
        self.assertEqual(mop.fmt_dur(3599.4), "59m59s")
        self.assertEqual(mop.fmt_dur(3600), "1h0m")
        self.assertEqual(mop.fmt_dur(155361.9), "43h9m")
        self.assertEqual(mop.fmt_dur(4294967295), "?")

    def test_rounding_carries_into_next_unit(self):
        self.assertEqual(mop.fmt_dur(0.9996), "1.0s")
        self.assertEqual(mop.fmt_dur(59.94), "59.9s")
        self.assertEqual(mop.fmt_dur(59.96), "1m0s")
        self.assertEqual(mop.fmt_dur(119.6), "2m0s")
        self.assertEqual(mop.fmt_dur(3599.6), "1h0m")


class DescRegexTest(unittest.TestCase):
    def test_flags_between_timestamp_and_caller(self):
        m = mop.DESC_RE.match(
            "client_request(client.7:1 getattr pAsLsXsFs #0x10 "
            "2026-12-02T19:16:15.048+0000 FWD=1 RETRY=2 ASYNC "
            "caller_uid=55536, caller_gid=1000{})"
        )
        self.assertEqual(
            (m["uid"], m["gid"], m["args"]), ("55536", "1000", "pAsLsXsFs #0x10")
        )


class MdsTellTimeoutTest(unittest.TestCase):
    """A stuck MDS rank must not hang the run."""

    def setUp(self):
        timeout = subprocess.TimeoutExpired("ceph", mds_common.MDS_TELL_TIMEOUT)
        mock.patch.object(mop.subprocess, "run", side_effect=timeout).start()
        self.addCleanup(mock.patch.stopall)

    def test_ops_dump_timeout_is_a_failure(self):
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertIsNone(mop.query_mds_dump("dump_ops_in_flight", 1, fatal=False))
        self.assertIn("no answer within", err.getvalue())

    def test_client_ls_timeout_is_a_failure(self):
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertIsNone(mop.query_client_ls_live(1))


class LdapsearchTest(unittest.TestCase):
    def test_unreachable_server_not_retried_per_id(self):
        down = subprocess.CompletedProcess([], 255, "", "Can't contact LDAP server")
        with (
            mock.patch.object(mop, "_LDAP3_AVAILABLE", False),
            mock.patch.object(mop, "_LDAPSEARCH", "/usr/bin/ldapsearch"),
            mock.patch.object(mop.subprocess, "run", return_value=down) as run,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            ldap = mop.LdapResolver("ldap://x", "ou=People", "ou=Group")
            self.assertIsNone(ldap.resolve_uid("1"))
            self.assertIsNone(ldap.resolve_gid("2"))
        run.assert_called_once()


class ClientLsCacheTest(unittest.TestCase):
    """The cache is used only if it's for the same cluster (fsid)."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = tmp.name
        self.live = mock.patch.object(
            mop,
            "query_client_ls_live",
            return_value={7: {"ip": "1.2.3.4", "hostname": "live"}},
        ).start()
        self.addCleanup(mock.patch.stopall)

    def load(self, fsid):
        with mock.patch.object(mop, "get_fsid", return_value=fsid):
            return mop.load_client_ls_cached(None, 0, 600, None, self.dir)

    def test_same_cluster_hits_other_cluster_misses(self):
        self.load("A")  # writes the cache, stamped A
        self.live.return_value = {7: {"ip": "1.2.3.4", "hostname": "new"}}
        clients, info = self.load("A")
        self.assertEqual(clients[7]["hostname"], "live")  # from cache
        self.assertIsNotNone(info)
        self.assertEqual(self.live.call_count, 1)
        clients, info = self.load("B")
        self.assertEqual(clients[7]["hostname"], "new")  # other cluster: live query
        self.assertIsNone(info)
        self.assertEqual(self.live.call_count, 2)


class SaveInodeCacheTest(unittest.TestCase):
    """Saving merges with entries another run wrote in the meantime."""

    def saved(self, on_disk, cache):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "cache.json")
            with open(path, "w") as f:
                f.write(on_disk)
            mop.save_inode_cache(path, cache)
            with open(path) as f:
                return json.load(f)

    def test_newer_entry_wins_and_invalid_ones_are_dropped(self):
        on_disk = {
            "newer": {"path": "/disk", "ts": 2},
            "older": {"path": "/disk", "ts": 0},
            "tie": {"path": "/disk", "ts": 1},
            "disk-only": {"path": "/disk", "ts": 0},
            "disk-unresolved": {"path": None, "ts": 9},
            "disk-junk": 5,
            "unresolved-on-disk": {"path": None, "ts": 9},
        }
        cache = {
            "newer": {"path": "/mem", "ts": 1},
            "older": {"path": "/mem", "ts": 1},
            "tie": {"path": "/mem", "ts": 1},
            "mem-unresolved": {"path": None, "ts": 9},
            "mem-junk": "x",
            "unresolved-on-disk": {"path": "/mem", "ts": 1},
        }
        merged = self.saved(json.dumps(on_disk), cache)
        self.assertEqual(
            {k: v["path"] for k, v in merged.items()},
            {
                "newer": "/disk",
                "older": "/mem",
                "tie": "/mem",
                "disk-only": "/disk",
                "unresolved-on-disk": "/mem",
            },
        )

    def test_unusable_file_is_replaced(self):
        cache = {"k": {"path": "/mem", "ts": 1}}
        for on_disk in ("not json", "[1]"):
            with self.subTest(on_disk=on_disk):
                self.assertEqual(self.saved(on_disk, cache), cache)


class NonUtf8OutputTest(unittest.TestCase):
    """Ceph emits non-UTF-8 file names as raw bytes; one such op mustn't crash the run."""

    RAW = b'{"ops": [{"description": "x #0x1/caf\xe9"}]}'

    def run_real(self, func, *args):
        # Run a real subprocess emitting RAW, so the caller's own decoding settings are tested.
        real_run = subprocess.run
        emit = f"import sys; sys.stdout.buffer.write({self.RAW!r})"
        with mock.patch.object(
            mop.subprocess,
            "run",
            side_effect=lambda cmd, **kw: real_run([sys.executable, "-c", emit], **kw),
        ):
            return func(*args)

    def test_ops_dump(self):
        data = self.run_real(mop.query_mds_dump, "dump_ops_in_flight", 0)
        self.assertEqual(data["ops"][0]["description"], "x #0x1/caf\ufffd")

    def test_client_ls(self):
        # Not a list of client records, but decoding is what's under test.
        with mock.patch.object(
            mds_common, "_parse_client_records", side_effect=lambda r: r
        ):
            data = self.run_real(mop.query_client_ls_live, 0)
        self.assertIn("\ufffd", data["ops"][0]["description"])


class OfflineTest(unittest.TestCase):
    """Replaying saved files on a machine without the Ceph CLIs, or with odd bytes in them."""

    def test_saved_client_ls_with_non_utf8(self):
        fd, path = tempfile.mkstemp(suffix=".json")
        self.addCleanup(os.unlink, path)
        rec = {
            "id": 7,
            "entity": {"addr": {"addr": "10.0.0.1:0/1"}},
            "client_metadata": {"hostname": "h1", "root": "/caf@"},
        }
        with os.fdopen(fd, "wb") as f:
            f.write(json.dumps([rec]).encode().replace(b"@", b"\xe9"))
        self.assertEqual(
            mop.load_client_ls([path]), {7: {"ip": "10.0.0.1", "hostname": "h1"}}
        )

    def test_missing_binaries_are_a_miss(self):
        missing = FileNotFoundError(2, "No such file or directory", "rados")
        with mock.patch.object(mop.subprocess, "run", side_effect=missing):
            self.assertIsNone(mop._rados_inode_path("0xabc", "pool"))
            self.assertIsNone(mop._mds_inode_path("0xabc", 0))
            self.assertIsNone(mop.default_data_pool("meta"))
            self.assertIsNone(mop.get_fsid())
            with contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertIsNone(mop.query_client_ls_live(0))
        self.assertIn("client ls failed", err.getvalue())


class JsonFileRankTest(unittest.TestCase):
    """With --json-file, only --mds-rank says which rank the dump came from."""

    def setUp(self):
        fd, self.path = tempfile.mkstemp(suffix=".json")
        self.addCleanup(os.unlink, self.path)
        desc = (
            "client_request(client.7:1 create #0x10/caf@.db "
            "2026-12-02T19:16:15.048+0000 caller_uid=1, caller_gid=2{})"
        )
        with os.fdopen(fd, "wb") as f:
            # \xe9: a non-UTF-8 file name in a saved dump must not crash the run either.
            f.write(
                json.dumps({"ops": [{"description": desc}]})
                .encode()
                .replace(b"@", b"\xe9")
            )

    def main(self, *argv, real_resolve=False):
        """Run main() on the fixture; resolve_inode is stubbed unless real_resolve."""
        resolve = (
            {"wraps": mop.resolve_inode}
            if real_resolve
            else {"return_value": ("/d", False)}
        )
        with (
            mock.patch.object(
                sys, "argv", ["mds-ops-pretty.py", "--json-file", self.path, *argv]
            ),
            mock.patch.object(mop, "load_client_ls_cached", return_value=({}, None)),
            mock.patch.object(mop, "default_data_pool", return_value=DATA),
            mock.patch.object(mop, "resolve_inode", **resolve) as res,
            contextlib.redirect_stdout(io.StringIO()) as out,
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            try:
                rc = mop.main()
            except SystemExit as exc:
                rc = exc.code
        self.res, self.err = res, err.getvalue()
        return rc, out.getvalue().splitlines()[1:]

    def test_rows_printed_as_resolved_unless_dynamic_widths(self):
        """An error while resolving the op's inode shows what was printed before it."""
        for argv, header_printed in {(): True, ("--dynamic-widths",): False}.items():
            with (
                self.subTest(argv=argv),
                mock.patch.object(mop, "op_row", side_effect=KeyboardInterrupt),
                mock.patch("builtins.print") as printed,
                self.assertRaises(KeyboardInterrupt),
            ):
                self.main("--no-inode-cache", *argv)
            self.assertEqual(printed.called, header_printed)

    def test_age_only_for_finished_ops(self):
        with open(self.path, errors="replace") as f:
            ops = json.load(f)["ops"]
        for dump, shown in (
            ({"ops": ops, "num_ops": 1}, False),
            ({"ops": ops, "complaint_time": 30.0, "num_blocked_ops": 1}, False),
            ({"size": 20, "duration": 600, "ops": ops}, True),
            (ops, True),
        ):
            with (
                self.subTest(dump=dump),
                mock.patch.object(mop.json, "load", return_value=dump),
                mock.patch.object(mop, "format_row", wraps=mop.format_row) as fmt,
            ):
                rc, rows = self.main("--no-inode-cache")
                self.assertEqual((rc, len(rows)), (0, 1))
                self.assertEqual(
                    ["age" not in c.args[2] for c in fmt.mock_calls], [shown] * 2
                )

    def test_timestamp_only_with_flag(self):
        for argv, shown in {(): False, ("--timestamps",): True}.items():
            with (
                self.subTest(argv=argv),
                mock.patch.object(mop, "format_row", wraps=mop.format_row) as fmt,
            ):
                rc, _ = self.main("--no-inode-cache", *argv)
                self.assertEqual(rc, 0)
                self.assertEqual(
                    ["timestamp" not in c.args[2] for c in fmt.mock_calls], [shown] * 2
                )

    def test_dynamic_widths_flag_narrows_columns(self):
        _, (fixed,) = self.main("--no-inode-cache")
        rc, (dynamic,) = self.main("--no-inode-cache", "--dynamic-widths")
        self.assertEqual(rc, 0)
        self.assertEqual(dynamic.split(), fixed.split())
        self.assertLess(len(dynamic), len(fixed))

    def test_mds_dump_inode_needs_rank(self):
        rc, _ = self.main(
            "--mds-dump-inode",
            "--yes-i-know-mds-dump-inode-may-cause-mds-crashes",
            "--no-inode-cache",
        )
        self.assertEqual(rc, 2)
        self.assertIn("needs --mds-rank", self.err)
        self.res.assert_not_called()

    def test_given_rank_shown_and_used_for_lookups(self):
        rc, lines = self.main(
            "--mds-rank",
            "1",
            "--mds-dump-inode",
            "--yes-i-know-mds-dump-inode-may-cause-mds-crashes",
            "--no-inode-cache",
        )
        self.assertEqual(rc, 0)
        self.assertEqual(lines[0].split()[0], "1")
        self.assertEqual(self.res.call_args.args[1], 1)

    def test_mds_dump_inode_needs_acknowledgement(self):
        rc, _ = self.main("--mds-rank", "1", "--mds-dump-inode", "--no-inode-cache")
        self.assertEqual(rc, 2)
        self.assertIn(
            "--mds-dump-inode needs --yes-i-know-mds-dump-inode-may-cause-mds-crashes",
            self.err,
        )
        self.res.assert_not_called()

    def test_acknowledgement_alone_rejected(self):
        rc, _ = self.main(
            "--yes-i-know-mds-dump-inode-may-cause-mds-crashes", "--no-inode-cache"
        )
        self.assertEqual(rc, 2)
        self.assertIn("has no effect without --mds-dump-inode", self.err)

    def test_acknowledgement_help_explains_the_crash(self):
        with (
            contextlib.redirect_stdout(io.StringIO()) as out,
            mock.patch.object(sys, "argv", ["mds-ops-pretty.py", "--help"]),
            self.assertRaises(SystemExit),
        ):
            mop.main()
        text = " ".join(out.getvalue().split())
        self.assertIn("empty value", text)
        self.assertIn('security.selinux=""', text)
        self.assertIn("v20.0.0", text)

    def test_mds_dump_inode_conflicts_with_no_resolve(self):
        rc, _ = self.main("--mds-dump-inode", "--no-resolve-inodes")
        self.assertEqual(rc, 2)
        self.assertIn("no effect with --no-resolve-inodes", self.err)

    def test_mds_hint_when_inodes_unresolved(self):
        with mock.patch.object(mop, "_lookup_inode", return_value=(None, False)):
            rc, _ = self.main("--no-inode-cache", real_resolve=True)
        self.assertEqual(rc, 0)
        self.assertEqual(self.err.count("1 inode(s) unresolved"), 1)
        self.assertIn("--mds-dump-inode asks the MDS", self.err)
        self.assertIn("crashes the MDS on inodes with an empty-valued xattr", self.err)
        self.assertIn("--yes-i-know-mds-dump-inode-may-cause-mds-crashes", self.err)
        self.assertIn("with --mds-rank", self.err)  # a --json-file dump of unknown rank

    def test_no_mds_hint_when_resolved_or_already_used(self):
        with mock.patch.object(mop, "_lookup_inode", return_value=("/d", False)):
            self.main("--no-inode-cache", real_resolve=True)
        self.assertNotIn("hint", self.err)
        with (
            mock.patch.object(mop, "_lookup_inode", return_value=(None, False)),
            mock.patch.object(mop, "_mds_inode_path", return_value=None),
        ):
            self.main(
                "--mds-rank",
                "0",
                "--mds-dump-inode",
                "--yes-i-know-mds-dump-inode-may-cause-mds-crashes",
                "--no-inode-cache",
                real_resolve=True,
            )
        self.assertNotIn("hint", self.err)
        self.assertIn("(MDS dump inode queries: 1)", self.err)  # it did run

    def test_negative_rate_rejected(self):
        rc, _ = self.main("--mds-dump-inode-interval", "-1")
        self.assertEqual(rc, 2)
        self.assertIn("--mds-dump-inode-interval must be non-negative", self.err)

    def test_stale_footnote_once(self):
        with (
            mock.patch.object(mop, "_lookup_inode", return_value=("/d", True)),
            mock.patch.object(
                sys, "argv", ["x", "--json-file", self.path, "--no-inode-cache"]
            ),
            mock.patch.object(mop, "load_client_ls_cached", return_value=({}, None)),
            mock.patch.object(mop, "default_data_pool", return_value=DATA),
            contextlib.redirect_stdout(io.StringIO()) as out,
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            self.assertEqual(mop.main(), 0)
        self.assertIn("(stale)", out.getvalue())
        self.assertEqual(err.getvalue().count("(stale): path from an expired"), 1)

    def test_footer_is_one_block_after_a_blank_line(self):
        with (
            mock.patch.object(mop, "_lookup_inode", return_value=("/d", True)),
            mock.patch.object(
                sys, "argv", ["x", "--json-file", self.path, "--no-inode-cache"]
            ),
            mock.patch.object(
                mop, "load_client_ls_cached", return_value=({}, ("/c.json", 65))
            ),
            mock.patch.object(mop, "default_data_pool", return_value=DATA),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            self.assertEqual(mop.main(), 0)
        self.assertEqual(
            err.getvalue(),
            "\n((stale): path from an expired inode cache entry that rados couldn't "
            "re-confirm; the inode may have been renamed or deleted)\n"
            "(client ls cache: /c.json, age 1m5s)\n",
        )

    def test_no_footer_without_notes(self):
        self.main("--no-inode-cache")
        self.assertEqual(self.err, "")

    def test_op_type_after_client_ls_files(self):
        argv = [
            "x",
            "--client-ls",
            "a.json",
            "b.json",
            "dump_blocked_ops",
            "--mds-rank",
            "0",
        ]
        with (
            mock.patch.object(sys, "argv", argv),
            mock.patch.object(mop, "query_mds_dump", return_value={"ops": []}) as dump,
            mock.patch.object(
                mop, "load_client_ls_cached", return_value=({}, None)
            ) as cls,
            mock.patch.object(mop, "default_data_pool", return_value=DATA),
            mock.patch.object(mop, "get_fsid", return_value=None),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            mop.main()
        self.assertEqual(dump.call_args.args[:2], ("dump_blocked_ops", 0))
        self.assertEqual(cls.call_args.args[0], ["a.json", "b.json"])

    def test_rank_unknown_without_mds_rank(self):
        rc, lines = self.main("--no-inode-cache")
        self.assertEqual(rc, 0)
        self.assertEqual(lines[0].split()[0], "?")
        self.assertIsNone(self.res.call_args.args[1])


if __name__ == "__main__":
    unittest.main()
