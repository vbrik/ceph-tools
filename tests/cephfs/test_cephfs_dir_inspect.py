"""Unit tests for cephfs/cephfs-dir-inspect, mostly against the stuck-fragmentdir fixture."""

import contextlib
import importlib.machinery
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import mds_common

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SCRIPT = os.path.join(REPO_ROOT, "cephfs", "cephfs-dir-inspect")
FIX = Path(REPO_ROOT, "tests", "cephfs", "test-data", "mds-stuck-fragmentdir-ceph1")

_loader = importlib.machinery.SourceFileLoader("cephfs_dir_inspect", SCRIPT)
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
di = importlib.util.module_from_spec(_spec)
_loader.exec_module(di)

DIR_A = "/d1/d2/d3/d4/d5/d6/d7"  # tree-depth0.json, 0x100b4b143ea, 8 dirfrags
DIR_B = "/d1/d2/d8/d9/d10/d11/d12"  # tree-depth1.json, 0x100b4b36d8c, 1 dirfrag


def fixture(name):
    return json.loads((FIX / name).read_text())


def dirfrag(path, dentries, freezing=False, auth_pins=0, dirfrag_id="0x10"):
    return {
        "path": path,
        "dirfrag": dirfrag_id,
        "states": ["auth"] + (["freezingdir"] if freezing else []),
        "is_freezing": freezing,
        "is_frozen": False,
        "auth_pins": auth_pins,
        "dentries": dentries,
    }


def dentry(path, ino, auth_pins=0, pins=None):
    return {
        "path": path,
        "inode": ino,
        "auth_pins": auth_pins,
        "pins": pins or {},
        "states": ["auth"],
    }


class LoadTreeTest(unittest.TestCase):
    def test_finds_dir_last_element(self):
        t = di.load_tree(fixture("tree-depth1.json"), DIR_B)
        self.assertEqual(t.dir["ino"], 0x100B4B36D8C)
        self.assertEqual(len(t.children), 8)

    def test_ino_mismatch_raises(self):
        with self.assertRaises(ValueError):
            di.load_tree(fixture("tree-depth1.json"), DIR_B, ino=0x1)

    def test_root_and_trailing_slash_match(self):
        root = {"ino": 1, "dirfrags": [dirfrag("", [])]}
        self.assertIs(di.load_tree([root], "/").dir, root)
        ab = {"ino": 2, "dirfrags": [dirfrag("/a/b", [])]}
        self.assertIs(di.load_tree([ab], "/a/b/").dir, ab)

    def test_unknown_path_raises(self):
        with self.assertRaises(ValueError):
            di.load_tree(fixture("tree-depth1.json"), "/nope")


class StuckTest(unittest.TestCase):
    def setUp(self):
        self.tree = di.load_tree(fixture("tree-depth1.json"), DIR_B)

    def test_stuck_view_on_fixture(self):
        [f] = di.stuck_frags(self.tree, depth=1)
        self.assertEqual(f.states, ["auth", "dirty", "complete", "freezingdir"])
        self.assertEqual((f.extra_own_pins, f.dentry_pins, f.inode_pins), (0, 0, 4))
        self.assertEqual(
            sorted(p.name for p in f.pins if not p.owners),
            ["f3454", "f3455", "f3507", "f3508"],
        )
        self.assertFalse(f.partial)

    def test_unexplained_pins_carry_btime(self):
        [f] = di.stuck_frags(self.tree, depth=1)
        pin = next(p for p in f.pins if p.name == "f3454")
        self.assertEqual(
            (pin.kind, pin.ino, pin.auth_pins), ("inode", 1102543791408, 1)
        )
        self.assertTrue(pin.btime.startswith("2026-12-16T21:16:05"))

    def test_neighbours_and_waiting_dentry_not_pins(self):
        [f] = di.stuck_frags(self.tree, depth=1)
        names = {p.name for p in f.pins}
        self.assertFalse(names & {"f3453", "f3472", "f3509", "f9959"})

    def test_depth0_is_partial(self):
        t = di.load_tree(fixture("tree-depth0.json"), DIR_A)
        [f] = di.stuck_frags(t, depth=0)
        self.assertEqual(f.dirfrag, "0x100b4b143ea.001*")
        self.assertTrue(f.partial)
        self.assertEqual(f.dentry_pins, 0)

    def test_child_dir_dentries_not_counted(self):
        child = {
            "ino": 0x20,
            "auth_pins": 0,
            "pins": {},
            "dirfrags": [
                dirfrag(
                    "/t/sub",
                    [dentry("t/sub/x", 0x30, 1, {"authpin": 1})],
                    dirfrag_id="0x20",
                )
            ],
        }
        target = {
            "ino": 0x10,
            "auth_pins": 0,
            "pins": {},
            "dirfrags": [
                dirfrag("/t", [dentry("t/sub", 0x20)], freezing=True, auth_pins=1)
            ],
        }
        t = di.load_tree([child, target], "/t")
        self.assertIs(t.dir, target)
        [f] = di.stuck_frags(t, depth=1)
        self.assertEqual((f.dentry_pins, f.inode_pins, f.pins), (0, 0, []))


class PinOwnersTest(unittest.TestCase):
    def test_pin_owners(self):
        self.assertEqual(di.pin_owners({"pins": {"request": 1}}), ["request"])
        self.assertEqual(
            di.pin_owners({"filelock": {"state": "sync->lock"}}),
            ["filelock sync->lock"],
        )
        self.assertEqual(
            di.pin_owners(
                {"filelock": {}, "nestlock": {"state": "lock"}, "states": ["auth"]}
            ),
            [],
        )
        self.assertEqual(
            di.pin_owners({"states": ["auth", "needsrecover"]}), ["state needsrecover"]
        )

    def test_owner_pins_count_only_when_held(self):
        self.assertEqual(
            di.pin_owners({"pins": {"scrubqueue": 1, "purging": 0}}), ["pin scrubqueue"]
        )

    def test_fragmenting_pin_is_not_an_owner(self):
        # The split itself sets it on every dentry of the dirfrag it is freezing.
        self.assertEqual(
            di.pin_owners(
                {"pins": {"fragmenting": 1}, "states": ["auth", "fragmenting"]}
            ),
            [],
        )


class OpsTest(unittest.TestCase):
    def setUp(self):
        self.ops = fixture("ops-in-flight.json")

    def test_waiting_requests_on_fixture(self):
        w = di.waiting_requests(self.ops, 0x100B4B36D8C)
        self.assertEqual(
            sorted(x.action for x in w), ["create", "create", "lookup", "lookup"]
        )
        self.assertEqual(
            {x.client for x in w}, {881111256, 955284526, 1073945355, 1054131085}
        )
        self.assertTrue(
            all(
                x.flag == "failed to authpin, dir is being fragmented"
                for x in w
                if x.action == "create"
            )
        )

    def test_waiting_requests_match_whole_inode(self):
        # 0x100b4b36d8 is a prefix of 0x100b4b36d8c: must not match it.
        self.assertEqual(di.waiting_requests(self.ops, 0x100B4B36D8), [])

    def test_waiting_requests_on_the_dir_itself(self):
        ops = {
            "ops": [
                {
                    "description": "client_request(client.5:1 readdir #0x100b4b36d8c 2026-12-17T01:15:06.346185+0000 caller_uid=1003, caller_gid=1003)",
                    "age": 5.0,
                    "type_data": {
                        "flag_point": "failed to authpin, dir is being fragmented"
                    },
                }
            ]
        }
        self.assertEqual(
            di.waiting_requests(ops, 0x100B4B36D8C),
            [
                di.Waiting(
                    "readdir", "failed to authpin, dir is being fragmented", 5, 5.0
                )
            ],
        )

    def test_fragmentdir_ops(self):
        frag = di.fragmentdir_ops(self.ops)
        self.assertEqual([r for r, _ in frag], ["mds.0:2", "mds.0:3"])
        self.assertGreater(frag[0][1], 155000)


class CapsTest(unittest.TestCase):
    def setUp(self):
        self.elements = fixture("tree-depth1.json")

    def test_cap_bits(self):
        self.assertEqual(
            di.cap_bits("pAsLsXsFscr"), {"p", "As", "Ls", "Xs", "Fs", "Fc", "Fr"}
        )
        self.assertGreaterEqual(
            di.cap_bits("pAsxLsXsxFsxcrwb"), {"Ax", "Xx", "Fx", "Fw", "Fb"}
        )
        self.assertEqual(di.cap_bits("-"), frozenset())

    def test_revoking_and_transitional_lock(self):
        child = next(e for e in self.elements if e["ino"] == 1102543791407)  # f3453
        cid = child["client_caps"][0]["client_id"]
        child["client_caps"][0].update(issued="pAsLsXsFscr", pending="pAsLsXsFs")
        child["filelock"] = {"state": "sync->lock", "gather_set": []}
        t = di.load_tree(self.elements, DIR_B)
        caps = di.caps_by_client(t)
        self.assertEqual(caps[cid].revoking, [("f3453", frozenset({"Fc", "Fr"}))])
        self.assertEqual(
            di.transitional_locks(t), [("f3453", "filelock", "sync->lock", [])]
        )

    def test_caps_counts_on_fixture(self):
        caps = di.caps_by_client(di.load_tree(self.elements, DIR_B))
        # client 881111256: caps on the dir, f3453, f3472, f3509 and f9959; wants more on the dir
        self.assertEqual((caps[881111256].inodes, caps[881111256].wanted), (5, 1))
        self.assertTrue(all(c.revoking == [] for c in caps.values()))

    def test_wanted_counts_only_caps_not_yet_issued(self):
        caps = di.caps_by_client(di.load_tree(self.elements, DIR_B))
        # n-gibyte-01: the dir wants Fsxcral beyond pAsLsXs; f9959 wants nothing it lacks
        self.assertEqual(caps[1073945355].wanted, 1)

    def test_writers_from_ranges_and_caps(self):
        a = next(e for e in self.elements if e["ino"] == 1102543791407)  # f3453
        b = next(e for e in self.elements if e["ino"] == 1102543791426)  # f3472
        a["client_ranges"] = [
            {"client": 7, "byte range": {"first": 0, "last": 1}, "follows": 1}
        ]
        b["client_caps"][0].update(
            client_id=8, issued="pAsLsXsFsw", pending="pAsLsXsFsw"
        )
        w = di.writers(di.load_tree(self.elements, DIR_B))
        self.assertEqual((w[7], w[8]), (["f3453"], ["f3472"]))

    def test_fixture_writer(self):
        # n-gibyte-01 holds f9959 open for writing (client_ranges and Fw/Fb).
        self.assertEqual(
            di.writers(di.load_tree(self.elements, DIR_B)), {1073945355: ["f9959"]}
        )

    def test_no_transitional_locks_on_fixture(self):
        self.assertEqual(di.transitional_locks(di.load_tree(self.elements, DIR_B)), [])


class PlacementTest(unittest.TestCase):
    def test_placement_on_fixture(self):
        p = di.placement(di.load_tree(fixture("tree-depth1.json"), DIR_B))
        self.assertEqual(
            (p["export_pin"], p["ephemeral_distributed"], p["ephemeral_random"]),
            (-1, False, 0),
        )
        self.assertEqual(
            p["dirfrags"],
            [
                {
                    "dirfrag": "0x100b4b36d8c",
                    "dir_auth": "",
                    "replicas": [],
                    "dentries": 8,
                }
            ],
        )


def fixture_report(depth=1, hosts=None):
    if depth == 1:
        tree, path, ino = (
            di.load_tree(fixture("tree-depth1.json"), DIR_B),
            DIR_B,
            0x100B4B36D8C,
        )
        est = di.Estimate(frags=1, entries=10069, bound=False, est_bytes=10069 * 6500)
    else:
        tree, path, ino = (
            di.load_tree(fixture("tree-depth0.json"), DIR_A),
            DIR_A,
            0x100B4B143EA,
        )
        est = di.Estimate(frags=8, entries=80130, bound=False, est_bytes=80130 * 2000)
    return di.Report(
        path=path,
        ino=ino,
        rank="default:0",
        depth=depth,
        estimate=est,
        tree=tree,
        ops=fixture("ops-in-flight.json"),
        hosts=hosts or {},
    )


class RenderTest(unittest.TestCase):
    def test_compress_names(self):
        self.assertEqual(
            di.compress_names(["f3455", "f3454", "f3508", "f3507"]),
            "f3454…f3455, f3507…f3508",
        )
        self.assertEqual(di.compress_names([".ignore"]), ".ignore")
        self.assertEqual(di.compress_names(["f9", "f10", "a", "f12"]), "a, f9…f10, f12")

    def test_render_header(self):
        first = di.render(fixture_report(), di.SECTIONS).splitlines()[0]
        self.assertEqual(
            first,
            "/d1/d2/d8/d9/d10/d11/d12 (0x100b4b36d8c)  rank default:0  1 dirfrag  10069 entries  ~65 MB (depth 1)",
        )

    def test_render_fixture_stuck_section(self):
        out = di.render(fixture_report(), di.SECTIONS)
        self.assertIn("STUCK    dirfrag *  freezingdir\n", out)
        self.assertIn("unexplained: 4", out)
        self.assertIn("f3454…f3455, f3507…f3508", out)
        self.assertIn("created 2026-12-16 21:16:05 – 21:16:20 UTC", out)
        self.assertIn(
            "fragmentdir ops on rank default:0: mds.0:2 43h9m, mds.0:3 40h0m", out
        )
        self.assertIn("waiting on this dir: 4 requests, oldest", out)
        self.assertNotIn("leaked", out.lower())

    def test_render_uses_hostnames(self):
        out = di.render(fixture_report(hosts={1073945355: "n-gibyte-01"}), ("writers",))
        self.assertIn("n-gibyte-01 (1073945355): f9959", out)

    def test_render_empty_sections_say_none(self):
        out = di.render(fixture_report(), ("caps",))
        self.assertIn("\nCAPS     revoking: none   transitional locks: none\n", out)
        r = fixture_report()
        r.tree.children.clear()  # drops f9959, the one writer
        self.assertIn("\nWRITERS  none\n", di.render(r, ("writers",)))

    def test_render_only_requested_sections(self):
        out = di.render(fixture_report(), ("writers",))
        self.assertNotIn("STUCK", out)
        self.assertIn("WRITERS", out)

    def test_render_depth0_partial_note(self):
        out = di.render(fixture_report(depth=0), ("stuck",))
        self.assertIn(
            "STUCK    dirfrag 001*  freezingdir\n  (depth 0: pins on child inodes not visible)",
            out,
        )
        self.assertIn("8 dirfrags  80130 entries", out)

    def test_render_escapes_control_characters(self):
        # File names and client hostnames come from users; they must not drive the terminal.
        r = fixture_report(hosts={1073945355: "evil\x1b]0;x\x07"})
        dn = next(
            d
            for d in r.tree.dir["dirfrags"][0]["dentries"]
            if d["path"].endswith("/f3454")
        )
        dn["path"] = dn["path"][: -len("f3454")] + "f\x1b[2J\nSTUCK fake"
        out = di.render(r, di.SECTIONS)
        self.assertNotIn("\x1b", out)
        self.assertNotIn("\x07", out)
        self.assertIn("f\\x1b[2J\\nSTUCK fake", out)
        self.assertIn("evil\\x1b]0;x\\x07 (1073945355)", out)

    def test_render_without_ops(self):
        r = fixture_report()
        r.ops = None
        self.assertIn("ops unavailable", di.render(r, ("stuck",)))


def subtree(path, auth=True):
    return {"is_auth": auth, "auth_first": 0, "dir": {"path": path}}


def fnode(files, subdirs=0, rfiles=0, rsubdirs=0):
    return {
        "fragstat": {"num_files": files, "num_subdirs": subdirs},
        "rstat": {"rfiles": rfiles, "rsubdirs": rsubdirs},
    }


class SizeCheckTest(unittest.TestCase):
    def test_frag_object(self):
        self.assertEqual(
            di.frag_object(0x100B4B143EA, {"value": 14680064, "bits": 3}),
            "100b4b143ea.03e00000",
        )
        self.assertEqual(
            di.frag_object(0x100B4B36D8C, {"value": 0, "bits": 0}),
            "100b4b36d8c.00000000",
        )

    def test_owning_rank_deepest_prefix(self):
        st = {
            0: [subtree(""), subtree("/a/b", auth=False)],
            1: [subtree("/a/b")],
            2: [subtree("/a/bc")],
        }
        self.assertEqual(di.owning_rank(st, "/a/b/x"), 1)
        self.assertEqual(di.owning_rank(st, "/a/bc"), 2)
        self.assertEqual(di.owning_rank(st, "/a/bc/"), 2)
        self.assertEqual(di.owning_rank(st, "/z"), 0)
        self.assertEqual(di.owning_rank(st, "/"), 0)

    def test_owning_rank_split_dir_raises(self):
        st = {0: [subtree("")], 1: [subtree("/a")], 2: [subtree("/a")]}
        with self.assertRaisesRegex(
            ValueError, r"dirfrags of /a are auth on ranks \[1, 2\]; pass --rank"
        ):
            di.owning_rank(st, "/a")

    def test_estimate_files_only(self):
        self.assertEqual(
            di.estimate([fnode(9925)], 1), di.Estimate(1, 9925, False, 9925 * 6500)
        )
        self.assertEqual(
            di.estimate([fnode(10), fnode(5)], 0), di.Estimate(2, 15, False, 15 * 2000)
        )

    def test_estimate_subdirs_uses_bound(self):
        e = di.estimate([fnode(100, subdirs=2, rfiles=50000, rsubdirs=10)], 1)
        self.assertEqual((e.entries, e.bound), (50010, True))

    def test_estimate_subdirs_at_depth0_is_exact(self):
        e = di.estimate([fnode(100, subdirs=2, rfiles=50000, rsubdirs=10)], 0)
        self.assertEqual((e.entries, e.bound), (102, False))

    def test_over_limit_never_dumps(self):
        with (
            mock.patch.object(
                di, "mds_tell", return_value=[{"value": 0, "bits": 0}]
            ) as tell,
            mock.patch.object(di, "read_fnodes", return_value=[fnode(30000)]),
            mock.patch("sys.stderr") as err,
            self.assertRaises(SystemExit) as e,
        ):
            di.check_size("default:0", "/d", 0x10, "meta", 1, 20000)
        self.assertEqual(e.exception.code, 3)
        self.assertFalse(
            any(c.args[1][:2] == ["dump", "tree"] for c in tell.call_args_list)
        )
        msg = "".join(c.args[0] for c in err.write.call_args_list)
        self.assertIn(
            "refusing: /d has 30000 entries (~195 MB at depth 1), over --max-entries 20000",
            msg,
        )

    def test_under_limit_returns_estimate(self):
        with (
            mock.patch.object(
                di, "mds_tell", return_value=[{"value": 0, "bits": 0}]
            ) as tell,
            mock.patch.object(di, "read_fnodes", return_value=[fnode(10)]) as rf,
        ):
            e = di.check_size("default:0", "/d", 0x10, "meta", 1, 20000)
        self.assertEqual(e.entries, 10)
        tell.assert_called_once_with("default:0", ["dirfrag", "ls", "/d"], fatal=True)
        rf.assert_called_once_with("meta", ["10.00000000"])

    def test_fnode_read_failure_exits_1(self):
        with (
            mock.patch.object(di, "mds_tell", return_value=[{"value": 0, "bits": 0}]),
            mock.patch.object(
                di,
                "read_fnodes",
                side_effect=RuntimeError("rados on 10.00000000 failed: ENOENT"),
            ),
            mock.patch("sys.stderr", new_callable=io.StringIO) as err,
            self.assertRaises(SystemExit) as e,
        ):
            di.check_size("default:0", "/d", 0x10, "meta", 1, 20000)
        self.assertEqual(e.exception.code, 1)
        self.assertIn("rados on 10.00000000 failed: ENOENT", err.getvalue())

    def test_dirfrag_ls_failure_aborts(self):
        with (
            mock.patch.object(di, "mds_tell", side_effect=SystemExit(1)),
            mock.patch.object(di, "read_fnodes") as rf,
            self.assertRaises(SystemExit),
        ):
            di.check_size("default:0", "/d", 0x10, "meta", 1, 20000)
        rf.assert_not_called()


def completed(returncode=0, stdout="", stderr=""):
    return subprocess.CompletedProcess([], returncode, stdout, stderr)


class ReadFnodesTest(unittest.TestCase):
    def test_reads_header_then_decodes(self):
        def run(cmd, **kw):
            if cmd[0] == "rados":
                return completed()
            return completed(stdout=json.dumps(fnode(7)))

        with mock.patch.object(di.subprocess, "run", side_effect=run) as r:
            self.assertEqual(di.read_fnodes("meta", ["10.00000000"]), [fnode(7)])
        rados, dencoder = (c.args[0] for c in r.call_args_list)
        self.assertEqual(
            rados[:5], ["rados", "-p", "meta", "getomapheader", "10.00000000"]
        )
        self.assertEqual(dencoder[:4], ["ceph-dencoder", "type", "fnode_t", "import"])
        self.assertEqual(rados[5], dencoder[4])  # same temp file
        self.assertTrue(
            all(c.kwargs["timeout"] == di.LOOKUP_TIMEOUT for c in r.call_args_list)
        )

    def test_failure_names_object(self):
        with (
            mock.patch.object(
                di.subprocess, "run", return_value=completed(2, stderr="ENOENT")
            ),
            self.assertRaisesRegex(RuntimeError, "10.00000000.*ENOENT"),
        ):
            di.read_fnodes("meta", ["10.00000000"])

    def test_timeout_names_object(self):
        with (
            mock.patch.object(
                di.subprocess, "run", side_effect=subprocess.TimeoutExpired("rados", 10)
            ),
            self.assertRaisesRegex(RuntimeError, "10.00000000"),
        ):
            di.read_fnodes("meta", ["10.00000000"])


def _xmap(xattrs):
    out = len(xattrs).to_bytes(4, "little")
    for k, v in xattrs.items():
        out += (
            len(k).to_bytes(4, "little") + k.encode() + len(v).to_bytes(4, "little") + v
        )
    return out


def _inode(ino, mode):
    body = ino.to_bytes(8, "little") + bytes(4 + 8) + mode.to_bytes(4, "little")
    body += bytes(100 - len(body))
    return bytes([17, 6]) + len(body).to_bytes(4, "little") + body


def _entry(
    ino, marker=b"i", alt=b"", version=2, mode=0o100644, xattrs=None, snapshots=()
):
    """A dentry's omap value as 17.2.5 writes it: snapid, marker, dentry and
    InodeStore envelopes, inode, dirfragtree, xattrs, snap blob, snapshot copies."""
    inode = _inode(ino, mode)
    tail = (0).to_bytes(4, "little") + _xmap(xattrs or {}) + (0).to_bytes(4, "little")
    tail += len(snapshots).to_bytes(4, "little")
    for i, x in enumerate(snapshots):
        old = (i + 1).to_bytes(8, "little") + inode + _xmap(x)
        tail += (
            (0x100 + i).to_bytes(8, "little")
            + bytes([2, 2])
            + len(old).to_bytes(4, "little")
            + old
        )
    tail += bytes(12)  # oldest_snap, damage_flags
    if marker == b"I":
        return (5).to_bytes(8, "little") + b"I" + inode + tail
    store = (
        bytes([6, 4]) + (len(inode) + len(tail)).to_bytes(4, "little") + inode + tail
    )
    body = (len(alt).to_bytes(4, "little") + alt if version >= 2 else b"") + store
    return (
        (5).to_bytes(8, "little")
        + marker
        + bytes([version, 1])
        + len(body).to_bytes(4, "little")
        + body
    )


REAL_DIR = (
    FIX / "dentry-dir-empty-selinux.bin"
).read_bytes()  # a real 17.2.5 record, uid/gid replaced


class XattrGuardTest(unittest.TestCase):
    def test_empty_xattrs_real_record(self):
        self.assertEqual(
            di.empty_xattrs(REAL_DIR),
            ['security.selinux=""', 'security.selinux="" in 1 snapshot copy'],
        )
        self.assertEqual(di.dentry_ino(REAL_DIR), 0x1004F499225)

    def test_empty_xattrs_synthetic(self):
        self.assertEqual(di.empty_xattrs(_entry(0x10, xattrs={"user.a": b"x"})), [])
        self.assertEqual(
            di.empty_xattrs(_entry(0x10, xattrs={"user.a": b"", "user.b": b"y"})),
            ['user.a=""'],
        )
        self.assertEqual(
            di.empty_xattrs(
                _entry(
                    0x10,
                    xattrs={"user.a": b"x"},
                    snapshots=[{"user.a": b""}, {"user.a": b""}],
                )
            ),
            ['user.a="" in 2 snapshot copies'],
        )
        self.assertEqual(
            di.empty_xattrs(_entry(0x10, marker=b"I", xattrs={"user.a": b""})),
            ['user.a=""'],
        )
        self.assertEqual(di.empty_xattrs(_symlink()), ['user.a=""'])

    def test_truncated_record_raises(self):
        with self.assertRaises(ValueError):
            di.empty_xattrs(REAL_DIR[:200])

    def test_dirfrag_object(self):
        self.assertEqual(
            di.dirfrag_object("0x100b4b143ea.001*"), "100b4b143ea.03200000"
        )
        self.assertEqual(
            di.dirfrag_object("0x100b4b143ea.111*"), "100b4b143ea.03e00000"
        )
        self.assertEqual(di.dirfrag_object("0x100b4b36d8c"), "100b4b36d8c.00000000")

    def test_dentry_key(self):
        self.assertEqual(
            di.dentry_key({"path": "a/b/f1", "snap_last": 18446744073709551614}),
            "f1_head",
        )
        self.assertEqual(
            di.dentry_key({"path": "a/b/f1", "snap_last": 0x52CC}), "f1_52cc"
        )

    def entries(self, records, tree=None):
        tree = tree or di.load_tree(fixture("tree-depth1.json"), DIR_B)

        def read(pool, wanted):
            self.wanted = wanted
            return {
                (o, k): records(k)
                for o, ks in wanted.items()
                for k in ks
                if records(k) is not None
            }

        with mock.patch.object(di, "read_omap", side_effect=read):
            return di.unsafe_entries(tree, "meta")

    def test_clean_fixture_passes(self):
        # f9959 is dirty (being written) but its record is there: lenient, checked as written.
        self.assertEqual(self.entries(lambda k: _entry(0x10)), [])
        self.assertEqual(list(self.wanted), ["100b4b36d8c.00000000"])
        self.assertEqual(len(self.wanted["100b4b36d8c.00000000"]), 8)

    def test_empty_xattr_and_unwritten_entries_block(self):
        def rec(k):
            return {
                "f3453_head": _entry(0x10, xattrs={"security.selinux": b""}),
                "f3454_head": None,
            }.get(k, _entry(0x10))

        self.assertEqual(
            self.entries(rec),
            [("f3453", 'security.selinux=""'), ("f3454", "not written out yet")],
        )

    def test_hard_link_blocks(self):
        elements = fixture("tree-depth1.json")
        dn = elements[-1]["dirfrags"][0]["dentries"][0]
        dn.update(is_primary=False, is_remote=True)
        name = dn["path"].rsplit("/", 1)[-1]
        tree = di.load_tree(elements, DIR_B)
        self.assertEqual(
            self.entries(lambda k: _entry(0x10), tree),
            [(name, "hard link: its inode record is elsewhere")],
        )

    def test_unreadable_record_blocks(self):
        problems = self.entries(
            lambda k: b"\0" * 12 if k == "f3453_head" else _entry(0x10)
        )
        self.assertEqual([p[0] for p in problems], ["f3453"])
        self.assertIn("unreadable record", problems[0][1])


def _symlink():
    """A symlink's record: its target sits between the inode and the dirfragtree."""
    v = _entry(0x10, mode=0o120777, xattrs={"user.a": b""})
    store = (
        9 + 6 + 4 + 6
    )  # snapid, marker, dentry envelope, alternate_name, InodeStore envelope
    at = store + 106  # after the inode
    target = (3).to_bytes(4, "little") + b"abc"
    return v[:at] + target + v[at:]


class ReadOmapTest(unittest.TestCase):
    def fake_rados(self, objects):
        class ObjectNotFound(Exception):
            pass

        class Error(Exception):
            pass

        class ReadOpCtx:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        class Values:
            """Like librados: filled in by operate_read_op, read when iterated."""

            def __init__(self, op):
                self.op = op

            def __iter__(self):
                return iter(self.op.result)

        class Ioctx:
            def get_omap_vals_by_keys(self, op, keys):
                op.keys, op.result = keys, []
                return Values(op), 0

            def operate_read_op(self, op, obj):
                if obj not in objects:
                    raise ObjectNotFound(obj)
                op.result = [(k, objects[obj][k]) for k in op.keys if k in objects[obj]]

        cluster = mock.MagicMock()
        cluster.open_ioctx.return_value = Ioctx()
        mod = mock.MagicMock(
            ObjectNotFound=ObjectNotFound, Error=Error, ReadOpCtx=ReadOpCtx
        )
        mod.Rados.return_value = cluster
        return mod, cluster

    def test_reads_requested_keys_and_skips_missing_objects(self):
        mod, cluster = self.fake_rados({"o1": {"a_head": b"1", "b_head": b"2"}})
        with mock.patch.dict(sys.modules, {"rados": mod}):
            got = di.read_omap("meta", {"o1": ["a_head", "c_head"], "o2": ["x_head"]})
        self.assertEqual(got, {("o1", "a_head"): b"1"})
        cluster.conf_set.assert_any_call("rados_osd_op_timeout", str(di.LOOKUP_TIMEOUT))
        cluster.shutdown.assert_called_once()

    def test_rados_error_becomes_runtime_error(self):
        mod, cluster = self.fake_rados({})
        cluster.connect.side_effect = mod.Error("no cluster")
        with (
            mock.patch.dict(sys.modules, {"rados": mod}),
            self.assertRaisesRegex(RuntimeError, "no cluster"),
        ):
            di.read_omap("meta", {"o1": ["a_head"]})


class PathToInoTest(unittest.TestCase):
    def test_dentry_ino_new_format(self):
        v = _entry(0x100B4B143EA)
        self.assertEqual(
            v.index((0x100B4B143EA).to_bytes(8, "little")), 31
        )  # as verified on the cluster
        self.assertEqual(di.dentry_ino(v), 0x100B4B143EA)

    def test_dentry_ino_alternate_name_and_old_format(self):
        self.assertEqual(di.dentry_ino(_entry(0x10, alt=b"xyz")), 0x10)
        self.assertEqual(di.dentry_ino(_entry(0x10, version=1)), 0x10)
        self.assertEqual(di.dentry_ino(_entry(0x10, marker=b"I")), 0x10)

    def test_dentry_ino_hard_link_rejected(self):
        with self.assertRaisesRegex(ValueError, "hard link"):
            di.dentry_ino(_entry(0x10, marker=b"l"))

    def fake(self, omap, frags):
        """Patch dirfrag ls (`frags`: parent path -> frags) and rados getomapval (`omap`)."""

        def run(cmd, **kw):
            obj, key, out = cmd[4:7]
            if (obj, key) not in omap:
                return completed(1, b"", b"No such key")
            Path(out).write_bytes(omap[obj, key])
            return completed(0, b"", b"")

        tell = mock.patch.object(
            di, "mds_tell", side_effect=lambda t, args, fatal: frags[args[2]]
        )
        rados = mock.patch.object(di.subprocess, "run", side_effect=run)
        return tell, rados

    def test_path_to_ino_walks_fragmented_parent(self):
        tell, rados = self.fake(
            {
                ("1.00000000", "a_head"): _entry(0x20),
                ("20.01800000", "b_head"): _entry(0x30),
            },
            {
                "/": [{"value": 0, "bits": 0}],
                "/a": [{"value": 0, "bits": 1}, {"value": 0x800000, "bits": 1}],
            },
        )
        with tell as t, rados as r:
            self.assertEqual(di.path_to_ino("/a/b/", "meta", "default:0"), 0x30)
        self.assertEqual(
            [c.args[1] for c in t.call_args_list],
            [["dirfrag", "ls", "/"], ["dirfrag", "ls", "/a"]],
        )
        self.assertEqual(
            [c.args[0][4] for c in r.call_args_list],
            ["1.00000000", "20.01000000", "20.01800000"],
        )

    def test_path_to_ino_missing_entry_exits_1(self):
        tell, rados = self.fake({}, {"/": [{"value": 0, "bits": 0}]})
        with (
            tell,
            rados,
            mock.patch("sys.stderr") as err,
            self.assertRaises(SystemExit) as e,
        ):
            di.path_to_ino("/a", "meta", "default:0")
        self.assertEqual(e.exception.code, 1)
        msg = "".join(c.args[0] for c in err.write.call_args_list)
        self.assertIn(
            "/a: no entry for a in the metadata pool (not written out yet?)", msg
        )

    def test_path_to_ino_hard_link_exits_1(self):
        tell, rados = self.fake(
            {("1.00000000", "a_head"): _entry(0x20, marker=b"l")},
            {"/": [{"value": 0, "bits": 0}]},
        )
        with (
            tell,
            rados,
            mock.patch("sys.stderr") as err,
            self.assertRaises(SystemExit) as e,
        ):
            di.path_to_ino("/a", "meta", "default:0")
        self.assertEqual(e.exception.code, 1)
        self.assertIn("hard link", "".join(c.args[0] for c in err.write.call_args_list))

    def test_path_to_ino_rados_timeout_exits_1(self):
        with (
            mock.patch.object(di, "mds_tell", return_value=[{"value": 0, "bits": 0}]),
            mock.patch.object(
                di.subprocess, "run", side_effect=subprocess.TimeoutExpired("rados", 10)
            ),
            mock.patch("sys.stderr") as err,
            self.assertRaises(SystemExit) as e,
        ):
            di.path_to_ino("/a", "meta", "default:0")
        self.assertEqual(e.exception.code, 1)
        msg = "".join(c.args[0] for c in err.write.call_args_list)
        self.assertIn("rados -p meta getomapval 1.00000000 a_head: no answer", msg)
        self.assertNotIn("not written out", msg)

    def test_root_is_one_without_calls(self):
        with (
            mock.patch.object(di, "mds_tell") as t,
            mock.patch.object(di.subprocess, "run") as r,
        ):
            self.assertEqual(di.path_to_ino("/", "meta", "default:0"), 0x1)
        t.assert_not_called()
        r.assert_not_called()


INO_B = 0x100B4B36D8C


class CliTest(unittest.TestCase):
    """main() with every cluster call faked: what it asks the cluster, in what order, and what it prints."""

    def setUp(self):
        self.calls = []
        self.tree = fixture("tree-depth1.json")

    def tell(self, target, args, fatal=True):
        self.calls.append(args)
        if args[:2] == ["get", "subtrees"]:
            return [
                subtree("", auth=target == "default:0")
            ]  # rank 1 holds a replica of /
        if args == ["ops"]:
            return fixture("ops-in-flight.json")
        if args[:2] == ["dump", "tree"]:
            return self.tree
        raise AssertionError(f"unexpected tell {args}")

    @contextlib.contextmanager
    def live(self, **over):
        est = di.Estimate(1, 10069, False, 10069 * 6500)
        with (
            mock.patch.object(di, "fs_info", return_value=("default", "meta")),
            mock.patch.object(di, "get_active_ranks", return_value=[0, 1]),
            mock.patch.object(di, "mds_tell", side_effect=over.get("tell", self.tell)),
            mock.patch.object(di, "check_size", return_value=est) as cs,
            mock.patch.object(
                di,
                "rank_daemon",
                side_effect=over.get(
                    "daemon", lambda fs, rank: ("default.mds-a", 7, "up:active")
                ),
            ),
            mock.patch.object(
                di, "path_to_dentry", return_value=over.get("dentry", _entry(INO_B))
            ),
            mock.patch.object(
                di,
                "read_omap",
                side_effect=over.get(
                    "omap",
                    lambda pool, wanted: {
                        (o, k): _entry(1) for o, ks in wanted.items() for k in ks
                    },
                ),
            ),
            mock.patch.object(
                di, "_rados_inode_path", return_value=over.get("backtrace", DIR_B)
            ),
            mock.patch.object(
                di,
                "query_client_ls_live",
                return_value={1073945355: {"ip": "", "hostname": "n-gibyte-01"}},
            ),
            mock.patch("sys.stdout", new_callable=io.StringIO) as out,
            mock.patch("sys.stderr", new_callable=io.StringIO) as err,
        ):
            yield out, err, cs

    def test_path_argument_report(self):
        with self.live() as (out, _err, cs):
            self.assertEqual(di.main([DIR_B]), 0)
        self.assertIn("unexplained: 4   f3454…f3455, f3507…f3508", out.getvalue())
        self.assertIn("n-gibyte-01 (1073945355)", out.getvalue())
        cs.assert_called_once_with("default:0", DIR_B, INO_B, "meta", 1, 20000)
        # ops before the dumps, so a stall in a dump does not lose them; depth 0 first, to vet the entries
        dumps = [c for c in self.calls if c[:2] == ["dump", "tree"]]
        self.assertEqual(
            dumps, [["dump", "tree", DIR_B, "0"], ["dump", "tree", DIR_B, "1"]]
        )
        self.assertLess(self.calls.index(["ops"]), self.calls.index(dumps[0]))

    def test_dump_always_has_depth(self):
        with self.live():
            di.main([DIR_B + "/", "--depth", "0", "--rank", "2"])
        self.assertEqual(
            [c for c in self.calls if c[:2] == ["dump", "tree"]],
            [["dump", "tree", DIR_B, "0"]],
        )
        self.assertNotIn(["get", "subtrees"], self.calls)

    def test_dump_timeout_exits_1(self):
        def tell(target, args, fatal=True):
            if args[:2] == ["dump", "tree"]:
                with mock.patch.object(
                    mds_common.subprocess,
                    "run",
                    side_effect=subprocess.TimeoutExpired("ceph", 30),
                ):
                    return mds_common.mds_tell(target, args, fatal=fatal)
            return self.tell(target, args, fatal)

        with self.live(tell=tell) as (_out, err, _), self.assertRaises(SystemExit) as e:
            di.main([DIR_B])
        self.assertEqual(e.exception.code, 1)
        self.assertIn(
            f"ceph tell mds.default:0 dump tree {DIR_B} 0 failed: no answer within 30s",
            err.getvalue(),
        )
        self.assertNotIn("may have crashed", err.getvalue())

    def failed_dump(self, daemons, elapsed):
        """main() where the dump fails after `elapsed` s and rank_daemon answers `daemons` in turn."""

        def tell(target, args, fatal=True):
            return (
                None if args[:2] == ["dump", "tree"] else self.tell(target, args, fatal)
            )

        seen = iter(daemons)
        clock = iter([100.0, 100.0 + elapsed])
        with (
            self.live(tell=tell, daemon=lambda fs, rank: next(seen)) as (_out, err, _),
            mock.patch.object(di.time, "monotonic", side_effect=lambda: next(clock)),
            self.assertRaises(SystemExit) as e,
        ):
            di.main([DIR_B])
        self.assertEqual(e.exception.code, 1)
        return " ".join(err.getvalue().split())

    def test_rank_not_active_refused_before_any_dump(self):
        for daemon, expect in (
            (
                ("default.mds-a", 7, "up:rejoin"),
                "rank 0 is up:rejoin (default.mds-a), not up:active",
            ),
            (("none", 0, "failed"), "rank 0 is failed (none), not up:active"),
            (None, "can't tell whether rank 0 is up:active"),
        ):
            self.calls = []
            with (
                self.live(daemon=lambda fs, rank, daemon=daemon: daemon) as (
                    _out,
                    err,
                    _,
                ),
                self.assertRaises(SystemExit) as e,
            ):
                di.main([DIR_B])
            self.assertEqual(e.exception.code, 3)
            self.assertEqual(self.dumps(), [])
            self.assertIn(expect, err.getvalue())

    def test_failover_during_dump_warns(self):
        msg = self.failed_dump(
            [("default.mds-a", 7, "up:active"), ("default.mds-b", 9, "up:replay")], 31
        )
        self.assertIn("WARNING: rank 0 failed over during the dump", msg)
        self.assertIn(
            "default.mds-a gid 7 up:active, now default.mds-b gid 9 up:replay", msg
        )
        self.assertIn("the dump may have crashed the MDS. Do not retry", msg)
        self.assertIn("ceph crash ls-new", msg)

    def test_timeout_without_failover_warns_hung(self):
        msg = self.failed_dump([("default.mds-a", 7, "up:active")] * 2, 30.5)
        self.assertIn("WARNING: the MDS didn't answer the dump", msg)
        self.assertIn("ceph fs status", msg)
        self.assertNotIn("failed over", msg)

    def test_quick_error_without_failover_no_warning(self):
        msg = self.failed_dump([("default.mds-a", 7, "up:active")] * 2, 0.2)
        self.assertNotIn("WARNING", msg)

    def test_unknown_daemon_state_says_so(self):
        msg = self.failed_dump([("default.mds-a", 7, "up:active"), None], 31)
        self.assertIn("couldn't check whether rank 0 failed over", msg)

    def dumps(self):
        return [c for c in self.calls if c[:2] == ["dump", "tree"]]

    def test_dir_with_empty_xattr_refused_before_any_dump(self):
        with (
            self.live(dentry=REAL_DIR) as (_out, err, cs),
            self.assertRaises(SystemExit) as e,
        ):
            di.main([DIR_B])
        self.assertEqual(e.exception.code, 3)
        self.assertEqual(self.dumps(), [])
        cs.assert_not_called()
        msg = " ".join(err.getvalue().split())
        self.assertIn(f'refusing: {DIR_B} has security.selinux=""', msg)
        self.assertIn(f"setfattr -x security.selinux {DIR_B}", msg)
        self.assertIn("snapshot", msg)

    def test_root_refused(self):
        with self.live() as (_out, err, _), self.assertRaises(SystemExit) as e:
            di.main(["/"])
        self.assertEqual(e.exception.code, 3)
        self.assertEqual(self.dumps(), [])
        self.assertIn("root", err.getvalue())

    def test_unsafe_entries_fall_back_to_depth0(self):
        def omap(pool, wanted):
            return {
                (o, k): _entry(
                    1, xattrs={"security.selinux": b""} if k == "f3453_head" else {}
                )
                for o, ks in wanted.items()
                for k in ks
                if k != "f3454_head"
            }

        with self.live(omap=omap) as (out, _err, _):
            self.assertEqual(di.main([DIR_B]), 0)
        self.assertEqual(self.dumps(), [["dump", "tree", DIR_B, "0"]])
        text = " ".join(out.getvalue().split())
        self.assertIn("(depth 0)", text)
        self.assertIn("NOTE: depth 1 not dumped", text)
        self.assertIn('f3453 (security.selinux="")', text)
        self.assertIn("f3454 (not written out yet)", text)
        self.assertIn("setfattr -x", text)

    def test_entry_check_failure_falls_back_to_depth0(self):
        def omap(pool, wanted):
            raise RuntimeError("rados: no cluster")

        with self.live(omap=omap) as (out, _err, _):
            self.assertEqual(di.main([DIR_B]), 0)
        self.assertEqual(self.dumps(), [["dump", "tree", DIR_B, "0"]])
        self.assertIn("rados: no cluster", out.getvalue())

    def test_ops_failure_still_reports(self):
        def tell(target, args, fatal=True):
            return None if args == ["ops"] else self.tell(target, args, fatal)

        with self.live(tell=tell) as (out, _err, _):
            self.assertEqual(di.main([DIR_B]), 0)
        self.assertIn("ops unavailable", out.getvalue())

    def test_inode_arg_resolves_and_verifies(self):
        with self.live() as (out, _err, cs):
            self.assertEqual(di.main(["0x100b4b36d8c"]), 0)
        cs.assert_called_once_with("default:0", DIR_B, INO_B, "meta", 1, 20000)
        self.assertIn(f"{DIR_B} (0x100b4b36d8c)", out.getvalue())

    def test_stale_backtrace_mismatch_exits_1(self):
        with self.live() as (_out, err, _), self.assertRaises(SystemExit) as e:
            di.main(
                ["0x100b4b36d8d"]
            )  # backtrace (patched) leads to DIR_B, which is ...d8c
        self.assertEqual(e.exception.code, 1)
        self.assertIn("does not match", err.getvalue())

    def test_inode_without_backtrace_exits_1(self):
        for backtrace in (None, "~mds0/stray3/x"):
            with (
                self.live(backtrace=backtrace) as (_out, err, _),
                self.assertRaises(SystemExit) as e,
            ):
                di.main(["0x10"])
            self.assertEqual(e.exception.code, 1)
            self.assertIn("0x10", err.getvalue())

    def test_relative_path_exits_1(self):
        with self.live() as (_out, _err, _), self.assertRaises(SystemExit) as e:
            di.main(["d1/d2"])
        self.assertEqual(e.exception.code, 1)

    def test_not_in_cache_exits_1(self):
        self.tree = []
        with self.live() as (_out, err, _), self.assertRaises(SystemExit) as e:
            di.main([DIR_B])
        self.assertEqual(e.exception.code, 1)
        self.assertIn("not in the dump", err.getvalue())

    def test_host_lookups_only_for_shown_clients(self):
        with (
            self.live() as (out, _err, _),
            mock.patch.object(di, "query_client_ls_live", return_value=None) as q,
        ):
            di.main([DIR_B, "--sections", "writers"])
        q.assert_called_once_with("default:0", client_id=1073945355)
        self.assertIn("WRITERS  1073945355: f9959", out.getvalue())

    def test_sections_flag_validated(self):
        with (
            mock.patch("sys.stderr", new_callable=io.StringIO),
            self.assertRaises(SystemExit) as e,
        ):
            di.main([DIR_B, "--sections", "stuck,bogus"])
        self.assertEqual(e.exception.code, 2)

    def test_from_and_dir_mutually_exclusive(self):
        with (
            mock.patch("sys.stderr", new_callable=io.StringIO),
            self.assertRaises(SystemExit) as e,
        ):
            di.main([DIR_B, "--from", "/tmp"])
        self.assertEqual(e.exception.code, 2)

    def test_save_then_from_same_report(self):
        with tempfile.TemporaryDirectory() as d:
            with self.live() as (live_out, _, _):
                self.assertEqual(di.main([DIR_B, "--save", d]), 0)
            self.assertEqual(
                sorted(p.name for p in Path(d).iterdir()),
                ["clients.json", "meta.json", "ops.json", "tree.json"],
            )
            with (
                mock.patch.object(
                    di.subprocess, "run", side_effect=AssertionError("ran a command")
                ),
                mock.patch("sys.stdout", new_callable=io.StringIO) as from_out,
            ):
                self.assertEqual(di.main(["--from", d]), 0)
        self.assertEqual(from_out.getvalue(), live_out.getvalue())


class RankDaemonTest(unittest.TestCase):
    def test_reads_fs_dump(self):
        dump = {
            "filesystems": [
                {
                    "mdsmap": {
                        "fs_name": "other",
                        "info": {
                            "gid_1": {
                                "rank": 0,
                                "name": "x",
                                "gid": 1,
                                "state": "up:active",
                            }
                        },
                    }
                },
                {
                    "mdsmap": {
                        "fs_name": "default",
                        "info": {
                            "gid_5": {
                                "rank": 0,
                                "name": "m0",
                                "gid": 5,
                                "state": "up:active",
                            },
                            "gid_6": {
                                "rank": 1,
                                "name": "m1",
                                "gid": 6,
                                "state": "up:replay",
                            },
                            "gid_8": {
                                "rank": 1,
                                "name": "m1-sr",
                                "gid": 8,
                                "state": "up:standby-replay",
                            },
                        },
                    }
                },
            ]
        }
        with mock.patch.object(
            di.subprocess, "run", return_value=completed(0, json.dumps(dump), "")
        ) as r:
            self.assertEqual(di.rank_daemon("default", 1), ("m1", 6, "up:replay"))
            self.assertEqual(
                di.rank_daemon("default", 2), ("none", 0, "failed")
            )  # no daemon holds it
        self.assertEqual(r.call_args.args[0], ["ceph", "fs", "dump", "--format=json"])

    def test_failure_is_none(self):
        with mock.patch.object(
            di.subprocess, "run", side_effect=subprocess.TimeoutExpired("ceph", 30)
        ):
            self.assertIsNone(di.rank_daemon("default", 0))
        with mock.patch.object(
            di.subprocess, "run", return_value=completed(1, "", "EPERM")
        ):
            self.assertIsNone(di.rank_daemon("default", 0))


class FsInfoTest(unittest.TestCase):
    def fs_ls(self, names):
        out = json.dumps([{"name": n, "metadata_pool": f"{n}_meta"} for n in names])
        return mock.patch.object(
            di.subprocess, "run", return_value=completed(0, out, "")
        )

    def test_only_filesystem(self):
        with self.fs_ls(["default"]):
            self.assertEqual(di.fs_info(None), ("default", "default_meta"))

    def test_several_need_fs(self):
        with (
            self.fs_ls(["a", "b"]),
            mock.patch("sys.stderr", new_callable=io.StringIO) as err,
        ):
            with self.assertRaises(SystemExit) as e:
                di.fs_info(None)
            self.assertEqual(e.exception.code, 1)
        self.assertIn("several filesystems; pass --fs", err.getvalue())
        with self.fs_ls(["a", "b"]):
            self.assertEqual(di.fs_info("b"), ("b", "b_meta"))

    def test_unknown_fs_exits_1(self):
        with (
            self.fs_ls(["a"]),
            mock.patch("sys.stderr", new_callable=io.StringIO) as err,
            self.assertRaises(SystemExit),
        ):
            di.fs_info("z")
        self.assertIn("z", err.getvalue())
