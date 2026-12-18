"""Unit tests for cephfs/cephfs-dir-inspect, mostly against the stuck-fragmentdir fixture."""

import importlib.machinery
import importlib.util
import json
import os
import unittest
from pathlib import Path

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
    return {"path": path, "inode": ino, "auth_pins": auth_pins, "pins": pins or {}, "states": ["auth"]}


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
            sorted(p.name for p in f.pins if not p.owners), ["f3454", "f3455", "f3507", "f3508"]
        )
        self.assertFalse(f.partial)

    def test_unexplained_pins_carry_btime(self):
        [f] = di.stuck_frags(self.tree, depth=1)
        pin = next(p for p in f.pins if p.name == "f3454")
        self.assertEqual((pin.kind, pin.ino, pin.auth_pins), ("inode", 1102543791408, 1))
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
            "dirfrags": [dirfrag("/t/sub", [dentry("t/sub/x", 0x30, 1, {"authpin": 1})], dirfrag_id="0x20")],
        }
        target = {
            "ino": 0x10,
            "auth_pins": 0,
            "pins": {},
            "dirfrags": [dirfrag("/t", [dentry("t/sub", 0x20)], freezing=True, auth_pins=1)],
        }
        t = di.load_tree([child, target], "/t")
        self.assertIs(t.dir, target)
        [f] = di.stuck_frags(t, depth=1)
        self.assertEqual((f.dentry_pins, f.inode_pins, f.pins), (0, 0, []))


class PinOwnersTest(unittest.TestCase):
    def test_pin_owners(self):
        self.assertEqual(di.pin_owners({"pins": {"request": 1}}), ["request"])
        self.assertEqual(
            di.pin_owners({"filelock": {"state": "sync->lock"}}), ["filelock sync->lock"]
        )
        self.assertEqual(
            di.pin_owners({"filelock": {}, "nestlock": {"state": "lock"}, "states": ["auth"]}), []
        )
        self.assertEqual(di.pin_owners({"states": ["auth", "needsrecover"]}), ["state needsrecover"])

    def test_owner_pins_count_only_when_held(self):
        self.assertEqual(di.pin_owners({"pins": {"scrubqueue": 1, "purging": 0}}), ["pin scrubqueue"])

    def test_fragmenting_pin_is_not_an_owner(self):
        # The split itself sets it on every dentry of the dirfrag it is freezing.
        self.assertEqual(di.pin_owners({"pins": {"fragmenting": 1}, "states": ["auth", "fragmenting"]}), [])
