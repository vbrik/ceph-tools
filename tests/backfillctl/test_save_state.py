"""Unit tests for backfillctl's save-state subcommand.

anonymize_snapshots is tested here for the union of fields every subcommand
reads (see save_state.py's module docstring); shared.anonymize_snapshots'
own general scrub (hostnames, fsid, ...) is tested in test_shared.py.

CrossSubcommandFixtureTest is the one that matters most: it replays a real,
already-committed fixture (tests/backfillctl/test-data/
cancel-backfill-ceph2-osd896-host-clash-companions/) that happens to
contain a genuine mix of PG states (688 remapped, of which 585 are also
backfill_toofull -- see its README.txt), so filtering pg_dump_pgs.json for
one flag or the other actually has something to exclude. That is the risk in
this design: a fixture containing only PGs that already match a filter can't
tell a correct filter from one that just returns everything.
"""

import contextlib
import copy
import io
import json
import pathlib
import re
import tempfile
import unittest
from unittest import mock

from _support import TEST_DATA, FakeStore, parse_args, plan_from_state, shared

from backfillctl import cancel_backfill as cb
from backfillctl import divert_toofull as dt
from backfillctl import save_state as ss

FIXTURE = TEST_DATA / "cancel-backfill-ceph2-osd896-host-clash-companions"


def pg(pgid, state, num_bytes=1000, **extra):
    return {
        "pgid": pgid,
        "state": state,
        "up": [1, 2],
        "up_primary": 1,
        "acting": [1, 2],
        "acting_primary": 1,
        "stat_sum": {
            "num_objects": 10,
            "num_objects_misplaced": 0,
            "num_objects_degraded": 0,
            "num_bytes": num_bytes,
            "num_object_clones": 3,  # not in the keep-set: must be dropped
        },
        **extra,
    }


class AnonymizeTest(unittest.TestCase):
    def snapshots(self):
        return {
            "osd_tree": {"nodes": [], "stray": []},
            "osd_dump": {
                "fsid": "real-fsid",
                "erasure_code_profiles": {"p": {"k": "4", "m": "2"}},
                "full_ratio": 0.95,
                "backfillfull_ratio": 0.91,
                "nearfull_ratio": 0.85,
                "pg_upmap": [{"pgid": "19.2", "osds": [1, 2]}],
                "pg_upmap_items": [{"pgid": "19.1", "mappings": []}],
                "client_blocklist": {"10.1.2.3:0/1": 1},
            },
            "pool_ls_detail": [],
            "crush_rule_dump": [],
            "pg_dump_pgs": {"pg_stats": [pg("19.1", "active+remapped+backfill_wait")]},
        }

    def test_osd_dump_is_reduced_to_the_union_every_subcommand_reads(self):
        snaps = self.snapshots()
        ss.anonymize_snapshots(snaps)
        self.assertEqual(
            snaps["osd_dump"],
            {
                "erasure_code_profiles": {"p": {"k": "4", "m": "2"}},
                "full_ratio": 0.95,
                "backfillfull_ratio": 0.91,
                "nearfull_ratio": 0.85,
                "pg_upmap": [{"pgid": "19.2", "osds": [1, 2]}],
                "pg_upmap_items": [{"pgid": "19.1", "mappings": []}],
            },
        )

    def test_pg_stat_is_reduced_to_the_union_every_subcommand_reads(self):
        snaps = self.snapshots()
        ss.anonymize_snapshots(snaps)
        (kept,) = snaps["pg_dump_pgs"]["pg_stats"]
        self.assertEqual(
            kept,
            {
                "pgid": "19.1",
                "state": "active+remapped+backfill_wait",
                "up": [1, 2],
                "up_primary": 1,
                "acting": [1, 2],
                "acting_primary": 1,
                "stat_sum": {
                    "num_objects": 10,
                    "num_objects_misplaced": 0,
                    "num_objects_degraded": 0,
                    "num_bytes": 1000,
                },
            },
        )

    def test_idempotent(self):
        once = self.snapshots()
        ss.anonymize_snapshots(once)
        twice = json.loads(json.dumps(once))
        ss.anonymize_snapshots(twice)
        self.assertEqual(once, twice)

    def test_hosts_and_fsid_are_scrubbed(self):
        snaps = self.snapshots()
        snaps["osd_tree"]["nodes"].append(
            {"id": -1, "type": "host", "name": "real.example.org", "children": []}
        )
        ss.anonymize_snapshots(snaps)
        text = json.dumps(snaps)
        self.assertNotIn("real.example.org", text)
        self.assertNotIn("real-fsid", text)


class RunTest(unittest.TestCase):
    """run() end to end with a fake ceph_json, no live cluster or subprocess."""

    def canned(self):
        return {
            tuple(cmd): (
                {
                    "pg_stats": [
                        pg("19.1", "active+clean"),
                        pg("19.2", "active+remapped+backfill_wait", up=[1, 3]),
                    ]
                }
                if key == "pg_dump_pgs"
                else {"nodes": [], "stray": []}
                if key == "osd_tree"
                else {"fsid": "real-fsid", "erasure_code_profiles": {}}
                if key == "osd_dump"
                else []
            )
            for key, cmd in ss.SNAPSHOT_COMMANDS.items()
        }

    def run_capture(self, positions=None):
        """Run save-state against canned output; return ({stem: JSON}, queried pgids)."""
        canned = self.canned()
        query = mock.Mock(return_value=positions or {})
        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.object(shared, "ceph_json", lambda cmd: canned[tuple(cmd)]),
            mock.patch.object(ss, "query_backfill_positions", query),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            args = parse_args(ss, [tmp + "/snap"])
            ss.run(args)
            saved = {
                p.stem: json.loads(p.read_text())
                for p in pathlib.Path(tmp, "snap").glob("*.json")
            }
        (call,) = query.call_args_list
        return saved, list(call.args[0])

    def test_writes_one_file_per_command_anonymized(self):
        saved, _ = self.run_capture()
        self.assertEqual(
            set(saved),
            set(ss.SNAPSHOT_COMMANDS)
            | {pathlib.Path(shared.BACKFILL_POSITIONS_FILE).stem},
        )
        self.assertNotIn("real-fsid", json.dumps(saved))

    def test_backfill_positions_of_remapped_pgs_only(self):
        positions = {"19.2": {"3": "8000abcd"}}
        saved, queried = self.run_capture(positions)
        # 19.1 has up == acting: nothing to query.
        self.assertEqual(["19.2"], queried)
        self.assertEqual(positions, saved["backfill_positions"])

    def test_positions_are_read_before_osd_df(self):
        # Then kb_used holds all a position counts as copied: replays may
        # overstate a target, never understate it.
        canned, order = self.canned(), []

        def ceph_json(cmd):
            order.append(" ".join(cmd[1:3]))
            return canned[tuple(cmd)]

        def query(pgids, *effect):
            order.append("pg query")
            return {}

        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.object(shared, "ceph_json", ceph_json),
            mock.patch.object(ss, "query_backfill_positions", query),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            ss.run(parse_args(ss, [tmp + "/snap"]))
        self.assertLess(order.index("pg dump"), order.index("pg query"))
        self.assertLess(order.index("pg query"), order.index("osd df"))

    def test_refuses_a_non_empty_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            (pathlib.Path(tmp) / "old.json").write_text("{}")
            args = parse_args(ss, [tmp])
            with self.assertRaises(SystemExit) as ctx:
                ss.run(args)
        self.assertIn("not empty", str(ctx.exception))


class CrossSubcommandFixtureTest(unittest.TestCase):
    """One real capture, containing a genuine mix of PG states, replayed by
    two different subcommands' client-side filters (see module docstring)."""

    def load(self):
        return {p.stem: json.loads(p.read_text()) for p in FIXTURE.glob("*.json")}

    def test_fixture_actually_mixes_remapped_and_backfill_toofull_pgs(self):
        # Ground truth this test depends on (see the fixture's README.txt):
        # not every remapped PG here is backfill_toofull, so a filter that
        # just returned everything would be caught by the next two tests.
        pgs = self.load()["pg_dump_pgs"]["pg_stats"]
        remapped = [p for p in pgs if "remapped" in p["state"].split("+")]
        toofull = [p for p in pgs if "backfill_toofull" in p["state"].split("+")]
        self.assertEqual(len(remapped), 688)
        self.assertEqual(len(toofull), 585)
        self.assertLess(len(toofull), len(remapped))

    def test_cancel_backfill_filters_for_remapped(self):
        store = FakeStore(self.load())
        pgs = cb.fetch_remapped_pg_stats(store)
        self.assertEqual(len(pgs), 688)

    def test_divert_toofull_filters_for_backfill_toofull(self):
        self.assertEqual(plan_from_state(dt, FIXTURE).toofull_pg_count, 585)

    def test_one_directory_serves_a_second_subcommand_it_was_not_captured_for(self):
        # This fixture's README documents its capture as a
        # cancel-backfill run; divert-toofull was never
        # involved, yet the same directory (now pg_dump_pgs.json-based) is
        # enough for it too -- the point of the unified save-state format.
        out = io.StringIO()
        args = parse_args(dt, [], load_state=str(FIXTURE))
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            dt.run(args)
        self.assertIn("585 backfill_toofull PG(s),", out.getvalue())


class CommittedFixturesTest(unittest.TestCase):
    """Every capture in test-data/ is anonymized, however it was made.

    Some are trimmed save-state captures, others full 'osd dump's, so this
    checks the result rather than the route.
    """

    IPV4 = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b")
    UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
    FAKE_UUID = re.compile(
        rf"{shared.FAKE_FSID}|{re.escape(shared._fake_uuid(0)[:-12])}\d{{12}}"
    )

    def fixtures(self):
        fixtures = sorted(d for d in TEST_DATA.iterdir() if d.is_dir())
        self.assertGreater(len(fixtures), 1)
        return fixtures

    def test_anonymizing_again_changes_nothing(self):
        # anonymize_snapshots is idempotent, so a capture that went through
        # it is a fixed point. The one exception: it sets osd_dump's fsid
        # unconditionally, and save-state then trims that key away.
        for fixture in self.fixtures():
            with self.subTest(fixture.name):
                snaps = {
                    p.stem: json.loads(p.read_text()) for p in fixture.glob("*.json")
                }
                anonymized = copy.deepcopy(snaps)
                shared.anonymize_snapshots(anonymized)
                if "fsid" not in snaps["osd_dump"]:
                    del anonymized["osd_dump"]["fsid"]
                # Names the files only: a diff of a capture runs to megabytes.
                changed = [k for k in snaps if anonymized[k] != snaps[k]]
                self.assertEqual(changed, [], "these files hold unanonymized data")

    def test_no_address_uuid_or_cluster_name_escaped_the_anonymizer(self):
        # Catches fields anonymize_snapshots doesn't know about.
        for fixture in self.fixtures():
            with self.subTest(fixture.name):
                # rglob: measure-rate captures keep their samples in subdirectories.
                text = "".join(f.read_text() for f in fixture.rglob("*.json"))
                ips = {m.group() for m in self.IPV4.finditer(text)}
                self.assertEqual(
                    {ip for ip in ips if not ip.startswith(shared._FAKE_IP_PREFIX)},
                    set(),
                )
                uuids = {m.group() for m in self.UUID.finditer(text)}
                self.assertEqual(
                    {u for u in uuids if not self.FAKE_UUID.fullmatch(u)}, set()
                )
                self.assertNotRegex(text, r"ceph\d")


if __name__ == "__main__":
    unittest.main()
