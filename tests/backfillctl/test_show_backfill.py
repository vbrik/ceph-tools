"""Unit tests for backfillctl's show-backfill subcommand.

The progress arithmetic and OSD-slot helpers it shares with the others
are tested in test_shared.py. Here: how PG states are classified and
abbreviated; plan() over canned snapshots, which pins how EC (positional)
and replicated (set-difference) PGs turn into rows; the --osds/--pgs
filters; and how render() prints them.
"""

import contextlib
import io
import json
import pathlib
import re
import tempfile
import unittest
from unittest import mock

from _support import (
    NONE,
    TEST_DATA,
    FakeStore,
    flat,
    mapped_share_pct,
    messages,
    parse_args,
    plan_from_state,
    real_query_backfill_positions,
    run_command,
    shared,
    stderr_of,
)

from backfillctl import show_backfill as pm


class ReplicaPairsTest(unittest.TestCase):
    def test_sources_pair_with_targets_in_osd_order(self):
        self.assertEqual(
            [(2, 5, False), (7, 9, False)],
            pm.replica_pairs([9, 1, 5], [7, 1, 2], primary=7),
        )

    def test_a_missing_copy_is_paired_with_the_marked_primary(self):
        self.assertEqual(
            [(2, 5, False), (1, 9, True)],
            pm.replica_pairs([1, 5, 9], [1, 2], primary=1),
        )

    def test_the_primary_can_be_a_source_and_rebuild_a_copy_too(self):
        # osd.0 loses its copy to osd.2 and, as primary, rebuilds osd.4's.
        self.assertEqual(
            [(0, 2, False), (1, 3, False), (0, 4, True)],
            pm.replica_pairs([2, 3, 4], [0, 1], primary=0),
        )

    def test_a_missing_copy_without_a_primary_has_no_acting_osd(self):
        self.assertEqual([(None, 5, False)], pm.replica_pairs([5], [], primary=None))

    def test_a_dropped_copy_has_no_target(self):
        self.assertEqual(
            [(2, 5, False), (3, None, False)],
            pm.replica_pairs([1, 5], [1, 2, 3], primary=1),
        )

    def test_reorders_and_pure_drops_are_not_movement(self):
        self.assertEqual([], pm.replica_pairs([2, 1], [1, 2], primary=1))
        self.assertEqual([], pm.replica_pairs([1], [1, 2], primary=1))


class MovementTypeTest(unittest.TestCase):
    def test_recovery_backfill_and_both(self):
        self.assertEqual(pm.movement_type("active+recovering"), "recovery")
        self.assertEqual(pm.movement_type("active+backfill_wait"), "backfill")
        self.assertEqual(
            pm.movement_type("active+recovery_wait+backfilling"), "recovery+backfill"
        )

    def test_remapped_without_an_active_pipeline(self):
        self.assertEqual(pm.movement_type("active+remapped"), "remapped")


class IsActiveTest(unittest.TestCase):
    def test_backfilling_or_recovering_even_if_also_waiting(self):
        for state in (
            "active+remapped+backfilling",
            "active+recovering+degraded",
            "active+recovering+remapped+backfill_wait",
            "active+recovery_wait+remapped+backfilling",
        ):
            with self.subTest(state):
                self.assertTrue(pm.is_active(state))

    def test_waiting_blocked_or_not_started(self):
        for state in (
            "active+remapped+backfill_wait",
            "active+remapped+backfill_toofull",
            "active+remapped+backfill_wait+backfill_toofull",
            "active+recovery_wait+degraded",
            "active+recovery_toofull+degraded",
            "active+remapped",
            "active+clean",
        ):
            with self.subTest(state):
                self.assertFalse(pm.is_active(state))


def pg(pgid, up, acting, state, **stat):
    return {
        "pgid": pgid,
        "up": up,
        "acting": acting,
        "state": state,
        "acting_primary": acting[0],
        "stat_sum": {"num_objects": 100, "num_bytes": 1000, **stat},
    }


PGS = [
    # EC: shard 1 moves 3 -> 2.
    pg(
        "27.10",
        [0, 2, 4, 1],
        [0, 3, 4, 1],
        "active+remapped+backfilling",
        num_objects_misplaced=150,
    ),
    # EC: shard 3 fills an empty slot, shard 4 has no OSD anywhere yet.
    pg(
        "27.9",
        [0, 2, NONE, 1, NONE],
        [0, 2, 4, NONE, NONE],
        "active+undersized+degraded+remapped+backfill_wait",
        num_objects_degraded=100,
    ),
    pg("27.a", [1, 2, 3, 4], [1, 2, 3, 4], "active+clean"),
    # Replicated: 2 -> 3.
    pg(
        "5.3",
        [0, 3, 4],
        [0, 2, 4],
        "active+remapped+backfilling",
        num_objects_misplaced=60,
    ),
    # Replicated: same OSD set, reordered. Not movement.
    pg("5.4", [3, 2, 4], [2, 3, 4], "active+clean"),
    # Replicated: a replica missing entirely, filled from the primary.
    pg("5.1f", [0, 1, 2], [0, 1], "active+undersized+degraded+recovering"),
]

SNAPSHOTS = {
    "pg_dump_pgs": {"pg_map": {"pg_stats": PGS}},
    "osd_tree": {
        "nodes": [
            {"id": -2, "type": "host", "name": "ceph1.example.org", "children": [0, 1]},
            {"id": -3, "type": "host", "name": "ceph2.example.org", "children": [2, 3]},
            *({"id": o, "type": "osd"} for o in range(4)),
        ],
        # An OSD outside the CRUSH tree still has a host if it hangs off one.
        "stray": [{"id": 4, "type": "osd"}],
    },
    "osd_df": {
        "nodes": [
            {"id": o, "utilization": u, "kb": 100, "kb_used": u}
            for o, u in enumerate((10, 20, 70, 89))
        ]
    },
    "osd_dump": {"erasure_code_profiles": {"ec": {"k": "2", "m": "2"}}},
    "pool_ls_detail": [
        {"pool_id": 5, "type": 1, "size": 3, "pg_num": 32},
        {
            "pool_id": 27,
            "type": 3,
            "size": 4,
            "pg_num": 16,
            "erasure_code_profile": "ec",
        },
    ],
}


class MainTest(unittest.TestCase):
    def run_main(self, *argv, snapshots=SNAPSHOTS):
        """Run the command; return stdout, and keep stderr (collapsed) as self.err."""
        out, err = io.StringIO(), io.StringIO()
        args = parse_args(pm, argv)
        with (
            mock.patch.object(
                shared.SnapshotStore, "json", lambda self, key: snapshots[key]
            ),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            pm.run(args)
        self.err = " ".join(err.getvalue().split())
        return out.getvalue()

    def plan(self, *argv, snapshots=SNAPSHOTS):
        store = FakeStore(snapshots, commands=pm.SNAPSHOT_COMMANDS)
        return pm.plan(parse_args(pm, argv), store)

    def row(self, pgid, snapshots=SNAPSHOTS):
        return next(r for r in self.plan(snapshots=snapshots).rows if r.pgid == pgid)

    def test_only_moving_pgs_get_rows_in_pg_order(self):
        rows = self.plan().rows
        self.assertEqual(["5.3", "5.1f", "27.9", "27.10"], [r.pgid for r in rows])

    def test_ec_row_names_the_shard_and_both_osds(self):
        row = self.row("27.10")
        self.assertEqual(
            (1, 3, 2, "backfill", False),
            (row.shard, row.acting_osd, row.up_osd, row.move_type, row.primary_marked),
        )

    def test_ec_row_rendering(self):
        out = self.run_main()
        line = next(ln for ln in out.splitlines() if ln.startswith("27.10"))
        self.assertRegex(
            line,
            r"^27\.10\s+1\s+3\s+89\.0%\s+ceph2\s+2\s+70\.0%\s+70\.5%\s+ceph2\s+backfill\s+~0%",
        )

    def test_unknown_osds_are_an_error_not_an_empty_match(self):
        with self.assertRaises(SystemExit) as cm:
            self.plan("--osds", "2", "99", "osd.98")
        self.assertEqual(
            str(cm.exception), "ERROR: --osds: not in 'ceph osd df': osd.98, osd.99"
        )

    def test_table_matches_the_other_commands(self):
        # ACTING and UP groups of osd_cells, as in cancel-backfill, with
        # utilization to one decimal, so 88.6% never reads as 89%.
        row = pm.MovementRow("1.0", 0, 3, 2, "backfill", "s")
        cells = pm.format_row(row, {3: {"utilization": 88.6}, 2: {}}, {3: "a", 2: "b"})
        self.assertEqual(cells[2:9], ["3", "88.6%", "a", "2", "?", "-", "b"])
        group_line, label_line, *_ = self.run_main().splitlines()
        self.assertRegex(group_line, r"^\s+-+ ACTING -+\s+-+ UP -+$")
        self.assertRegex(label_line, r"^PGID\s+SHRD\s+OSD\s+UTIL\s+HOST\s+OSD\s")

    def test_dropped_replica_has_no_target_and_no_progress(self):
        snaps = {**SNAPSHOTS, "pg_dump_pgs": [pg("5.2", [0, 3], [0, 1, 2], "active")]}
        rows = self.plan(snapshots=snaps).rows
        self.assertEqual([(1, 3), (2, None)], [(r.acting_osd, r.up_osd) for r in rows])
        self.assertEqual((None, True), (rows[1].progress_pct, rows[1].progress_exact))
        line = self.run_main(snapshots=snaps).splitlines()[-1]
        self.assertRegex(
            line, r"^5\.2\s+-\s+2\s+70\.0%\s+ceph2\s+none\s+-\s+-\s+-\s+remapped\s+-\s"
        )

    def test_proj_credits_leavers_and_counts_every_pg_in_motion(self):
        # Shards are 1000 B (replicated) or 500 B (EC, k=2) on 100 KiB OSDs.
        # osd.3 gains 5.3's replica and loses 27.10's shard: 89 + 0.98 - 0.49.
        # osd.2 gets 27.10's shard and 5.1f's replica, and loses 5.3's.
        proj = {r.pgid: r.up_projected for r in self.plan().rows}
        self.assertAlmostEqual(89.49, proj["5.3"], places=2)
        self.assertAlmostEqual(70.49, proj["27.10"], places=2)
        # Filtering rows out leaves the projection alone.
        (row,) = self.plan("--pgs", "5.3").rows
        self.assertEqual(proj["5.3"], row.up_projected)

    def test_proj_counts_the_part_already_copied_once(self):
        # 27.10's shard 1 is all on osd.2 already (MAX): 70 + 0.98 (5.1f's
        # replica) - 0.98 (5.3's leaving), not 70.49.
        positions = {"27.10": {"2(1)": "MAX"}}
        query = mock.Mock(
            side_effect=lambda pgids, *effect: {
                p: positions[p] for p in pgids if p in positions
            }
        )
        store = FakeStore(SNAPSHOTS, commands=pm.SNAPSHOT_COMMANDS, load_dir=None)
        with mock.patch.object(shared, "query_backfill_positions", query):
            (row,) = pm.plan(parse_args(pm, ["--pgs", "27.10"]), store).rows
            self.assertAlmostEqual(70.0, row.up_projected, places=2)
            # 5.1f's replica also goes to osd.2: shown alone, it still needs
            # 27.10's position, but not that of 27.9, arriving elsewhere.
            (row,) = pm.plan(parse_args(pm, ["--pgs", "5.1f"]), store).rows
        self.assertAlmostEqual(70.0, row.up_projected, places=2)
        self.assertEqual({"5.1f", "27.10"}, set(query.call_args.args[0]))

    def test_a_failed_query_says_what_it_costs_rows_and_proj(self):
        failed = shared.TimedPositions({}, {}, ["5.3"])
        store = FakeStore(SNAPSHOTS, commands=pm.SNAPSHOT_COMMANDS, load_dir=None)
        with (
            mock.patch.object(
                shared, "query_backfill_positions", real_query_backfill_positions
            ),
            mock.patch.object(shared, "_query_positions", return_value=failed),
        ):
            err = stderr_of(pm.plan, parse_args(pm, []), store)
        self.assertIn("'ceph pg query' failed for 1 of", err)
        self.assertIn(flat(messages.PROGRESS_QUERY_EFFECT), err)
        self.assertIn(flat(messages.PROJECTION_QUERY_EFFECT), err)

    def test_proj_is_none_without_an_up_osd_or_a_capacity(self):
        snaps = {**SNAPSHOTS, "pg_dump_pgs": [pg("5.2", [0, 3], [0, 1, 2], "active")]}
        with_target, dropped = self.plan(snapshots=snaps).rows
        self.assertIsNotNone(with_target.up_projected)
        self.assertIsNone(dropped.up_projected)
        snaps = {**SNAPSHOTS, "osd_df": {"nodes": [{"id": 2, "utilization": 70.0}]}}
        self.assertTrue(
            all(r.up_projected is None for r in self.plan(snapshots=snaps).rows)
        )

    def test_unknown_pool_of_a_pg_in_motion_is_an_error(self):
        snaps = {**SNAPSHOTS, "pool_ls_detail": []}
        with self.assertRaises(SystemExit) as cm:
            self.plan(snapshots=snaps)
        self.assertIn("pool id(s) 5, 27", str(cm.exception))

    def test_ec_profile_without_k_is_an_error(self):
        snaps = {**SNAPSHOTS, "osd_dump": {}}
        with self.assertRaises(SystemExit) as cm:
            self.plan(snapshots=snaps)
        self.assertIn("size of its shards is unknown", str(cm.exception))

    def test_progress_denominator_counts_unassigned_shards(self):
        # 27.9: one shard moving plus one with no OSD anywhere = 2 copies to
        # place, so 100 degraded objects of 200 copy-units is 50% done; counting
        # only the moving shard would clamp to 0%.
        self.assertEqual(50.0, self.row("27.9").progress_pct)

    def test_progress_denominator_of_a_single_moving_shard(self):
        # 27.10: 150 of 100 * 1 copy-units misplaced is clamped to 0%; wrongly
        # counting a second copy would read 25%.
        self.assertEqual(0.0, self.row("27.10").progress_pct)

    def test_replicated_reorder_is_not_reported(self):
        self.assertNotIn("5.4", [r.pgid for r in self.plan().rows])

    def test_degraded_replica_has_no_source_but_the_primary(self):
        row = self.row("5.1f")
        self.assertEqual((0, 2, True), (row.acting_osd, row.up_osd, row.primary_marked))

    def test_degraded_replica_shows_the_primary_as_the_worker(self):
        out = self.run_main()
        line = next(ln for ln in out.splitlines() if ln.startswith("5.1f"))
        # Its UTIL is '-': it loses no data.
        self.assertRegex(line, r"^5\.1f\s+-\s+0\*\s+-\s+ceph1\s+2\s+70\.0%")
        self.assertIn("NOTE: * marks the PG's primary", self.err)
        self.assertIn("4 copy movement(s) across 4 PG(s).", self.err)
        self.assertNotIn("movement(s)", out)

    def test_counter_progress_is_marked_and_explained(self):
        # No backfill positions (the tests' stubbed live query returns none):
        # 5.1f has no misplaced/degraded objects in its stat_sum, so its lone
        # moving copy reads ~100% while still up != acting (see pg()/PGS above).
        out = self.run_main()
        line = next(ln for ln in out.splitlines() if ln.startswith("5.1f"))
        self.assertIn(" ~100% ", line)
        self.assertNotIn("~ marks", out)  # notes go to stderr
        self.assertIn("NOTE: ~ marks PROG from Ceph's misplaced/degraded", self.err)

    def test_shard_beside_one_with_no_osd_yet_gets_its_own_progress(self):
        # 27.9's shard 3 is moving; its shard 4 has no OSD anywhere, which
        # would keep a per-PG figure on the counters, but not shard 3's own.
        query = mock.Mock(return_value={"27.9": {"1(3)": "MAX"}})
        store = FakeStore(SNAPSHOTS, commands=pm.SNAPSHOT_COMMANDS, load_dir=None)
        with mock.patch.object(shared, "query_backfill_positions", query):
            rows = pm.plan(parse_args(pm, ["--pgs", "27.9"]), store).rows
        (row,) = rows
        self.assertEqual((100.0, True), (row.progress_pct, row.progress_exact))

    def test_progress_from_backfill_positions(self):
        # Every target at MIN: 0% however done the counters say it is.
        positions = {
            "5.3": {"3": "MIN"},
            "5.1f": {"2": "MIN"},
            "27.10": {"2(1)": "MIN"},
        }
        query = mock.Mock(return_value=positions)
        with mock.patch.object(shared, "query_backfill_positions", query):
            out = self.run_main("--pgs", "5.3", "5.1f", "27.10")
        # The PGs shown, and none arriving elsewhere (27.9, onto osd.1).
        self.assertEqual({"5.3", "5.1f", "27.10"}, set(query.call_args.args[0]))
        rows = [ln for ln in out.splitlines() if re.match(r"\d+\.[0-9a-f]+ ", ln)]
        self.assertEqual(3, len(rows))
        for line in rows:
            self.assertRegex(line, r" 0%\s")
        self.assertNotIn("~", out)

    def test_stray_osd_hosts_and_utilization_resolve(self):
        snaps = {
            **SNAPSHOTS,
            "pg_dump_pgs": [pg("5.3", [0, 4, 1], [0, 3, 1], "active+remapped")],
            "osd_tree": {
                "nodes": [
                    {"id": -2, "type": "host", "name": "h1", "children": [0, 1]},
                ],
                "stray": [
                    {"id": -3, "type": "host", "name": "h2", "children": [3, 4]},
                    {"id": 3, "type": "osd"},
                    {"id": 4, "type": "osd"},
                ],
            },
            "osd_df": {"nodes": [], "stray": [{"id": 4, "utilization": 33.0}]},
        }
        result = self.plan(snapshots=snaps)
        self.assertEqual(("h2", "h2"), (result.osd_host[3], result.osd_host[4]))
        self.assertEqual(33.0, result.osd_df[4]["utilization"])
        self.assertNotIn(3, result.osd_df)
        out = self.run_main(snapshots=snaps)
        self.assertRegex(out, r"\s3\s+\?\s+h2\s+4\s+33\.0%\s+-\s+h2\s")

    def plan_with_upmaps(self, *mappings, pgs=PGS):
        """Plan with upmap entries, given as (pgid, (from, to), ...)."""
        items = [
            {"pgid": pgid, "mappings": [{"from": f, "to": t} for f, t in pairs]}
            for pgid, *pairs in mappings
        ]
        dump = {**SNAPSHOTS["osd_dump"], "pg_upmap_items": items}
        snaps = {**SNAPSHOTS, "pg_dump_pgs": pgs, "osd_dump": dump}
        return self.plan(snapshots=snaps).rows

    def test_by_is_upmap_only_for_the_target_of_a_live_pair(self):
        rows = self.plan_with_upmaps(
            ("5.3", (2, 3)),
            ("27.10", (3, 0)),  # another shard's pair, not that of 3 -> 2
            ("5.1f", (1, 2)),  # stale: 'from' is still in up
        )
        self.assertEqual(
            {"5.3": "upmap", "27.10": "CRUSH", "5.1f": "CRUSH", "27.9": "CRUSH"},
            {r.pgid: r.placed_by for r in rows},
        )

    def test_by_tells_the_rows_of_one_pg_apart(self):
        # Shard 3 is on osd.5, not the pair's osd.7: CRUSH moved it and an upmap
        # redirected it.
        pgs = [pg("27.10", [0, 2, 4, 1], [0, 3, 4, 5], "active+remapped")]
        rows = self.plan_with_upmaps(("27.10", (7, 1)), pgs=pgs)
        self.assertEqual(
            [(2, "CRUSH"), (1, "upmap")], [(r.up_osd, r.placed_by) for r in rows]
        )

    def test_by_of_chained_pairs_and_of_a_dropped_replica(self):
        pgs = [pg("5.2", [0, 3], [0, 1, 2], "active")]
        rows = self.plan_with_upmaps(("5.2", (1, 4), (4, 3)), pgs=pgs)
        self.assertEqual(
            [(3, "upmap"), (None, "-")], [(r.up_osd, r.placed_by) for r in rows]
        )

    def test_whole_pg_upmaps_warn_before_and_after_the_table(self):
        dump = {**SNAPSHOTS["osd_dump"], "pg_upmap": [{"pgid": "5.3", "osds": [0, 3]}]}
        both = io.StringIO()
        store = FakeStore({**SNAPSHOTS, "osd_dump": dump}, pm.SNAPSHOT_COMMANDS)
        result = pm.plan(parse_args(pm, []), store)
        with contextlib.redirect_stdout(both), contextlib.redirect_stderr(both):
            pm.render(result)
        before, table, after = both.getvalue().split("WARNING: BY is unreliable")
        self.assertNotIn("SHRD", before + after)
        self.assertIn("SHRD", table)
        self.assertIn("5.3", after)
        self.run_main()
        self.assertNotIn("WARNING", self.err)

    def test_by_is_the_last_column(self):
        lines = self.run_main("--pgs", "5.3").splitlines()
        self.assertRegex(lines[1], r"\sSTATE\s+BY$")
        self.assertRegex(lines[-1], r"\sCRUSH$")

    def test_no_movement(self):
        snaps = {**SNAPSHOTS, "pg_dump_pgs": [PGS[2]]}
        self.assertEqual([], self.plan(snapshots=snaps).rows)
        self.assertEqual("", self.run_main(snapshots=snaps))
        self.assertEqual("No PG movements detected.", self.err)

    def test_pg_stats_not_ready_is_an_error_naming_the_command(self):
        snaps = {**SNAPSHOTS, "pg_dump_pgs": {"pg_ready": False}}
        with self.assertRaises(SystemExit) as ctx:
            self.run_main(snapshots=snaps)
        self.assertIn("ceph pg dump pgs", str(ctx.exception))

    def test_sort_by_up_osd(self):
        rows = self.plan("--sort-by", "up-osd").rows
        self.assertEqual("5.3", rows[-1].pgid)  # osd.3 is the highest target

    def test_sort_by_acting_osd(self):
        rows = self.plan("--sort-by", "acting-osd").rows
        # By ACTING OSD (a marked primary counts as its OSD), ties in PG order.
        self.assertEqual(["5.1f", "27.9", "5.3", "27.10"], [r.pgid for r in rows])

    def test_load_state_reads_the_saved_snapshots(self):
        with tempfile.TemporaryDirectory() as tmp:
            for key, data in SNAPSHOTS.items():
                (pathlib.Path(tmp) / f"{key}.json").write_text(json.dumps(data))
            with mock.patch.object(shared, "ceph_json", side_effect=AssertionError):
                result = plan_from_state(pm, tmp)
        self.assertEqual(4, len(result.rows))


class FilterTest(unittest.TestCase):
    """--osds and --pgs, over PGS: rows 5.3 (2->3), 5.1f (0*->2), 27.9 shard 3
    (0*->1) and 27.10 shard 1 (3->2); osd.0 is every PG's primary."""

    def pgids(self, *argv, snapshots=SNAPSHOTS):
        store = FakeStore(snapshots, commands=pm.SNAPSHOT_COMMANDS)
        return [r.pgid for r in pm.plan(parse_args(pm, argv), store).rows]

    def run_main(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(
                shared.SnapshotStore, "json", lambda self, key: SNAPSHOTS[key]
            ),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            pm.run(parse_args(pm, argv))
        return out.getvalue(), err.getvalue()

    def test_osds_matches_acting_and_up(self):
        self.assertEqual(["5.3", "27.10"], self.pgids("--osds", "3"))
        self.assertEqual(["5.3", "5.1f", "27.10"], self.pgids("--osds", "2"))

    def test_osds_matches_the_marked_primary_only_where_it_is_shown(self):
        # osd.0 is primary everywhere, but only 5.1f and 27.9 show it with '*'.
        self.assertEqual(["5.1f", "27.9"], self.pgids("--osds", "0"))

    def test_osds_is_any_of_and_accepts_osd_prefix(self):
        self.assertEqual(["5.3", "27.9", "27.10"], self.pgids("--osds", "osd.1", "3"))

    def test_osds_rejects_garbage(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parse_args(pm, ["--osds", "x"])

    def test_osds_filters_ec_rows_not_pgs(self):
        # Shard 0 moves 3->0 and shard 3 moves 0->1; only shard 0 touches osd.3.
        snaps = {
            **SNAPSHOTS,
            "pg_dump_pgs": [
                pg("27.20", [0, 2, 4, 1], [3, 2, 4, 0], "active+remapped+backfilling")
            ],
        }
        store = FakeStore(snaps, commands=pm.SNAPSHOT_COMMANDS)
        rows = pm.plan(parse_args(pm, ["--osds", "3"]), store).rows
        self.assertEqual([("27.20", 0)], [(r.pgid, r.shard) for r in rows])

    def test_pgs_keeps_only_the_given_pgs(self):
        self.assertEqual(["5.1f", "27.10"], self.pgids("--pgs", "27.10", "5.1f"))

    def test_pgs_and_osds_must_both_match(self):
        self.assertEqual(["5.3"], self.pgids("--pgs", "5.3", "5.1f", "--osds", "3"))

    def test_pgs_names_ids_with_no_movement_on_stderr(self):
        # 27.a is clean, 99.1 does not exist: both matched nothing.
        out, err = self.run_main("--pgs", "5.3", "27.a", "99.1")
        err = " ".join(err.split())
        self.assertIn("NOTE: --pgs: 1 of 3 given PG id(s) have movement", err)
        self.assertIn("2 matched nothing (not moving, or a typo): 27.a, 99.1.", err)
        self.assertIn("PGID", out)

    def test_pgs_unmatched_is_judged_before_osds(self):
        # 5.3 moves, so it is not a typo even though --osds filters it out.
        out, err = self.run_main("--pgs", "5.3", "--osds", "1")
        self.assertIn("1 of 1 given PG id(s) have movement", err)
        self.assertNotIn("matched nothing", err)
        self.assertEqual("", out)
        self.assertIn("No PG movements match --osds/--pgs.", err)

    def test_hosts_matches_any_osd_of_the_hosts_by_short_name(self):
        # ceph2 has osd.2 and osd.3; 27.9 moves 0* -> 1, both on ceph1.
        self.assertEqual(["5.3", "5.1f", "27.10"], self.pgids("--hosts", "ceph2"))
        self.assertEqual(
            ["5.1f", "27.9"], self.pgids("--hosts", "ceph1.example.org", "--osds", "0")
        )

    def test_hosts_intersects_with_osds_and_pgs(self):
        self.assertEqual(["5.1f"], self.pgids("--hosts", "ceph2", "--osds", "0"))
        self.assertEqual(
            ["5.3"], self.pgids("--hosts", "ceph2", "--pgs", "5.3", "27.9")
        )

    def test_unknown_host_is_an_error(self):
        with self.assertRaises(SystemExit) as cm:
            self.pgids("--hosts", "ceph9")
        self.assertIn(
            "--hosts: no OSDs under these in 'ceph osd tree': ceph9", str(cm.exception)
        )

    def test_empty_intersection_names_the_filters_given(self):
        out, err = self.run_main("--hosts", "ceph1", "--osds", "3")
        self.assertEqual("", out)
        self.assertIn("No PG movements match --osds/--hosts.", err)

    def test_no_note_without_pgs(self):
        _, err = self.run_main("--osds", "3")
        self.assertNotIn("--pgs", err)


FIXTURE_STUCK_AT_100 = TEST_DATA / "ceph1-backfills-stuck-at-100-pct"
FIXTURE_RESUMED = TEST_DATA / "ceph1-resumed-backfills-exact-progress"
FIXTURE_PARTLY_COPIED = TEST_DATA / "ceph2-37-filling-with-partial-backfills"


class FixtureReplayTest(unittest.TestCase):
    """Replay the real-cluster snapshot in tests/backfillctl/test-data (see its README.txt)."""

    def test_capture_without_positions_falls_back_on_counters(self):
        # 27.126 has two shards genuinely still backfilling despite its
        # counters reading 100% (see the fixture's README.txt). The capture
        # predates backfill_positions.json, so that is all there is to show.
        rows = [
            r
            for r in plan_from_state(pm, FIXTURE_STUCK_AT_100).rows
            if r.pgid == "27.126"
        ]
        self.assertEqual(
            [(100.0, False)] * 2, [(r.progress_pct, r.progress_exact) for r in rows]
        )

    def test_approx_note_appears_for_the_capture_without_positions(self):
        result = run_command(pm, load_state=FIXTURE_STUCK_AT_100, check=True)
        self.assertIn(
            "~ marks PROG from Ceph's misplaced/degraded", flat(result.stderr)
        )

    def test_capture_without_positions_is_noted_once(self):
        err = flat(run_command(pm, load_state=FIXTURE_STUCK_AT_100, check=True).stderr)
        self.assertEqual(1, err.count(f"has no {shared.BACKFILL_POSITIONS_FILE}"))

    def test_resumed_backfills_show_their_real_progress(self):
        # 27.500's counters read 100%, its backfill position 6.6% (see the
        # fixture's README.txt); every PG of the capture has a position.
        rows = plan_from_state(pm, FIXTURE_RESUMED).rows
        self.assertTrue(all(r.progress_exact for r in rows))
        (pct,) = {r.progress_pct for r in rows if r.pgid == "27.500"}
        self.assertAlmostEqual(6.6, pct, 1)

    def test_shards_of_one_pg_show_their_own_progress(self):
        # 27.ae2: shard 9 almost done, shard 4 barely started (see the
        # fixture's README.txt); a per-PG average would show both at 53.8%.
        rows = [
            r for r in plan_from_state(pm, FIXTURE_RESUMED).rows if r.pgid == "27.ae2"
        ]
        pcts = {r.shard: round(r.progress_pct, 1) for r in rows}
        self.assertEqual({4: 9.9, 9: 97.7}, pcts)

    def test_no_approx_note_when_every_position_is_known(self):
        result = run_command(pm, load_state=FIXTURE_RESUMED, check=True)
        self.assertIn("copy movement(s)", result.stderr)  # the notes were captured
        self.assertNotIn("~ marks PROG", flat(result.stderr))

    def test_proj_of_a_new_host_counts_copies_under_way_once(self):
        # host37 was added empty, so it ends up holding just what CRUSH maps to
        # it. Counting the part copied twice read 99.2% for osd.924.
        rows = plan_from_state(pm, FIXTURE_PARTLY_COPIED, "--osds", "924").rows
        (expected,) = mapped_share_pct(FIXTURE_PARTLY_COPIED, [924]).values()
        projected = {r.up_projected for r in rows if r.up_osd == 924}
        self.assertEqual(1, len(projected))
        self.assertAlmostEqual(expected, projected.pop(), delta=1.0)


if __name__ == "__main__":
    unittest.main()
