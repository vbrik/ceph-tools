# SPDX-License-Identifier: MIT
"""
Capture into DIR the cluster state the other subcommands read, for replay
with '--load-state DIR', before or after the subcommand.

One capture serves every subcommand but measure-rate, which saves its own
two samples ('measure-rate --save-state DIR'). It covers every PG ('ceph pg
dump pgs') and the backfill positions of the remapped ones. It is anonymized
(fsid, addresses, hostnames, pool and rule names), and its 'pg dump' and
'osd dump' are trimmed to the fields the subcommands use, so it is safe to
share.
"""

import argparse
import json
import sys

from backfillctl.messages import (
    PROGRESS_AND_PROJECTION_QUERY_EFFECT,
    stderr_para,
)
from backfillctl.shared import (
    BACKFILL_POSITIONS_FILE,
    PROGRESS_COUNTERS,
    HelpFormatter,
    SnapshotStore,
    add_dir_arg,
    add_full_lists_arg,
    extract_pg_stats,
    query_backfill_positions,
    resolve_save_dir,
)
from backfillctl.shared import anonymize_snapshots as anonymize_common

# One file per command. Subcommands filter pg_dump_pgs in place of their
# narrower live listings.
SNAPSHOT_COMMANDS: dict[str, list[str]] = {
    "osd_tree": ["ceph", "osd", "tree", "--format", "json"],
    "osd_df": ["ceph", "osd", "df", "--format", "json"],
    "osd_dump": ["ceph", "osd", "dump", "--format", "json"],
    "pool_ls_detail": ["ceph", "osd", "pool", "ls", "detail", "--format", "json"],
    "crush_rule_dump": ["ceph", "osd", "crush", "rule", "dump", "--format", "json"],
    "pg_dump_pgs": ["ceph", "pg", "dump", "pgs", "--format", "json"],
}

# The pg_stat fields some subcommand reads.
KEPT_PG_STAT_KEYS = ("pgid", "state", "up", "acting", "acting_primary", "up_primary")
KEPT_STAT_SUM_KEYS = (*PROGRESS_COUNTERS, "num_bytes")

# The 'ceph osd dump' fields some subcommand reads.
KEPT_OSD_DUMP_KEYS = (
    "erasure_code_profiles",
    "full_ratio",
    "backfillfull_ratio",
    "nearfull_ratio",
    "pg_upmap",
    "pg_upmap_items",
)


def trim_osd_dump(dump: dict) -> dict:
    """Return 'ceph osd dump' trimmed to the fields subcommands read."""
    return {k: dump[k] for k in KEPT_OSD_DUMP_KEYS if k in dump}


def trim_pg_dump(raw: object) -> dict:
    """Return 'ceph pg dump pgs' trimmed to the fields subcommands read."""
    pg_stats = extract_pg_stats(raw, "ceph pg dump pgs")
    return {
        "pg_stats": [
            {
                **{k: pg[k] for k in KEPT_PG_STAT_KEYS if k in pg},
                "stat_sum": {
                    k: v
                    for k, v in pg.get("stat_sum", {}).items()
                    if k in KEPT_STAT_SUM_KEYS
                },
            }
            for pg in pg_stats
        ]
    }


def anonymize_snapshots(snapshots: dict[str, object]) -> None:
    """Anonymize a capture in place (shared.anonymize_snapshots), then trim
    'osd_dump' and 'pg_dump_pgs' to the fields subcommands read.
    """
    anonymize_common(snapshots)
    snapshots["osd_dump"] = trim_osd_dump(snapshots["osd_dump"])
    snapshots["pg_dump_pgs"] = trim_pg_dump(snapshots["pg_dump_pgs"])


def build_parser(subparsers: argparse._SubParsersAction) -> argparse.ArgumentParser:
    parser = subparsers.add_parser(
        "save-state",
        help="Capture cluster state for --load-state.",
        description=__doc__,
        formatter_class=HelpFormatter,
    )
    add_dir_arg(
        parser,
        "dir",
        help="Output directory; created if missing, must be empty.",
    )
    add_full_lists_arg(parser)
    return parser


def run(args: argparse.Namespace) -> None:
    if args.load_state:
        sys.exit("ERROR: --load-state does not apply to save-state.")
    save_dir = resolve_save_dir(args.dir)
    store = SnapshotStore(
        SNAPSHOT_COMMANDS, save_dir=save_dir, anonymize=anonymize_snapshots
    )
    # The positions before the rest ('osd df' among it), so that kb_used holds
    # all they count as copied: a replay may then overstate a target, never
    # understate it (placement.with_copied). save() reuses this dump.
    pg_stats = extract_pg_stats(store.json("pg_dump_pgs"), "ceph pg dump pgs")
    positions = query_backfill_positions(
        (pg["pgid"] for pg in pg_stats if pg["up"] != pg["acting"]),
        PROGRESS_AND_PROJECTION_QUERY_EFFECT,
    )
    store.save()
    (save_dir / BACKFILL_POSITIONS_FILE).write_text(
        json.dumps(positions, separators=(",", ":"))
    )
    stderr_para(
        f"Saved {len(SNAPSHOT_COMMANDS)} snapshot(s) and the backfill positions "
        f"of {len(positions)} remapped PG(s) to {save_dir}."
    )
