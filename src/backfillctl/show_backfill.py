# SPDX-License-Identifier: MIT
"""
Show backfills: the PGs whose 'up' set differs from 'acting', one row per
moving copy, with its acting (source) and up (target) OSD, progress and state.

EC pools get a row per moving shard. Replicated pools diff up and acting as
sets, pairing sources with targets in OSD order (replicas are
interchangeable); their SHRD is '-'.

When a missing copy is being rebuilt, no OSD loses data, so ACTING shows the
PG's primary, marked '*': the primary keeps its copy but does the work. UP
reads 'none' for a replica dropped with nowhere to go.

PROJ is the UP OSD's utilization once every backfill in motion is done (data
leaving an OSD is credited, and a backfill under way adds only what it has yet
to copy); it ignores the filters below.

TYPE is recovery, backfill, recovery+backfill, or remapped (not started). PROG is how far
the row's target has got, from its backfill position in 'ceph pg query'.
'~' marks a fallback on Ceph's per-PG counters, which can read far too high.

BY is what chose the UP OSD: 'upmap' (a pg_upmap_items pair in effect) or
'CRUSH'. It is not why the move began: a shard going back to its CRUSH OSD
after its upmap was removed reads 'CRUSH'. Whole-PG upmaps ('ceph osd
pg-upmap') are not supported: BY ignores them, with a warning.

--osds keeps rows involving any of the given OSDs, including a '*' primary;
--hosts, any OSD of the given hosts; --pgs keeps rows of the given PGs. A row
must match every filter given.
"""

import argparse
from itertools import zip_longest
from typing import NamedTuple

from backfillctl.messages import (
    PROGRESS_AND_PROJECTION_QUERY_EFFECT,
    print_movement_summary,
    print_no_movements,
    print_pgid_filter,
    print_progress_note,
    print_whole_pg_upmap_warning,
    stderr_para,
)
from backfillctl.placement import arriving_pgids, project_usage
from backfillctl.shared import (
    NOT_APPLICABLE,
    HelpFormatter,
    PgidFilter,
    Progress,
    SnapshotStore,
    abbreviate_state,
    add_full_lists_arg,
    add_load_state_arg,
    check_known_pools,
    check_osds_exist,
    copy_progress,
    ec_shard_moves,
    fetch_backfill_positions,
    fetch_ec_profiles,
    fetch_osd_df,
    fetch_osd_hosts,
    fetch_pg_stats,
    fetch_pools,
    fetch_upmap_items,
    fetch_whole_pg_upmaps,
    format_progress,
    format_projection,
    host_osds,
    is_erasure,
    is_real_osd,
    live_pairs,
    osd_cells,
    osd_columns,
    parse_osd,
    pgid_pool_id,
    pgid_sort_key,
    print_table,
    real_osd_set,
    target_peer,
)

# Footnote for the '*' after an ACTING primary (see MovementRow.primary_marked).
PRIMARY_NOTE = (
    "* marks the PG's primary where no OSD loses a copy: it keeps its copy, "
    "but drives the rebuild."
)

SNAPSHOT_COMMANDS: dict[str, list[str]] = {
    "osd_tree": ["ceph", "osd", "tree", "--format", "json"],
    "osd_df": ["ceph", "osd", "df", "--format", "json"],
    "osd_dump": ["ceph", "osd", "dump", "--format", "json"],
    "pool_ls_detail": ["ceph", "osd", "pool", "ls", "detail", "--format", "json"],
    "pg_dump_pgs": ["ceph", "pg", "dump", "pgs", "--format", "json"],
}

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_parser(subparsers: argparse._SubParsersAction) -> argparse.ArgumentParser:
    parser = subparsers.add_parser(
        "show-backfill",
        help="Show what is moving: source and target OSDs, and progress.",
        description=__doc__,
        formatter_class=HelpFormatter,
    )
    parser.add_argument(
        "--sort-by",
        choices=["pgid", "acting-osd", "up-osd"],
        default="pgid",
        help="Sort rows by this column (default: %(default)s).",
    )
    add_filter_args(parser)
    add_load_state_arg(parser, after_command=True)
    add_full_lists_arg(parser)
    return parser


def add_filter_args(parser: argparse.ArgumentParser, *, up_only: bool = False) -> None:
    """Add the row filters --osds, --pgs and --hosts (see RowFilter).

    up_only: --osds and --hosts match a row's UP OSD only (RowFilter.apply).
    """
    osds_help, hosts_help = (
        ("whose UP OSD is one of these", "whose UP OSD is on these hosts")
        if up_only
        else ("involving these OSDs", "involving the OSDs of these hosts")
    )
    parser.add_argument(
        "--osds",
        nargs="+",
        type=parse_osd,
        default=[],
        metavar="OSD",
        help=f"Show only rows {osds_help}.",
    )
    parser.add_argument(
        "--pgs",
        nargs="+",
        default=[],
        metavar="PGID",
        help="Show only rows of these PGs.",
    )
    parser.add_argument(
        "--hosts",
        nargs="+",
        default=[],
        metavar="HOST",
        help=f"Show only rows {hosts_help}.",
    )


# ---------------------------------------------------------------------------
# Movement classification
# ---------------------------------------------------------------------------


# State flags of active or pending data movement.
_RECOVERY_FLAGS = {"recovering", "recovery_wait", "recovery_toofull"}
_BACKFILL_FLAGS = {"backfilling", "backfill_wait", "backfill_toofull"}


def movement_type(state: str) -> str:
    """Return 'recovery', 'backfill', both joined by '+', or 'remapped' (not started)."""
    flags = set(state.split("+"))
    labels = []
    if flags & _RECOVERY_FLAGS:
        labels.append("recovery")
    if flags & _BACKFILL_FLAGS:
        labels.append("backfill")
    if not labels:
        labels.append("remapped")
    return "+".join(labels)


# State flags of data moving now, not waiting for a reservation or blocked.
_ACTIVE_FLAGS = {"backfilling", "recovering"}


def is_active(state: str) -> bool:
    """Return True if a PG in state is backfilling or recovering now.

    False for one only waiting (*_wait), blocked (*_toofull) or not started.
    """
    return not _ACTIVE_FLAGS.isdisjoint(state.split("+"))


class MovementRow(NamedTuple):
    """One row: a moving EC shard, or one replica of a replicated PG."""

    pgid: str
    shard: "int | str"  # EC shard index, or '-' for replicated pools
    acting_osd: int | None  # losing the copy, or the primary (primary_marked)
    up_osd: int | None  # gaining it; None for a replica dropped outright
    move_type: str
    state: str
    primary_marked: bool = False  # acting_osd is the primary rebuilding a
    # missing copy, shown with '*'; it loses nothing
    progress_pct: float | None = None  # set by with_progress
    progress_exact: bool = False  # from backfill positions, not counters
    up_projected: float | None = None  # set by with_projection
    placed_by: str = NOT_APPLICABLE  # 'upmap' or 'CRUSH'; set by with_placed_by


def replica_pairs(
    up: list, acting: list, primary: int | None
) -> list[tuple[int | None, int | None, bool]]:
    """Return (acting_osd, up_osd, primary_marked) for a replicated PG's moving copies.

    Sources (acting only) pair with targets (up only) in OSD order. A target
    left over is a missing copy, paired with the primary, marked; a source
    left over is dropped, paired with None. A reorder yields nothing, and so
    does a PG only dropping copies: nothing moves.
    """
    up_set, acting_set = real_osd_set(up), real_osd_set(acting)
    sources, targets = sorted(acting_set - up_set), sorted(up_set - acting_set)
    if not targets:
        return []
    return [
        (primary, target, primary is not None)
        if source is None
        else (source, target, False)
        for source, target in zip_longest(sources, targets)
    ]


# ---------------------------------------------------------------------------
# Sorting
# ---------------------------------------------------------------------------


def _osd_key(osd: int | None) -> int:
    return -1 if osd is None else osd


def _row_pgid_key(row: MovementRow) -> tuple:
    shard_key = row.shard if isinstance(row.shard, int) else -1
    return (*pgid_sort_key(row.pgid), shard_key)


SORT_KEYS = {
    "pgid": _row_pgid_key,
    "acting-osd": lambda r: (_osd_key(r.acting_osd), _row_pgid_key(r)),
    "up-osd": lambda r: (_osd_key(r.up_osd), _row_pgid_key(r)),
}


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


class RowFilter(NamedTuple):
    """The --osds, --pgs and --hosts row filters. An empty one passes every row."""

    osds: frozenset[int]
    pgids: frozenset[str]
    host_osds: frozenset[int]  # every OSD of --hosts
    options: tuple[str, ...]  # the filter options given, as '--osds'

    @classmethod
    def from_args(
        cls, args: argparse.Namespace, osd_df: dict[int, dict], osd_host: dict[int, str]
    ) -> "RowFilter":
        """Build the filters from the command line, exiting on an unknown OSD or host."""
        check_osds_exist("--osds", args.osds, osd_df)
        hosts = host_osds(args.hosts, osd_host) if args.hosts else set()
        given = {"--osds": args.osds, "--pgs": args.pgs, "--hosts": args.hosts}
        return cls(
            frozenset(args.osds),
            frozenset(args.pgs),
            frozenset(hosts),
            tuple(option for option, values in given.items() if values),
        )

    def apply(
        self, rows: list[MovementRow], *, up_only: bool = False
    ) -> tuple[list[MovementRow], PgidFilter | None]:
        """Return (the rows passing every filter, what --pgs matched, if given).

        --osds and --hosts match a row's ACTING or UP OSD; with up_only, just
        its UP. --pgs matches are counted before the other filters, so only
        real typos are flagged.
        """
        pgs_filter = None
        if self.pgids:
            pgs_filter = PgidFilter.of(self.pgids, (r.pgid for r in rows))
            rows = [r for r in rows if r.pgid in self.pgids]
        for osds in (self.osds, self.host_osds):
            if osds:
                rows = [
                    r
                    for r in rows
                    if (
                        r.up_osd in osds if up_only else {r.acting_osd, r.up_osd} & osds
                    )
                ]
        return rows, pgs_filter


def find_movements(pg_stats: list[dict], pools: dict[int, dict]) -> list[MovementRow]:
    """Return a row per moving copy of the PGs in pg_stats, in pg_stats' order.

    Progress is not filled in (see with_progress).
    """
    rows: list[MovementRow] = []
    for pg in pg_stats:
        pgid, state, up, acting = pg["pgid"], pg["state"], pg["up"], pg["acting"]
        primary = pg.get("acting_primary")
        if not is_real_osd(primary):
            primary = next(iter(sorted(real_osd_set(acting))), None)
        mtype = movement_type(state)

        if is_erasure(pools.get(pgid_pool_id(pgid))):
            # Shards are positional: an empty acting slot is a missing copy.
            for i, source, target in ec_shard_moves(up, acting):
                acting_osd = primary if source is None else source
                marked = source is None and primary is not None
                rows.append(
                    MovementRow(pgid, i, acting_osd, target, mtype, state, marked)
                )
        else:
            for acting_osd, target, marked in replica_pairs(up, acting, primary):
                rows.append(
                    MovementRow(pgid, "-", acting_osd, target, mtype, state, marked)
                )
    return rows


def with_progress(
    rows: list[MovementRow],
    pg_stats: list[dict],
    pools: dict[int, dict],
    positions: dict[str, dict[str, str]],
) -> list[MovementRow]:
    """Return rows with PROG filled in: each row's target's own.

    positions is {pgid: {peer: position}} (fetch_backfill_positions); a PG
    without falls back on the counters. A dropped replica (no target) has no
    progress.
    """
    shown = {r.pgid for r in rows}
    pgs = {pg["pgid"]: pg for pg in pg_stats if pg["pgid"] in shown}
    result = []
    for r in rows:
        if r.up_osd is None:
            progress = Progress(None, True)
        else:
            progress = copy_progress(
                pgs[r.pgid],
                pools.get(pgid_pool_id(r.pgid)),
                positions.get(r.pgid, {}),
                target_peer(r.up_osd, r.shard),
            )
        result.append(
            r._replace(progress_pct=progress.pct, progress_exact=progress.exact)
        )
    return result


def with_projection(
    rows: list[MovementRow],
    in_motion: list[dict],
    pools: dict[int, dict],
    ec_profiles: dict[str, dict],
    osd_df: dict[int, dict],
    positions: dict[str, dict[str, str]],
) -> list[MovementRow]:
    """Return rows with PROJ filled in: each row's UP OSD's final utilization.

    The projection (placement.project_usage) counts every PG in motion, not
    just the rows given, so filters don't change it. positions must cover the
    PGs arriving on the rows' UP OSDs (arriving_pgids). A dropped replica (no
    UP OSD), or an OSD without a capacity, has none.
    """
    final = project_usage(osd_df, in_motion, pools, ec_profiles, positions)[1]
    return [
        r._replace(up_projected=final.utilization(r.up_osd))
        if r.up_osd is not None and final.knows(r.up_osd)
        else r
        for r in rows
    ]


def with_placed_by(
    rows: list[MovementRow],
    pg_stats: list[dict],
    upmap_items: dict[str, list[dict]],
) -> list[MovementRow]:
    """Return rows with BY filled in: 'upmap' if a live pair leads to the UP OSD.

    A dropped replica (no UP OSD) has none.
    """
    pairs = live_pairs(upmap_items, pg_stats)
    return [
        r
        if r.up_osd is None
        else r._replace(
            placed_by="upmap"
            if any(to_osd == r.up_osd for _, to_osd in pairs.get(r.pgid, []))
            else "CRUSH"
        )
        for r in rows
    ]


class MovementsResult(NamedTuple):
    """What plan() found, for render() to print."""

    rows: list[MovementRow]  # sorted by --sort-by; filters applied
    pgs_filter: PgidFilter | None  # None without --pgs
    filter_options: tuple[str, ...]  # RowFilter.options
    osd_df: dict[int, dict]
    osd_host: dict[int, str]
    whole_pg_upmaps: list[str]  # PGs whose upmap BY ignores


def plan(args: argparse.Namespace, store: SnapshotStore) -> MovementsResult:
    """Fetch the cluster state and find the PG movements, filtered (RowFilter)."""
    pg_stats = fetch_pg_stats(store, "pg_dump_pgs")
    osd_df = fetch_osd_df(store)
    osd_host = fetch_osd_hosts(store)
    row_filter = RowFilter.from_args(args, osd_df, osd_host)
    pools = fetch_pools(store)

    rows, pgs_filter = row_filter.apply(find_movements(pg_stats, pools))
    in_motion = [pg for pg in pg_stats if pg["up"] != pg["acting"]]
    check_known_pools((pg["pgid"] for pg in in_motion), pools, "PGs in motion")
    # PROG needs the rows' PGs; PROJ, those arriving on the rows' UP OSDs.
    up_osds = {r.up_osd for r in rows if r.up_osd is not None}
    pgids = {r.pgid for r in rows} | arriving_pgids(in_motion, pools, up_osds)
    positions = fetch_backfill_positions(
        store, pgids, PROGRESS_AND_PROJECTION_QUERY_EFFECT
    )
    rows = with_progress(rows, pg_stats, pools, positions)
    ec_profiles = fetch_ec_profiles(store)
    rows = with_projection(rows, in_motion, pools, ec_profiles, osd_df, positions)
    upmap_items = fetch_upmap_items(store, allow_whole_pg=True)
    rows = with_placed_by(rows, pg_stats, upmap_items)
    rows.sort(key=SORT_KEYS[args.sort_by])
    return MovementsResult(
        rows,
        pgs_filter,
        row_filter.options,
        osd_df,
        osd_host,
        fetch_whole_pg_upmaps(store),
    )


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

# (group, label). ACTING is where the copy is (or its '*' primary), UP where
# it belongs, as chosen by BY. PROJ: the UP OSD's utilization once every
# backfill is done.
COLUMNS = [
    ("", "PGID"),
    ("", "SHRD"),
    *osd_columns("ACTING"),
    ("UP", "OSD"),
    ("UP", "UTIL"),
    ("UP", "PROJ"),
    ("UP", "HOST"),
    ("", "TYPE"),
    ("", "PROG"),
    ("", "STATE"),
    ("", "BY"),
]


def format_row(
    row: MovementRow, osd_df: dict[int, dict], osd_host: dict[int, str]
) -> list[str]:
    """Return one table row's cells.

    A '*' primary's UTIL is '-': it loses no data.
    """
    up = osd_cells(osd_df, osd_host, row.up_osd)
    acting = osd_cells(
        osd_df, osd_host, row.acting_osd, row.acting_osd if row.primary_marked else None
    )
    if row.primary_marked:
        acting[1] = NOT_APPLICABLE
    return [
        row.pgid,
        str(row.shard),
        *acting,
        *up[:2],
        format_projection(row.up_projected),
        up[2],
        row.move_type,
        format_progress(row.progress_pct, row.progress_exact),
        abbreviate_state(row.state),
        row.placed_by,
    ]


def render(result: MovementsResult) -> None:
    """Print the rows as a table, then the footnotes that apply."""
    rows, pgs_filter, filter_options, osd_df, osd_host, whole_pg_upmaps = result
    if pgs_filter is not None:
        print_pgid_filter("--pgs", pgs_filter, "have movement", "not moving")
    if not rows:
        print_no_movements(filter_options)
        return

    print_whole_pg_upmap_warning(whole_pg_upmaps, "BY", before_table=True)
    print_table(COLUMNS, [format_row(r, osd_df, osd_host) for r in rows])
    print_movement_summary(len(rows), len({r.pgid for r in rows}))
    if any(r.primary_marked for r in rows):
        stderr_para(f"NOTE: {PRIMARY_NOTE}")
    print_progress_note((r.progress_pct, r.progress_exact) for r in rows)
    print_whole_pg_upmap_warning(whole_pg_upmaps, "BY")


def run(args: argparse.Namespace) -> None:
    render(plan(args, SnapshotStore.from_args(args, SNAPSHOT_COMMANDS)))
