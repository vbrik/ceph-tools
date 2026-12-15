# SPDX-License-Identifier: MIT
"""
Propose upmaps that cancel backfills: all of them, or with --osds those into
the given OSDs.

Each moving shard is pinned to the OSD that holds it now, so nothing moves.
Ceph refuses a backfill whose target would be projected at or over
backfillfull_ratio, counting what every backfill queued for that OSD has yet
to copy, so cancelling backfills into a full OSD makes room for the ones you
want. Without --osds, this stops every backfill it can pin, so you can let
them through selectively.

Remove the entries of backfills you want to keep, or pass their PGs to
--exclude-pgs. Cancelling a backfill discards what it has copied, but only
for the shards pinned: pinning re-peers the PG, and its other backfills
resume where they were.

--max-progress PCT pins only the shards whose backfill has copied at most
PCT%, by its position in 'ceph pg query'; the rest keep running, even in a
PG some of whose shards are pinned. A shard whose progress comes only from
Ceph's counters keeps running too: the counters can read near 0 for a
backfill far along. Every pin is judged, companions and blockers included, so a shard
whose pin would need a companion that keeps running keeps running too; it
is listed with the shards that cannot be pinned.

pgremapper cannot apply chained pairs (A->B, B->C). Without --osds, the last
pin of a chain is kept and the backfills before it keep running; with
--osds, a PG whose requested pin would chain is left out. Both are listed on
stderr, with 'ceph osd pg-upmap-items' commands that pin everything. docs/terms.md
in the ceph-tools repository explains chains.

PROJ is the UP OSD's utilization once every backfill in motion is done,
the pins aside: what it will reach if you cancel nothing. As in
show-backfill, data leaving the OSD is credited, and a backfill under way
adds only what it has yet to copy.

With --osds, the NOTE column marks pins of backfills into other OSDs. In
the JSON, each entry has its NOTE as 'note', plus 'shard' and 'role'
(requested, companion or blocker).

- companion: another shard of the PG moving onto the host of a pinned
  shard. Ceph drops an upmap that would put two shards of a PG on one host,
  so the two can only be cancelled together. Keep or remove them together.
- blocker (--pin-blockers): another shard of the PG whose target is projected
  at or over backfillfull_ratio, counting what every shard arriving there has
  yet to copy (by its position in 'ceph pg query'), and the blocker's own
  companions. backfill_toofull holds back the whole PG, including a backfill
  you keep. Keep a PG's blocker entries when you keep its backfills into the
  --osds OSDs.

A PG with shards arriving on several of the given OSDs is pinned as a
whole, or not at all.

Apply the output with pgremapper, which adds to a PG's existing upmap pairs:

    backfillctl cancel-backfill --osds 682 --pin-blockers --pgremapper-mappings > m.json
    # keep 19.92e's backfill into osd.682: drop its pin and companions, keep its blockers
    jq 'map(select(.pgid != "19.92e" or .role == "blocker"))' m.json > m2.json
    pgremapper import-mappings m2.json

Pass pgremapper a file, not stdin: it prompts for confirmation.

Turn off the upmap balancer ('ceph balancer off') for as long as the pins
should hold, or it may undo them. Assumes the CRUSH failure domain is host.
"""

import argparse
import sys
from typing import NamedTuple

from backfillctl.messages import (
    HOST_CLASH_EFFECT,
    PROGRESS_AND_PROJECTION_QUERY_EFFECT,
    ambiguous_pairing_skip,
    degraded_skip,
    missing_replica_skip,
    osd_list,
    place_of,
    print_pgid_filter,
    print_pin_footer,
    print_pin_summary,
    print_progress_held,
    print_progress_note,
    stderr_para,
)
from backfillctl.placement import (
    ProjectedUsage,
    arriving_pgids,
    blocker_projection,
    find_arriving_shards,
    project_final_utilization,
    with_copied,
)
from backfillctl.shared import (
    COLUMNS,
    KIB,
    POOL_TYPE_ERASURE,
    Cancellation,
    CopyKey,
    HelpFormatter,
    Pair,
    PgidFilter,
    PinTotals,
    ProgressHeld,
    Skipped,
    SnapshotStore,
    add_exclude_pgs_arg,
    add_full_lists_arg,
    add_load_state_arg,
    add_max_progress_arg,
    add_output_format_args,
    avoid_chains,
    check_host_failure_domain,
    check_known_pools,
    check_osds_exist,
    close_pins,
    copies_moving,
    count_as_arrived,
    fetch_backfill_positions,
    fetch_crush_rules,
    fetch_ec_profiles,
    fetch_osd_df,
    fetch_osd_hosts,
    fetch_pools,
    fetch_remapped_pg_stats,
    fetch_upmap_items,
    format_row,
    format_utilization,
    held_by_pg,
    is_erasure,
    is_real_osd,
    live_pairs,
    order_moves,
    parse_osd,
    pg_progress_pct,
    pgid_pool_id,
    pgid_sort_key,
    pin_replica,
    plan_with_progress,
    print_pgremapper_mappings,
    print_table,
    print_upmap_commands,
    real_osd_set,
    same_place,
    shard_size_bytes,
    skipped_sort_key,
    slot,
)

# Live runs read pg_ls_remapped; --load-state filters pg_dump_pgs instead
# (see fetch_remapped_pg_stats).
SNAPSHOT_COMMANDS: dict[str, list[str]] = {
    "osd_tree": ["ceph", "osd", "tree", "--format", "json"],
    "osd_df": ["ceph", "osd", "df", "--format", "json"],
    "osd_dump": ["ceph", "osd", "dump", "--format", "json"],
    "pool_ls_detail": ["ceph", "osd", "pool", "ls", "detail", "--format", "json"],
    "crush_rule_dump": ["ceph", "osd", "crush", "rule", "dump", "--format", "json"],
    "pg_ls_remapped": ["ceph", "pg", "ls", "remapped", "--format", "json"],
    "pg_dump_pgs": ["ceph", "pg", "dump", "pgs", "--format", "json"],
}


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_parser(subparsers: argparse._SubParsersAction) -> argparse.ArgumentParser:
    parser = subparsers.add_parser(
        "cancel-backfill",
        help="Propose upmaps that cancel backfills (all, or into given OSDs).",
        description=__doc__,
        formatter_class=HelpFormatter,
        # Hand-written: argparse cannot show that --pin-blockers needs --osds.
        usage="%(prog)s [-h] [--osds OSD [OSD ...] [--pin-blockers]]\n"
        + " " * len("usage: backfillctl cancel-backfill ")
        + "[--exclude-pgs PGID [PGID ...]] [--max-progress PCT]\n"
        + " " * len("usage: backfillctl cancel-backfill ")
        + "[--pgremapper-mappings | --upmap-commands]\n"
        + " " * len("usage: backfillctl cancel-backfill ")
        + "[--load-state DIR] [--full-lists]",
    )
    parser.add_argument(
        "--osds",
        nargs="+",
        type=parse_osd,
        default=[],
        metavar="OSD",
        help="Cancel only backfills into these OSDs (and their companions).",
    )
    parser.add_argument(
        "--pin-blockers",
        action="store_true",
        help="Also pin blockers: shards that would hold a kept backfill in "
        "backfill_toofull.",
    )
    add_exclude_pgs_arg(parser)
    add_max_progress_arg(parser)
    add_output_format_args(parser)
    add_load_state_arg(parser, after_command=True)
    add_full_lists_arg(parser)
    return parser


# ---------------------------------------------------------------------------
# Data collection
# ---------------------------------------------------------------------------


def fetch_backfillfull_pct(store: SnapshotStore) -> float | None:
    """Return the cluster's backfillfull_ratio as a percentage, or None if absent."""
    ratio = store.json("osd_dump").get("backfillfull_ratio")
    return None if ratio is None else ratio * 100


# ---------------------------------------------------------------------------
# PG analysis
# ---------------------------------------------------------------------------


def find_arrivals(
    up: list, acting: list, osds: set[int], is_ec: bool
) -> tuple[list[tuple["int | str", int, int]], list[tuple["int | str", str, str]]]:
    """Return the shards arriving on any of osds as (pins, skipped).

    pins: (shard, up_osd, acting_osd) for shards with an OSD to pin back to
    (valid or not, see close_pins); a replicated PG yields at most one.
    skipped: (shard, reason, example) for the rest. shard is the EC shard index, or
    '-' for replicated pools.
    """
    pins, skipped = [], []
    if is_ec:
        for i in range(len(up)):
            up_osd = slot(up, i)
            if up_osd not in osds:
                continue
            acting_osd = slot(acting, i)
            if acting_osd == up_osd:
                continue
            if acting_osd is None:
                skipped.append(degraded_skip(i, up_osd))
            else:
                pins.append((i, up_osd, acting_osd))
        return pins, skipped

    up_set, acting_set = real_osd_set(up), real_osd_set(acting)
    arriving = up_set - acting_set
    departing = acting_set - up_set
    if not arriving & osds:
        return pins, skipped
    if len(arriving) == 1 and len(departing) == 1:
        pins.append(("-", next(iter(arriving)), next(iter(departing))))
    elif not departing:
        skipped.append(missing_replica_skip(min(arriving & osds)))
    else:
        skipped.append(ambiguous_pairing_skip(arriving, departing))
    return pins, skipped


def find_blockers(
    up: list,
    acting: list,
    pinned: dict[int, int],
    projection: ProjectedUsage,
    backfillfull_pct: float,
) -> list[int]:
    """Return the EC shards, in order, that would hold the PG in backfill_toofull.

    One refused reservation holds back the whole PG. A blocker is an
    unpinned, moving shard with an acting OSD whose target blocks
    (blocker_projection).
    """
    return [
        j
        for j, target in enumerate(up)
        if j not in pinned
        and is_real_osd(target)
        and slot(acting, j) not in (None, target)
        and blocker_projection(projection, target, backfillfull_pct) is not None
    ]


def blocker_heading(
    pg_stats: list[dict], pools: dict[int, dict], osds: set[int]
) -> set[int]:
    """Return the OSDs a blocker of a PG with one of osds in 'up' may be heading for.

    Those the PG's arriving shards head for (find_blockers). PGs of unknown
    pools are left out: plan_cancellations rejects them.
    """
    return {
        shard.up_osd
        for pg in pg_stats
        if osds & set(pg["up"])
        and (pool := pools.get(pgid_pool_id(pg["pgid"]))) is not None
        for shard in find_arriving_shards(pg, is_erasure(pool))
    }


def arrival_projection(
    pg_stats: list[dict],
    pools: dict[int, dict],
    ec_profiles: dict[str, dict],
    osd_df: dict[int, dict],
    positions: dict[str, dict[str, str]],
) -> ProjectedUsage:
    """Project each OSD as Ceph does for backfillfull: kb_used plus what is arriving.

    pg_stats: every remapped PG, not only those being pinned. PGs of
    unknown pools, or of unknown shard size, add nothing. positions is
    {pgid: {peer: position}}: the part of a shard already copied is in
    kb_used, so only the rest is added (placement.with_copied).
    """
    arriving = []
    for pg in pg_stats:
        pool = pools.get(pgid_pool_id(pg["pgid"]))
        if pool is None:
            continue
        size = shard_size_bytes(pg, pool, ec_profiles) or 0
        shards = find_arriving_shards(pg, is_erasure(pool), size)
        arriving.extend(with_copied(shards, pool, positions.get(pg["pgid"], {})))
    return ProjectedUsage(osd_df, arriving)


def cancel_whole_pg(
    up: list,
    acting: list,
    is_ec: bool,
    osd_host: dict[int, str],
    held: frozenset[int] | set[int] = frozenset(),
) -> tuple[list[tuple["int | str", int, int]], list[tuple["int | str", str, str]]]:
    """Pin every moving shard of a PG back to its acting OSD (no --osds).

    Returns (moves, skipped): moves are (shard, up_osd, acting_osd) in apply
    order (order_moves); skipped are (shard, reason, example). All-or-nothing
    per PG. held: EC shards --max-progress keeps running, already counted as
    arrived in acting (count_as_arrived), for close_pins.

    Replicated OSDs are paired in sorted order: with every replica pinned,
    any pairing restores the acting set.
    """
    if is_ec:
        pins, skipped = {}, []
        for i, target in enumerate(up):
            current = slot(acting, i)
            if not is_real_osd(target) or current == target:
                continue
            if current is None:
                skipped.append(degraded_skip(i, target))
            else:
                pins[i] = current
        if not pins:
            return [], skipped
        closed, refusal = close_pins(up, acting, pins, osd_host, held)
        moves = []
        if refusal is None:
            moves, refusal = order_moves([(s, up[s], a) for s, a in closed.items()])
        if refusal is not None:
            return [], skipped + [(s, refusal.reason, refusal.example) for s in pins]
        return moves, skipped

    up_set, acting_set = real_osd_set(up), real_osd_set(acting)
    arriving = sorted(up_set - acting_set)
    departing = sorted(acting_set - up_set)
    pairs = list(zip(arriving, departing))
    skipped = [missing_replica_skip(a) for a in arriving[len(pairs) :]]
    new_up = (up_set - {a for a, _ in pairs}) | {d for _, d in pairs}
    for from_osd, to_osd in pairs:
        for other in new_up:
            if other != to_osd and same_place(to_osd, other, osd_host):
                why = "an acting OSD would share a host with another replica"
                example = (
                    f"pinning osd.{from_osd} back to osd.{to_osd} would put it on "
                    f"{place_of(to_osd, osd_host)} with replica osd.{other}. "
                    + HOST_CLASH_EFFECT
                )
                return [], skipped + [("-", why, example) for _ in pairs]
    return [("-", a, d) for a, d in pairs], skipped


def plan_cancellations(
    pg_stats: list[dict],
    pools: dict[int, dict],
    ec_profiles: dict[str, dict],
    osds: set[int],
    osd_host: dict[int, str],
    crush_rules: dict[int, dict],
    osd_df: dict[int, dict] | None = None,
    backfillfull_pct: float | None = None,
    pin_blockers: bool = False,
    exclude_pgs: frozenset[str] | set[str] = frozenset(),
    positions: dict[str, dict[str, str]] | None = None,
    held: frozenset[CopyKey] = frozenset(),
) -> tuple[list[Cancellation], list[Skipped]]:
    """Return (cancellations, skipped) for the backfills into osds, in PG order.

    With osds empty, cancels every backfill (cancel_whole_pg). Otherwise a
    PG's shards arriving on osds are pinned together with their companions
    (close_pins), all or none, and, with pin_blockers, its blockers
    (find_blockers). A blocker that cannot be pinned is skipped; the
    requested pins stay. PGs in exclude_pgs are ignored. positions: the
    backfill positions of pg_stats, for the blockers' projection. held: the
    copies --max-progress keeps running (hold_by_progress), counted as
    arrived (count_as_arrived), so never pinned; the projection still counts
    them.

    Exits with an error if a pool is unknown or its failure domain is not
    host.
    """
    blockers_enabled = (
        pin_blockers and osd_df is not None and backfillfull_pct is not None
    )
    # From all remapped PGs, before filtering: Ceph counts every queued backfill.
    projection = (
        arrival_projection(pg_stats, pools, ec_profiles, osd_df, positions or {})
        if blockers_enabled
        else None
    )
    pg_stats = [
        pg
        for pg in pg_stats
        if (not osds or osds & set(pg["up"])) and pg["pgid"] not in exclude_pgs
    ]
    pgids = [pg["pgid"] for pg in pg_stats]
    which = f"PGs with a backfill into {osd_list(osds)}" if osds else "remapped PGs"
    check_known_pools(pgids, pools, which)
    check_host_failure_domain(pgids, pools, crush_rules, which)

    held_in = held_by_pg(held)
    cancellations, skipped = [], []
    for pg in pg_stats:
        up, acting = pg["up"], pg["acting"]
        pgid = pg["pgid"]
        pool = pools[pgid_pool_id(pgid)]
        is_ec = pool.get("type") == POOL_TYPE_ERASURE
        size = shard_size_bytes(pg, pool, ec_profiles)
        progress = pg_progress_pct(
            pg, copies_moving(up, acting, is_ec, pool.get("size", 0))
        )
        acting, ec_held = count_as_arrived(up, acting, held_in.get(pgid, []))
        if not osds:
            moves, unpinnable = cancel_whole_pg(up, acting, is_ec, osd_host, ec_held)
            skipped.extend(Skipped(pgid, *u) for u in unpinnable)
            cancellations.extend(
                Cancellation(pgid, s, from_osd, to_osd, size, pg["state"], progress)
                for s, from_osd, to_osd in moves
            )
            continue
        pins, unpinnable = find_arrivals(up, acting, osds, is_ec)
        skipped.extend(Skipped(pgid, *u) for u in unpinnable)
        if not pins:
            continue
        requested = [shard for shard, _, _ in pins]
        # What companions and blockers name as the shard(s) they go with.
        wanted = requested[0] if len(requested) == 1 else ", ".join(map(str, requested))
        # Companion shard -> the blocker whose pin pulled it in.
        blocker_of: dict[int, int] = {}
        moves = []
        if is_ec:
            resolved, refusal = close_pins(
                up, acting, {s: a for s, _, a in pins}, osd_host, ec_held
            )
            if refusal is None and blockers_enabled:
                for blocker in find_blockers(
                    up, acting, resolved, projection, backfillfull_pct
                ):
                    if blocker in resolved:  # already pulled in as a companion
                        continue
                    trial = {**resolved, blocker: acting[blocker]}
                    closed, blocked = close_pins(up, acting, trial, osd_host, ec_held)
                    if blocked is None:
                        _, blocked = order_moves(
                            [(s, up[s], a) for s, a in closed.items()]
                        )
                    if blocked is None:
                        for s in closed.keys() - resolved.keys() - {blocker}:
                            blocker_of[s] = blocker
                        resolved = closed
                    else:
                        skipped.append(
                            Skipped(
                                pgid,
                                blocker,
                                f"blocker: {blocked.reason}",
                                blocked.example,
                            )
                        )
            if refusal is None:
                moves, refusal = order_moves(
                    [(s, up[s], a) for s, a in resolved.items()]
                )
        else:
            ((shard, up_osd, acting_osd),) = pins
            refusal = pin_replica(up, up_osd, acting_osd, osd_host)
            moves = [(shard, up_osd, acting_osd)]
        if refusal is not None:
            skipped.extend(
                Skipped(pgid, s, refusal.reason, refusal.example) for s in requested
            )
            continue
        for s, from_osd, to_osd in moves:
            projected = None
            if s not in requested and blockers_enabled:
                projected = blocker_projection(projection, from_osd, backfillfull_pct)
            # A companion over the ratio blocks the requested shards itself.
            of_blocker = projected is None and s in blocker_of
            companion_of = (
                None if s in requested else blocker_of[s] if of_blocker else wanted
            )
            cancellations.append(
                Cancellation(
                    pgid,
                    s,
                    from_osd,
                    to_osd,
                    size,
                    pg["state"],
                    progress,
                    companion_of,
                    projected,
                    of_blocker=of_blocker,
                )
            )

    # Stable, by PG only: within a PG the order is the one to apply the pairs in.
    return (
        sorted(cancellations, key=lambda c: pgid_sort_key(c.pgid)),
        sorted(skipped, key=skipped_sort_key),
    )


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------


def print_summary(
    osds: list[int],
    osd_df: dict[int, dict],
    osd_host: dict[int, str],
    cancellations: list[Cancellation],
    skipped: list[Skipped],
) -> None:
    """Summarize the proposal on stderr, and list what cannot be pinned."""
    t = PinTotals.of(cancellations)
    if not osds:
        intro = f"{t.requested} moving shard(s) in {t.pgs} PG(s)"
        share = ""
    else:
        capacity = sum(osd_df[o].get("kb", 0) for o in osds) * KIB
        its = "its" if len(osds) == 1 else "their"
        share = (
            f", {t.size_bytes / capacity * 100:.1f}% of {its} capacity"
            if capacity
            else ""
        )
        levels = ", ".join(
            f"osd.{o} ({osd_host.get(o, '?')}) {'is at ' if i == 0 else 'at '}"
            f"{format_utilization(osd_df, o)}"
            for i, o in enumerate(sorted(osds))
        )
        intro = f"{levels}. {t.requested} arriving shard(s)"
    print_pin_summary(intro, t, skipped, share=share)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


class StopResult(NamedTuple):
    """What plan() decided, for render() to print."""

    osds: list[int]  # sorted; empty: every backfill in the cluster
    cancellations: list[Cancellation]  # in apply order, see plan_cancellations
    skipped: list[Skipped]
    chained: dict[str, list[Pair]]  # see avoid_chains
    backfillfull_pct: float | None  # None if 'osd dump' has no backfillfull_ratio
    exclude_filter: PgidFilter | None  # None without --exclude-pgs
    osd_df: dict[int, dict]
    osd_host: dict[int, str]
    existing: dict[str, list[Pair]]  # see shared.live_pairs
    held: ProgressHeld | None = None  # None without --max-progress
    projected: dict[int, float] | None = None  # PROJ; None without a table


def plan(args: argparse.Namespace, store: SnapshotStore) -> StopResult:
    """Fetch the cluster state and work out which shards to pin back.

    Exits on invalid arguments or a PG it cannot analyze. Notes on the inputs
    (--exclude-pgs matches, a missing backfillfull_ratio) are printed before
    planning, so they show even if it exits.
    """
    osds = set(args.osds)
    exclude_pgs = set(args.exclude_pgs)
    if not osds and args.pin_blockers:
        sys.exit("ERROR: --pin-blockers requires --osds.")

    osd_df = fetch_osd_df(store)
    osd_host = fetch_osd_hosts(store)
    pg_stats = fetch_remapped_pg_stats(store)
    pools = fetch_pools(store)
    ec_profiles = fetch_ec_profiles(store)
    crush_rules = fetch_crush_rules(store)

    check_osds_exist("--osds", osds, osd_df)
    backfillfull_pct = fetch_backfillfull_pct(store)
    if backfillfull_pct is None and args.pin_blockers:
        stderr_para(
            "NOTE: 'osd dump' has no backfillfull_ratio (an older capture?); "
            "--pin-blockers is ignored."
        )
    exclude_filter = None
    if exclude_pgs:
        # Matched: remapped and, with --osds, one of them in 'up'. Not
        # necessarily a backfill into it, so the note claims no more.
        exclude_filter = PgidFilter.of(
            exclude_pgs,
            (pg["pgid"] for pg in pg_stats if not osds or osds & set(pg["up"])),
        )
        involving = f" involving {osd_list(osds)}" if osds else ""
        print_pgid_filter(
            "--exclude-pgs",
            exclude_filter,
            f"matched a remapped PG{involving} and were left alone",
            "not remapped" + (f", not involving {osd_list(osds)}" if osds else ""),
        )
    # --pin-blockers projects the OSDs a blocker may be heading for; the same
    # positions give PROGRESS.
    positions = (
        fetch_backfill_positions(
            store,
            arriving_pgids(pg_stats, pools, blocker_heading(pg_stats, pools, osds)),
            PROGRESS_AND_PROJECTION_QUERY_EFFECT,
        )
        if args.pin_blockers and backfillfull_pct is not None
        else None
    )
    # JSON and commands have no PROGRESS or PROJ: skip their queries.
    table = not (args.pgremapper_mappings or args.upmap_commands)
    # Before avoid_chains: which pins chain depends on which are held.
    cancellations, skipped, held, positions = plan_with_progress(
        store,
        lambda held: plan_cancellations(
            pg_stats,
            pools,
            ec_profiles,
            osds,
            osd_host,
            crush_rules,
            osd_df,
            backfillfull_pct,
            args.pin_blockers,
            exclude_pgs,
            positions,
            held,
        ),
        pg_stats,
        pools,
        args.max_progress,
        want_progress=table,  # queried anyway if holding
        positions=positions,
    )
    # Without --osds every pin is wanted for itself, so a chain's last pin
    # stays even when the one before it cannot.
    upmap_items = fetch_upmap_items(store)
    resolved = avoid_chains(
        cancellations, upmap_items, pg_stats, osd_host, partial=not osds
    )
    cancellations = resolved.cancellations
    skipped = sorted(skipped + resolved.skipped, key=skipped_sort_key)
    projected = (
        project_final_utilization(
            store,
            pg_stats,
            pools,
            ec_profiles,
            osd_df,
            {c.up_osd for c in cancellations},
            positions,
        )
        if table and cancellations
        else None
    )
    return StopResult(
        osds=sorted(osds),
        cancellations=cancellations,
        skipped=skipped,
        chained=resolved.chained,
        backfillfull_pct=backfillfull_pct,
        exclude_filter=exclude_filter,
        osd_df=osd_df,
        osd_host=osd_host,
        existing=live_pairs(upmap_items, pg_stats),
        held=held,
        projected=projected,
    )


def render(result: StopResult, args: argparse.Namespace) -> None:
    """Print result: pins on stdout in the format args asks for, notes on stderr."""
    osds, cancellations = result.osds, result.cancellations
    held = result.held
    if not cancellations and not result.skipped and not (held and any(held)):
        into = f" into {osd_list(osds)}" if osds else ""
        stderr_para(f"No backfills{into}.")
        if args.pgremapper_mappings:
            print_pgremapper_mappings([])
        return

    if args.pgremapper_mappings:
        print_pgremapper_mappings(cancellations)
    elif args.upmap_commands:
        print_upmap_commands(
            ((c.pgid, c.up_osd, c.acting_osd) for c in cancellations),
            result.existing,
        )
    elif cancellations:
        print_table(
            COLUMNS,
            [
                format_row(c, result.osd_df, result.osd_host, result.projected or {})
                for c in cancellations
            ],
        )
    print_summary(osds, result.osd_df, result.osd_host, cancellations, result.skipped)
    if held is not None:
        print_progress_held(args.max_progress, held)
    if not (args.pgremapper_mappings or args.upmap_commands):  # no PROGRESS
        print_progress_note((c.progress_pct, c.progress_exact) for c in cancellations)
    notes = []
    if osds and result.backfillfull_pct is not None and not args.pin_blockers:
        notes.append(
            "NOTE: --pin-blockers was not given: a backfill you keep can still "
            "be held in backfill_toofull by another shard of its PG."
        )
    print_pin_footer(result.chained, notes)


def run(args: argparse.Namespace) -> None:
    render(plan(args, SnapshotStore.from_args(args, SNAPSHOT_COMMANDS)), args)
