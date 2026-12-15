# SPDX-License-Identifier: MIT
"""Building blocks for choosing target OSDs for shards (shed.Planner, used by
drain, balance and divert-toofull).

A target is a legal OSD (target_projection) of the shard's device class.
Also: finding shards in motion or on given OSDs, what each OSD will hold
once the backfills are reserved (ProjectedUsage) and once they complete
(FinalUsage), tracking a PG's up set as moves are proposed (PgPlacement),
and the cluster's full ratios.
"""

import argparse
import sys
from collections.abc import Iterable
from typing import NamedTuple, Protocol

from backfillctl import shared
from backfillctl.messages import PROJECTION_QUERY_EFFECT
from backfillctl.shared import (
    KIB,
    POOL_TYPE_ERASURE,
    SnapshotStore,
    is_erasure,
    is_real_osd,
    pgid_pool_id,
    real_osd_set,
    slot,
    target_peer,
    target_progress_pct,
)

# Ceph's defaults (OSDMap::build_simple), for an 'osd dump' without them.
DEFAULT_NEARFULL_RATIO = 0.85
DEFAULT_BACKFILLFULL_RATIO = 0.90


# ---------------------------------------------------------------------------
# CLI helpers
# ---------------------------------------------------------------------------


def add_toofull_util_arg(parser: argparse.ArgumentParser):
    """Add --toofull-util (divert-toofull).

    Ceph reports backfill_toofull per PG, not per shard, so this guesses
    which shard was refused; shed's blockers make the same guess at
    nearfull_ratio.
    """
    parser.add_argument(
        "--toofull-util",
        type=shared.utilization_pct,
        metavar="PERCENT",
        help="In a backfill_toofull PG, take shards arriving on an OSD at least "
        "this full to be the refused ones (default: nearfull_ratio).",
    )


def resolve_toofull_util(given: float | None, ratios: "FullRatios") -> float:
    """Return --toofull-util, defaulting to the cluster's nearfull_ratio."""
    return ratios.nearfull if given is None else given


def add_max_target_util_arg(parser: argparse.ArgumentParser):
    """Add --max-target-util (see resolve_max_target_util)."""
    parser.add_argument(
        "--max-target-util",
        type=shared.utilization_pct,
        metavar="PERCENT",
        help="Cap on a target's projected utilization (default: 1 point below "
        "backfillfull_ratio, which is also the maximum).",
    )


# ---------------------------------------------------------------------------
# Cluster thresholds and checks
# ---------------------------------------------------------------------------


class FullRatios(NamedTuple):
    """The cluster's nearfull and backfillfull ratios, as percentages."""

    nearfull: float
    backfillfull: float


def fetch_full_ratios(store: SnapshotStore) -> FullRatios:
    """Return the cluster's full ratios from 'ceph osd dump'."""
    data = store.json("osd_dump")
    nearfull = data.get("nearfull_ratio") or DEFAULT_NEARFULL_RATIO
    backfillfull = data.get("backfillfull_ratio") or DEFAULT_BACKFILLFULL_RATIO
    return FullRatios(nearfull * 100, backfillfull * 100)


def resolve_max_target_util(given: float | None, ratios: FullRatios) -> float:
    """Return --max-target-util, defaulting to backfillfull_ratio - 1.

    Exits unless 0 < value <= backfillfull_ratio: Ceph would refuse
    backfills onto a target above that.
    """
    value = ratios.backfillfull - 1 if given is None else given
    if not 0 < value <= ratios.backfillfull:
        sys.exit(
            f"ERROR: max target utilization {value:g}% (--max-target-util) "
            "must be above 0 and at most the cluster's backfillfull_ratio "
            f"({ratios.backfillfull:g}%)."
        )
    return value


def ec_pool_ids_from(pools: list[dict]) -> set[int]:
    """Return the set of pool ids that are erasure-coded (type == 3)."""
    return {p["pool_id"] for p in pools if p.get("type") == POOL_TYPE_ERASURE}


def shard_size_bytes(pg: dict, pool: dict, ec_profiles: dict[str, dict]) -> int:
    """Estimate a shard's size (shared.shard_size_bytes), exiting if unknown.

    Projections need a size; 0 would silently project nothing.
    """
    size = shared.shard_size_bytes(pg, pool, ec_profiles)
    if size is None:
        profile = pool.get("erasure_code_profile")
        sys.exit(
            f"ERROR: pool {pool['pool_id']} uses erasure code profile "
            f"{profile!r}, which 'ceph osd dump' does not describe (or "
            "describes without 'k'), so the size of its shards is unknown."
        )
    return size


# ---------------------------------------------------------------------------
# Shards in motion
# ---------------------------------------------------------------------------


def raw_crush_osds(up: list, upmap_pairs: list[dict]) -> set[int]:
    """Return the OSDs CRUSH chose, by undoing the PG's upmap pairs.

    These are not valid targets even when absent from up: an upmap pair
    'from X to Y' keeps X in the raw mapping, and Ceph silently drops an
    upmap that maps a PG to one OSD twice.
    """
    raw = list(up)
    for pair in upmap_pairs:
        if pair["to"] in raw:
            raw[raw.index(pair["to"])] = pair["from"]
    return {osd_id for osd_id in raw if is_real_osd(osd_id)}


class ArrivingShard(NamedTuple):
    """A shard newly arriving on an OSD: in the PG's 'up' set, not its 'acting'."""

    pgid: str
    shard: "int | str"  # EC shard index, or '-' for replicated pools
    up_osd: int  # where it is arriving; the 'from' of a re-targeting pair
    acting_osd: int | None  # where its data is; None if unknown (out OSD)
    up_set: list  # the PG's up set
    size_bytes: int = 0  # see shard_size_bytes; 0 if unknown
    copied_bytes: int = 0  # already on up_osd, so in its kb_used (with_copied)


def find_arriving_shards(
    pg: dict, is_ec: bool, size_bytes: int = 0
) -> list[ArrivingShard]:
    """Return a PG's shards that are arriving on their up OSD.

    EC slots are diffed by position, replicated sets as sets. size_bytes is
    the size of each shard.
    """
    pgid = pg["pgid"]
    up = pg["up"]
    acting = pg["acting"]
    found = []

    if is_ec:
        for i in range(max(len(up), len(acting))):
            up_osd = slot(up, i)
            acting_osd = slot(acting, i)
            if up_osd is None or up_osd == acting_osd:
                continue
            found.append(ArrivingShard(pgid, i, up_osd, acting_osd, up, size_bytes))
    else:
        up_members = {o for o in up if is_real_osd(o)}
        acting_members = {o for o in acting if is_real_osd(o)}
        departing = sorted(acting_members - up_members)
        arriving = sorted(up_members - acting_members)
        # Name the acting OSD only when the pairing is unambiguous.
        pairing_is_clear = len(departing) == 1 and len(arriving) == 1
        for up_osd in arriving:
            acting_osd = departing[0] if pairing_is_clear else None
            found.append(ArrivingShard(pgid, "-", up_osd, acting_osd, up, size_bytes))

    return found


def with_copied(
    shards: Iterable[ArrivingShard], pool: dict, positions: dict[str, str]
) -> list[ArrivingShard]:
    """Return shards with copied_bytes set from their targets' backfill positions.

    shards are of one PG of pool; positions is that PG's {peer: position}
    (shared.fetch_backfill_positions). A shard whose position is unknown
    counts as not started, which may overstate its target. Ceph's counters
    are no fallback: they can read 100% for a backfill barely started.

    A position read after kb_used (live, the positions come last) also counts
    what arrived in between, understating its target by those seconds of
    backfill: a thousandth of a point or so. save-state reads the positions
    first.
    """
    result = []
    for shard in shards:
        position = positions.get(target_peer(shard.up_osd, shard.shard))
        pct = target_progress_pct(shard.pgid, pool, position) or 0.0
        result.append(shard._replace(copied_bytes=int(shard.size_bytes * pct / 100)))
    return result


def arriving_pgids(
    pgs: Iterable[dict], pools: dict[int, dict], osds: set[int]
) -> set[str]:
    """Return the PGs of pgs with a shard arriving on one of osds.

    These are the PGs whose backfill positions osds' projections need.
    PGs of pools not in pools are left out.
    """
    return {
        pg["pgid"]
        for pg in pgs
        if (pool := pools.get(pgid_pool_id(pg["pgid"]))) is not None
        and any(s.up_osd in osds for s in find_arriving_shards(pg, is_erasure(pool)))
    }


class MappedShard(NamedTuple):
    """A shard mapped to (in 'up' on) one of the OSDs of interest."""

    pgid: str
    shard: "int | str"  # EC shard index, or '-' for replicated pools
    up_osd: int  # the OSD of interest: the 'from' of an upmap pair
    acting_osd: int | None  # where its data is now, None if unknown
    size_bytes: int


def find_mapped_shards(
    pg: dict, is_ec: bool, osds: set[int], size_bytes: int
) -> tuple[list[MappedShard], int]:
    """Return (the PG's shards mapped to one of osds, count already leaving one).

    An arriving replica's acting OSD is known only if the pairing is
    unambiguous.
    """
    pgid, up, acting = pg["pgid"], pg["up"], pg["acting"]
    if is_ec:
        mapped = [
            MappedShard(pgid, i, osd, slot(acting, i), size_bytes)
            for i, osd in enumerate(up)
            if osd in osds
        ]
        leaving = sum(
            1 for i, osd in enumerate(acting) if osd in osds and slot(up, i) != osd
        )
        return mapped, leaving

    up_set, acting_set = real_osd_set(up), real_osd_set(acting)
    departing = sorted(acting_set - up_set)
    pairing_is_clear = len(departing) == 1 and len(up_set - acting_set) == 1
    mapped = []
    for osd in sorted(up_set & osds):
        if osd in acting_set:
            acting_osd = osd
        else:
            acting_osd = departing[0] if pairing_is_clear else None
        mapped.append(MappedShard(pgid, "-", osd, acting_osd, size_bytes))
    return mapped, len((acting_set - up_set) & osds)


# ---------------------------------------------------------------------------
# Candidates and projection
# ---------------------------------------------------------------------------


def osd_class(osd_df: dict[int, dict], osd_id: int) -> str | None:
    """Return an OSD's device class, or None if it is unknown."""
    return osd_df.get(osd_id, {}).get("device_class")


def build_candidate_osds(
    osd_df: dict[int, dict], exclude: Iterable[int] = ()
) -> dict[str, list[int]]:
    """Return usable target OSDs per device class, least-utilized first.

    Excludes OSDs in exclude and those that are down, out, weightless, or
    lack a device class, capacity or utilization ('ceph osd df' reports an
    out OSD at 0%, which would sort first).
    """
    excluded = set(exclude)
    usable = [
        node
        for node in osd_df.values()
        if node.get("status") == "up"
        and node.get("reweight", 0) > 0
        and node.get("crush_weight", 0) > 0
        and node.get("device_class")
        and node.get("kb")  # needed for projections
        and node.get("utilization") is not None
        and node["id"] not in excluded
    ]
    # Tie-break by id, for reproducible runs.
    usable.sort(key=lambda n: (n["utilization"], n["id"]))
    by_class: dict[str, list[int]] = {}
    for node in usable:
        by_class.setdefault(node["device_class"], []).append(node["id"])
    return by_class


def usage_and_capacity(
    osd_df: dict[int, dict],
) -> tuple[dict[int, int], dict[int, int]]:
    """Return ({osd: bytes used}, {osd: capacity}), for OSDs with a capacity."""
    sized = {i: n for i, n in osd_df.items() if n.get("kb")}
    return (
        {i: n["kb_used"] * KIB for i, n in sized.items()},
        {i: n["kb"] * KIB for i, n in sized.items()},
    )


class Retargetable(Protocol):
    """What ProjectedUsage tracks: a shard of pgid headed for up_osd, of size_bytes."""

    @property
    def pgid(self) -> str: ...

    @property
    def up_osd(self) -> int: ...

    @property
    def size_bytes(self) -> int: ...


class ProjectedUsage:
    """What each OSD will hold once the backfills in motion complete.

    'ceph osd df' usage plus the rest of every shard arriving on the OSD:
    kb_used already holds its copied_bytes. A re-targeted shard counts where
    it was headed until redirect() or cancel() moves it.

    Data leaving an OSD is never credited, a shard's copied part included,
    and backfills not passed in are not counted.
    """

    def __init__(self, osd_df: dict[int, dict], arriving: Iterable[ArrivingShard]):
        self._used, self._capacity = usage_and_capacity(osd_df)
        # copied_bytes by (pgid, up OSD), for cancel(): the shards callers
        # pass it are built afresh, without them.
        self._copied: dict[tuple[str, int], int] = {}
        for shard in arriving:
            if shard.up_osd in self._used:
                self._used[shard.up_osd] += shard.size_bytes - shard.copied_bytes
                self._copied[shard.pgid, shard.up_osd] = shard.copied_bytes

    def knows(self, osd_id: int) -> bool:
        """True if the OSD has a capacity figure, so it can be projected."""
        return osd_id in self._used

    def utilization_after(self, osd_id: int, extra_bytes: int) -> float:
        """Return the OSD's projected utilization (percent) with extra_bytes more."""
        return (self._used[osd_id] + extra_bytes) / self._capacity[osd_id] * 100

    def redirect(self, shard: Retargetable, target_osd: int) -> None:
        """Record that shard goes to target_osd instead of its up OSD."""
        self.cancel(shard)
        self.add(target_osd, shard.size_bytes)

    def add(self, osd_id: int, size_bytes: int) -> None:
        """Record that size_bytes more will arrive on the OSD."""
        self._used[osd_id] += size_bytes

    def cancel(self, shard: Retargetable) -> None:
        """Record that shard no longer goes to its up OSD (e.g. pinned back).

        Takes off only the part not yet copied: the rest is data leaving.
        """
        if shard.up_osd in self._used:
            self._used[shard.up_osd] -= self._still_to_come(shard)

    def uncancel(self, shard: Retargetable) -> None:
        """Undo cancel(shard)."""
        if shard.up_osd in self._used:
            self._used[shard.up_osd] += self._still_to_come(shard)

    def _still_to_come(self, shard: Retargetable) -> int:
        """Return the bytes of shard not yet on its up OSD."""
        return shard.size_bytes - self._copied.get((shard.pgid, shard.up_osd), 0)


def departing_osds(pg: dict, is_ec: bool) -> list[int]:
    """Return the OSDs a copy of the PG is leaving: in 'acting', not 'up'.

    EC slots are compared by position, replicated sets as sets. An EC shard
    whose up slot is empty stays: it has nowhere to go.
    """
    up, acting = pg["up"], pg["acting"]
    if is_ec:
        return [
            osd
            for i in range(len(acting))
            if (osd := slot(acting, i)) is not None and slot(up, i) not in (None, osd)
        ]
    return sorted(real_osd_set(acting) - real_osd_set(up))


class FinalUsage:
    """What each OSD will hold once every backfill in motion and every move completes.

    Unlike ProjectedUsage, data leaving an OSD is credited: this is where an
    OSD ends up (shed's ranking and levels). Target caps still
    use ProjectedUsage, since Ceph checks a target when reserving the
    backfill, before the source frees any space. move() counts whole
    shards, so moving one still arriving also frees its copied part.
    """

    def __init__(
        self,
        osd_df: dict[int, dict],
        arriving: Iterable[tuple[int, int]],
        departing: Iterable[tuple[int, int]],
    ):
        """arriving and departing: (OSD, bytes) of each shard in motion.

        An arriving shard's bytes leave out what kb_used already holds.
        """
        self._used, self._capacity = usage_and_capacity(osd_df)
        for osd_id, size in arriving:
            if osd_id in self._used:
                self._used[osd_id] += size
        for osd_id, size in departing:
            if osd_id in self._used:
                self._used[osd_id] -= size

    def knows(self, osd_id: int) -> bool:
        """True if the OSD has a capacity figure, so it can be projected."""
        return osd_id in self._used

    def utilization(self, osd_id: int, extra_bytes: int = 0) -> float:
        """Return the OSD's final utilization (percent) with extra_bytes more."""
        return (self._used[osd_id] + extra_bytes) / self._capacity[osd_id] * 100

    def mean_utilization(self, osd_ids: Iterable[int]) -> float:
        """Return the final utilization (percent) of osd_ids taken together.

        Capacity-weighted: what each would be at if the data were spread
        evenly. OSDs without a capacity figure are left out; exits if none has one.
        """
        known = [o for o in osd_ids if o in self._used]
        if not known:
            sys.exit("ERROR: no OSD with a size in 'ceph osd df' to average over.")
        used = sum(self._used[o] for o in known)
        return used / sum(self._capacity[o] for o in known) * 100

    def move(self, from_osd: int, to_osd: int, size_bytes: int) -> None:
        """Record that size_bytes will end up on to_osd instead of from_osd.

        An OSD without a capacity figure (see knows) is skipped.
        """
        if from_osd in self._used:
            self._used[from_osd] -= size_bytes
        if to_osd in self._used:
            self._used[to_osd] += size_bytes


def project_usage(
    osd_df: dict[int, dict],
    pgs: Iterable[dict],
    pools: dict[int, dict],
    ec_profiles: dict[str, dict],
    positions: dict[str, dict[str, str]],
) -> tuple[ProjectedUsage, FinalUsage]:
    """Return (reservation, final) projections of the backfills in motion in pgs.

    Each PG's pool must be in pools (shared.check_known_pools); exits on an
    unknown shard size. positions is {pgid: {peer: position}}, for the part
    of each arriving shard already copied (with_copied). reservation counts
    the rest of each arriving shard (target caps, blockers); final also
    credits the OSD it leaves.
    """
    arriving: list[ArrivingShard] = []
    departing: list[tuple[int, int]] = []
    for pg in pgs:
        pool = pools[pgid_pool_id(pg["pgid"])]
        is_ec, size = is_erasure(pool), shard_size_bytes(pg, pool, ec_profiles)
        shards = find_arriving_shards(pg, is_ec, size)
        arriving.extend(with_copied(shards, pool, positions.get(pg["pgid"], {})))
        departing.extend((o, size) for o in departing_osds(pg, is_ec))
    return ProjectedUsage(osd_df, arriving), FinalUsage(
        osd_df, ((s.up_osd, s.size_bytes - s.copied_bytes) for s in arriving), departing
    )


def project_final_utilization(
    store: SnapshotStore,
    in_motion: list[dict],
    pools: dict[int, dict],
    ec_profiles: dict[str, dict],
    osd_df: dict[int, dict],
    osds: set[int],
    positions: dict[str, dict[str, str]],
) -> dict[int, float]:
    """Return {osd: utilization once every backfill in in_motion is done} for osds.

    This is the tables' PROJ. Exits unless every PG's pool is known. positions:
    those already fetched; only the other PGs arriving on osds are queried. An
    OSD without a capacity has none.
    """
    shared.check_known_pools((pg["pgid"] for pg in in_motion), pools, "PGs in motion")
    if missing := arriving_pgids(in_motion, pools, osds) - positions.keys():
        positions = positions | shared.fetch_backfill_positions(
            store, missing, PROJECTION_QUERY_EFFECT
        )
    final = project_usage(osd_df, in_motion, pools, ec_profiles, positions)[1]
    return {o: final.utilization(o) for o in osds if final.knows(o)}


class PgPlacement:
    """One PG's up set as proposals change it, and the OSDs it must avoid."""

    def __init__(self, pg: dict, is_ec: bool, size_bytes: int, raw: set[int]):
        self.pg = pg
        self.is_ec = is_ec
        self.size_bytes = size_bytes
        self.new_up = list(pg["up"])  # 'up' once the proposals are applied
        self.raw = raw  # see raw_crush_osds
        self.forbidden_osds = raw | real_osd_set(pg["up"])

    def forbidden_hosts(self, moving_osd: int, osd_host: dict[int, str]) -> set:
        """Hosts a shard leaving moving_osd must not go to: the PG's other ones."""
        return {
            osd_host.get(o) for o in self.new_up if is_real_osd(o) and o != moving_osd
        }

    def retarget(self, from_osd: int, to_osd: int) -> None:
        """Record that the shard on from_osd (in new_up) now goes to to_osd."""
        self.new_up[self.new_up.index(from_osd)] = to_osd
        self.forbidden_osds.add(to_osd)


def blocker_projection(
    projection: ProjectedUsage, osd_id: int, backfillfull_pct: float
) -> float | None:
    """Return the OSD's projected utilization if a shard headed there blocks, else None.

    See messages.blocking_reason. None also if the OSD's capacity is unknown.
    """
    if not projection.knows(osd_id):
        return None
    projected = projection.utilization_after(osd_id, 0)
    return projected if projected >= backfillfull_pct else None


def target_projection(
    candidate: int,
    size_bytes: int,
    *,
    forbidden_hosts: set[str | None],
    forbidden_osds: set[int],
    osd_host: dict[int, str],
    projection: ProjectedUsage,
    max_target_util: float,
) -> float | None:
    """Return candidate's projection with a shard of size_bytes, if it may take it.

    None if not legal: host or OSD forbidden, or projected over
    max_target_util with the shard added.
    """
    if osd_host.get(candidate) in forbidden_hosts or candidate in forbidden_osds:
        return None
    projected = projection.utilization_after(candidate, size_bytes)
    return projected if projected <= max_target_util else None
