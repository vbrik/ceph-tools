# SPDX-License-Identifier: MIT
"""Code shared by the subcommands.

* OSD-slot helpers and PG arithmetic: progress, copies in flight, shard size,
  backfill positions.
* Cluster state, live or from a capture (SnapshotStore, --load-state), and
  the anonymizer used by save-state.
* fetch_* helpers that turn snapshots into lookup tables.
* CLI helpers, the grouped table (print_table) and its cell formatters.
* Pinning moving shards back (close_pins and friends), shared by
  cancel-backfill and cancel-uphill.

Message text more than one command prints is in messages.py.
"""

import argparse
import copy
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import textwrap
import time
from collections import Counter
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from itertools import groupby, pairwise
from pathlib import Path
from typing import NamedTuple

import shtab

from backfillctl.messages import (
    HOST_CLASH_EFFECT,
    MAX_NAMED,
    PROGRESS_QUERY_EFFECT,
    blocking_reason,
    companion_note,
    format_bytes,
    osd_list,
    place_of,
    print_query_failed,
    stderr_para,
    upmap_items_command,
    whole_pg_upmap_error,
)

# Sentinel used by CRUSH/Ceph for "no OSD in this slot" (crush/crush.h).
# 'ceph pg' JSON uses this value, not -1, to mark unfilled up/acting slots.
CRUSH_ITEM_NONE = 0x7FFFFFFF

POOL_TYPE_ERASURE = 3

# 'ceph osd df' reports sizes in KiB.
KIB = 1024

# The pg_stat.stat_sum counters pg_progress_pct reads.
PROGRESS_COUNTERS = ("num_objects", "num_objects_misplaced", "num_objects_degraded")

# Cell for a value that does not apply. '?' means applicable but unknown.
NOT_APPLICABLE = "-"

# Between table columns of one group, and between columns of different groups.
COLUMN_SEP = "  "
GROUP_SEP = "    "
# After the SHRD column, whatever follows: its cells are far narrower than its label.
SHARD_SEP = " "

# One table column: (group, label). An empty group means no group line.
Columns = list[tuple[str, str]]


# ---------------------------------------------------------------------------
# OSD slots, PGs and pools
# ---------------------------------------------------------------------------


def is_real_osd(osd_id) -> bool:
    """True for an actual OSD id, False for the placeholders -1/CRUSH_ITEM_NONE/None."""
    return osd_id not in (CRUSH_ITEM_NONE, -1, None)


def slot(osds: list, index: int) -> int | None:
    """Return the real OSD at a position of an up/acting array, else None."""
    if index >= len(osds):
        return None
    osd_id = osds[index]
    return osd_id if is_real_osd(osd_id) else None


def real_osd_set(osds: list) -> set[int]:
    """Return the set of real (non-placeholder) OSD ids in an up/acting array."""
    return {o for o in osds if is_real_osd(o)}


def pgid_pool_id(pgid: str) -> int:
    """Return the pool id (decimal) of a PG id like '19.2a1'."""
    return int(pgid.split(".")[0])


def pgid_sort_key(pgid: str) -> tuple[int, int]:
    """Sort PG ids numerically: pool id (decimal), then pg id (hex)."""
    pool_str, pg_hex = pgid.split(".")
    return (int(pool_str), int(pg_hex, 16))


_DIGIT_RUNS = re.compile(r"(\d+)")


def natural_sort_key(text: str) -> tuple:
    """Sort text with its digit runs as numbers: 'ceph1-2' before 'ceph1-10'.

    Ties ('a01', 'a1') break on the text itself.
    """
    # Split on a capture group: text at even indices, digits at odd ones, so
    # keys only ever compare str with str and int with int.
    parts = _DIGIT_RUNS.split(text)
    return (tuple(int(p) if i % 2 else p for i, p in enumerate(parts)), text)


class PgidFilter(NamedTuple):
    """What a list of PG ids given on the command line (e.g. --pgs) matched."""

    given: int
    matched: int
    unmatched: list[str]  # sorted; often typos

    @classmethod
    def of(cls, given: Iterable[str], present: Iterable[str]) -> "PgidFilter":
        """Return what the given ids matched among the present ones."""
        given = set(given)
        matched = given & set(present)
        return cls(len(given), len(matched), sorted(given - matched))


def is_erasure(pool: dict | None) -> bool:
    """True if the pool (an entry of 'ceph osd pool ls detail') is erasure-coded."""
    return pool is not None and pool.get("type") == POOL_TYPE_ERASURE


def rule_failure_domain(rule: dict | None) -> str | None:
    """Return the rule's failure domain: the type of its first choose* step.

    The first step, because in the common EC shape ('choose indep 0 type
    host', then 'chooseleaf indep 1 type osd') the inner step only picks a
    leaf within the host.
    """
    for step in (rule or {}).get("steps", []):
        if step.get("op", "").startswith("choose"):
            return step.get("type")
    return None


def check_known_pools(pgids: Iterable[str], pools: dict[int, dict], which: str) -> None:
    """Exit unless 'ceph osd pool ls detail' lists the pool of every PG in pgids.

    which names the PGs in the message, e.g. 'backfill_toofull PGs'. An
    unknown pool's EC shards would be diffed as replicas: plausible but
    wrong output.
    """
    unknown = sorted({pgid_pool_id(p) for p in pgids} - pools.keys())
    if unknown:
        sys.exit(
            f"ERROR: {which} belong to pool id(s) {', '.join(map(str, unknown))}, "
            "which 'ceph osd pool ls detail' does not list, so their shards "
            "cannot be analyzed."
        )


def check_host_failure_domain(
    pgids: Iterable[str],
    pools: dict[int, dict],
    crush_rules: dict[int, dict],
    which: str,
) -> None:
    """Exit unless the pool of every PG in pgids has CRUSH failure domain host.

    The pools must be known (check_known_pools). which names the PGs, as
    there. Every offending pool is listed. The remapping subcommands keep a
    PG's shards on distinct hosts, which is only right for host.
    """
    bad = []
    for pool_id in sorted({pgid_pool_id(p) for p in pgids}):
        pool = pools[pool_id]
        domain = rule_failure_domain(crush_rules.get(pool.get("crush_rule")))
        if domain != "host":
            bad.append(
                f"  pool {pool_id} ({pool.get('pool_name', '?')}): crush rule "
                f"{pool.get('crush_rule')}, failure domain {domain or 'unknown'}"
            )
    if bad:
        sys.exit(
            "ERROR: this subcommand assumes CRUSH failure domain 'host', but the "
            f"pools of these {which} use another:\n" + "\n".join(bad)
        )


def shard_size_bytes(pg: dict, pool: dict, ec_profiles: dict[str, dict]) -> int | None:
    """Estimate the bytes one shard of a PG occupies, or None if unknown.

    A replica holds the PG's num_bytes, an EC shard 1/k of it. Ignores omap,
    metadata and stripe padding, so it runs slightly low. None if the pool's
    EC profile or its 'k' is missing.
    """
    num_bytes = pg["stat_sum"]["num_bytes"]
    if not is_erasure(pool):
        return num_bytes
    try:
        k = int(ec_profiles[pool["erasure_code_profile"]]["k"])
    except (KeyError, ValueError):
        return None
    return -(-num_bytes // k)


def ec_shard_moves(up: list, acting: list) -> list[tuple[int, int | None, int]]:
    """Return (shard, source, destination) for each EC shard being moved.

    source is None for an empty acting slot. Shards that stay put or have an
    empty up slot are omitted.
    """
    moves = []
    for i in range(max(len(up), len(acting))):
        source, destination = slot(acting, i), slot(up, i)
        if destination is not None and source != destination:
            moves.append((i, source, destination))
    return moves


def ec_unassigned_shards(up: list, acting: list) -> int:
    """Count EC shards with no OSD in either up or acting.

    Ceph counts their objects as degraded, so they belong in the progress
    denominator.
    """
    return sum(
        1
        for i in range(max(len(up), len(acting)))
        if slot(up, i) is None and slot(acting, i) is None
    )


def replicated_unassigned_copies(up_set: set, acting_set: set, size: int) -> int:
    """Count replicas that are degraded but have no destination OSD yet.

    Ceph counts size - len(acting) copies per object as degraded. Each
    destination fills one; the rest wait for an OSD to appear.
    """
    return max(0, size - len(acting_set) - len(up_set - acting_set))


def copies_moving(up: list, acting: list, is_ec: bool, pool_size: int) -> int:
    """Count the shard/replica copies a PG has to place.

    Ceph's misplaced/degraded counters are in copy units, so this multiplies
    num_objects in the progress denominator. It stays fixed until the PG
    finishes. pool_size is used only for replicated pools.
    """
    if is_ec:
        return len(ec_shard_moves(up, acting)) + ec_unassigned_shards(up, acting)
    up_set, acting_set = real_osd_set(up), real_osd_set(acting)
    return len(up_set - acting_set) + replicated_unassigned_copies(
        up_set, acting_set, pool_size
    )


def pg_progress_pct(pg: dict, n_copies: int) -> float | None:
    """Estimate % of a PG's data at its target, from Ceph's object counters.

    num_objects_misplaced and num_objects_degraded count down to 0, in copy
    units, so the total is num_objects * n_copies (see copies_moving). Counts
    objects, not bytes. None if the PG has no objects.

    Unreliable after re-peering (see messages.PROGRESS_APPROX_NOTE); only the fallback
    for backfill positions.
    """
    stat_sum = pg.get("stat_sum", {})
    total = stat_sum.get("num_objects", 0) * n_copies
    if total <= 0:
        return None
    # Clamped: an object can be both misplaced and degraded.
    remaining = stat_sum.get("num_objects_misplaced", 0) + stat_sum.get(
        "num_objects_degraded", 0
    )
    return max(0.0, min(100.0, 100.0 * (1 - remaining / total)))


# Backfill position
# -----------------
# Backfill copies objects in hobject order, keyed by the bit-reversed 32-bit
# name hash. A target's 'last_backfill' ('ceph pg query' peer_info) is its
# position in that order: 'POOL:KEY:...', or MIN/MAX. Hashes are uniform, so
# the share of the PG's key range behind the position is the share of objects
# copied. Unlike the counters, it survives re-peering.


def pg_hash_bits(seed: int, pg_num: int) -> int:
    """Return how many low bits of an object's hash are fixed for PG seed.

    Mirrors ceph_stable_mod(). With n = bit length of pg_num - 1, a PG fixes
    n bits, except a PG below 2^(n-1) whose sibling seed + 2^(n-1) does not
    exist: it also takes the sibling's hashes, so it fixes n - 1.
    """
    n = (pg_num - 1).bit_length()
    half = 1 << (n - 1) if n else 0
    if n and seed < half and seed + half >= pg_num:
        return n - 1
    return n


def normalize_last_backfill(last_backfill: str) -> str | None:
    """Reduce a 'last_backfill' hobject to 'MIN', 'MAX' or its hex sort key.

    Drops the object name, which also keeps names out of save-state
    captures. None if unparsable.
    """
    if last_backfill in ("MIN", "MAX"):
        return last_backfill
    parts = last_backfill.split(":")
    if len(parts) < 2 or not re.fullmatch(r"[0-9A-Fa-f]{1,8}", parts[1]):
        return None
    return parts[1].lower()


def backfill_fraction(position: str, seed: int, pg_num: int) -> float | None:
    """Return the share (0..1) of PG seed's objects before a backfill position.

    position is normalize_last_backfill's output. None if the key is not in
    the PG's range (e.g. after a pg_num change).
    """
    if position == "MIN":
        return 0.0
    if position == "MAX":
        return 1.0
    key = int(position, 16)
    bits = pg_hash_bits(seed, pg_num)
    # The key's top `bits` bits are the hash's fixed low bits, reversed; the
    # rest is the position within the PG.
    hash_low = int(f"{key >> (32 - bits):0{bits}b}"[::-1], 2) if bits else 0
    if hash_low != seed & ((1 << bits) - 1):
        return None
    span = 1 << (32 - bits)
    return (key & (span - 1)) / span


def extract_backfill_positions(query: dict) -> dict[str, str]:
    """Return {peer: position} for the backfill targets in a 'ceph pg query'.

    Positions are normalized (normalize_last_backfill). Stray peers from
    earlier mappings are dropped.
    """
    up, acting = query.get("up", []), query.get("acting", [])
    positions = {}
    for info in query.get("peer_info", []):
        peer = str(info.get("peer", ""))
        match = re.fullmatch(r"(\d+)(?:\((\d+)\))?", peer)
        if match is None:
            continue
        osd = int(match[1])
        if match[2] is not None:
            shard = int(match[2])
            is_target = slot(up, shard) == osd and slot(acting, shard) != osd
        else:
            is_target = osd in real_osd_set(up) - real_osd_set(acting)
        position = normalize_last_backfill(info.get("last_backfill", ""))
        if is_target and position is not None:
            positions[peer] = position
    return positions


def target_peer(osd: int, shard: "int | str") -> str:
    """Name a backfill target as 'ceph pg query' does: 'OSD(SHARD)' for EC, 'OSD' for a replica."""
    return f"{osd}({shard})" if isinstance(shard, int) else str(osd)


def target_progress_pct(
    pgid: str, pool: dict | None, position: str | None
) -> float | None:
    """Return % of a PG's objects one backfill target has received, or None if unknown."""
    pg_num = pool.get("pg_num") if pool else None
    if not pg_num or position is None:
        return None
    fraction = backfill_fraction(position, int(pgid.split(".")[1], 16), pg_num)
    return None if fraction is None else 100.0 * fraction


class Progress(NamedTuple):
    """Movement progress, and where it came from."""

    pct: float | None  # None: PG has no objects, or pool unknown
    exact: bool  # from backfill positions; False: from Ceph's counters


def counter_progress(pg: dict, pool: dict | None) -> Progress:
    """Return the PG's progress by Ceph's counters: per PG, not per shard."""
    n_copies = copies_moving(
        pg["up"], pg["acting"], is_erasure(pool), pool.get("size", 0) if pool else 0
    )
    return Progress(pg_progress_pct(pg, n_copies), False)


def copy_progress(
    pg: dict, pool: dict | None, positions: dict[str, str], peer: str
) -> Progress:
    """Return the progress of one moving copy (EC shard or replica).

    peer names the copy's target (target_peer); positions is the PG's
    {peer: position}. Falls back on counter_progress.
    """
    pct = target_progress_pct(pg["pgid"], pool, positions.get(peer))
    return counter_progress(pg, pool) if pct is None else Progress(pct, True)


# ---------------------------------------------------------------------------
# Cluster state: live or from a snapshot
# ---------------------------------------------------------------------------


def ceph_json(cmd: list[str]) -> object:
    """Run a ceph command and return its parsed JSON, exiting with a message on failure."""
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    except subprocess.CalledProcessError as exc:
        sys.exit(f"ERROR: ceph command failed: {' '.join(cmd)}\n{exc.stderr.strip()}")
    except FileNotFoundError:
        sys.exit("ERROR: 'ceph' binary not found in PATH.")
    return json.loads(proc.stdout)


class SnapshotStore:
    """Cluster state from the live ceph CLI, or from a capture.

    commands maps each key to its 'ceph ... --format json' command; the key
    is also the capture's '<key>.json' filename. With load_dir, json() reads
    the file instead of running ceph. Results are cached.

    With save_dir, save() writes every key, anonymized. Anonymization works on
    a copy, so the run's own data is unaffected.
    """

    def __init__(
        self,
        commands: dict[str, list[str]],
        *,
        load_dir: Path | None = None,
        save_dir: Path | None = None,
        anonymize: "Callable[[dict[str, object]], None] | None" = None,
    ):
        self.commands = commands
        self.load_dir = load_dir
        self.save_dir = save_dir
        self.anonymize = anonymize or anonymize_snapshots
        self._cache: dict[str, object] = {}

    @classmethod
    def from_args(
        cls, args: argparse.Namespace, commands: dict[str, list[str]], **kwargs
    ) -> "SnapshotStore":
        """Build a store from --load-state, validating the directory."""
        load_dir = None
        if args.load_state:
            load_dir = Path(args.load_state)
            if not load_dir.is_dir():
                sys.exit(f"ERROR: --load-state directory not found: {load_dir}")
        return cls(commands, load_dir=load_dir, **kwargs)

    def json(self, key: str) -> object:
        """Return the parsed JSON for one of the store's keys."""
        if key in self._cache:
            return self._cache[key]
        if self.load_dir is not None:
            path = self.load_dir / f"{key}.json"
            try:
                data = json.loads(path.read_text())
            except FileNotFoundError:
                cmd = " ".join(self.commands[key])
                sys.exit(
                    f"ERROR: --load-state directory is missing {path} (the "
                    f"output of '{cmd}')."
                )
        else:
            data = ceph_json(self.commands[key])
        self._cache[key] = data
        return data

    def save(self) -> None:
        """Write an anonymized copy of every key under save_dir (a no-op without one)."""
        if self.save_dir is None:
            return
        snapshots = copy.deepcopy({key: self.json(key) for key in self.commands})
        self.anonymize(snapshots)
        for key, obj in snapshots.items():
            (self.save_dir / f"{key}.json").write_text(
                json.dumps(obj, separators=(",", ":"))
            )


# {pgid: {peer: position}} of every remapped PG, in a capture.
BACKFILL_POSITIONS_FILE = "backfill_positions.json"

# Seconds per 'pg query'; a PG that times out falls back on the counters.
PG_QUERY_TIMEOUT = 30

# Concurrent 'pg query' requests over one librados connection (latency-bound).
RADOS_QUERY_THREADS = 16


def _positions_from_output(output: str | bytes) -> dict[str, str] | None:
    """Parse one 'ceph pg query' output into positions; None if it isn't one."""
    try:
        query = json.loads(output)
    except ValueError:  # JSONDecodeError, or undecodable bytes
        return None
    return extract_backfill_positions(query) if isinstance(query, dict) else None


class QueryReply(NamedTuple):
    """One PG's 'ceph pg query' outcome."""

    positions: dict[str, str] | None  # None: the query failed
    time: float  # time.monotonic() midway through the request


def _timed(query: Callable[[str], dict[str, str] | None]):
    """Wrap a per-PG query so that it returns a QueryReply."""

    def timed(pgid: str) -> QueryReply:
        start = time.monotonic()
        positions = query(pgid)
        return QueryReply(positions, (start + time.monotonic()) / 2)

    return timed


def _query_positions_rados(rados, pgids: list[str]) -> dict[str, QueryReply]:
    """Query PGs concurrently over one librados connection.

    rados is the 'rados' module. Raises rados.Error if the cluster can't be
    reached.
    """
    cluster = rados.Rados(conffile="")  # "": ceph's default config search
    cluster.conf_parse_env()  # honor CEPH_ARGS, like the ceph CLI
    cluster.connect(timeout=PG_QUERY_TIMEOUT)
    try:

        def query(pgid: str) -> dict[str, str] | None:
            cmd = json.dumps({"prefix": "query", "pgid": pgid, "format": "json"})
            try:
                ret, out, _ = cluster.pg_command(pgid, cmd, b"", PG_QUERY_TIMEOUT)
            except rados.Error:
                return None
            return _positions_from_output(out) if ret == 0 else None

        with ThreadPoolExecutor(RADOS_QUERY_THREADS) as pool:
            return dict(zip(pgids, pool.map(_timed(query), pgids)))
    finally:
        cluster.shutdown()


def _query_positions_cli(pgids: list[str]) -> dict[str, QueryReply]:
    """Query PGs with parallel 'ceph pg <pgid> query' processes.

    Much slower and more CPU-hungry than librados, but needs only the CLI.
    """

    def query(pgid: str) -> dict[str, str] | None:
        cmd = ["ceph", "pg", pgid, "query", "--format", "json"]
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=PG_QUERY_TIMEOUT,
                check=False,
            )
        except (subprocess.TimeoutExpired, FileNotFoundError):
            return None
        if proc.returncode != 0:
            return None
        return _positions_from_output(proc.stdout)

    with ThreadPoolExecutor(max(8, 2 * (os.cpu_count() or 1))) as pool:
        return dict(zip(pgids, pool.map(_timed(query), pgids)))


class TimedPositions(NamedTuple):
    """Backfill positions from a live query, and when each PG was read."""

    positions: dict[str, dict[str, str]]  # {pgid: {peer: position}}; failed left out
    times: dict[str, float]  # {pgid: QueryReply.time}, successful queries only
    failed: list[str]  # in PG order


def _query_positions(pgids: Iterable[str]) -> TimedPositions:
    """Query pgids' backfill positions, over librados if importable, else the CLI."""
    pgids = sorted(set(pgids), key=pgid_sort_key)
    if not pgids:
        return TimedPositions({}, {}, [])
    try:
        import rados  # optional: the CLI fallback needs nothing extra
    except ImportError:
        rados = None
    replies = None
    if rados is not None:
        try:
            replies = _query_positions_rados(rados, pgids)
        except rados.Error:
            pass  # e.g. no keyring readable by librados; try the CLI
    if replies is None:
        replies = _query_positions_cli(pgids)
    ok = {pgid: r for pgid, r in replies.items() if r.positions is not None}
    return TimedPositions(
        {pgid: r.positions for pgid, r in ok.items()},
        {pgid: r.time for pgid, r in ok.items()},
        [pgid for pgid in pgids if pgid not in ok],
    )


def query_backfill_positions(
    pgids: Iterable[str], effect: str = PROGRESS_QUERY_EFFECT
) -> dict[str, dict[str, str]]:
    """Return {pgid: {peer: position}} for pgids, queried from the live cluster.

    PGs whose query fails are left out, and counted on stderr with effect
    (see print_query_failed).
    """
    pgids = set(pgids)
    result = _query_positions(pgids)
    print_query_failed(result.failed, len(pgids), effect)
    return result.positions


def query_backfill_positions_timed(pgids: Iterable[str]) -> TimedPositions:
    """Like query_backfill_positions, with each PG's query time; reports nothing."""
    return _query_positions(pgids)


def fetch_backfill_positions(
    store: "SnapshotStore", pgids: Iterable[str], effect: str | None = None
) -> dict[str, dict[str, str]]:
    """Return {pgid: {peer: position}} for pgids, live or from a snapshot.

    effect says on stderr what missing positions cost (print_query_failed):
    for the PGs whose live query fails, and, if given, for all of them when a
    capture has no BACKFILL_POSITIONS_FILE (which yields {}). By default the
    cost is PROGRESS_QUERY_EFFECT, which the '~' footnote also covers, so a
    missing file goes unmentioned.
    """
    pgids = list(pgids)
    if store.load_dir is None:
        return query_backfill_positions(pgids, effect or PROGRESS_QUERY_EFFECT)
    try:
        saved = json.loads((Path(store.load_dir) / BACKFILL_POSITIONS_FILE).read_text())
    except FileNotFoundError:
        if effect is not None and pgids:
            stderr_para(
                f"NOTE: {store.load_dir} has no {BACKFILL_POSITIONS_FILE} (an older "
                "capture?), which holds the PGs' backfill positions; without them, "
                f"{effect}."
            )
        return {}
    return {pgid: saved[pgid] for pgid in pgids if pgid in saved}


def resolve_save_dir(path: str) -> Path:
    """Create save-state's output directory, exiting unless it is empty."""
    save_dir = Path(path)
    save_dir.mkdir(parents=True, exist_ok=True)
    if any(save_dir.iterdir()):
        sys.exit(f"ERROR: directory is not empty: {save_dir}")
    return save_dir


def parse_osd(text: str) -> int:
    """argparse type: an OSD id, given as '682' or 'osd.682'."""
    match = re.fullmatch(r"(?:osd\.)?(\d+)", text)
    if match is None:
        raise argparse.ArgumentTypeError(
            f"expected an OSD id like 682 or osd.682, got {text!r}"
        )
    return int(match[1])


def check_osds_exist(option: str, osds: Iterable[int], osd_df: dict[int, dict]) -> None:
    """Exit naming the OSDs given with option that 'ceph osd df' does not list."""
    unknown = sorted(set(osds) - osd_df.keys())
    if unknown:
        sys.exit(f"ERROR: {option}: not in 'ceph osd df': " + osd_list(unknown))


def short_hosts(hosts: Iterable[str]) -> list[str]:
    """Return the short names of hosts, sorted: 'ceph1' for 'ceph1.example.org'."""
    return sorted({h.split(".")[0] for h in hosts})


def host_osds(
    hosts: Iterable[str], osd_host: dict[int, str], option: str = "--hosts"
) -> set[int]:
    """Return every OSD of the hosts given with option, exiting if a host has none.

    Hosts match by short name (short_hosts), so 'ceph1.example.org' matches
    'ceph1'.
    """
    wanted = set(short_hosts(hosts))
    osds = {o for o, h in osd_host.items() if h in wanted}
    missing = sorted(wanted - {osd_host[o] for o in osds})
    if missing:
        sys.exit(
            f"ERROR: {option}: no OSDs under these in 'ceph osd tree': "
            f"{', '.join(missing)}"
        )
    return osds


def parse_pgid(text: str) -> str:
    """argparse type: a PG id like '19.2a1', normalized as Ceph prints it.

    Lowercase hex, no leading zeros, so '19.092E' matches '19.92e'.
    """
    match = re.fullmatch(r"(\d+)\.([0-9a-fA-F]+)", text)
    if match is None:
        raise argparse.ArgumentTypeError(f"expected a PG id like 19.2a1, got {text!r}")
    return f"{int(match[1])}.{int(match[2], 16):x}"


def percentage_points(text: str) -> float:
    """argparse type: a number from 0 to 100, e.g. a utilization difference."""
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected a number, got {text!r}") from None
    if not 0 <= value <= 100:  # also rejects nan
        raise argparse.ArgumentTypeError(f"must be from 0 to 100, got {text}")
    return value


def utilization_pct(text: str) -> float:
    """argparse type: a utilization threshold in percent, 0 or from 1 to 100.

    Rejects 0 < value <= 1: almost surely a ratio (0.85, as in Ceph's
    *_ratio settings) typed for a percentage. Taken as a percentage it
    would select everything or nothing, and the output would look plausible.
    """
    value = percentage_points(text)
    if 0 < value <= 1:
        raise argparse.ArgumentTypeError(
            f"expected a percentage like 85, not a ratio like 0.85, got {text}"
        )
    return value


class HelpFormatter(argparse.HelpFormatter):
    """Reflow each paragraph of a description separately.

    Paragraphs are separated by blank lines. '- ' list items get a hanging
    indent; indented blocks (examples) are kept as written.
    """

    def __init__(self, prog: str, **kwargs):
        kwargs.setdefault("width", min(100, shutil.get_terminal_size().columns - 2))
        super().__init__(prog, **kwargs)

    def _fill_text(self, text: str, width: int, indent: str) -> str:
        def fill(item: str, hang: str = "") -> str:
            return textwrap.fill(
                " ".join(item.split()),
                width,
                initial_indent=indent,
                subsequent_indent=indent + hang,
                break_long_words=False,
                break_on_hyphens=False,
            )

        paragraphs = []
        for para in textwrap.dedent(text).strip().split("\n\n"):
            if para.startswith(" "):
                paragraphs.append(textwrap.indent(para, indent))
            elif para.startswith("- "):
                items = re.split(r"\n(?=- )", para)
                paragraphs.append("\n".join(fill(item, "  ") for item in items))
            else:
                paragraphs.append(fill(para))
        return "\n\n".join(paragraphs)


# Where a --load-state given after the subcommand is stored, until
# resolve_load_state folds it into load_state.
SUB_LOAD_STATE = "sub_load_state"


def add_load_state_arg(
    parser: "argparse.ArgumentParser | argparse._ArgumentGroup",
    *,
    after_command: bool = False,
    help: str = "Read cluster state from a 'save-state' capture instead of the "
    "live cluster.",
) -> None:
    """Add --load-state: the global one, or with after_command a subcommand's.

    Both exist so the option works before or after the subcommand name.
    parser may be an argument group, e.g. to make it exclusive with another.
    """
    add_dir_arg(
        parser,
        "--load-state",
        dest=SUB_LOAD_STATE if after_command else "load_state",
        help=help,
    )


def add_dir_arg(parser, *name_or_flags: str, **kwargs) -> argparse.Action:
    """parser.add_argument() for a directory: shown as DIR, and shell
    completion (--print-completion) offers only directories for it."""
    action = parser.add_argument(*name_or_flags, metavar="DIR", **kwargs)
    action.complete = shtab.DIRECTORY
    return action


def resolve_load_state(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    """Fold a --load-state given after the subcommand into args.load_state.

    Exits through parser.error if the two places name different directories.
    """
    sub = vars(args).pop(SUB_LOAD_STATE, None)
    if sub is None:
        return
    if args.load_state is not None and args.load_state != sub:
        parser.error(
            f"--load-state given twice, with different directories: "
            f"{args.load_state} and {sub}"
        )
    args.load_state = sub


def add_output_format_args(parser: argparse.ArgumentParser):
    """Add --pgremapper-mappings and --upmap-commands, the table's alternatives."""
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--pgremapper-mappings",
        action="store_true",
        help="Print JSON for 'pgremapper import-mappings' instead of the table.",
    )
    group.add_argument(
        "--upmap-commands",
        action="store_true",
        help="Print 'ceph osd pg-upmap-items' commands instead of the table, "
        "one per PG, each setting the PG's whole upmap entry: its existing "
        "pairs with the proposed ones folded in, as pgremapper would. Run "
        "them before the PGs' upmaps change: they overwrite whatever is "
        "there.",
    )


def add_exclude_pgs_arg(parser: argparse.ArgumentParser):
    """Add --exclude-pgs."""
    parser.add_argument(
        "--exclude-pgs",
        nargs="+",
        default=[],
        metavar="PGID",
        help="Leave these PGs alone.",
    )


def add_full_lists_arg(parser: argparse.ArgumentParser):
    """Add --full-lists, for a subcommand that can shorten a list in a note
    (messages.named_list). __main__ applies it.
    """
    parser.add_argument(
        "--full-lists",
        action="store_true",
        help=f"Name every item in stderr notes, not the first {MAX_NAMED} and a count.",
    )


def add_max_progress_arg(parser: argparse.ArgumentParser):
    """Add --max-progress (see hold_by_progress)."""
    parser.add_argument(
        "--max-progress",
        type=percentage_points,
        metavar="PCT",
        help="Pin only shards whose backfill has copied at most PCT%%, by its "
        "position. The rest keep running, and keep their progress even where "
        "other shards of their PG are pinned. A shard with progress only from "
        "Ceph's counters keeps running.",
    )


def extract_pg_stats(raw, source: str) -> list[dict]:
    """Extract the pg_stat list from any of the shapes ceph releases return.

    source names the command in error messages.
    """
    if isinstance(raw, list):
        return raw
    if isinstance(raw, dict):
        if raw.get("pg_ready") is False:
            # Not "no PGs": that would wrongly report nothing moving.
            sys.exit(
                f"ERROR: '{source}' reports the PG stats are not ready (the "
                "mgr has just started or failed over?); retry in a moment."
            )
        if "pg_stats" in raw:
            return raw["pg_stats"]
        pg_map = raw.get("pg_map", {})
        if "pg_stats" in pg_map:
            return pg_map["pg_stats"]
        # Last resort: any list whose first element looks like a pg_stat.
        for val in raw.values():
            if (
                isinstance(val, list)
                and val
                and isinstance(val[0], dict)
                and "pgid" in val[0]
            ):
                return val
        # 'ceph pg ls' with no matching PGs returns just {"pg_ready": true}.
        if "pg_ready" in raw:
            return []
    raise SystemExit(
        f"ERROR: unrecognised JSON structure from '{source}'.\n"
        f"Top-level type: {type(raw).__name__}"
        + (f", keys: {list(raw.keys())}" if isinstance(raw, dict) else "")
    )


def fetch_pg_stats(store: SnapshotStore, key: str) -> list[dict]:
    """Return the pg_stat dicts from the PG listing stored under key."""
    cmd = store.commands[key]
    source = " ".join(cmd[: cmd.index("--format")] if "--format" in cmd else cmd)
    return extract_pg_stats(store.json(key), source)


def _osd_nodes(tree_or_df: dict) -> list[dict]:
    """Return the nodes of 'ceph osd tree'/'osd df', including 'stray' (unplaced) OSDs."""
    return tree_or_df.get("nodes", []) + tree_or_df.get("stray", [])


UNKNOWN_HOST = "?"  # shown for an OSD fetch_osd_hosts has no host for


def fetch_osd_hosts(store: SnapshotStore, key: str = "osd_tree") -> dict[int, str]:
    """Return {osd_id: short_hostname} from 'ceph osd tree'; see UNKNOWN_HOST."""
    nodes = _osd_nodes(store.json(key))
    by_id = {n["id"]: n for n in nodes}
    result = {}
    for n in nodes:
        if n.get("type") == "host":
            short = n["name"].split(".")[0]
            for child_id in n.get("children", []):
                if by_id.get(child_id, {}).get("type") == "osd":
                    result[child_id] = short
    return result


def fetch_osd_df(store: SnapshotStore, key: str = "osd_df") -> dict[int, dict]:
    """Return {osd_id: node} from 'ceph osd df'. Down OSDs may lack utilization."""
    return {n["id"]: n for n in _osd_nodes(store.json(key))}


def fetch_pools(store: SnapshotStore, key: str = "pool_ls_detail") -> dict[int, dict]:
    """Return {pool_id: pool} from 'ceph osd pool ls detail'."""
    return {p["pool_id"]: p for p in store.json(key)}


def fetch_ec_profiles(store: SnapshotStore, key: str = "osd_dump") -> dict[str, dict]:
    """Return {profile_name: profile} from 'ceph osd dump'."""
    return store.json(key).get("erasure_code_profiles", {})


def fetch_crush_rules(
    store: SnapshotStore, key: str = "crush_rule_dump"
) -> dict[int, dict]:
    """Return {rule_id: rule} from 'ceph osd crush rule dump'."""
    return {r["rule_id"]: r for r in store.json(key)}


def fetch_whole_pg_upmaps(store: SnapshotStore, key: str = "osd_dump") -> list[str]:
    """Return the ids of the PGs with a pg_upmap entry ('ceph osd pg-upmap').

    None for a capture made before save-state kept pg_upmap.
    """
    pgids = (e["pgid"] for e in store.json(key).get("pg_upmap", []))
    return sorted(pgids, key=pgid_sort_key)


def fetch_upmap_items(
    store: SnapshotStore, key: str = "osd_dump", *, allow_whole_pg: bool = False
) -> dict[str, list[dict]]:
    """Return {pgid: [{'from': osd, 'to': osd}, ...]} from 'ceph osd dump'.

    Exits if a PG has a pg_upmap entry, which this does not cover, unless
    allow_whole_pg: for a caller that warns instead.
    """
    if not allow_whole_pg and (pgids := fetch_whole_pg_upmaps(store, key)):
        sys.exit(whole_pg_upmap_error(pgids))
    return {e["pgid"]: e["mappings"] for e in store.json(key).get("pg_upmap_items", [])}


# ---------------------------------------------------------------------------
# Anonymization for save-state
# ---------------------------------------------------------------------------

# RFC 5737 TEST-NET-2: documentation-only, never routable.
_FAKE_IP_PREFIX = "198.51.100."
_ADDR_IP_RE = re.compile(r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}")
_TRAILING_NUM_RE = re.compile(r"(\d+)$")
_FAKE_HASH_NAME_RE = re.compile(r"host-[0-9a-f]{8}")

FAKE_FSID = "00000000-0000-0000-0000-000000000000"


def _fake_ip(real_ip: str) -> str:
    """Map a real IP to a fake one with the same last octet.

    Collisions are harmless: nothing reads these fields.
    """
    last_octet = int(real_ip.rsplit(".", 1)[-1])
    return f"{_FAKE_IP_PREFIX}{max(1, min(254, last_octet))}"


def _anonymize_addr_string(addr: str) -> str:
    """Replace the IP inside an 'IP:PORT' or 'IP:PORT/NONCE' address string."""
    return _ADDR_IP_RE.sub(lambda m: _fake_ip(m.group()), addr)


def _fake_uuid(osd_id: int) -> str:
    # '1's rather than '0's so osd.0's fake uuid can't collide with FAKE_FSID.
    return f"11111111-1111-1111-1111-{osd_id:012d}"


def _fake_hostname(real_name: str) -> str:
    """Map a hostname to 'hostNN' by its trailing number, else to a hash of it."""
    if _FAKE_HASH_NAME_RE.fullmatch(real_name):
        return real_name  # already a stand-in: keep anonymization idempotent
    m = _TRAILING_NUM_RE.search(real_name)
    if m:
        return f"host{int(m.group(1)):02d}"
    return "host-" + hashlib.sha256(real_name.encode()).hexdigest()[:8]


def _fake_hostnames(real_names: set[str]) -> dict[str, str]:
    """Map every hostname to a distinct fake one; idempotent.

    Names that would collide under _fake_hostname (ceph1-5, ceph2-5) take the
    hash form instead: merging two hosts would change the analysis.
    """
    fakes = {name: _fake_hostname(name) for name in real_names}
    counts = Counter(fakes.values())
    for name, fake in fakes.items():
        if counts[fake] > 1:
            fakes[name] = "host-" + hashlib.sha256(name.encode()).hexdigest()[:8]
    if len(set(fakes.values())) != len(fakes):
        raise RuntimeError("cannot anonymize the hostnames without merging two hosts")
    return fakes


def anonymize_snapshots(snapshots: dict[str, object]) -> None:
    """Anonymize parsed snapshots in place.

    Replaces the fsid, OSD addresses and uuids, hostnames, and pool and rule
    names with deterministic fakes. Ids, utilizations, weights, device
    classes and topology are kept. Idempotent, and consistent across
    captures.
    """
    if "osd_tree" in snapshots:
        osd_tree = snapshots["osd_tree"]
        hosts = [n for n in _osd_nodes(osd_tree) if n.get("type") == "host"]
        fakes = _fake_hostnames({node["name"] for node in hosts})
        for node in hosts:
            node["name"] = fakes[node["name"]]

    if "osd_dump" in snapshots:
        osd_dump = snapshots["osd_dump"]
        osd_dump["fsid"] = FAKE_FSID
        # 'osd dump' has its own copy of pool names, keyed by 'pool'.
        for pool in osd_dump.get("pools", []):
            pool["pool_name"] = f"pool{pool['pool']}"
        for osd in osd_dump.get("osds", []):
            osd["uuid"] = _fake_uuid(osd["osd"])
            for key in (
                "public_addr",
                "cluster_addr",
                "heartbeat_back_addr",
                "heartbeat_front_addr",
            ):
                if key in osd:
                    osd[key] = _anonymize_addr_string(osd[key])
            for key in (
                "public_addrs",
                "cluster_addrs",
                "heartbeat_back_addrs",
                "heartbeat_front_addrs",
            ):
                for entry in osd.get(key, {}).get("addrvec", []):
                    entry["addr"] = _anonymize_addr_string(entry["addr"])

    for pool in snapshots.get("pool_ls_detail", []):
        pool["pool_name"] = f"pool{pool['pool_id']}"
    for rule in snapshots.get("crush_rule_dump", []):
        rule["rule_name"] = f"rule{rule['rule_id']}"


# ---------------------------------------------------------------------------
# Table output
# ---------------------------------------------------------------------------


def format_utilization(osd_df: dict[int, dict], osd_id: int | None) -> str:
    """Format an OSD's utilization as 'NN.N%', '-' for no OSD, '?' if unknown."""
    if osd_id is None:
        return NOT_APPLICABLE
    util = osd_df.get(osd_id, {}).get("utilization")
    return f"{util:.1f}%" if util is not None else "?"


def format_projection(value: float | None) -> str:
    """Format a projected utilization as 'NN.N%', '-' if there is none."""
    return NOT_APPLICABLE if value is None else f"{value:.1f}%"


def format_progress(pct: float | None, exact: bool = True) -> str:
    """Format a progress percentage, floored so only a finished copy reads 100%.

    Counter-based figures (not exact) get a '~' prefix.
    """
    if pct is None:
        return NOT_APPLICABLE
    return f"{'' if exact else '~'}{math.floor(pct)}%"


# Short forms of PG state flags for table cells; unknown flags pass through.
_STATE_ABBREVS = {
    "active": "act",
    "clean": "cln",
    "degraded": "deg",
    "undersized": "undsz",
    "remapped": "remap",
    "recovering": "rcvr",
    "recovery_wait": "rcvr_wt",
    "recovery_toofull": "rcvr_tf",
    "forced_recovery": "frc_rcvr",
    "backfilling": "bkfl",
    "backfill_wait": "bkfl_wt",
    "backfill_toofull": "bkfl_tf",
    "forced_backfill": "frc_bkfl",
    "peering": "prng",
    "peered": "prd",
    "scrubbing": "scrb",
    "deep": "dp",
    "repair": "rep",
    "inconsistent": "incon",
    "incomplete": "incomp",
    "stale": "stl",
    "down": "dn",
    "creating": "crt",
    "snaptrim": "snptrim",
    "snaptrim_wait": "snptrim_wt",
    "snaptrim_error": "snptrim_err",
    "wait": "wt",
}


def abbreviate_state(state: str) -> str:
    """Abbreviate each flag of a '+'-joined PG state, e.g. 'act+remap+bkfl_wt'."""
    return "+".join(_STATE_ABBREVS.get(flag, flag) for flag in state.split("+"))


def osd_columns(group: str) -> Columns:
    """Return the (group, label) columns osd_cells fills: OSD, UTIL, HOST."""
    return [(group, label) for label in ("OSD", "UTIL", "HOST")]


def osd_cells(
    osd_df: dict[int, dict],
    osd_host: dict[int, str],
    osd_id: int | None,
    primary: int | None = None,
) -> list[str]:
    """Return the [OSD, UTIL, HOST] cells for one slot.

    An empty slot reads 'none', '-', '-'; primary gets a trailing '*'.
    """
    if osd_id is None:
        return ["none", NOT_APPLICABLE, NOT_APPLICABLE]
    star = "*" if osd_id == primary else ""
    return [
        f"{osd_id}{star}",
        format_utilization(osd_df, osd_id),
        osd_host.get(osd_id, UNKNOWN_HOST),
    ]


def print_table(columns: Columns, rows: list[list[str]]) -> None:
    """Print rows under a two-line header: group names, then column labels.

    Each group name is centered in dashes across its columns; groups are
    separated by GROUP_SEP, but SHRD is followed by SHARD_SEP. Without any
    group, the header is the label line alone. The last column is unpadded.
    """
    # A list: max(a, *b) raises when there are no rows.
    widths = [
        max([len(label), *(len(row[i]) for row in rows)])
        for i, (_, label) in enumerate(columns)
    ]
    # seps[i] is what precedes column i.
    seps = [""] + [
        SHARD_SEP
        if prev_label == "SHRD"
        else COLUMN_SEP
        if group == prev_group
        else GROUP_SEP
        for (prev_group, prev_label), (group, _) in pairwise(columns)
    ]

    group_line = ""
    for group, indexes in groupby(range(len(columns)), key=lambda i: columns[i][0]):
        cols = list(indexes)
        span = sum(widths[i] for i in cols) + sum(len(seps[i]) for i in cols[1:])
        group_line += seps[cols[0]]
        group_line += f" {group} ".center(span, "-") if group else " " * span
    if group_line.strip():  # no groups: no group line
        print(group_line.rstrip())

    def emit(cells: list[str]) -> None:
        last = len(cells) - 1
        line = "".join(
            sep + (cell.ljust(widths[i]) if i < last else cell)
            for i, (sep, cell) in enumerate(zip(seps, cells))
        )
        # rstrip: an empty final cell (e.g. a blank NOTE) leaves its separator.
        print(line.rstrip())

    emit([label for _, label in columns])
    for row in rows:
        emit(row)


# ---------------------------------------------------------------------------
# Cancelling backfills: pins, companions, chains, output
#
# Shared by cancel-backfill and cancel-uphill. Each picks which shards to pin
# back; this turns them into a valid, ordered set of upmap pairs and prints it.
# ---------------------------------------------------------------------------


def fetch_remapped_pg_stats(store: SnapshotStore) -> list[dict]:
    """Return the remapped PGs (up != acting).

    Live: 'pg_ls_remapped'. From a capture: 'pg_dump_pgs', filtered.
    """
    if store.load_dir is None:
        return fetch_pg_stats(store, "pg_ls_remapped")
    return [
        pg
        for pg in fetch_pg_stats(store, "pg_dump_pgs")
        if "remapped" in pg["state"].split("+")
    ]


# Why a pin or move is proposed: the NOTE column's gist, and the 'role' key
# of the JSON entries (upmap_entry), so a filter can keep units together.
ROLE_REQUESTED = "requested"  # what the command was asked for
ROLE_COMPANION = "companion"  # keeps a requested pin valid (close_pins)
ROLE_BLOCKER = "blocker"  # unblocks the PG's requested ones; so do its companions


class Cancellation(NamedTuple):
    """One shard pinned back from the OSD it was moving to onto its acting OSD."""

    pgid: str
    shard: "int | str"  # EC shard index, or '-' for replicated pools
    up_osd: int  # where CRUSH is sending it: the 'from' of the upmap pair
    acting_osd: int  # where it is now: the 'to'
    size_bytes: int | None  # estimated, None if unknown
    state: str
    progress_pct: float | None  # of this shard's move (see copy_progress)
    companion_of: "int | str | None" = None  # shard this one goes with: the
    # requested one it keeps valid or blocks, or with of_blocker the blocker
    # whose companion it is (see close_pins); None if requested directly
    blocker_util: float | None = None  # for a blocker (--pin-blockers): its
    # target's projected utilization
    progress_exact: bool = False  # from backfill positions, not counters
    of_blocker: bool = False  # companion_of is a blocker, not a requested shard

    @property
    def role(self) -> str:
        """Return why the shard is pinned: one of the ROLE_* constants."""
        if self.blocker_util is not None or self.of_blocker:
            return ROLE_BLOCKER
        return ROLE_REQUESTED if self.companion_of is None else ROLE_COMPANION


def with_exact_progress(
    store: SnapshotStore,
    cancellations: list[Cancellation],
    pg_stats: list[dict],
    pools: dict[int, dict],
    positions: dict[str, dict[str, str]] | None = None,
) -> list[Cancellation]:
    """Replace counter-based progress with each shard's own (copy_progress).

    positions: those of the proposed PGs, if already fetched; else only they
    are queried.
    """
    pgids = {c.pgid for c in cancellations}
    pgs = {pg["pgid"]: pg for pg in pg_stats if pg["pgid"] in pgids}
    if positions is None:
        positions = fetch_backfill_positions(store, pgs)
    result = []
    for c in cancellations:
        progress = copy_progress(
            pgs[c.pgid],
            pools.get(pgid_pool_id(c.pgid)),
            positions.get(c.pgid, {}),
            target_peer(c.up_osd, c.shard),
        )
        result.append(
            c._replace(progress_pct=progress.pct, progress_exact=progress.exact)
        )
    return result


# A moving copy (EC shard or replica) as (pgid, shard, up_osd); shard is '-'
# for replicated pools.
CopyKey = tuple[str, int | str, int]


class ProgressHeld(NamedTuple):
    """Pins that --max-progress keeps running (hold_by_progress), in PG order."""

    past: list[Cancellation]  # exact progress above the threshold
    estimated: list[Cancellation]  # progress not exact: from counters, or none

    def keys(self) -> frozenset[CopyKey]:
        """Return the held copies, as plan_cancellations' held takes them."""
        return frozenset(
            (c.pgid, c.shard, c.up_osd) for c in self.past + self.estimated
        )


def hold_by_progress(cancellations: list[Cancellation], max_pct: float) -> ProgressHeld:
    """Return the pins whose own progress is not exactly at most max_pct.

    Per shard: pinning a shard re-peers its PG, but the PG's other backfills
    resume from their targets' last_backfill, so they keep their progress.
    Counter estimates can read near 0 for a backfill far along, so a pin
    with one is held, not judged by it. cancellations need progress from
    with_exact_progress.
    """
    held = ProgressHeld([], [])
    for c in cancellations:
        if not c.progress_exact or c.progress_pct is None:
            held.estimated.append(c)
        elif c.progress_pct > max_pct:
            held.past.append(c)
    return held


def held_by_pg(held: Iterable[CopyKey]) -> dict[str, list[tuple[int | str, int]]]:
    """Group held copies by PG, as {pgid: [(shard, up_osd)]}."""
    by_pg: dict[str, list[tuple[int | str, int]]] = {}
    for pgid, shard, up_osd in held:
        by_pg.setdefault(pgid, []).append((shard, up_osd))
    return by_pg


def count_as_arrived(
    up: list, acting: list, held: list[tuple[int | str, int]]
) -> tuple[list, set[int]]:
    """Return (acting with the held copies (shard, up_osd) counted as arrived,
    the held EC shards, for close_pins).

    Planning on the result sees them as not moving, so it proposes no pin for
    them. A held replica takes the place of a departing OSD, any one: each
    has a full copy.
    """
    ec_held = {shard for shard, _ in held if shard != "-"}
    acting = list(acting)
    for shard, up_osd in held:
        if shard != "-":
            acting[shard] = up_osd
            continue
        departing = sorted(real_osd_set(acting) - real_osd_set(up))
        if departing:
            acting[acting.index(departing[0])] = up_osd
        else:
            acting.append(up_osd)
    return acting, ec_held


class Skipped(NamedTuple):
    """A shard that could not be pinned, and why."""

    pgid: str
    shard: "int | str"
    reason: str  # the same for every PG, to group them under
    example: str = ""  # this PG's case: what pinning it would do


def plan_with_progress(
    store: "SnapshotStore",
    replan: Callable[[frozenset[CopyKey]], tuple[list[Cancellation], list[Skipped]]],
    pg_stats: list[dict],
    pools: dict[int, dict],
    max_pct: float | None,
    want_progress: bool,
    positions: dict[str, dict[str, str]] | None = None,
) -> tuple[
    list[Cancellation], list[Skipped], ProgressHeld | None, dict[str, dict[str, str]]
]:
    """Plan a cancel command's pins, with progress if wanted or max_pct is given.

    replan(held) is the command's plan_cancellations, returning
    (cancellations, skipped). With max_pct (--max-progress), the pins
    hold_by_progress picks are planned again as held, so they keep running,
    and so do the pins that would need one of them as a companion (skipped,
    see close_pins). positions: those of the proposed PGs, if already
    fetched; one 'pg query' per PG serves both plans.

    Returns (cancellations, skipped, held, positions); held is None without
    max_pct; positions are those given or fetched, {} if neither.
    """
    cancellations, skipped = replan(frozenset())
    if max_pct is None and not want_progress:
        return cancellations, skipped, None, positions or {}
    if positions is None:
        positions = fetch_backfill_positions(store, {c.pgid for c in cancellations})
    cancellations = with_exact_progress(
        store, cancellations, pg_stats, pools, positions
    )
    if max_pct is None:
        return cancellations, skipped, None, positions
    held = ProgressHeld([], [])
    # Until no pin is past max_pct. Holding only takes pins away, so this
    # ends, and positions covers the PGs still pinned.
    while (more := hold_by_progress(cancellations, max_pct)).keys():
        held = ProgressHeld(held.past + more.past, held.estimated + more.estimated)
        cancellations, skipped = replan(held.keys())
        cancellations = with_exact_progress(
            store, cancellations, pg_stats, pools, positions
        )
    return cancellations, skipped, held, positions


class PinTotals(NamedTuple):
    """What a cancel command's summary counts (see messages.print_pin_summary)."""

    requested: int  # shards pinned for themselves: not companions or blockers
    pgs: int  # PGs with any pin
    others: int  # companions and blockers
    blockers: int
    size_bytes: int  # of the requested shards of known size
    unknown_size: int  # requested shards of unknown size

    @classmethod
    def of(cls, cancellations: list[Cancellation]) -> "PinTotals":
        requested = [c for c in cancellations if c.companion_of is None]
        known = [c.size_bytes for c in requested if c.size_bytes is not None]
        return cls(
            requested=len(requested),
            pgs=len({c.pgid for c in cancellations}),
            others=len(cancellations) - len(requested),
            blockers=sum(c.blocker_util is not None for c in cancellations),
            size_bytes=sum(known),
            unknown_size=len(requested) - len(known),
        )


def same_place(a: int, b: int, osd_host: dict[int, str]) -> bool:
    """True if two OSDs are one and the same or on one host (host known)."""
    host = osd_host.get(a)
    return a == b or (host is not None and host == osd_host.get(b))


class PinRefusal(NamedTuple):
    """Why a pin cannot be made: in general, and for this PG."""

    reason: str  # the same for every PG, to group them under
    text: str  # with this PG's OSDs and shards
    example: str  # text, as what pinning anyway would do (Skipped.example)


def close_pins(
    up: list,
    acting: list,
    pins: dict[int, int],
    osd_host: dict[int, str],
    held: frozenset[int] | set[int] = frozenset(),
) -> tuple[dict[int, int], PinRefusal | None]:
    """Extend pins ({shard: acting_osd}) until the resulting up set is valid.

    Ceph silently drops an upmap that puts two shards of a PG on one host or
    OSD. Pinning a shard back to its acting OSD does that if another shard is
    moving onto the same host, so that shard is pinned back too (a
    "companion"), which may in turn need its own.

    A shard merely moving onto a host that holds another shard of its PG is
    fine: Ceph checks the up set, and acting switches to up only once all of
    the PG's backfills finish.

    Returns (pins, None), given pins first, or ({}, refusal) if a clashing
    shard cannot be pinned: not moving, no acting OSD, or in held, the shards
    --max-progress keeps running (count_as_arrived).
    """
    pins = dict(pins)
    while True:
        new_up = [pins.get(i, osd) for i, osd in enumerate(up)]
        added = {}
        for i in pins:
            for j, other in enumerate(new_up):
                if j == i or j in pins or not is_real_osd(other):
                    continue
                if not same_place(new_up[i], other, osd_host):
                    continue
                companion = slot(acting, j)
                if j in held:
                    return {}, PinRefusal(
                        "an acting OSD shares a host with another shard, which "
                        "--max-progress keeps running",
                        f"acting osd.{new_up[i]} shares a host with shard {j} "
                        f"(osd.{other}), which --max-progress keeps running",
                        f"pinning shard {i} back to osd.{new_up[i]} would put it on "
                        f"{place_of(new_up[i], osd_host)} with shard {j} "
                        f"(osd.{other}), so shard {j} would have to be pinned too, "
                        "but --max-progress keeps it running. " + HOST_CLASH_EFFECT,
                    )
                if companion is None or companion == up[j]:
                    why = "has no acting OSD" if companion is None else "is not moving"
                    return {}, PinRefusal(
                        f"an acting OSD shares a host with another shard, which "
                        f"{why} so cannot be pinned too",
                        f"acting osd.{new_up[i]} shares a host with shard {j} "
                        f"(osd.{other}), which {why} so cannot be pinned too",
                        f"pinning shard {i} back to osd.{new_up[i]} would put it on "
                        f"{place_of(new_up[i], osd_host)} with shard {j} "
                        f"(osd.{other}), which {why}, so cannot be pinned too. "
                        + HOST_CLASH_EFFECT,
                    )
                added[j] = companion
        if not added:
            return pins, None
        pins.update(added)


def pin_replica(
    up: list, osd: int, acting_osd: int, osd_host: dict[int, str]
) -> PinRefusal | None:
    """Return why replacing osd with acting_osd in up is invalid, or None.

    Only for a PG with a single replica moving (the caller's check), so a
    clash cannot be resolved with a companion.
    """
    for other in up:
        if (
            other != osd
            and is_real_osd(other)
            and same_place(acting_osd, other, osd_host)
        ):
            return PinRefusal(
                "the acting OSD shares a host with a replica that is not moving",
                f"acting osd.{acting_osd} shares a host with replica "
                f"osd.{other}, which is not moving",
                f"pinning osd.{osd} back to osd.{acting_osd} would put it on "
                f"{place_of(acting_osd, osd_host)} with replica osd.{other}, "
                "which is not moving. " + HOST_CLASH_EFFECT,
            )
    return None


def order_moves(
    moves: list[tuple[int, int, int]],
) -> tuple[list[tuple[int, int, int]], PinRefusal | None]:
    """Order (shard, from_osd, to_osd) moves so Ceph applies all of them.

    Ceph applies an entry's pairs in order and skips one whose 'to' is still
    in the mapping, so A->B must follow B->C. Otherwise shard order is kept.
    A cycle (A->B, B->A) cannot be expressed: returns ([], refusal).
    """
    remaining = sorted(moves, key=lambda move: move[0])
    ordered = []
    while remaining:
        for move in remaining:
            if not any(other[1] == move[2] for other in remaining if other is not move):
                break
        else:
            text = "pins " + ", ".join(f"{f}->{t} (shard {s})" for s, f, t in remaining)
            return [], PinRefusal(
                "the pins form a cycle, which upmaps cannot express",
                text,
                f"{text}: each pin's target is still in the set when it is "
                "applied, so Ceph would skip the pins in any order.",
            )
        ordered.append(move)
        remaining.remove(move)
    return ordered, None


def skipped_sort_key(item: Skipped) -> tuple:
    """Order Skipped by PG, then shard ('-' first)."""
    return (*pgid_sort_key(item.pgid), item.shard if item.shard != "-" else -1)


Pair = tuple[int, int]  # an upmap pair: (from_osd, to_osd)


class ChainResolution(NamedTuple):
    """What avoid_chains() kept, dropped and would apply in full."""

    cancellations: list[Cancellation]  # the pgremapper-safe pins, order kept
    skipped: list[Skipped]  # pins left out, and why
    chained: dict[str, list[Pair]]  # pgid: full upmap entry (see avoid_chains)


def fold_pairs(
    existing: list[Pair], pairs: list[Pair]
) -> tuple[list[Pair], list[Pair]]:
    """Return (untouched existing pairs, each new pair's effective pair).

    Like pgremapper, a new pair X->Y where an existing pair A->X put X in
    'up' rewrites that pair to A->Y: the same up set, and no chain.
    """
    rest = list(existing)
    effective = []
    for from_osd, to_osd in pairs:
        folded = next((p for p in rest if p[1] == from_osd), None)
        if folded is None:
            effective.append((from_osd, to_osd))
        else:
            rest.remove(folded)
            effective.append((folded[0], to_osd))
    return rest, effective


def fold_pins(
    existing: list[Pair], pins: list[Cancellation]
) -> tuple[list[Pair], list[Pair]]:
    """fold_pairs for pins: each pin's pair is up_osd->acting_osd."""
    return fold_pairs(existing, [(c.up_osd, c.acting_osd) for c in pins])


def live_pairs(
    upmap_items: dict[str, list[dict]], pg_stats: Iterable[dict]
) -> dict[str, list[Pair]]:
    """Return {pgid: existing upmap pairs} for pg_stats' PGs, stale pairs left out.

    A pair whose 'from' is still in 'up' is stale: Ceph skips it, and
    pgremapper removes it before adding pairs.
    """
    return {
        pg["pgid"]: [
            (m["from"], m["to"])
            for m in upmap_items[pg["pgid"]]
            if m["from"] not in pg["up"]
        ]
        for pg in pg_stats
        if pg["pgid"] in upmap_items
    }


def upmap_entries(
    pairs: Iterable[tuple[str, int, int]], existing: dict[str, list[Pair]]
) -> dict[str, list[Pair]]:
    """Return {pgid: whole upmap entry} with (pgid, from, to) pairs applied.

    Each entry is the PG's existing pairs (live_pairs) with the new ones
    folded in (fold_pairs); a pair folded back to A->A is dropped, as
    pgremapper does. The pairs must not chain (avoid_chains).
    """
    by_pg: dict[str, list[Pair]] = {}
    for pgid, from_osd, to_osd in pairs:
        by_pg.setdefault(pgid, []).append((from_osd, to_osd))
    entries = {}
    for pgid, new in by_pg.items():
        rest, effective = fold_pairs(existing.get(pgid, []), new)
        entries[pgid] = [p for p in rest + effective if p[0] != p[1]]
    return entries


def print_upmap_commands(
    pairs: Iterable[tuple[str, int, int]], existing: dict[str, list[Pair]]
) -> None:
    """Print a 'ceph osd' command per PG that sets its whole upmap_entries() entry.

    'ceph osd pg-upmap-items' replaces a PG's whole entry, hence not just
    the new pairs; a PG left with none gets 'rm-pg-upmap-items'.
    """
    for pgid, entry in upmap_entries(pairs, existing).items():
        print(upmap_items_command(pgid, entry))


def chain_link(pairs: list[Pair]) -> tuple[Pair, Pair] | None:
    """Return some (A->B, B->C) in pairs, or None. A->A pairs are no-ops."""
    real = [p for p in pairs if p[0] != p[1]]
    by_from = {p[0]: p for p in real}
    for p in real:
        if p[1] in by_from:
            return p, by_from[p[1]]
    return None


def chain_heads(
    existing: list[Pair], pins: list[Cancellation]
) -> list[tuple[Cancellation, Pair]]:
    """Return (pin, the pair it chains into) for pins whose 'to' is another pair's 'from'.

    Pairs are compared after folding (fold_pins).
    """
    rest, effective = fold_pins(existing, pins)
    by_from = {f: (f, t) for f, t in rest + effective if f != t}
    return [
        (pin, by_from[t])
        for pin, (f, t) in zip(pins, effective)
        if f != t and t in by_from
    ]


def format_pairs(pairs: Iterable[Pair]) -> str:
    """Format upmap pairs the way every command prints them: '890->414, 414->341'."""
    return ", ".join(f"{f}->{t}" for f, t in pairs)


def host_clash(
    up: list, pins: list[Cancellation], osd_host: dict[int, str]
) -> str | None:
    """Return how applying pins to up puts two shards on one host, or None."""
    new_up, pinned = list(up), {}
    for c in pins:
        i = c.shard if isinstance(c.shard, int) else new_up.index(c.up_osd)
        new_up[i] = c.acting_osd
        pinned[i] = c.acting_osd
    for i, osd in pinned.items():
        for j, other in enumerate(new_up):
            if j != i and is_real_osd(other) and same_place(osd, other, osd_host):
                return (
                    f"osd.{osd} (shard {i}) would share {place_of(osd, osd_host)} "
                    f"with osd.{other} (shard {j})"
                )
    return None


def avoid_chains(
    cancellations: list[Cancellation],
    upmap_items: dict[str, list[dict]],
    pg_stats: list[dict],
    osd_host: dict[int, str],
    partial: bool,
) -> ChainResolution:
    """Drop the pins that pgremapper cannot apply because they chain.

    Dry runs of pgremapper 1.0.0 import-mappings: a PG's pairs, existing and
    new, must not chain (A->B, B->C), except for a pin folded into an
    existing pair (fold_pins). Otherwise it panics, aborting the whole
    import, or folds the chain into a wrong pair. Changing a PG whose
    existing pairs chain, it removes one link as stale.

    A pin whose 'to' is another pair's 'from' is dropped, leaving its backfill
    running; the chain's last pin, valid on its own, stays. The whole PG is
    left out instead if its existing pairs chain, a dropped pin is a
    requested one (companion_of None) and not partial, or the remaining pins
    clash on a host (the dropped pin was a companion).

    chained holds, per affected PG, the upmap entry that applies every pin:
    existing pairs (the up set's source; stale ones left out), then the pins
    in apply order.
    """
    ups = {pg["pgid"]: pg["up"] for pg in pg_stats}
    by_pg: dict[str, list[Cancellation]] = {}
    for c in cancellations:
        by_pg.setdefault(c.pgid, []).append(c)

    kept, skipped, chained = [], [], {}
    for pgid, cs in by_pg.items():
        existing = [(m["from"], m["to"]) for m in upmap_items.get(pgid, [])]
        pins, dropped, why, example = cs, [], None, ""
        if link := chain_link(existing):
            why = (
                "its existing upmap pairs chain (A->B, B->C), which pgremapper "
                "would break"
            )
            example = (
                f"existing pairs {format_pairs(link)}. Changing the PG, pgremapper "
                "would remove one link as stale, moving a shard nobody asked to move."
            )
        else:
            # A pair whose 'from' is still in 'up' is stale: Ceph skips it,
            # and pgremapper removes it before adding pins.
            existing = [p for p in existing if p[0] not in ups[pgid]]
        # One pass drops every head; the loop only guards against folds
        # changing as pins go.
        while why is None and (heads := chain_heads(existing, pins)):
            for pin, pair in heads:
                reason = (
                    "the pin would chain (A->B, B->C), which pgremapper cannot apply"
                )
                pin_example = (
                    f"pin {pin.up_osd}->{pin.acting_osd} (shard {pin.shard}) "
                    f"chains with pair {format_pairs([pair])}. Importing it, "
                    "pgremapper would panic, aborting the whole import, or fold "
                    "the chain into a wrong pair."
                )
                if pin.companion_of is None and not partial:
                    why, example = reason, pin_example
                    break
                dropped.append((pin, reason, pin_example))
            pins = [c for c in pins if c not in {pin for pin, _ in heads}]
        if why is None and dropped and (clash := host_clash(ups[pgid], pins, osd_host)):
            why = (
                "leaving a chained pin out, an acting OSD would share a host "
                "with another shard"
            )
            left_out = ", ".join(f"{p.up_osd}->{p.acting_osd}" for p, _, _ in dropped)
            example = f"leaving out pin {left_out}, {clash}. {HOST_CLASH_EFFECT}"
        if not dropped and why is None:
            kept.extend(cs)
            continue

        chained[pgid] = existing + [(c.up_osd, c.acting_osd) for c in cs]
        if why is not None:
            skipped.extend(
                Skipped(pgid, c.shard, why, example)
                for c in cs
                if c.companion_of is None
            )
            continue
        kept.extend(pins)
        for pin, reason, pin_example in dropped:
            prefix = "blocker: " if pin.blocker_util is not None else ""
            skipped.append(Skipped(pgid, pin.shard, prefix + reason, pin_example))
    return ChainResolution(kept, skipped, chained)


def format_note(c: Cancellation) -> str:
    """Return the NOTE cell: why a shard not chosen directly is pinned."""
    if c.blocker_util is not None:
        return (
            f"blocks shard {c.companion_of}: target "
            f"{blocking_reason(c.up_osd, c.blocker_util)}"
        )
    if c.companion_of is None:
        return ""
    return companion_note(c.companion_of, of_blocker=c.of_blocker)


# (group, label). ACTING is where the data is (the pair's 'to'), UP where
# CRUSH wants it (the 'from'). PROJ: the UP OSD's utilization once every
# backfill in motion is done, the pins aside (placement.project_final_utilization).
COLUMNS = [
    ("", "PGID"),
    ("", "SHRD"),
    *osd_columns("ACTING"),
    ("UP", "OSD"),
    ("UP", "UTIL"),
    ("UP", "PROJ"),
    ("UP", "HOST"),
    ("", "SIZE"),
    ("", "PROG"),
    ("", "STATE"),
    ("", "NOTE"),
]


def format_row(
    c: Cancellation,
    osd_df: dict[int, dict],
    osd_host: dict[int, str],
    projected: dict[int, float],
) -> list[str]:
    """Return one table row's cells; projected is {osd: PROJ}."""
    up = osd_cells(osd_df, osd_host, c.up_osd)
    return [
        c.pgid,
        str(c.shard),
        *osd_cells(osd_df, osd_host, c.acting_osd),
        *up[:2],
        format_projection(projected.get(c.up_osd)),
        up[2],
        format_bytes(c.size_bytes),
        format_progress(c.progress_pct, c.progress_exact),
        abbreviate_state(c.state),
        format_note(c),
    ]


def print_pgremapper_mappings(cancellations: list[Cancellation]) -> None:
    """Print the cancellations as JSON for 'pgremapper import-mappings'.

    Each entry carries its table row's SHRD, role and NOTE.
    """
    print_upmap_entries(
        upmap_entry(
            c.pgid,
            c.up_osd,
            c.acting_osd,
            shard=c.shard,
            role=c.role,
            note=format_note(c),
        )
        for c in cancellations
    )


def upmap_entry(pgid: str, from_osd: int, to_osd: int, **extra) -> dict:
    """Return one 'pgremapper import-mappings' entry, with extra keys after mapping.

    pgremapper 1.0.0 ignores keys it does not know (checked by dry run), so
    extra carries what a user filtering the file needs, e.g. role.
    """
    return {"pgid": pgid, "mapping": {"from": from_osd, "to": to_osd}, **extra}


def print_upmap_pairs(pairs: Iterable[tuple[str, int, int]]) -> None:
    """Print (pgid, from, to) pairs as JSON for 'pgremapper import-mappings'."""
    print_upmap_entries(upmap_entry(*pair) for pair in pairs)


def print_upmap_entries(entries: Iterable[dict]) -> None:
    """Print upmap_entry dicts as a JSON array, one entry per line."""
    lines = [json.dumps(entry) for entry in entries]
    if not lines:
        print("[]")
        return
    print("[\n" + ",\n".join(f"  {line}" for line in lines) + "\n]")
