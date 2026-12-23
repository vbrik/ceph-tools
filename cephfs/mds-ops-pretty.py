#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
Human-friendly display of CephFS MDS operations from `ceph tell mds.X dump_*` JSON.
By default, queries all active MDS ranks live (auto-detected via `ceph fs
status`) for one of dump_blocked_ops, dump_historic_ops, or
dump_ops_in_flight, and tags each op with the rank it came from. Pass
--mds-rank to query a single rank instead. A JSON file (e.g. saved output of
one of those commands, or dump_historic_ops_by_duration) can be read instead
with --json-file.

The age column (time since the op started) is shown only for historic dumps: an
unfinished op's age equals its duration.
"""

import argparse
import concurrent.futures
import functools
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass

from mds_common import (
    DESC_RE,
    INODE_ARGS_RE,
    INTERNAL_RE,
    ROOT_INO,
    _parse_client_records,
    _rados_inode_path,
    _run_lookup,
    fmt_dur,
    get_active_ranks,
    mds_tell,
    query_client_ls_live,
)

try:
    import ldap3 as _ldap3

    _LDAP3_AVAILABLE = True
except ImportError:
    _LDAP3_AVAILABLE = False

_LDAPSEARCH = shutil.which("ldapsearch")

# Actions whose #0xINODE is the target inode itself, followed after a space
# (not a slash) by an xattr name, e.g.
#   client_request(client.X:N setxattr #0x20178cb0dd9 user.XrdCks.adler32 ...)
XATTR_ACTIONS = frozenset({"setxattr", "rmxattr", "getvxattr"})

# File lock fields of a setfilelock op's description (MClientRequest::print), e.g.
#   rule 2, type 2, owner 15026360541095561132, pid 1944832, start 0, length 0, wait 1
FILELOCK_RE = re.compile(
    r"^rule (?P<rule>\d+), type (?P<type>\d+), owner \d+, pid (?P<pid>\d+), "
    r"start \d+, length \d+, wait (?P<wait>\d+)"
)
# CEPH_LOCK_* in Ceph's ceph_fs.h. An *_INTR rule cancels a waiting request.
FILELOCK_RULES = {"1": "fcntl", "2": "flock", "3": "fcntl-intr", "4": "flock-intr"}
FILELOCK_UNLOCK = "4"
FILELOCK_TYPES = {"1": "shared", "2": "exclusive", FILELOCK_UNLOCK: "unlock"}

# Attributes being changed, as listed in a setattr op's description, e.g.
#   size=0 mtime=2026-06-23T10:00:00.000000+0000
SETATTR_RE = re.compile(r"(?:(?:mode|uid|gid|size|mtime|atime)=\S+\s*)*")

OP_TYPES = ("dump_blocked_ops", "dump_historic_ops", "dump_ops_in_flight")

# Column titles and default widths. A longer cell is shown whole and pushes the
# rest of its row right, unless --dynamic-widths is given.
COLUMNS = {
    "rank": 4,  # MDS rank, or "?" when the source dump's rank is unknown
    "time": 12,  # HH:MM:SS.mmm
    "dur": 7,  # e.g. 1.685s, 559ms
    "age": 7,  # omitted for dumps of unfinished ops: see has_finished_ops()
    "type": 14,  # client_request
    "action": 11,  # create, lookup, fragmentdir, ...
    "flag_point": 20,
    "uid": 12,  # wide enough for a username
    "gid": 12,  # wide enough for a group name
    "client": 10,  # client ID, or an internal op's reqid
    "host": 15,  # fits an IPv4 address
    "extra_info": 36,  # fits "flock exclusive blocking pid=1234567"
    "inode": 14,  # 0x + up to 12 hex digits
    "path": 0,  # last: never padded
}
RIGHT_ALIGNED = frozenset({"dur", "age"})


def default_inode_cache_dir():
    # uid-suffixed: avoids trusting/colliding with another user's files in shared /tmp.
    return os.path.join(tempfile.gettempdir(), f"mds-ops-pretty.{os.getuid()}")


def inode_cache_file(cache_dir, fsid):
    """One file per fsid: pool/filesystem names aren't unique across clusters."""
    return os.path.join(cache_dir, f"{fsid}.json")


@dataclass
class Config:
    meta_pool: str
    data_pool: str | None  # None: unknown, file backtraces aren't looked up
    mds_dump_inode: bool
    mds_dump_inode_interval: float  # minimum seconds between `dump inode` queries
    resolve: bool
    cache_enabled: bool
    cache_ttl: int
    cache_dir: str


_CONN_FAILED = object()  # sentinel: LDAP connection permanently failed

# Seconds to wait for the LDAP server; without it a dead server stalls the run.
LDAP_TIMEOUT = 5


class LdapResolver:
    """Resolves numeric UID/GID to symbolic names via LDAP, with caching.

    Uses ldap3 if available, falls back to the ldapsearch command.
    Returns None (caller shows numeric) when both are unavailable or lookup fails."""

    def __init__(self, server_url, people_base, group_base):
        self._server_url = server_url
        self._people_base = people_base
        self._group_base = group_base
        self._cache = {}
        self._conn = None  # None = not yet attempted; _CONN_FAILED = gave up
        self._ldapsearch_down = False

    def _ensure_conn(self):
        if self._conn is _CONN_FAILED:
            return False
        if self._conn is None:
            try:
                srv = _ldap3.Server(
                    self._server_url,
                    get_info=_ldap3.NONE,
                    connect_timeout=LDAP_TIMEOUT,
                )
                self._conn = _ldap3.Connection(
                    srv, auto_bind=True, receive_timeout=LDAP_TIMEOUT
                )
            except Exception as exc:  # noqa: BLE001 -- any failure falls back to ldapsearch
                print(
                    f"warning: ldap3 connect to {self._server_url} failed"
                    f"{' (will use ldapsearch)' if _LDAPSEARCH else ''}: {exc}",
                    file=sys.stderr,
                )
                self._conn = _CONN_FAILED
                return False
        return True

    def _lookup_ldap3(self, base, ldap_filter, attr):
        if not self._ensure_conn():
            return None
        try:
            self._conn.search(base, ldap_filter, attributes=[attr])
            if self._conn.entries:
                val = self._conn.entries[0][attr].value
                return str(val) if val is not None else None
        except Exception:  # noqa: BLE001, S110 -- lookup is best-effort; None means unknown
            pass
        return None

    def _lookup_ldapsearch(self, base, ldap_filter, attr):
        if self._ldapsearch_down:
            return None
        r = subprocess.run(
            [
                "ldapsearch",
                "-LLL",
                "-x",
                "-o",
                f"nettimeout={LDAP_TIMEOUT}",
                "-H",
                self._server_url,
                "-b",
                base,
                ldap_filter,
                attr,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if r.returncode == 255:  # LDAP_SERVER_DOWN (-1): don't wait on it again per id
            print(
                f"warning: ldapsearch can't contact {self._server_url}: "
                f"{r.stderr.strip()}",
                file=sys.stderr,
            )
            self._ldapsearch_down = True
        if r.returncode != 0:
            return None
        prefix = attr.lower() + ": "
        for line in r.stdout.splitlines():
            if line.lower().startswith(prefix):
                return line.split(": ", 1)[1].strip()
        return None

    def _lookup(self, base, ldap_filter, attr):
        if _LDAP3_AVAILABLE:
            result = self._lookup_ldap3(base, ldap_filter, attr)
            # If the connection succeeded (even with no result), don't also try
            # ldapsearch — the entry simply doesn't exist.  Only fall through
            # when the connection itself failed.
            if self._conn is not _CONN_FAILED:
                return result
        if _LDAPSEARCH:
            return self._lookup_ldapsearch(base, ldap_filter, attr)
        return None

    def resolve_uid(self, uid_num):
        key = ("uid", uid_num)
        if key not in self._cache:
            self._cache[key] = self._lookup(
                self._people_base, f"(uidNumber={uid_num})", "uid"
            )
        return self._cache[key]

    def resolve_gid(self, gid_num):
        key = ("gid", gid_num)
        if key not in self._cache:
            self._cache[key] = self._lookup(
                self._group_base, f"(gidNumber={gid_num})", "cn"
            )
        return self._cache[key]


def query_mds_dump(op_type, mds_rank, fatal=True):
    """Live `ceph tell mds.X dump_*` query. When only one rank is being queried,
    failure is fatal: there's no meaningful fallback when the ops data itself is
    unavailable. When querying multiple ranks, pass fatal=False so one rank's
    failure (or timeout) doesn't take down the whole run; the caller gets None
    back and can warn and continue."""
    return mds_tell(mds_rank, [op_type], fatal)


def load_client_ls(files):
    """Return dict of client_id (int) -> {ip, hostname} from saved `client ls` JSON file(s)."""
    records = []
    for path in files:
        with open(path, errors="replace") as f:  # client metadata may not be UTF-8
            records.extend(json.load(f))
    return _parse_client_records(records)


# Bump whenever the on-disk client ls cache payload's shape changes, so a
# cache file left behind by an older/newer version of this script is treated
# as a miss instead of being misinterpreted.
CLIENT_CACHE_VERSION = 1


def default_client_cache_file(cache_dir, mds_rank):
    return os.path.join(cache_dir, f"client-ls.mds{mds_rank}.json")


def _write_json_atomic(path, obj):
    """Write obj as JSON to path via a temp file and rename, so a reader never
    sees a half-written file. Raises OSError; the temp file is then removed."""
    dir_path = os.path.dirname(path) or "."
    os.makedirs(dir_path, mode=0o700, exist_ok=True)
    # mkstemp avoids the symlink attack a predictable f'{path}.tmp' would invite in a shared /tmp.
    fd, tmp_path = tempfile.mkstemp(prefix=f".{os.path.basename(path)}.", dir=dir_path)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(obj, f)
        os.replace(tmp_path, path)
    except BaseException:
        os.unlink(tmp_path)
        raise


def _save_client_ls_cache(path, fsid, mds_rank, clients):
    try:
        _write_json_atomic(
            path,
            {
                "version": CLIENT_CACHE_VERSION,
                "fsid": fsid,
                "rank": mds_rank,
                "clients": clients,
            },
        )
    except OSError as exc:
        print(
            f"warning: failed to save client ls cache to {path}: {exc}", file=sys.stderr
        )


def load_client_ls_cached(files, mds_rank, cache_ttl, cache_file, cache_dir):
    """Return (clients, cache_info): clients is a dict of client_id (int) ->
    {ip, hostname}; cache_info is (path, age_seconds) if an on-disk cache was
    used to satisfy this call, else None.

    Reads from `files` if given (no caching involved: the caller already has
    a static snapshot). Otherwise queries the MDS live, or -- when
    cache_ttl > 0 -- reuses a JSON snapshot at cache_file (or a default path
    derived from mds_rank under cache_dir) as long as it's younger than
    cache_ttl seconds, was written by this same version of the script, for
    the same mds_rank, and is stamped with the fsid of the cluster we're
    currently pointed at. A stale/mismatched/corrupt cache falls straight
    through to a live query, whose result then refreshes the cache file.

    Caching trades staleness for less client-ls load on the MDS: a client
    that connected after the cached snapshot was taken -- quite possibly the
    very client generating the op you're inspecting -- won't be in it and
    will show up with "?" instead of a hostname or IP. Enabled
    by default with a short TTL to keep that window small; pass
    cache_ttl=0 to always query live.
    """
    if files:
        return load_client_ls(files), None
    if cache_ttl <= 0:
        return query_client_ls_live(mds_rank) or {}, None

    path = cache_file or default_client_cache_file(cache_dir, mds_rank)
    fsid = None
    if os.path.exists(path):
        age = time.time() - os.path.getmtime(path)
        if age < cache_ttl:
            fsid = get_fsid()
            try:
                with open(path) as f:
                    cached = json.load(f)
                if (
                    cached.get("version") == CLIENT_CACHE_VERSION
                    and cached.get("rank") == mds_rank
                    and cached.get("fsid") == fsid
                ):
                    return {int(k): v for k, v in cached["clients"].items()}, (
                        path,
                        age,
                    )
            except (json.JSONDecodeError, KeyError, TypeError, OSError):
                pass  # incompatible, corrupt, or unreadable cache; fall through to a live query

    clients = query_client_ls_live(mds_rank)
    if clients is None:
        return {}, None
    if fsid is None:
        fsid = get_fsid()
    if fsid is not None:
        _save_client_ls_cache(path, fsid, mds_rank, clients)
    return clients, None


# Must accompany --mds-dump-inode: the acknowledgement that it can crash the MDS.
ACK_DUMP_INODE = "--yes-i-know-mds-dump-inode-may-cause-mds-crashes"

# Appended to a path from an expired cache entry that rados couldn't re-confirm.
STALE_MARK = " (stale)"


def _mds_inode_path(inode_hex, rank):
    """Resolve an inode from the MDS cache via `ceph tell mds.RANK dump inode`.

    Sees inodes not yet flushed to rados, but only on the rank that has the
    inode cached; any other rank (or an evicted inode) answers with a non-JSON
    error. Last resort: admin commands contend with client requests for the
    MDS lock, and before Ceph v20 `dump inode` crashes the MDS on an inode
    with an empty-valued xattr (see ACK_DUMP_INODE).

    Returns the path the MDS reports, or None on any failure or timeout."""
    r = _run_lookup(["ceph", "tell", f"mds.{rank}", "dump", "inode", inode_hex])
    if r is None or r.returncode != 0:
        return None
    try:
        # The dump includes raw xattr values, which needn't be UTF-8.
        dump = json.loads(r.stdout.decode(errors="replace"))
    except json.JSONDecodeError:
        return None
    return (dump.get("path") or None) if isinstance(dump, dict) else None


def default_data_pool(meta_pool):
    """Return the first (default) data pool of the filesystem whose metadata
    pool is `meta_pool`, via `ceph fs ls`; None if it can't be determined.

    That pool holds every file's backtrace, whatever pool its data is in."""
    r = _run_lookup(["ceph", "fs", "ls", "--format=json"], text=True)
    if r is None or r.returncode != 0:
        return None
    try:
        filesystems = json.loads(r.stdout)
    except json.JSONDecodeError:
        return None
    for fs in filesystems:
        if fs.get("metadata_pool") == meta_pool and fs.get("data_pools"):
            return fs["data_pools"][0]
    return None


def get_fsid():
    """Return the live cluster's fsid, or None if it can't be determined."""
    try:
        r = subprocess.run(
            ["ceph", "fsid"], capture_output=True, text=True, check=False
        )
    except OSError:
        return None
    if r.returncode != 0:
        return None
    return r.stdout.strip() or None


def load_inode_cache(path):
    """Never raises. Returns (entries, age_seconds); age is None if no file existed."""
    try:
        with open(path) as f:
            entries = json.load(f)
        age = time.time() - os.path.getmtime(path)
    except FileNotFoundError:
        return {}, None
    except (OSError, ValueError) as exc:
        print(
            f"warning: ignoring unreadable inode cache {path}: {exc}", file=sys.stderr
        )
        return {}, None
    return (entries if isinstance(entries, dict) else {}), age


def save_inode_cache(path, cache):
    """A failed lookup may be transient, so only successful resolutions are persisted."""
    entries = {
        k: v
        for k, v in cache.items()
        if isinstance(v, dict) and v.get("path") is not None
    }
    # Merge with the current on-disk content (newer entry wins) so concurrent runs don't clobber each other.
    try:
        with open(path) as f:
            on_disk = json.load(f)
    except (OSError, ValueError):
        on_disk = {}
    if isinstance(on_disk, dict):
        for k, v in on_disk.items():
            if (
                isinstance(v, dict)
                and v.get("path") is not None
                and (k not in entries or v.get("ts", 0) > entries[k].get("ts", 0))
            ):
                entries[k] = v
    try:
        _write_json_atomic(path, entries)
    except OSError as exc:
        print(f"warning: failed to save inode cache to {path}: {exc}", file=sys.stderr)


def inode_cache_key(cfg, inode_hex):
    """Cache key: an inode number only means something within one filesystem,
    identified by its metadata pool, and a file's path also depends on the data
    pool its backtrace was read from (--data-pool may name another filesystem's)."""
    return f"{cfg.meta_pool}:{cfg.data_pool}:{inode_hex}"


def resolve_inode(inode_hex, rank, cfg, cache, stats):
    """Return (path, stale) for an inode: path is None if unresolved, and stale
    is True when path comes from an expired cache entry that couldn't be
    re-confirmed.

    Tries, in order: the cache (entries expire after cfg.cache_ttl, 0 = never),
    the metadata pool, the default data pool (if cfg.data_pool is known), the
    expired cache entry, and (with cfg.mds_dump_inode and a known `rank`) the
    MDS itself (at most one query per cfg.mds_dump_inode_interval seconds, sleeping
    as needed); cheapest and least MDS-intrusive first. Successful lookups are
    stored in `cache` and set stats["dirty"].

    Within a run, each inode is looked up in rados at most once (stats["seen"]),
    and each MDS rank is asked about it at most once (stats["mds_tried"]): only
    the rank that has the inode cached can answer, and ops on one inode can
    come from several ranks."""
    if int(inode_hex, 16) == ROOT_INO:
        return "/", False  # the root has no backtrace: it has no parent
    key = inode_cache_key(cfg, inode_hex)
    if (seen := stats["seen"].get(key)) is None:
        seen = stats["seen"][key] = _lookup_inode(key, inode_hex, cfg, cache, stats)
    tried = stats["mds_tried"].setdefault(key, set())
    if (
        seen[0] is None
        and cfg.mds_dump_inode
        and rank is not None
        and rank not in tried
    ):
        tried.add(rank)
        # Rate-limit `dump inode`: each one competes with clients for the MDS lock.
        wait = stats["mds_last_query"] + cfg.mds_dump_inode_interval - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        stats["mds_last_query"] = time.monotonic()
        stats["mds_queries"] += 1
        if (path := _mds_inode_path(inode_hex, rank)) is not None:
            cache[key] = {"path": path, "ts": time.time()}
            stats["dirty"] = True
            seen = stats["seen"][key] = (path, False)
    return seen


def _lookup_inode(key, inode_hex, cfg, cache, stats):
    """resolve_inode's cache and rados lookup, without the MDS; same return value.
    A path found in rados is stored in `cache` and sets stats["dirty"]."""
    entry = cache.get(key)
    old_path = entry.get("path") if isinstance(entry, dict) else None
    if old_path is not None:
        ts = entry.get("ts")
        if ts is not None and (cfg.cache_ttl == 0 or time.time() - ts < cfg.cache_ttl):
            return old_path, False
    path = _rados_inode_path(inode_hex, cfg.meta_pool)
    if path is None and cfg.data_pool is not None:
        path = _rados_inode_path(inode_hex, cfg.data_pool)
    if path is None and old_path is not None:
        # Left as is in `cache`, so it stays expired and the next run re-checks it.
        return old_path, True
    if path is not None:
        cache[key] = {"path": path, "ts": time.time()}
        stats["dirty"] = True
    return path, False


def extract_ops(data):
    """Extract the ops list from any dump_* output shape."""
    if isinstance(data, list):
        return data
    if "ops" in data:
        return data["ops"]
    # Fallback: find any list of dicts with a 'description' key.
    for v in data.values():
        if (
            isinstance(v, list)
            and v
            and isinstance(v[0], dict)
            and "description" in v[0]
        ):
            return v
    return []


def has_finished_ops(dump):
    """Return False if `dump` is from dump_ops_in_flight or dump_blocked_ops.

    A dump of unknown origin, e.g. a bare list of ops, counts as finished."""
    return "num_ops" not in dump and "num_blocked_ops" not in dump


def fmt_cache_age(secs):
    secs = int(secs)
    mins, secs = divmod(secs, 60)
    if mins == 0:
        return f"{secs}s"
    hours, mins = divmod(mins, 60)
    if hours == 0:
        return f"{mins}m{secs}s"
    days, hours = divmod(hours, 24)
    if days == 0:
        return f"{hours}h{mins}m"
    return f"{days}d{hours}h"


def fmt_flag(flag):
    return flag.removeprefix("submit entry: ")


@functools.cache
def _client_host(ip):
    """Return the short hostname `ip` resolves to via reverse DNS, else `ip`."""
    try:
        return socket.gethostbyaddr(ip)[0].split(".")[0]
    except OSError:
        return ip


def _filelock_info(args):
    """Describe a setfilelock request, e.g. "flock exclusive blocking pid=123";
    "?" if `args` doesn't parse.

    pid is the requesting process on the client. Codes missing from
    FILELOCK_RULES or FILELOCK_TYPES are shown as "rule=N" or "type=N"."""
    if not (m := FILELOCK_RE.match(args)):
        return "?"
    words = [
        FILELOCK_RULES.get(m["rule"], f"rule={m['rule']}"),
        FILELOCK_TYPES.get(m["type"], f"type={m['type']}"),
    ]
    if m["type"] != FILELOCK_UNLOCK:  # an unlock never waits
        words.append("nonblocking" if m["wait"] == "0" else "blocking")
    return " ".join([*words, f"pid={m['pid']}"])


def extra_info(action, args):
    """Return the extra_info column for a client op: its action-specific fields.

    setfilelock: see _filelock_info. getattr: the requested caps, e.g.
    "pAsLsXsFs". setattr: the attributes being changed, e.g. "mode=0100644
    size=0", or "-" if the description lists none. Other actions: "n/a" if they
    have no such fields, "not-implemented" if they do."""
    if action == "setfilelock":
        return _filelock_info(args)
    if action == "getattr":
        return args.split()[0]
    if action == "setattr":
        return SETATTR_RE.match(args)[0].strip() or "-"
    # Ceph versions after Quincy list owner_uid/owner_gid for ops that create an inode.
    if action == "getfilelock" or args.startswith("owner_uid="):
        return "not-implemented"
    return "n/a"


def op_row(op, rank, clients, inode_cache, cfg, ldap, cache_stats):
    """Return one op's cells, in COLUMNS order; `rank` is its MDS rank, or "?".

    The path column is the op's inode resolved to a path (or "(unresolved)"),
    followed by "/name" for an entry in that directory, or " [xattr name]" for
    an xattr op; STALE_MARK follows a path from an expired cache entry. An op
    whose description doesn't parse gets a shorter row: the raw description and
    other details follow the age as one free-text cell. Internal ops have
    no client, host, ids or inode: "-" fills those, and the client column shows the
    issuing MDS's reqid; their extra_info is "n/a"."""
    rank_str = str(rank)
    desc = op.get("description", "")
    m = DESC_RE.match(desc)

    initiated = op.get("initiated_at", "")
    # initiated_at format: 2026-06-22T15:00:07.344809+0000; [11:23] = HH:MM:SS.mmm
    time_str = initiated[11:23] if len(initiated) >= 23 else (initiated or "?")

    dur_str = fmt_dur(op.get("duration", 0))
    age_str = fmt_dur(op.get("age", 0))

    td = op.get("type_data", {})
    flag = fmt_flag(td.get("flag_point", "?"))
    op_type = td.get("op_type", "?")

    if not m and (im := INTERNAL_RE.match(desc)):
        return (
            rank_str,
            time_str,
            dur_str,
            age_str,
            op_type,
            im["action"],
            flag,
            "-",
            "-",
            im["reqid"],
            "-",
            "n/a",
            "-",
            "-",
        )
    if not m:
        return (
            rank_str,
            time_str,
            dur_str,
            age_str,
            f"{op_type}  {flag}  [unparseable: {desc}]",
        )

    g = m.groupdict()
    action = g["action"]
    client_id = int(g["client_id"])
    uid_num = g.get("uid") or "?"
    gid_num = g.get("gid") or "?"
    args = g["args"]

    ci = clients.get(client_id, {})
    # Not the client-reported hostname: it can be wrong, e.g. "localhost".
    host = _client_host(ci["ip"]) if ci.get("ip") else "?"

    # LDAP name if found, else the number.
    uid_str = (ldap and uid_num != "?" and ldap.resolve_uid(uid_num)) or uid_num
    gid_str = (ldap and gid_num != "?" and ldap.resolve_gid(gid_num)) or gid_num

    im = INODE_ARGS_RE.search(args)
    if im:
        inode_str = im.group(1)
        filename = im.group(2)
        if filename is None:
            # space-separated token after inode (readdir's frag, an xattr op's name)
            rest = args[im.end() :].split()
            filename = rest[0] if rest else None
        inode_path, stale = (
            resolve_inode(
                inode_str, None if rank == "?" else rank, cfg, inode_cache, cache_stats
            )
            if cfg.resolve
            else (None, False)
        )
        inode_path = inode_path or "(unresolved)"
        mark = STALE_MARK if stale else ""
        if filename and action in XATTR_ACTIONS:
            path = f"{inode_path}{mark} [xattr {filename}]"
        elif filename:
            path = f"{inode_path.rstrip('/')}/{filename}{mark}"
        else:
            path = f"{inode_path}{mark}"
    else:
        inode_str = "?"
        path = args

    return (
        rank_str,
        time_str,
        dur_str,
        age_str,
        op_type,
        action,
        flag,
        uid_str,
        gid_str,
        str(client_id),
        host,
        extra_info(action, args),
        inode_str,
        path,
    )


def dynamic_widths(rows):
    """Return the width of each column's longest cell or title, given op_row() rows.

    A row's last cell is not counted: format_row() doesn't pad it."""
    widths = [len(title) for title in COLUMNS]
    for row in rows:
        for i, cell in enumerate(row[:-1]):
            widths[i] = max(widths[i], len(cell))
    return widths


def format_row(row, widths, show_age=True):
    """Format an op_row() row or the titles, padding all cells but the last.

    The age cell is left out unless `show_age`."""
    cells = [
        cell.rjust(width) if title in RIGHT_ALIGNED else cell.ljust(width)
        for cell, title, width in zip(row[:-1], COLUMNS, widths)
        if show_age or title != "age"
    ]
    return "  ".join([*cells, row[-1]])


def main():
    ap = argparse.ArgumentParser(
        description="Human-friendly display of CephFS MDS dump_* ops. "
        "By default, queries all active MDS ranks live.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    ap.add_argument(
        "op_type",
        nargs="?",
        choices=OP_TYPES,
        default=None,
        help="Which MDS op dump to query live; required unless --json-file is given",
    )
    ap.add_argument(
        "--json-file",
        metavar="FILE",
        help="Read ops JSON from this file (e.g. saved output of a dump_* "
        "command) instead of querying the MDS live",
    )
    ap.add_argument(
        "--mds-rank",
        type=int,
        default=None,
        metavar="RANK",
        help="Query only this MDS rank instead of all active ranks. Default: "
        "auto-detect and query every active rank live (via `ceph fs status`), "
        "tagging each op with its rank. With --json-file: the rank the dump "
        "came from (shown as '?' if not given), also used for client-ls and "
        "--mds-dump-inode lookups; client-ls then defaults to rank 0",
    )

    ap.add_argument(
        "--dynamic-widths",
        action="store_true",
        help="Fit column widths to the longest values, keeping every row aligned "
        "with the header. Prints nothing until all ops are processed",
    )

    client_group = ap.add_argument_group(
        "client identification",
        "Map client IDs in ops to hostnames, by "
        "reverse DNS of the client's IP; an IP that doesn't resolve is shown as is.",
    )
    client_group.add_argument(
        "--client-ls",
        metavar="FILE",
        nargs="+",
        help='JSON file(s) from "ceph tell mds.N client ls"; '
        "if omitted, queries mds.MDS_RANK live",
    )
    client_group.add_argument(
        "--client-cache-ttl",
        type=int,
        default=600,
        metavar="SECONDS",
        help="Reuse the last `client ls` result for up to SECONDS seconds "
        "instead of querying the MDS live every run; trades staleness "
        "(a client that connected after the snapshot was taken -- possibly "
        "the one generating the op you're inspecting -- shows up with "
        '"?" as its host) for less client-ls load on the MDS. '
        "0 disables caching (always query live). Ignored when "
        "--client-ls is given",
    )
    client_group.add_argument(
        "--client-cache-file",
        default=None,
        metavar="PATH",
        help="Cache file to use with --client-cache-ttl (default: a fixed "
        "path under --inode-cache-dir, chosen based on --mds-rank)",
    )

    inode_group = ap.add_argument_group(
        "inode resolution", "Resolve op target inodes to filesystem paths."
    )
    inode_group.add_argument(
        "--no-resolve-inodes",
        action="store_true",
        help="Skip inode-to-path resolution (faster, shows raw inode hex)",
    )
    inode_group.add_argument(
        "--meta-pool",
        default="cephfs.default.meta",
        help="CephFS metadata pool, read for directory backtraces",
    )
    inode_group.add_argument(
        "--data-pool",
        default=None,
        help="CephFS default (first) data pool, read for file backtraces. "
        "Default: looked up (`ceph fs ls`) as that of the filesystem whose "
        "metadata pool is --meta-pool",
    )
    inode_group.add_argument(
        "--mds-dump-inode",
        action="store_true",
        help="Ask the op's MDS rank (`dump inode`) for inodes whose backtrace "
        "isn't in rados yet (e.g. recently created). Off by default: it loads "
        f"busy MDSs and can crash them; needs {ACK_DUMP_INODE}",
    )
    inode_group.add_argument(
        ACK_DUMP_INODE,
        action="store_true",
        help="Required with --mds-dump-inode. Before Ceph v20.0.0 (no Quincy, "
        "Reef or Squid release has the fix), the MDS crashes on an assert "
        "(ceph_assert(_raw) in buffer.cc) when `dump inode` reaches an inode "
        'with an xattr that has an empty value, such as security.selinux="", '
        "which is common on some filesystems. The crashed rank fails over, and its "
        "recovery can take other busy ranks down with it. Upstream fix: commit "
        "706eb26f560, tracker 68243. Even without such xattrs, frequent "
        "`dump inode` queries, or ones to a busy MDS or one in a bad state, are "
        "suspected (not confirmed) to be able to crash it",
    )
    inode_group.add_argument(
        "--mds-dump-inode-interval",
        type=float,
        default=1.0,
        metavar="SECONDS",
        help="With --mds-dump-inode: minimum seconds between `dump inode` "
        "queries, to limit the load on the MDS; 0 = no limit",
    )
    inode_group.add_argument(
        "--no-inode-cache",
        action="store_true",
        help="Do not read or write the on-disk inode-to-path cache; "
        "always look inodes up (still avoids "
        "looking up the same inode twice within one run)",
    )
    inode_group.add_argument(
        "--inode-cache-ttl",
        type=int,
        default=3600,
        metavar="SECONDS",
        help="How long a cached inode-to-path lookup stays valid "
        "before being looked up again; "
        "0 = never expires",
    )
    inode_group.add_argument(
        "--inode-cache-dir",
        metavar="DIR",
        default=default_inode_cache_dir(),
        help="Directory for on-disk inode-to-path cache files; one file "
        "per cluster (named by the cluster's fsid), so it's always "
        "safe to share this directory across clusters",
    )

    ldap_group = ap.add_argument_group(
        "LDAP UID/GID resolution",
        "Off by default: activates only when --ldap-server and --ldap-base "
        "are both given, and even then only if the ldap3 package or the "
        "ldapsearch command is available; otherwise UID/GID are shown as "
        "plain numbers.",
    )
    ldap_group.add_argument(
        "--ldap-server",
        default=None,
        metavar="URL",
        help="LDAP server URL for UID/GID resolution (e.g. "
        "ldaps://ldap.example.com); UID/GID resolution is disabled unless "
        "this and --ldap-base are both given",
    )
    ldap_group.add_argument(
        "--ldap-base",
        default=None,
        metavar="DN",
        help="LDAP search base for UID lookup (posixAccount), e.g. "
        "ou=People,dc=example,dc=com; UID/GID resolution is disabled "
        "unless this and --ldap-server are both given",
    )
    ldap_group.add_argument(
        "--ldap-group-base",
        default=None,
        metavar="DN",
        help="LDAP search base for GID lookup (posixGroup); "
        "defaults to --ldap-base with ou=People replaced by ou=Group",
    )
    args = ap.parse_args()
    # --client-ls takes 1+ files, so `--client-ls a.json dump_blocked_ops` swallows op_type.
    if (
        args.op_type is None
        and args.client_ls
        and len(args.client_ls) > 1
        and args.client_ls[-1] in OP_TYPES
    ):
        args.op_type = args.client_ls.pop()
    if args.mds_dump_inode and args.no_resolve_inodes:
        ap.error("--mds-dump-inode has no effect with --no-resolve-inodes")
    if args.mds_dump_inode and not args.yes_i_know_mds_dump_inode_may_cause_mds_crashes:
        ap.error(f"--mds-dump-inode needs {ACK_DUMP_INODE}: see its --help")
    if args.yes_i_know_mds_dump_inode_may_cause_mds_crashes and not args.mds_dump_inode:
        ap.error(f"{ACK_DUMP_INODE} has no effect without --mds-dump-inode")
    if args.mds_dump_inode_interval < 0:
        ap.error("--mds-dump-inode-interval must be non-negative")

    data = None
    if args.json_file:
        if args.op_type:
            ap.error("op_type is ignored when --json-file is given")
        if args.mds_dump_inode and args.mds_rank is None:
            ap.error("--mds-dump-inode with --json-file needs --mds-rank")
        with open(args.json_file, errors="replace") as f:
            data = json.load(f)
    elif not args.op_type:
        ap.error("op_type is required unless --json-file is given")

    if data is not None:
        # A file's dump has no discoverable rank of origin: only --mds-rank
        # says where it came from. Without it, client ls still needs some rank.
        ranks = [args.mds_rank if args.mds_rank is not None else 0]
        dump_rank_known = args.mds_rank is not None
    else:
        ranks = [args.mds_rank] if args.mds_rank is not None else get_active_ranks()
        dump_rank_known = True

    if args.client_cache_file and len(ranks) > 1:
        ap.error("--client-cache-file requires a single MDS rank (--mds-rank)")

    cfg = Config(
        meta_pool=args.meta_pool,
        data_pool=args.data_pool,
        mds_dump_inode=args.mds_dump_inode,
        mds_dump_inode_interval=args.mds_dump_inode_interval,
        resolve=not args.no_resolve_inodes,
        cache_enabled=not args.no_inode_cache,
        cache_ttl=args.inode_cache_ttl,
        cache_dir=args.inode_cache_dir,
    )

    ldap = None
    if args.ldap_server and args.ldap_base:
        if _LDAP3_AVAILABLE or _LDAPSEARCH:
            group_base = args.ldap_group_base or args.ldap_base.replace(
                "ou=People,", "ou=Group,", 1
            )
            ldap = LdapResolver(args.ldap_server, args.ldap_base, group_base)
        else:
            print(
                "note: neither ldap3 nor ldapsearch is available, so UID/GID "
                "will be shown as plain numbers",
                file=sys.stderr,
            )

    # The ops dump(s) (if live), client ls (one query per rank -- sessions are
    # per-rank), `ceph fsid`, `ceph fs ls` and the LDAP bind are independent I/O calls; run
    # them concurrently, not back-to-back.
    with concurrent.futures.ThreadPoolExecutor() as pool:
        ops_futures = (
            {
                r: pool.submit(query_mds_dump, args.op_type, r, len(ranks) == 1)
                for r in ranks
            }
            if data is None
            else {}
        )
        if args.client_ls:
            clients_futures = {
                None: pool.submit(
                    load_client_ls_cached,
                    args.client_ls,
                    ranks[0],
                    args.client_cache_ttl,
                    args.client_cache_file,
                    cfg.cache_dir,
                )
            }
        else:
            clients_futures = {
                r: pool.submit(
                    load_client_ls_cached,
                    None,
                    r,
                    args.client_cache_ttl,
                    args.client_cache_file,
                    cfg.cache_dir,
                )
                for r in ranks
            }
        fsid_future = (
            pool.submit(get_fsid) if cfg.resolve and cfg.cache_enabled else None
        )
        data_pool_future = (
            pool.submit(default_data_pool, cfg.meta_pool)
            if cfg.resolve and cfg.data_pool is None
            else None
        )
        if ldap and _LDAP3_AVAILABLE:
            pool.submit(ldap._ensure_conn)

        # Grouped by rank in `ranks` order (ascending); a rank that failed
        # (multi-rank live query only -- single-rank failures are fatal) is
        # simply missing, not interleaved with the others' ops.
        dumps_by_rank = {}
        if data is None:
            for r, fut in ops_futures.items():
                result = fut.result()
                if result is not None:
                    dumps_by_rank[r] = result
            if not dumps_by_rank:
                print("error: failed to query ops from all MDS ranks", file=sys.stderr)
                return 1
        else:
            dumps_by_rank[ranks[0]] = data

        clients = {}
        client_cache_notes = []
        for fut in clients_futures.values():
            c, client_cache_info = fut.result()
            clients.update(c)
            if client_cache_info is not None:
                client_cache_notes.append(client_cache_info)

        if data_pool_future is not None:
            cfg.data_pool = data_pool_future.result()
            if cfg.data_pool is None:
                print(
                    "warning: couldn't find the default data pool of the filesystem "
                    f"with metadata pool {cfg.meta_pool} (`ceph fs ls`); file inodes "
                    "won't resolve (see --data-pool)",
                    file=sys.stderr,
                )

        cache_file = None
        inode_cache = {}
        cache_age = None
        if fsid_future is not None:
            fsid = fsid_future.result()
            if fsid is None:
                print(
                    "warning: could not determine cluster fsid (`ceph fsid` failed); "
                    "not using the on-disk inode cache for this run",
                    file=sys.stderr,
                )
            else:
                cache_file = inode_cache_file(cfg.cache_dir, fsid)
                inode_cache, cache_age = load_inode_cache(cache_file)

    ops = [
        (r if dump_rank_known else "?", op)
        for r, dump in dumps_by_rank.items()
        for op in extract_ops(dump)
    ]
    if not ops:
        print("No ops found in input.", file=sys.stderr)
        return 1

    cache_stats = {
        "dirty": False,
        "mds_queries": 0,
        "mds_last_query": float("-inf"),  # time.monotonic() of the last one
        "seen": {},
        "mds_tried": {},
    }
    # Lazy: by default each row is printed as soon as its inode is resolved.
    rows = (
        op_row(op, rank, clients, inode_cache, cfg, ldap, cache_stats)
        for rank, op in ops
    )
    widths = COLUMNS.values()
    if args.dynamic_widths:
        rows = list(rows)
        widths = dynamic_widths(rows)
    show_age = any(has_finished_ops(dump) for dump in dumps_by_rank.values())
    print(format_row(tuple(COLUMNS), widths, show_age))
    for row in rows:
        print(format_row(row, widths, show_age))

    if cache_file is not None and cache_stats["dirty"]:
        save_inode_cache(cache_file, inode_cache)
    any_stale = any(stale for _, stale in cache_stats["seen"].values())
    unresolved = sum(path is None for path, _ in cache_stats["seen"].values())
    hint_mds = unresolved and not cfg.mds_dump_inode
    if (
        cache_age is not None
        or client_cache_notes
        or cache_stats["mds_queries"]
        or any_stale
        or hint_mds
    ):
        print(file=sys.stderr)
    if hint_mds:
        print(
            f"(hint: {unresolved} inode(s) unresolved, typically because they were "
            "created or renamed too recently for their backtrace to be in rados. "
            "--mds-dump-inode asks the MDS instead"
            + (
                ", with --mds-rank naming the dump's rank"
                if not dump_rank_known
                else ""
            )
            + ", but before Ceph v20 `dump inode` crashes the MDS on inodes with an "
            f"empty-valued xattr: see {ACK_DUMP_INODE})",
            file=sys.stderr,
        )
    if any_stale:
        print(
            f"({STALE_MARK.strip()}: path from an expired inode cache entry that rados "
            "couldn't re-confirm; the inode may have been renamed or deleted)",
            file=sys.stderr,
        )
    if cache_stats["mds_queries"]:
        print(
            f"(MDS dump inode queries: {cache_stats['mds_queries']})", file=sys.stderr
        )
    if cache_age is not None:
        print(
            f"(inode cache: {cache_file}, age {fmt_cache_age(cache_age)})",
            file=sys.stderr,
        )
    for client_cache_path, client_cache_age in client_cache_notes:
        print(
            f"(client ls cache: {client_cache_path}, age {fmt_cache_age(client_cache_age)})",
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
