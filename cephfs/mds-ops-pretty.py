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
"""

import argparse
import concurrent.futures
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

try:
    import ldap3 as _ldap3

    _LDAP3_AVAILABLE = True
except ImportError:
    _LDAP3_AVAILABLE = False

_LDAPSEARCH = shutil.which("ldapsearch")

# Parses the description field common to all MDS op types.
# Examples:
#   client_request(client.841441635:9658931 create #0x2017150963a/file.xml
#                  2026-06-22T15:00:07.343938+0000 ASYNC caller_uid=55536, caller_gid=55536{...})
#   client_request(client.X:N getattr AsXsFs #0x2008420f04a 2026-06-23T... caller_uid=...)
#   client_request(client.X:N setattr size=0 mtime=2026-06-23T... #0x20171763dce 2026-06-23T... caller_uid=...)
#   client_request(client.X:N getattr pAsLsXsFs #0x10 2026-06-23T... FWD=1 RETRY=2 caller_uid=...)
# The number of tokens between action and timestamp varies by op type, so we capture them as
# a single blob (args) and search for the inode within it.
DESC_RE = re.compile(
    r"^(?P<op_type>\w+)\("
    r"client\.(?P<client_id>\d+):\d+\s+"
    r"(?P<action>\S+)\s+"
    r"(?P<args>.+?)"
    r"\s+\d{4}-\d{2}-\d{2}T\S+"
    r"(?:\s+[A-Z_]+(?:=\d+)?)*"  # FWD=n, RETRY=n, ASYNC, REPLAY, QUEUED_FOR_REPLAY
    r"(?:\s+caller_uid=(?P<uid>\d+),\s*caller_gid=(?P<gid>\d+))?"
)

# Finds #0xINODE or #0xINODE/filename anywhere within the args blob. Usually
# INODE is the parent directory and filename an entry in it, but see XATTR_ACTIONS.
# Ceph prints names raw, so a name runs to the second path (" #0x...", as in
# rename) or the end of args, which stops before the timestamp; it may hold spaces.
INODE_ARGS_RE = re.compile(r"#(0x[0-9a-f]+)(?:/(.+?)(?= #0x|$))?")

# Actions whose #0xINODE is the target inode itself, followed after a space
# (not a slash) by an xattr name, e.g.
#   client_request(client.X:N setxattr #0x20178cb0dd9 user.XrdCks.adler32 ...)
XATTR_ACTIONS = frozenset({"setxattr", "rmxattr", "getvxattr"})

# MDS-internal ops, e.g. "internal op fragmentdir:mds.0:2"; reqid is the
# issuing rank and its op number.
INTERNAL_RE = re.compile(r"^internal op (?P<action>\S+):(?P<reqid>mds\.\d+:\d+)$")

# Column widths for fixed-width fields.
_W_RANK = 4  # MDS rank, or "?" when the source dump's rank is unknown
_W_TIME = 12  # HH:MM:SS.mmm
_W_DUR = 7  # e.g. 1.685s, 559ms
_W_AGE = 7
_W_TYPE = 14  # client_request
_W_ACT = 11  # create, lookup, fragmentdir, ...
_W_FLAG = 20  # minimum; longer flag points are shown whole and push the row right
_W_ID = 12  # uid/gid: wide enough for a username or group name
_W_CLIENT = 40  # client_id (ip, short-hostname)
_W_INODE = 14  # 0x + up to 12 hex digits

OP_TYPES = ("dump_blocked_ops", "dump_historic_ops", "dump_ops_in_flight")

HEADER = (
    f"{'rank':<{_W_RANK}}"
    f"  {'time':<{_W_TIME}}"
    f"  {'dur':>{_W_DUR}}"
    f"  {'age':>{_W_AGE}}"
    f"  {'type':<{_W_TYPE}}"
    f"  {'action':<{_W_ACT}}"
    f"  {'flag_point':<{_W_FLAG}}"
    f"  {'uid':<{_W_ID}}"
    f"  {'gid':<{_W_ID}}"
    f"  {'client (ip, hostname)':<{_W_CLIENT}}"
    f"  {'inode':<{_W_INODE}}"
    f"  path"
)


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


# Seconds to wait for `ceph tell mds.N dump_*` / `client ls`. Without it, one
# stuck MDS rank (the kind you're likely inspecting) would hang the whole run.
MDS_TELL_TIMEOUT = 30


def query_mds_dump(op_type, mds_rank, fatal=True):
    """Live `ceph tell mds.X dump_*` query. When only one rank is being queried,
    failure is fatal: there's no meaningful fallback when the ops data itself is
    unavailable. When querying multiple ranks, pass fatal=False so one rank's
    failure (or timeout) doesn't take down the whole run; the caller gets None
    back and can warn and continue."""
    try:
        r = subprocess.run(
            ["ceph", "tell", f"mds.{mds_rank}", op_type, "--format=json"],
            capture_output=True,
            text=True,
            errors="replace",  # Ceph emits non-UTF-8 file names as raw bytes
            check=False,
            timeout=MDS_TELL_TIMEOUT,
        )
    except subprocess.TimeoutExpired:
        r = None
    if r is None or r.returncode != 0:
        err = r.stderr.strip() if r else f"no answer within {MDS_TELL_TIMEOUT}s"
        print(
            f"{'error' if fatal else 'warning'}: ceph tell mds.{mds_rank} {op_type} "
            f"failed: {err}",
            file=sys.stderr,
        )
        if fatal:
            sys.exit(1)
        return None
    return json.loads(r.stdout)


def get_active_ranks():
    """Return the sorted list of currently active MDS ranks, via `ceph fs status`.

    Only "active" ranks are included (not standby, standby-replay, etc.): those
    are the ones that actually serve client requests and thus have op dumps
    worth showing."""
    r = subprocess.run(
        ["ceph", "fs", "status", "--format=json"],
        capture_output=True,
        text=True,
        check=False,
    )
    if r.returncode != 0:
        print(f"error: ceph fs status failed: {r.stderr.strip()}", file=sys.stderr)
        sys.exit(1)
    try:
        data = json.loads(r.stdout)
    except json.JSONDecodeError as exc:
        print(f"error: could not parse `ceph fs status` output: {exc}", file=sys.stderr)
        sys.exit(1)
    ranks = sorted(
        entry["rank"]
        for entry in data.get("mdsmap", [])
        if entry.get("state") == "active"
    )
    if not ranks:
        print("error: no active MDS ranks found", file=sys.stderr)
        sys.exit(1)
    return ranks


def _parse_client_records(records):
    clients = {}
    for c in records:
        cid = c.get("id")
        if cid is None:
            continue
        addr = c.get("entity", {}).get("addr", {}).get("addr", "")
        ip = addr.split(":")[0] if addr else ""
        hostname = c.get("client_metadata", {}).get("hostname", "")
        clients[cid] = {"ip": ip, "hostname": hostname}
    return clients


def load_client_ls(files):
    """Return dict of client_id (int) -> {ip, hostname} from saved `client ls` JSON file(s)."""
    records = []
    for path in files:
        with open(path, errors="replace") as f:  # client metadata may not be UTF-8
            records.extend(json.load(f))
    return _parse_client_records(records)


def query_client_ls_live(mds_rank):
    """Live `ceph tell mds.X client ls` query. Returns None (with a warning)
    on failure -- unlike query_mds_dump, this is never fatal: the ops
    display just falls back to showing raw client IDs."""
    try:
        r = subprocess.run(
            ["ceph", "tell", f"mds.{mds_rank}", "client", "ls", "--format=json"],
            capture_output=True,
            text=True,
            errors="replace",  # client metadata (e.g. mount root) may not be UTF-8
            check=False,
            timeout=MDS_TELL_TIMEOUT,  # client ls needs the MDS lock, so a stuck MDS hangs it
        )
    # OSError: e.g. no `ceph` where a --json-file is replayed
    except (OSError, subprocess.TimeoutExpired) as exc:
        print(
            f"warning: ceph tell mds.{mds_rank} client ls failed: {exc}",
            file=sys.stderr,
        )
        return None
    if r.returncode != 0:
        print(
            f"warning: ceph tell mds.{mds_rank} client ls failed: {r.stderr.strip()}",
            file=sys.stderr,
        )
        return None
    return _parse_client_records(json.loads(r.stdout))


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
    will show up with numeric/blank fields instead of hostname/IP. Enabled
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


# Appended to a path from an expired cache entry that rados couldn't re-confirm.
STALE_MARK = " (stale)"

# Seconds before a single inode lookup counts as a miss. Without it, an
# inactive PG or an MDS stuck holding its lock would hang the whole run.
LOOKUP_TIMEOUT = 10

# CephFS base inodes: the root, and each rank's private MDS directory (holding
# its stray directories, where unlinked but still open or unpurged inodes live).
ROOT_INO = 0x1
MDSDIR_INO_OFFSET, MDSDIR_INO_END = 0x100, 0x200


def _run_lookup(cmd, **kwargs):
    """Run one lookup command; return its CompletedProcess, or None on timeout
    or if it can't be run (e.g. no Ceph CLIs where a --json-file is replayed)."""
    try:
        return subprocess.run(
            cmd, capture_output=True, check=False, timeout=LOOKUP_TIMEOUT, **kwargs
        )
    except (subprocess.TimeoutExpired, OSError):
        return None


def _rados_inode_path(inode_hex, pool):
    """Resolve an inode via the backtrace (`parent` xattr) on its first object in `pool`.

    Directory backtraces live in the metadata pool, file backtraces in the
    default data pool. Both are written lazily (when the MDS journal segment is
    trimmed), so a recently created or renamed inode has none yet, or a stale one.

    Returns an absolute path, or `~mdsN/strayM/...` for an inode in rank N's
    stray directory; None if there's no backtrace, a command fails or times
    out, or the backtrace leads to neither the root nor an MDS directory."""
    ino = inode_hex[2:]  # strip 0x
    r = _run_lookup(["rados", "-p", pool, "getxattr", f"{ino}.00000000", "parent"])
    if r is None or r.returncode != 0:
        return None
    dec = _run_lookup(
        [
            "ceph-dencoder",
            "type",
            "inode_backtrace_t",
            "import",
            "-",
            "decode",
            "dump_json",
        ],
        input=r.stdout,
    )
    if dec is None or dec.returncode != 0:
        return None
    try:
        # A backtrace's names are raw bytes, which needn't be UTF-8.
        ancestors = json.loads(dec.stdout.decode(errors="replace")).get("ancestors")
    except json.JSONDecodeError:
        return None
    if not ancestors:
        return None
    # Ancestors run from the inode's own dentry up to one in a base inode.
    rel = "/".join(a["dname"] for a in reversed(ancestors))
    top = ancestors[-1]["dirino"]
    if top == ROOT_INO:
        return f"/{rel}"
    if MDSDIR_INO_OFFSET <= top < MDSDIR_INO_END:
        return f"~mds{top - MDSDIR_INO_OFFSET}/{rel}"  # how `dump inode` shows it
    return None


def _mds_inode_path(inode_hex, rank):
    """Resolve an inode from the MDS cache via `ceph tell mds.RANK dump inode`.

    Sees inodes not yet flushed to rados, but only on the rank that has the
    inode cached; any other rank (or an evicted inode) answers with a non-JSON
    error. Last resort: admin commands contend with client requests for the
    MDS lock, and `dump inode` is reputed to occasionally crash the MDS.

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


def fmt_dur(secs):
    if secs >= 4294967295:  # 0xFFFFFFFF: Ceph sentinel for uninitialized age
        return "?"
    # Pick the unit after rounding, so 59.9996 shows as 1m0s, not 60.000s.
    if round(secs * 1000) < 1000:
        return f"{secs * 1000:.0f}ms"
    if round(secs, 3) < 60:
        return f"{secs:.3f}s"
    mins, s = divmod(round(secs), 60)
    if mins < 60:
        return f"{mins}m{s}s"
    return f"{mins // 60}h{mins % 60}m"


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


_rdns_cache = {}


def _short_host(ip, hostname):
    """Return short hostname: strip domain, and resolve 'localhost' via rDNS."""
    short = hostname.split(".")[0] if hostname not in ("", "?") else hostname
    if short == "localhost":
        if ip not in _rdns_cache:
            try:
                _rdns_cache[ip] = socket.gethostbyaddr(ip)[0].split(".")[0]
            except OSError:
                _rdns_cache[ip] = short
        return _rdns_cache[ip]
    return short


def print_op(op, rank, clients, inode_cache, cfg, ldap, cache_stats):
    """Print one op as a row under HEADER; `rank` is the MDS rank it came from, or "?".

    The path column is the op's inode resolved to a path (or "(unresolved)"),
    followed by "/name" for an entry in that directory, or " [xattr name]" for
    an xattr op; STALE_MARK follows a path from an expired cache entry. Ops
    whose description doesn't parse get a raw fallback row. Internal ops have
    no client, ids or inode: "-" fills those, and the client column shows the
    issuing MDS's reqid."""
    rank_str = str(rank)
    desc = op.get("description", "")
    m = DESC_RE.match(desc)

    initiated = op.get("initiated_at", "")
    # initiated_at format: 2026-06-22T15:00:07.344809+0000; [11:23] = HH:MM:SS.mmm
    time_str = initiated[11:23] if len(initiated) >= 23 else (initiated or "?")

    dur_str = fmt_dur(op.get("duration", 0))
    age_str = fmt_dur(op.get("age", 0))

    td = op.get("type_data", {})
    flag = td.get("flag_point", "?")
    op_type = td.get("op_type", "?")

    if not m and (im := INTERNAL_RE.match(desc)):
        print(
            _row(
                rank_str, time_str, dur_str, age_str, op_type, im["action"],
                flag, "-", "-", im["reqid"], "-", "-",
            )
        )
        return
    if not m:
        print(
            f"{rank_str:<{_W_RANK}}  {time_str:<{_W_TIME}}  {dur_str:>{_W_DUR}}  {age_str:>{_W_AGE}}"
            f"  {op_type}  {flag}  [unparseable: {desc}]"
        )
        return

    g = m.groupdict()
    action = g["action"]
    client_id = int(g["client_id"])
    uid_num = g.get("uid") or "?"
    gid_num = g.get("gid") or "?"
    args = g["args"]

    ci = clients.get(client_id, {})
    ip = ci.get("ip") or "?"
    hostname = _short_host(ip, ci.get("hostname") or "?")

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

    print(
        _row(
            rank_str, time_str, dur_str, age_str, op_type, action, flag,
            uid_str, gid_str, f"{client_id} ({ip}, {hostname})", inode_str, path,
        )
    )


def _row(rank, time, dur, age, op_type, action, flag, uid, gid, client, inode, path):
    """One op row, aligned under HEADER."""
    return (
        f"{rank:<{_W_RANK}}"
        f"  {time:<{_W_TIME}}"
        f"  {dur:>{_W_DUR}}"
        f"  {age:>{_W_AGE}}"
        f"  {op_type:<{_W_TYPE}}"
        f"  {action:<{_W_ACT}}"
        f"  {fmt_flag(flag):<{_W_FLAG}}"
        f"  {uid:<{_W_ID}}"
        f"  {gid:<{_W_ID}}"
        f"  {client:<{_W_CLIENT}}"
        f"  {inode:<{_W_INODE}}"
        f"  {path}"
    )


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

    client_group = ap.add_argument_group(
        "client identification", "Map client IDs in ops to IP/hostname."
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
        "numeric/blank fields) for less client-ls load on the MDS. "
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
        "busy MDSs and is reputed to occasionally crash them",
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
    print(HEADER)
    for rank, op in ops:
        print_op(op, rank, clients, inode_cache, cfg, ldap, cache_stats)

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
            + ", but `dump inode` loads the MDS and may crash it: use it sparingly)",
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
