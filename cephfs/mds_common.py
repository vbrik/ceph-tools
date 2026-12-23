# SPDX-License-Identifier: MIT
"""Helpers shared by the CephFS MDS tools in this directory.

Scripts run in place import this module from their own directory, which
Python puts first on `sys.path`.
"""

import json
import re
import subprocess
import sys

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

# MDS-internal ops, e.g. "internal op fragmentdir:mds.0:2"; reqid is the
# issuing rank and its op number.
INTERNAL_RE = re.compile(r"^internal op (?P<action>\S+):(?P<reqid>mds\.\d+:\d+)$")


# Seconds to wait for `ceph tell mds.N dump_*` / `client ls`. Without it, one
# stuck MDS rank (the kind you're likely inspecting) would hang the whole run.
MDS_TELL_TIMEOUT = 30


def mds_tell(target, args, fatal=True, timeout=MDS_TELL_TIMEOUT):
    """Live `ceph tell mds.TARGET ARGS... --format=json`; returns the parsed JSON.

    TARGET is whatever follows `mds.`: a rank (`0`) or `<fs>:<rank>`. On
    failure or timeout, prints "error: ..." and exits 1 if `fatal`; otherwise
    prints "warning: ..." and returns None, so a caller querying several ranks
    can go on without the one that failed."""
    what = f"ceph tell mds.{target} {' '.join(args)}"
    try:
        r = subprocess.run(
            ["ceph", "tell", f"mds.{target}", *args, "--format=json"],
            capture_output=True,
            text=True,
            errors="replace",  # Ceph emits non-UTF-8 file names as raw bytes
            check=False,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        r = None
    if r is None:
        err = f"no answer within {timeout}s"
    elif r.returncode != 0:
        err = r.stderr.strip()
    else:
        try:
            return json.loads(r.stdout)
        except json.JSONDecodeError:
            # 17.2.5 answers some failures ("directory inode not in cache") with
            # success, no JSON, and the reason on stderr.
            err = r.stderr.strip() or "answer is not JSON"
    print(f"{'error' if fatal else 'warning'}: {what} failed: {err}", file=sys.stderr)
    if fatal:
        sys.exit(1)
    return None


def get_active_ranks(fs=None):
    """Return the sorted list of currently active MDS ranks, via `ceph fs status`.

    Only "active" ranks are included (not standby, standby-replay, etc.): those
    are the ones that actually serve client requests and thus have op dumps
    worth showing. With `fs`, only that filesystem's ranks."""
    r = subprocess.run(
        ["ceph", "fs", "status", *([fs] if fs else []), "--format=json"],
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


def query_client_ls_live(mds_rank, client_id=None):
    """Live `ceph tell mds.X client ls` query. Returns None (with a warning)
    on failure -- unlike query_mds_dump, this is never fatal: the ops
    display just falls back to showing raw client IDs. `client_id` asks for
    that one session only (`client ls id=N`), much less output on a busy rank."""
    try:
        r = subprocess.run(
            [
                "ceph",
                "tell",
                f"mds.{mds_rank}",
                "client",
                "ls",
                *([f"id={client_id}"] if client_id is not None else []),
                "--format=json",
            ],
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


def fmt_dur(secs):
    if secs >= 4294967295:  # 0xFFFFFFFF: Ceph sentinel for uninitialized age
        return "?"
    # Pick the unit after rounding, so 59.96 shows as 1m0s, not 60.0s.
    if round(secs * 1000) < 1000:
        return f"{secs * 1000:.0f}ms"
    if round(secs, 1) < 60:
        return f"{secs:.1f}s"
    mins, s = divmod(round(secs), 60)
    if mins < 60:
        return f"{mins}m{s}s"
    return f"{mins // 60}h{mins % 60}m"
