# cephfs-dir-inspect — design

Date: 2026-12-18. Status: approved 2026-12-18; amended 2026-12-18 during
planning (path → inode lookup, see Pipeline step 3).

## Purpose

An incident tool: point it at one CephFS directory that seems stuck and it
says why, from a single `ceph tell mds.X dump tree <dir> 1` taken on the rank
that owns the directory.

It grew out of the 2026-12-16/18 incident on ceph1 (fixture:
`tests/cephfs/test-data/mds-stuck-fragmentdir-ceph1/`). Two directory
splits (`internal op fragmentdir`) hung for ~40 h because 37 file inodes
held auth pins nothing owned. Requests into those directories queued
behind the splits, clients' oldest tid stopped advancing
(`MDS_CLIENT_OLDEST_TID`), and rank 0's journal stopped trimming
(~260 GiB). Finding the pins took a dozen hand-run commands and reading
MDS source. This tool makes that one command.

Success: given the stuck directory from that incident, the tool's first
screen names the 37 unexplained pins, when those files were created, and the
requests waiting on the directory, without stalling the MDS longer than a
few seconds.

## Goals, non-goals, anti-goals

Goals (version 1), in priority order:

1. **Stuck view.** Freezing or frozen dirfrags of the directory, the auth
   pins blocking them, and which of those pins have a visible owner.
2. **Caps view.** Per client: caps being revoked (`pending` ≠ `issued`), and
   locks in a transitional state.
3. **Writers view.** Who has files open for writing (`client_ranges`, write
   caps).
4. Only if cheap from the same dump: **placement** (owning rank, export and
   ephemeral pins, replicas) and **caps per client** totals.

Non-goals: finding suspect directories (the user names one; that is
`mds-ops-pretty.py`'s job); any change to MDS state; looking below depth 1;
other Ceph versions than 17.2.5 (others may work but are not designed for).

Anti-goals, which would make it a failure even if it works:

- **Stalling or crashing the MDS.** The dump is built under the MDS lock with
  no size limit. The tool must never send a `dump tree` without a depth or
  above its size limit.
- **False alarms.** It must not call a pin "leaked": one snapshot can't prove
  a pin is never released. It says "unexplained".
- **Needing a mount.** Incidents are handled from an admin host with the
  `ceph` and `rados` CLIs only.

## Evidence (17.2.5 source and the ceph1 incident)

- **`dump tree` with no depth dumps the whole subtree** (`depth` defaults to
  -1 in `MDSRank::command_dump_tree`). It holds `mds_lock` for the whole dump
  and has no size guard (`dump cache` has one; `dump tree` does not).
- **Depth 1 includes every subdirectory's entries**: `MDCache::dump_tree`
  dumps each child inode with `DUMP_DIRFRAGS`, so a child directory's
  dirfrags and dentries are in the output too.
- **Order:** children first, the directory itself last.
- **Size:** 10k-entry directory of files, rank 0 with 33M inodes cached:
  depth 0 ~20 MB (~2 KB/entry), depth 1 ~66 MB (~6.5 KB/entry) in ~2.5 s.
- **A freezing dirfrag shows `auth_pins: 1`: the freeze's own** (`freeze_dir`
  takes it). It finishes when `auth_pins == 1 && dir_auth_pins == 0`
  (`maybe_finish_freeze`). `dir_auth_pins` counts pins on the dirfrag's
  own dentries and the inodes they link to, not deeper ("we can freeze the
  _dir_ even with nested pins"). **The JSON dump does not include
  `dir_auth_pins`**; it has to be summed from dentry and child-inode
  `auth_pins`, so the stuck view needs depth 1.
- **Who takes auth pins** (`grep auth_pin(` in `src/mds`): requests via
  `MutationImpl::auth_pin` (the object also gets a `request` pin), locks in
  transitional states (`Locker`: `lock->get_parent()->auth_pin(lock)`),
  recovery (`RecoveryQueue`, state `needsrecover`), stray purging
  (`purging`), export (`exporting`, `exportingcaps`), scrub, and fragmenting.
- **Lock dump**: a lock that is `sync` and unlocked is dumped as `{}`.
  Otherwise `state` (e.g. `sync->lock`), `gather_set` (MDS **ranks**, not
  clients), rd/wr/xlock counts, `xlock_by`.
- **Caps:** `client_caps[]` = `{client_id, pending, issued, wanted,
  last_sent}`, cap strings like `pAsLsXsFscr`. No timestamps.
- **`internal op fragmentdir:mds.R:N` does not name its directory.** The
  requests waiting on it do: `#0x<dir ino>/<name>` with flag point
  `failed to authpin, dir is being fragmented`.
- **Entry count without a mount or a dump:** `dirfrag ls <path>` (cheap) lists
  the dirfrags; each is metadata-pool object `<ino hex>.<bits:02x><value:06x>`
  (e.g. `e00000/3` → `100b4b143ea.03e00000`); its omap header is an
  `fnode_t` (274 bytes) whose `fragstat.num_files + num_subdirs` matched the
  omap key count exactly. 50 headers: 4 s with one `ceph-dencoder` per
  header, mostly process start-up. The header is the last committed state,
  so it lags the journal.
- **`get subtrees` is small:** ~17 KB per rank, 11–15 subtree roots, each
  with `is_auth` and `dir.path`.
- **`client ls id=<id>`** filters to one session. Unfiltered `session ls` was
  158 MB on rank 1 during the incident.
- `dump tree` needs the path to be in that rank's cache ("root inode is not in
  cache" otherwise).
- **No cheap MDS command maps a path to an inode number** (full 17.2.5 admin
  command list checked; `dirfrag ls` and `get subtrees` don't return one),
  but the size check needs it to name the dirfrag objects. The metadata pool
  has it: a directory's dentry in its parent's dirfrag object (omap key
  `<name>_head`) holds its inode record. Value layout (`CDir::_load_dentry`):
  8-byte snapid, then a marker byte. `i`: a versioned envelope (1-byte
  version, 1-byte compat, u32 length) holding, if version ≥ 2, the
  alternate name (u32 length + bytes), then `InodeStore` (its own 6-byte
  envelope), then `inode_t` (6-byte envelope) whose first field is the
  inode number (u64 LE). `I`: the older form, `inode_t`'s envelope right
  after the marker. `l`/`L`: a hard link (remote dentry). Verified: `22775`'s
  entry in its parent gave `0x100b4b143ea` at byte 31. The local
  `ceph-dencoder` (20.2.5) fails on the full 17.2.5 record, so read the
  number by offset, not by decoding.
- Which dirfrag holds a name depends on the parent's dir hash type
  (`dir_layout.dl_dir_hash`); rather than reproduce it, try each of the
  parent's dirfrag objects until one has the key.

## Terms

- **Dirfrag:** one fragment of a directory; a split directory has several.
- **Auth pin:** a hold on a cache object that stops it from being frozen.
- **Unexplained pin:** an auth pin on a dentry or inode with none of the
  owners listed in Analysis.
- **Revoking:** a client cap where `issued` has bits that `pending` lacks:
  the MDS asked the client to give them back and it hasn't yet.

## Approaches (decided)

How the tool reuses `mds-ops-pretty.py`'s helpers:

- **A. Standalone script copying ~130 lines** (active ranks, `client ls` →
  host, inode → path via backtrace, timeout-wrapped subprocess). Matches
  "standalone scripts run in place"; duplicates logic that already has three
  partial copies.
- **B. Shared module next to the scripts. Chosen.** The subtle inode → path
  logic (strays, non-UTF-8 names, timeouts) keeps one tested copy. Scripts
  run in place still import it, since a script's own directory is on
  `sys.path`. Costs: a refactor of `mds-ops-pretty.py` first, and it is no
  longer copyable as a single file.
- Dropped: loading `mds-ops-pretty.py` by path from the new script (couples
  to its private functions); a package in `src/` like `backfillctl` (splits
  the CephFS tools across two layouts for no gain now).

Entry point (decided): **the user names the directory**, by path or inode.
Discovering suspects from ops is out of scope.

## CLI

```
cephfs-dir-inspect DIR [--depth {0,1}] [--max-entries N] [--rank R]
                       [--fs NAME] [--save DIR] [--sections LIST]
cephfs-dir-inspect --from DIR [--sections LIST]
```

- `DIR`: an absolute path from the filesystem root (`/npx/...`), or an inode
  number `0x...` (hex, as `mds-ops-pretty.py` prints it).
- `--depth`: default 1. 0 is cheaper but can't see child-inode pins, so the
  stuck view then says it is partial. Nothing deeper is accepted.
- `--max-entries`: default 20000 (≈130 MB, ≈5 s of MDS lock at depth 1, by
  the measured rate). Above it the tool refuses; this flag is the override.
  No interactive prompt, so it works from scripts.
- `--rank`: skip owning-rank discovery.
- `--fs`: filesystem name for `ceph tell mds.<fs>:<rank>`; default the only
  filesystem, error if there are several. *(Builder's note: my call; the
  existing scripts use `mds.<rank>`.)*
- `--save DIR`: write what was fetched (below) for later `--from`.
- `--from DIR`: analyse a saved capture; runs no `ceph` or `rados` commands.
- `--sections`: comma list of `stuck,caps,writers,placement,clients`;
  default all.

## Pipeline

1. **Resolve DIR.** Inode → path with the shared backtrace lookup on the
   metadata pool (directory backtraces live there). A backtrace can be stale
   after a rename; step 6 checks the dumped inode number against the request
   and fails on a mismatch.
2. **Owning rank** (unless `--rank`). `get subtrees` on every active rank;
   among entries with `is_auth`, take the deepest whose `dir.path` is a
   prefix of the path (by component; `""` is the root). If the directory's
   own dirfrags are auth on different ranks, say so and ask for `--rank`.
3. **Path → inode** (path argument only):
   walk from the root (`0x1`). For each component, `dirfrag ls <parent>` on
   the owning rank (cheap; ancestors of a cached directory are cached), then
   `rados getomapval <parent ino>.<frag> <name>_head` on each dirfrag object
   until one has the key; read the inode number from the value (Evidence).
   A missing key (not yet written out) or a hard link exits 1, suggesting
   the inode argument. The dump's inode number is then checked as for an
   inode argument.
4. **Size check.** `dirfrag ls <path>` on that rank; read each dirfrag's omap
   header from the metadata pool and decode it (`ceph-dencoder type fnode_t`,
   run in parallel). Entries = Σ(`num_files` + `num_subdirs`). At depth 1
   with subdirectories, add the headers' recursive count
   (`rstat.rfiles + rsubdirs`) as an upper bound and label the estimate
   "≤". Estimated size = entries × (2 KB at depth 0, 6.5 KB at depth 1).
   Over `--max-entries`: print the estimate and the override, exit 3, and
   send no dump.
5. **Ops in flight** on that rank (`ops`): cheap, and taken before the dump
   so a stall in the dump does not lose it.
6. **Dump.** `dump tree <path> <depth>` on that rank, with a timeout. Check
   the directory's inode number.
7. **Client names.** `client ls id=<id>` for each client the output will
   show (one call per id, with a timeout; on failure show the raw id). Skip
   in `--from` mode unless saved.
8. **Save** (`--save`): `tree.json`, `ops.json`, `clients.json`, and
   `meta.json` (path, inode, rank, depth, fs, estimate, capture time).
9. **Analyse and print** (below).

Every `ceph tell` has a timeout: a stuck MDS must not hang the tool.

## Analysis

From the dump: the directory is the element whose `dirfrags` are non-empty
and whose inode matches (do not assume position). Children are the other
elements, joined to dentries by `dentry.inode == child.ino`.

**Stuck.** For each dirfrag with `is_freezing` or `is_frozen`:

- blocking pins = Σ dentry `auth_pins` + Σ child-inode `auth_pins` in that
  dirfrag (what `dir_auth_pins` would be). Report the dirfrag's own
  `auth_pins` beyond 1 separately.
- Each pinned dentry or inode is **explained** if it has any of:
  `pins.request > 0`; a lock not in a stable state; an inode state in
  {`needsrecover`, `purging`, `exporting`, `exportingcaps`, `freezing`,
  `frozen`}; scrub or export pins. Otherwise **unexplained**. List
  unexplained ones by name, compress consecutive runs, and show their
  `btime` range: in the incident that pointed at the rank 2 restart.
- Requests waiting on this directory: ops whose description names
  `#0x<this ino>/`, grouped by action and flag point, with oldest age and
  client hosts.
- Also list every `fragmentdir` op in flight on the rank with its age. They
  can't be tied to a directory, so they are shown as rank context, not as
  "this directory's split".

**Caps.** Per client across the directory and its children: number of inodes
with caps, inodes where `issued` ⊋ `pending` (revoking: which bits), and
inodes with `wanted` ≠ `-`. Locks in a non-stable state, with `gather_set`
ranks and lock counts. A revoking client on an inode whose lock is
transitional is the likely culprit; say so.

**Writers.** Inodes with `client_ranges` entries (client, byte range) or with
`w`/`b` in issued file caps; per client, file names.

**Placement** (if cheap): owning rank, `export_pin`, ephemeral pins,
`dir_auth`, replica ranks per dirfrag, number of dirfrags and entries each
(from step 3). **Clients:** caps-held count per client in the dump.

## Output

Plain text, sections in the order above, each with a one-line header; empty
sections print "none". Example from the fixture:

```
/d1/…/d12 (0x100b4b36d8c)  rank 0  1 dirfrag  10069 entries  ~65 MB (depth 1)

STUCK  dirfrag *  freezingdir
  blocking pins: 37 on child inodes, 0 on dentries
  unexplained: 37   f3454…f3471, f3490…f3508
    created 2026-12-16 21:16:05 – 21:16:20 UTC
  waiting on this dir: 3 requests, oldest 40h0m
    lookup ×2, create ×1   cobalt-14, npx-submitter, n-gibyte-01
  fragmentdir ops on rank 0: mds.0:2 43h9m, mds.0:3 40h0m

CAPS     revoking: none   transitional locks: none
WRITERS  none
```

## Errors and exit codes

0 report printed; 1 error (bad input, `ceph`/`rados` failed, inode mismatch,
not in cache); 2 usage; 3 refused by the size check. Messages on stderr name
the command that failed.

## Code structure

1. **First, a refactor commit:** move from `mds-ops-pretty.py` into
   `cephfs/mds_common.py` the helpers both tools need: `get_active_ranks`,
   `query_mds_dump` (or a general `mds_tell(rank, args, timeout)`),
   `_parse_client_records` / `query_client_ls_live` (extended with an
   optional id filter), `_run_lookup`, `_rados_inode_path`, and the
   constants they use. `mds-ops-pretty.py` imports them. Its 62 tests must
   pass unchanged apart from mock targets. The tell helper takes the daemon
   target as given (`mds.0` or `mds.default:0`), so `mds-ops-pretty.py`
   keeps addressing `mds.<rank>` exactly as today; only the new tool uses
   `mds.<fs>:<rank>`.
2. **Then the tool:** `cephfs/cephfs-dir-inspect` (no `.py`, like
   `cephfs-hog-watch`). Fetching, size estimate, analysis (pure functions
   over the parsed JSON) and printing kept separate so analysis is testable
   from fixtures.

## Testing

- Analysis against the fixture: the stuck view finds 4 unexplained child
  inodes in `tree-depth1.json` (the cut-down 37), not the 3 unpinned
  neighbours; f9959 is a waiting request, not a pin; the directory is found
  although it is the last element. `tree-depth0.json` reports a freezing
  dirfrag with the depth-0 "partial" note.
- Ops matching against `ops-in-flight.json`: requests on 0x100b4b36d8c vs
  0x100b4b143ea; both fragmentdir ops listed.
- Size check: object names from `dirfrag ls` output; refusal above the limit
  (no dump sent); the "≤" bound with subdirectories. Subprocesses mocked.
- Owning rank: deepest auth prefix, including the root and a sibling with a
  common string prefix (`/a/b` vs `/a/bc`).
- `--save` then `--from` gives the same report.
- Caps and writers have no real fixture yet: synthetic cases built from the
  fixture's inodes (a revoking cap, a `sync->lock` filelock, a
  `client_ranges` entry).

## Docs

README entry under the CephFS tools, with the cost warning and the 20000
default.

## Limitations (for `--help`)

- One snapshot: "unexplained" pins may still be released.
- The entry estimate comes from committed metadata and lags the journal; the
  dump shows only cached entries.
- Depth 0 can't see pins on child inodes.
- `fragmentdir` ops can't be tied to a directory.

## Decisions

Decided with the user: incidents first; stuck view first, then caps, then
writers, placement and per-client caps only if cheap; user names the
directory by path or inode; one tool; shared module; size check before the
dump; owning rank found automatically; offline analysis; default limit
20000 entries; refuse rather than prompt.

My calls, open to correction: the name `cephfs-dir-inspect`; `--fs` and
`mds.<fs>:<rank>` targeting; `--save`/`--from` take a directory of files
rather than one JSON file; depth 1 by default with 0 allowed; parallel
`ceph-dencoder` instead of a Python `fnode_t` decoder; KB-per-entry size
factors from one measurement; module name `mds_common.py`.

## Left to the builder

- Exact set of stable lock states: take it from `SimpleLock.h` / the lock
  state machines in 17.2.5, not from a "`->` in the name" rule (`prexlock`,
  `xlockdone` are transitional without an arrow).
- Cap-string parsing for revoking bits and write caps.
- The `pins` names that mark scrub, export and other owners of an auth pin
  (from `CInode::pin_name` / `CDentry::pin_name` in 17.2.5), to complete the
  "explained" rule in Analysis.
- How much of placement and per-client caps fits without extra MDS calls.
- Timeouts per call (reuse `mds-ops-pretty.py`'s values).

## Out of scope

Discovering stuck directories; two-snapshot comparison to prove a leak;
depth > 1; JSON output; acting on findings (evicting clients, failing
ranks).

## Amendment (2026-12-18): empty-valued xattrs crash the MDS

The live check crashed rank 1: before Ceph v20, `InodeStoreBase::dump` and
`old_inode_t::dump` assert (`ceph_assert(_raw)`, buffer.cc) on an xattr with an
empty value, and `security.selinux=""` is common on ceph1 (head inodes and
their snapshot copies). Upstream fix 706eb26f560 (tracker 68243), first in
v20.0.0. The pipeline gains a check before any dump:

1. The directory's own dentry record (read while resolving the path; an inode
   argument now walks its backtrace path too) is parsed for empty-valued
   xattrs, head and snapshot copies. Any → refuse (exit 3) with a hint to
   remove the xattr on a client mount. `/` is refused: its record isn't an
   entry.
2. A depth-0 dump, which writes out only the directory's inode; its entries
   appear by name.
3. For depth 1, every cached entry's record is read from its dirfrag object
   (librados, one read per object). An empty-valued xattr, no record (not
   written out yet), a hard link or an unreadable record → no depth-1 dump;
   the depth-0 report gets a NOTE naming them and the same hint. Lenient by
   the user's choice: a record that exists is trusted even if the entry is
   dirty, so an xattr emptied since the last write-out is missed.
4. Otherwise the depth-1 dump.

The user also suspects that dumps of a busy MDS, or one in a bad state, can
crash it even without such xattrs; `--help` says so.

If a dump fails, the tool compares the rank's daemon, gid and state from the
monitors (`ceph fs dump`, taken just before the first dump) and warns that the
dump may have crashed the MDS if the rank failed over; after a timeout with no
failover it warns that the MDS may be hung, since the monitors notice a crash
only after ~15 s of missed beacons.
The same check refuses (exit 3) to dump a rank that isn't up:active, or whose
state the monitors can't give.
