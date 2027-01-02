# ceph-tools

Command-line tools for Ceph and CephFS administration and troubleshooting:
PG backfill and remapping, upmaps, cancelling and diverting backfills,
draining OSDs, relieving the fullest OSDs (utilization balancing), scrub
scheduling, OSD/PG lookups, MDS ops inspection, CephFS client load,
inode-to-path resolution, and finding large, wide or fast-growing
directories on CephFS. Most tools turn `ceph` and `rados` JSON
output into something more useful; the CephFS tree tools read recursive
statistics (`ceph.dir.*` xattrs) off a mount.

The scripts in `misc/` and `cephfs/` are standalone; run them in place.
`backfillctl` is a Python package in `src/`, installed as a command (see
[Install](#install)).

## Requirements

- Ceph Quincy (v17.2.x), the only release the tools were tested on. Some
  effort was made for compatibility with later releases, except where noted
  below.
- A `ceph` CLI configured for the cluster.
- Python 3.12+; `pip install -r requirements.txt` for the few extras some
  scripts use. The `rados` Python bindings (from your distro's Ceph
  packages) make `backfillctl` faster.
- `jq` for the shell scripts.
- A mounted CephFS for the CephFS tree tools.

Some scripts default to site-specific pool names; check `--help`.

## Install

Install the packages in `src/` (for now, `backfillctl`) into a venv:

```
python3 -m venv --system-site-packages .venv && . .venv/bin/activate
pip install -e '.[dev]'    # or `pip install -e .` without the test tools
```

`--system-site-packages` lets the venv see the distro's `rados` bindings,
which are not on PyPI; without them `backfillctl` falls back to the slower
`ceph` CLI. The install is editable: code changes take effect immediately,
but re-run `pip install -e .` after changing `pyproject.toml` (e.g. adding a
command or a dependency).

## Tools

### PGs, backfill and OSDs

#### backfillctl

Commands for inspecting and steering PG backfills. Run it as
`backfillctl <command>` (or `python3 -m backfillctl <command>`), and see
`<command> --help` for details. [docs/terms.md](docs/terms.md) defines the
terms they use: pins, companions, blockers, stale, folded and chained upmap
pairs, projected utilization.

**Inspect**

- `show-backfill`: what is moving, with the progress and state of each
  moving shard or replica, the projected utilization of its target OSD, and
  whether CRUSH or an upmap chose that OSD.
- `measure-rate`: how fast backfill destinations receive data, with ETAs.
- `show-pg-osds`: where given PGs live, with hosts, utilization and upmaps.

**Remap**

- `drain`: empty OSDs or hosts (or only down to a utilization).
- `balance`: move data off a device class's fullest OSDs onto its emptiest,
  or with `--target-hosts` onto given hosts only (see below).
- `divert-toofull`: re-target shards stuck in `backfill_toofull`.

**Cancel**

- `cancel-backfill`: pin shards back where their data is, for all backfills
  or only those into given full OSDs.
- `cancel-uphill`: cancel backfills that move data to a more-utilized OSD.

**Replay**

- `save-state`: capture the cluster state, anonymized, for `--load-state`.

The Remap and Cancel commands change nothing; they print upmap proposals.
Apply them with [pgremapper](https://github.com/digitalocean/pgremapper)'s
`import-mappings` (see `--pgremapper-mappings`), which, unlike
`ceph osd pg-upmap-items`, keeps a PG's existing upmap pairs. Or print
`ceph osd pg-upmap-items` commands with `--upmap-commands`: each sets a PG's
whole entry, its existing pairs as captured included, so run them before
the PGs' upmaps change. Besides
`pgid` and `mapping`, each JSON entry carries the table's `shard`, `role`
and `note`; pgremapper ignores them, but they let you edit the proposal
with `jq` first (e.g. keep a PG's `blocker` pins while dropping the rest;
each command's `--help` explains its roles). Turn off the
upmap balancer (`ceph balancer off`) for as long as the upmaps should hold,
and keep drained OSDs up and in: marking them out voids the upmaps. On a
cluster with whole-PG upmaps (`ceph osd pg-upmap`), which are not supported,
these commands exit with an error. The
remapping commands assume the CRUSH failure domain is `host`. `balance`
works in rounds: apply, let the backfills finish, and re-run. On a
terminal, stderr shows the balancer reminder in bold yellow (set
`NO_COLOR` to turn that off).

**After adding hosts** to a full cluster, relieve the fullest OSDs first
without CRUSH's cluster-wide reshuffle: turn the balancer off, add the hosts,
pin every backfill with `cancel-backfill`, then run `balance --target-hosts`
with the new hosts in rounds. Each source sheds its shards pinned away from
a new host first, and where it costs no relief, such a shard goes back to the
OSD CRUSH chose for it, so that data moves once. Turn the balancer back on to finish gradually.

**When space is tight and clients write fast**, `balance` makes hitting
`full_ratio` less likely than the upmap balancer does. The fullest OSD sets
a pool's `MAX AVAIL` and is usually the first to fill. `balance` sends data
only to OSDs that end up below the level and below the OSD they relieve, so
it adds none to an OSD at or above the level. It keeps its targets under
`backfillfull_ratio` and diverts or pins back sibling shards that would hold
a move in `backfill_toofull`, so its moves off the fullest OSDs are unlikely
to be held up. The upmap balancer evens out each pool's PG counts, ignoring
bytes and fullness: it may backfill into the fullest OSD while that OSD's
outgoing PGs wait in `backfill_toofull` on another OSD. The price: manual
rounds, the balancer off while the upmaps hold, and uneven PG counts. Run
`cancel-backfill` first, so that backfills already in motion stop filling
the fullest OSDs.

**Shell completion** (bash, via [shtab](https://docs.iterative.ai/shtab/)):
`backfillctl --print-completion bash` prints the script. To load it in every
shell, once:

```
mkdir -p ~/.local/share/bash-completion/completions
echo 'command -v backfillctl >/dev/null && eval "$(backfillctl --print-completion bash)"' \
    > ~/.local/share/bash-completion/completions/backfillctl
```

[bash-completion](https://github.com/scop/bash-completion) sources that file
the first time you press Tab on `backfillctl` in a shell, so completion
always matches the installed version. `--print-completion` also takes `zsh`,
`tcsh` and others.

#### Other

- **`misc/pg-scrub-info.py`**: List PGs that are being scrubbed, or overdue
  or queued for a scrub or deep scrub: progress, ETA, read rate and object
  rate of running scrubs, age of the last scrubs and how far past due they
  are, whether the PG triggers `PG_NOT_SCRUBBED` or `PG_NOT_DEEP_SCRUBBED`,
  time of the next scrub, and the shard size and object count that
  determine how long it takes. `--running` (the default), `--queued`
  (includes overdue PGs) and `--clean` select the PGs and can be combined;
  `--queued` also shows the position of each queued PG in the scrub queue of
  its primary OSD. `--pool` restricts to one pool, `--timestamps` adds dates,
  `--sort COLUMN` sorts by any column (`--reverse`: in descending order).
  `--config` instead explains the cluster's scrub configuration: schedule,
  limits, health warning thresholds, flags, and pool and OSD overrides.
  `--save-state DIR` captures the cluster state, anonymized, and
  `--load-state DIR` replays it without a cluster, with any other option.
  [docs/terms.md](docs/terms.md#scrubbing) defines the statuses and warnings.
- **`misc/scrub-overdue-pgs.py`**: Request a scrub or deep scrub of every PG
  that triggers `PG_NOT_SCRUBBED` or `PG_NOT_DEEP_SCRUBBED`, including those
  `ceph health detail` leaves out. It acts immediately;
  `pg-scrub-info.py --queued` lists the PGs beforehand (`WARNING` column).
  `--only-shallow` and `--only-deep` request only that kind of scrub; PGs that
  trigger both warnings need a deep one.
  `--tell` uses `ceph tell osd.N scrub`/`deep_scrub` instead of
  `ceph pg (deep-)scrub`. On
  Ceph 17 and 18 this may just hide the problem: it clears the health warning
  by overwriting the PG's scrub timestamps, without scrubbing.
- **`find-large-omap-objects.sh`**: List PGs with objects flagged for large
  omap.
- **`external/upmap-remapped.py`** (third-party,
  [cernceph/ceph-scripts](https://github.com/cernceph/ceph-scripts/blob/master/tools/upmap/upmap-remapped.py)):
  Pin all remapped PGs where their data is, so the `upmap` balancer can
  unwind the movement gradually. Handy around new hosts or CRUSH changes.
  This copy predates upstream fixes to its no-`rados` fallback.
- **`external/pgremapper-v1.0.0-linux-amd64`** (prebuilt,
  [digitalocean/pgremapper](https://github.com/digitalocean/pgremapper)):
  Control PG backfill and remapping with upmaps, without CRUSH changes.

### CephFS clients and MDS

- **`cephfs/cephfs-mds-client-session-stats.py`**: Snapshot of CephFS client
  sessions on each MDS rank, highest load first: request load, caps, leases,
  in-flight requests, cap recall and release.
- **`cephfs/cephfs-hog-watch`**: Live per-client view of CephFS load, to
  find the clients hogging the cluster: throughput, read, write and metadata
  ops/s, latencies, inode cache size, and recent cap and dentry lease hit
  rates. `/` (or `--filter`) shows only the clients whose hostname, IP or
  client ID contains a string; `c` (or `--columns` / `--hide-columns`)
  chooses the columns shown. `-b` prints the table to stdout every
  refresh, like `top -b`;
  `-b --json` prints each sample as a JSON line (JSONL) instead.
  `-b -n N --save-state DIR` also saves the samples, anonymized, and
  `--load-state DIR` replays them without a cluster, paced as captured or,
  with `--no-delay`, at once.
  Ceph v17.2.5 only. Has its roots in trying to fix that release's broken
  `cephfs-top`.
- **`cephfs/mds-ops-pretty.py`**: Readable MDS ops (`dump_ops_in_flight`,
  `dump_blocked`, `dump_historic`), with inodes resolved to paths and clients
  to hosts and users.
- **`cephfs/cephfs-dir-inspect`**: Why a directory is stuck: unexplained auth
  pins blocking a dirfrag freeze, caps being revoked, transitional locks,
  writers. Dumps the directory (`dump tree`) on the owning rank, refusing
  directories over `--max-entries` (default 20000): the dump runs under the
  MDS lock. Before Ceph v20 a dump crashes the MDS if it reaches an inode with
  an empty-valued xattr, such as `security.selinux=""`; the tool checks for
  those in the metadata pool first and refuses, or stays at depth 0.
- **`cephfs/client-inodes.py`**: Paths of the inodes a client session holds.
- **`cephfs/client-id-to-host`**: Resolve a client session ID to hostname and
  IP.
- **`cephfs/inode-to-path`**: Resolve a hex inode number to its path.
- **`cephfs/dir-tree-pins.sh`**: List directories pinned to each MDS rank.

### CephFS trees (on a mounted filesystem)

These read CephFS recursive statistics (`ceph.dir.*` xattrs) off a mount,
so they are fast on huge trees and need only read access, not cluster
credentials.

- **`cephfs/du`**: Size of files and directories, without walking the tree.
- **`cephfs/scan-growing-dirs.py`**: Find fast-growing directories on
  CephFS across every branch under one or more roots at once.
- **`cephfs/follow-top-grower.py`**: Follow the fastest-growing subtree down,
  one level per sampling interval, and show the growth rate at each level.
  Greedy: other branches are not explored.
- **`cephfs/find-recent-rctime.py`**: Find files and directories changed
  since a date; much faster than `find -newer`.
- **`external/cephfs-find-wide-dirs`**: Find directories holding many files.
  Prebuilt x86-64 Linux binary; source at
  [vbrik/cephfs-find-wide-dirs](https://github.com/vbrik/cephfs-find-wide-dirs).

## Tests

No test needs a cluster; many replay anonymized cluster captures from
`tests/*/test-data/`. The tests import `backfillctl` from `src/`,
so they need no install; one test of the installed `backfillctl` command
is skipped without one. Run each group separately (`pytest` also works):

```
python3 -m unittest discover -s tests/backfillctl
python3 -m unittest discover -s tests/cephfs
python3 -m unittest discover -s tests/misc
```

For coverage, with [coverage.py](https://coverage.readthedocs.io/) 7.10+:

```
coverage run -m unittest discover -s tests/backfillctl
coverage run -m unittest discover -s tests/cephfs
coverage run -m unittest discover -s tests/misc
coverage combine && coverage report    # or: coverage html
```

## License

MIT (see `LICENSE`), except the unmodified tools in `external/`, which come from
other repositories:

- `external/pgremapper-v1.0.0-linux-amd64`: Apache 2.0.
- `external/upmap-remapped.py`: from
  [cernceph/ceph-scripts](https://github.com/cernceph/ceph-scripts)
  (GPL-2.0); the file credits Dan van der Ster (CERN) and carries a
  no-warranty disclaimer.
- `external/cephfs-find-wide-dirs`: a build of
  [vbrik/cephfs-find-wide-dirs](https://github.com/vbrik/cephfs-find-wide-dirs),
  which states no license.
