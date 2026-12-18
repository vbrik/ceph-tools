Fixture: real, live-cluster MDS dumps of two directories whose fragmentation
(dirfrag split) hung for about 40 hours because of leaked auth pins.

Captured: 2026-12-18, ops at 17:15 and dumps at 17:48 UTC, cluster ceph1,
17.2.5 (quincy), rank 0, with

  ceph tell mds.<rank 0> ops                       > ops-in-flight.json
  ceph tell mds.<rank 0> dump tree <dir A> 0       > tree-depth0.json
  ceph tell mds.<rank 0> dump tree <dir B> 1       > tree-depth1.json

then cut down and anonymized: path components (dN), file names (fN, keeping
each name's trailing number, e.g. f3454; -2 marks a clash), uids and gids
(10NN). Client ids, inode numbers and timestamps are real.

What happened: rank 2 restarted at 2026-12-16 21:17:04 UTC. Files created on
rank 0 in dir B in the minute before kept an auth pin that nothing owned.
Splitting a dirfrag first freezes it, which waits for every auth pin under it
to go, so `internal op fragmentdir` never finished, every request into those
dirs waited behind it ("failed to authpin, dir is being fragmented"), the
clients' oldest tid stopped advancing (MDS_CLIENT_OLDEST_TID), and rank 0's
journal stopped trimming (231k segments, ~260 GiB). Failing rank 0 cleared it.

tree-depth1.json, dir B (0x100b4b36d8c), unfragmented:
- dump tree lists children before their directory: the dir is the LAST
  element. Its one dirfrag is freezingdir with auth_pins 1, the freeze's own.
- Of the 10076 cached dentries, 8 are kept. f3454, f3455, f3507, f3508 are
  4 of the 37 child inodes with auth_pins 1 and no caps, locks, requests or
  dirty state (leaked). f3453, f3472, f3509 are unpinned neighbours from
  the same writer. f9959's dentry has request pins: lookups waiting behind
  the freeze.
- The dir inode's dirstat (num_files 10069) is the real, uncut count; it
  differs from the cached dentry count.

tree-depth0.json, dir A (0x100b4b143ea), split into 8 dirfrags (bits 3):
- dirfrag 001* is freezingdir with auth_pins 1; its 2 request-pinned dentries
  (f043508, f079219) and 2 idle ones are kept. The other 7 dirfrags keep one
  dentry each. Depth 0 has no child inodes, so the leaked pins for this dir
  are not in the fixture.

ops-in-flight.json: all 19 ops then in flight on rank 0, unchanged apart from
anonymized names and ids: the two `internal op fragmentdir:mds.0:2` (dir A,
since 2026-12-16 22:05:55) and `:3` (dir B, since 2026-12-17 01:15:06), and
the client requests waiting behind them.
