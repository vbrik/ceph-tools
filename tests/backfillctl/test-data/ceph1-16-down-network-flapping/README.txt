Fixture: real, cluster-sized save-state capture of recovery after a whole
host went down: every remapped PG is rebuilding the shards it lost.

Captured: 2026-12-08, cluster ceph1, with

  backfillctl save-state <this directory>

so it is anonymized and trimmed as save-state's captures are. Host ceph1-16
is host16 after anonymization.

What's going on: ceph1-16's network flapped, then the host went down; its
OSDs can't be brought up until that is fixed. All 26 of host16's OSDs are
down (and out, 21 h before the capture); 632 of 658 OSDs are up and in.
noscrub and nodeep-scrub were set.

'ceph -s' at the time: 7238 PGs, 4225 active+clean, 3013 remapped (2979
degraded, 3000 undersized), 2 of them backfill_toofull; 3.18% of objects
degraded, 0.34% misplaced; recovery 8.4 GiB/s, 4.44k objects/s.
backfill_positions.json holds the positions of all 3013 remapped PGs;
'show-backfill' counts 3523 copy movements.

tests/backfillctl/test_balance.py replays it (FixtureInvariantTest).
