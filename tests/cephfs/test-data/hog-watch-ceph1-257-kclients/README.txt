Fixture: real, live-cluster cephfs-hog-watch capture: four samples, about 5 s
apart, of 257 kernel clients.

Captured: 2026-12-17, cluster ceph1, 17.2.5 (quincy), with

  cephfs-hog-watch --id admin -b -n 4 -d 5 --json --save-state <this directory>

so it is trimmed to what the tool reads and anonymized: hostnames (hN labels),
addresses (10.x.y.z), mount roots (dN components) and kernel versions (kN).
meta.json holds mgr_stats_period (5 s); samples.jsonl a line per query.

The first five queries answered with no clients (mgr/stats had just
registered the tool's query again), so the batch empty-first-sample retry
ran five times before the first table, 7.4 s in.

The 257 clients show the mgr/stats quirks the tool works around:
- cap_hit is [0, 0] for 254 clients in every other sample (the rank they
  report to alternates with nothing), so their caps_hit holds its value;
- 9 clients send total_inodes (opened_inodes[1]) as a negative signed value
  in a u64;
- 4 clients report no metrics and 7 only some (valid_metrics), so their
  columns are N/A.

expected.jsonl is the replay's -b --json output (sort caps_hit). At capture time
it matched the live run's output except for the pseudonyms (host,
mount_root), so it pins what the live tool printed.
Regenerated since: rates without a previous sample, printed as 0 or null then,
are absent.

tests/cephfs/test_cephfs_hog_watch.py replays it (RealCaptureTest).
