# Misc
- ceph source repo is in /mnt/compressed/src/ceph if you need it
- `fs perf stats` after >1 min without queries: the first non-empty answer can be partial. The mgr may sample
  rank 0 before every MDS rank has reported (each does so every 2 s), so most clients read all 0 until the next
  mgr update (5 s). Sign: `metrics` lacks active ranks. Intermittent (1 of 3 cold starts). A few clients are
  always all 0, so "no zero clients" is not a readiness test.
- Kernel bug (CentOS Stream 9; upstream v6.6 to master as of 2026-12, not v6.5): buffered reads count as 0 bytes, read ops are right:
  `finish_netfs_read()` in `fs/ceph/addr.c` passes `osd_data->length`, but the data is an iterator, so that union
  member is `iter.iov_offset`, i.e. 0. Direct/sync reads are counted. So read_total, read_speed and read_avg_size
  of `cephfs-hog-watch` are not evidence of idleness; read_ops is.
- Scrub progress (17.2.5): `objects_scrubbed` / `stat_sum.num_objects` in `pg dump pgs`. Valid only while `scrub_schedule`
  says "scrubbing for Ns". State `scrubbing` with "queued for ..." means the PG is still reserving replicas: the counter
  is left over from the previous scrub (~100%), and the attempt may fail.
- `ceph config dump` contains secrets (e.g. `mgr/dashboard/RGW_API_SECRET_KEY`), as may `config get`. Filter it in memory
  before saving it anywhere, scratch files included.
- Scrub requests (17.2.5): `ceph pg scrub` after `ceph pg deep-scrub` makes the pending request shallow
  (`PgScrubber::scrub_requested()`). A request made while a scrub runs is lost (`scrub_finish()` resets the flags).
  `ceph tell osd.N scrub`/`deep_scrub` only fakes the timestamps in 17 and 18; in 19+ `scrub`/`deep-scrub` are real
  requests, `schedule-scrub`/`schedule-deep-scrub` fake them, and `deep_scrub` is gone.
- `scrub_schedule` "queued for deep scrub" (17.2.5) does not mean a deep scrub was requested, only that the next one is
  expected to be deep. Requests: `must_scrub` / `must_deep_scrub` in `ceph pg X query`, section `scrubber` (`req_scrub`
  while running). A requested shallow scrub of a deep-overdue PG stays shallow, and postpones the deep one by
  `osd_scrub_min_interval` or more. `nodeep-scrub` aborts running deep scrubs, except requested ones.
- `git grep` without `-- ':!tests/**/test-data/**'` can return megabytes: the captures have very long lines.
- Test PGs have dates relative to a fixed `NOW`. A test that reaches `datetime.now()` must patch it (`FixedDatetime` in
  `tests/misc/test_pg_scrub_info.py`), or it starts failing days later.
- Never send `dump tree` or `dump inode` to a live MDS without the user's OK: before v20 it crashes the MDS if a dumped
  inode has an empty-valued xattr, e.g. `security.selinux=""` (tracker 68243). Common on ceph1.
- Changing `osd_deep_scrub_stride` while deep scrubs run can report false inconsistencies in replicated pools
  (tracker 58240, fixed in 18.2.0, not in 17.2.5). EC pools are not affected.
- `ceph tell osd.N`/`mds.N` and `ceph pg X query` need `allow *` caps on that daemon type (17.2.5), even to read:
  a read-only keyring gets EACCES.
