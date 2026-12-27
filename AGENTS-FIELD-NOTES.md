# Misc
- ceph source repo is in /mnt/compressed/src/ceph if you need it
- `fs perf stats` after >1 min without queries: the first non-empty answer can be partial. The mgr may sample
  rank 0 before every MDS rank has reported (each does so every 2 s), so most clients read all 0 until the next
  mgr update (5 s). Sign: `metrics` lacks active ranks. Intermittent (1 of 3 cold starts). A few clients are
  always all 0, so "no zero clients" is not a readiness test.
