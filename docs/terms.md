# Terms

The terms the tools use in their `--help`, tables and messages. Ceph's own
terms come first, then the ones `backfillctl` and `pg-scrub-info.py` add.

## Ceph

**Up set, acting set.** A PG's *up* set is where Ceph wants its shards, after
upmaps; its *acting* set is where the data is now. They differ while a PG
backfills: the shard is copied from its acting OSD to its up OSD.

**Raw CRUSH mapping.** The OSDs CRUSH chooses for a PG, before upmaps. Ceph
honors an upmap pair only if its *from* is in the raw mapping, so marking an
OSD out (which changes the raw mapping) voids the pairs moving shards off it.

**Upmap pair, upmap entry.** A pair *from → to* tells Ceph to put the shard
CRUSH placed on *from* on *to* instead. A PG's *entry* is its list of pairs
(`pg_upmap_items` in `ceph osd dump`). Ceph applies the pairs in order,
skipping a pair whose *to* is already in the set: it never puts a PG on one
OSD twice. `ceph osd pg-upmap-items PGID FROM TO ...` replaces the whole
entry; pgremapper adds to it.

**Whole-PG upmap.** An entry that lists all of a PG's OSDs (`pg_upmap` in
`ceph osd dump`), set with `ceph osd pg-upmap`. The upmap balancer never
creates one. `backfillctl` does not support them: on a cluster that has any,
the Remap and Cancel commands exit with an error, and `show-backfill` and
`show-pg-osds` warn.

**backfill_toofull.** Ceph refuses to start a backfill whose target is
projected at or over `backfillfull_ratio`, and holds back the whole PG,
including its other shards' backfills.

## backfillctl

**Source, target.** A *source* is an OSD data is moved off (drain's drained
OSDs, balance's fullest ones); a *target* is the OSD a shard is moved to.

**Level.** The utilization a source is shed down to: drain's
`--until-util`, balance's level. Without one, drain empties its sources.

**Projected utilization (PROJ).** What an OSD will hold once every backfill
in motion and every proposal completes, crediting data leaving it. A
backfill under way adds only what it has yet to copy, by its position in
`ceph pg query`. cancel-backfill and cancel-uphill leave their pins out: their
PROJ is what the UP OSD reaches if nothing is cancelled.

**Pin.** A pair *up OSD → acting OSD*: it sends a moving shard back to where
its data is, cancelling its backfill. A cancelled backfill loses its
progress, but only the pinned shard's: pinning re-peers the PG, and its
other backfills resume from their targets' saved position
(`last_backfill`). So a PG's shards can be pinned one by one, as
`--max-progress` does; only companions must go together.

**Requested, companion, blocker.** The *role* of a proposal (the JSON's
`role` key):

- *requested*: what the command was asked for, e.g. a shard drained off a
  source, or a pin of a backfill into a `cancel-backfill --osds` OSD.
- *companion*: a pin of another shard of the PG, moving onto the host of a
  pinned shard. Ceph drops an upmap that puts two shards of a PG on one
  host, so the two can only be pinned together.
- *blocker*: a move or pin of another shard of the PG, whose target would
  hold the PG in backfill_toofull, and so the requested backfill with it.
  A blocker is *diverted* (sent to another target) or pinned; a pinned
  blocker's companions are blockers too. Only `cancel-backfill` and
  `cancel-uphill` use the companion role.

**Stale pair.** An existing pair whose *from* is still in the up set: it
does not apply, and Ceph skips it. pgremapper removes such pairs when it
changes the PG, and `backfillctl` ignores them.

**Fold.** Adding a pair *X → Y* to a PG whose existing pair *A → X* put X in
the up set rewrites that pair to *A → Y*, as pgremapper does: the same up
set, with no chain. A pair folded back to *A → A* is dropped, returning the
shard to where CRUSH put it.

**Chain.** Two pairs of one PG chain when one's *to* is the other's *from*:
*A → B, B → C*. Pins chain naturally. Say shard 0's data is on osd.20 and
backfilling to osd.682, while shard 1 backfills from osd.30 onto osd.20.
Cancelling both takes the pins *20 → 30* (shard 1 back to osd.30) and
*682 → 20* (shard 0 back to osd.20), and shard 0 can return to osd.20 only
because shard 1 leaves it. Applied in that order, Ceph moves both; in the
other order it skips *682 → 20*, since osd.20 is still in the set. A
chain's meaning depends on the order of its pairs.

pgremapper (1.0.0, by dry runs) cannot apply chains:

- importing a pair that would chain with a PG's others, after folding, it
  panics, aborting the whole import, or folds the chain into a wrong pair;
- changing a PG whose existing pairs chain, it removes one link as stale,
  moving a shard nobody asked to move.

So `backfillctl` never proposes a pair that would chain, and leaves alone
PGs whose existing pairs already chain. `cancel-backfill` and
`cancel-uphill` drop the pin at a chain's head (its backfill keeps running)
or leave the PG out, and print on stderr the `ceph osd pg-upmap-items`
commands that would apply every pin, in order. A chain applied that way
still breaks the next time pgremapper changes the PG.

## Scrubbing

The terms of `misc/pg-scrub-info.py`.

**Shallow scrub, deep scrub.** A shallow scrub compares the metadata of a
PG's objects across its OSDs; its duration depends on the number of objects.
A deep scrub also reads all data and omap; its duration depends mostly on the
shard size, since the OSDs read their shards in parallel. A deep scrub counts as a
shallow one too.

**Due.** A shallow scrub is due `osd_scrub_max_interval` after the last scrub
of either kind, a deep scrub `osd_deep_scrub_interval` after the last deep
one, unless the pool's `scrub_max_interval` or `deep_scrub_interval` option
overrides these. *Past due* is the time since the due date; a running scrub is
past due until it completes.

**Warning.** The health warnings a PG triggers: *scrub* is `PG_NOT_SCRUBBED`,
*deep* is `PG_NOT_DEEP_SCRUBBED`. They appear later than the due date: by
default, 1.5 intervals after the last scrub of either kind and 1.75 intervals
after the last deep one (`mon_warn_pg_not_scrubbed_ratio` 0.5,
`mon_warn_pg_not_deep_scrubbed_ratio` 0.75; 0 disables the warning). The mgr applies its own settings, including the
intervals. If these are set only for the OSDs, a PG can trigger a warning before
it is due.

**Status.** The first of these that applies:

- *blocked*: a scrub is in progress, but stuck on a locked object. Reported
  by Ceph 18 and later.
- *shallow*, *shallow-late*: a shallow scrub is in progress, started before
  its due date, or on or after it.
- *deep*, *deep-early*: a deep scrub is in progress, started on or after its
  due date, or before it. Ceph makes a scheduled scrub deep once the deep one
  is due, so regular deep scrubs never start early. Early ones are still
  common: Ceph also turns a random share of shallow scrubs into deep ones
  (`osd_deep_scrub_randomize_ratio`).
- *overdue-both*, *overdue-deep*, *overdue-shallow*: both scrubs, only the
  deep one or only the shallow one is overdue, and none has started. One deep
  scrub is enough for *overdue-both*, as it counts as a shallow one too.
- *on-schedule*: not overdue, but the scheduled time of the next scrub has passed.
  Ceph schedules it `osd_scrub_min_interval` plus a random delay after the
  last one; it then waits for a free scrub slot (`osd_max_scrubs`) on every
  OSD of the PG.
- *clean*: none of the above. Unrelated to the PG state `clean`.

**Scrub queue.** Each OSD has its own queue of the PGs it is the primary of
and whose scheduled scrub time has passed, overdue or not (NEXT_SCRUB is
*queued*). It tries them in
order: scrubs requested with `ceph pg scrub` or `deep-scrub` first (in no
particular order), then by scheduled time. If another OSD of a PG has no
free scrub slot, the primary sets the PG aside for up to about 5 minutes and tries the
next one, so *queue position* 1 is not necessarily the next to start. Ceph
does not report which PGs are set aside.
