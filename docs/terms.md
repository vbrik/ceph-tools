# Terms

The terms `backfillctl` uses in its `--help`, tables and messages. Ceph's own
terms come first, then the ones `backfillctl` adds.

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
