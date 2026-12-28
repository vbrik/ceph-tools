# SPDX-License-Identifier: MIT
"""User-facing text that more than one call site prints, and the stderr
primitives that print it.

Text only one command prints stays in that command. A message that says what
one here says reuses it, so that the commands word it the same way.

Imports nothing from backfillctl (types only, for annotations), so that
shared.py and placement.py can use it too.
"""

import os
import shutil
import sys
import textwrap
from collections.abc import Iterable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from backfillctl.shared import PgidFilter, PinTotals, ProgressHeld, Skipped

# ---------------------------------------------------------------------------
# stderr
# ---------------------------------------------------------------------------


def wrap_text(text: str, indent: str = "") -> str:
    """Wrap a stderr paragraph to the terminal, 40 to 100 columns.

    Continuation lines hang two spaces deeper than indent.
    """
    width = min(100, max(40, shutil.get_terminal_size().columns))
    return textwrap.fill(
        text,
        width=width,
        initial_indent=indent,
        subsequent_indent=indent + "  ",
        break_long_words=False,
        break_on_hyphens=False,
    )


# SGR codes for a paragraph that must not get lost among the notes: bold yellow.
EMPHASIS_ON = "\033[1;33m"
EMPHASIS_OFF = "\033[0m"


def stderr_styled() -> bool:
    """Whether stderr takes escape codes: a terminal other than TERM=dumb, and
    NO_COLOR (no-color.org) unset or empty.
    """
    return (
        sys.stderr.isatty()
        and not os.environ.get("NO_COLOR")
        and os.environ.get("TERM") != "dumb"
    )


def stderr_para(text: str, *, emphasized: bool = False) -> None:
    """Print a wrapped stderr paragraph, separated from the previous by a blank line.

    Flushes stdout first, so a table and the notes about it keep their
    order when both streams go to one pipe (2>&1). emphasized prints it in
    bold yellow if stderr_styled().
    """
    sys.stdout.flush()
    if stderr_para.printed:
        print(file=sys.stderr)
    # Styled after wrapping: textwrap would count the escape codes as width.
    para = wrap_text(text)
    if emphasized and stderr_styled():
        para = f"{EMPHASIS_ON}{para}{EMPHASIS_OFF}"
    print(para, file=sys.stderr)
    stderr_para.printed = True


stderr_para.printed = False


# ---------------------------------------------------------------------------
# Values in text and table cells
# ---------------------------------------------------------------------------


def format_bytes(num: int | None) -> str:
    """Format a byte count in binary units, or '?' if unknown."""
    if num is None:
        return "?"
    value = float(num)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return f"{value:.0f} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024
    raise AssertionError("unreachable")


def osd_list(osds: Iterable[int]) -> str:
    """Name OSDs in id order, e.g. 'osd.74, osd.682'."""
    return ", ".join(f"osd.{o}" for o in sorted(osds))


# At most this many items (OSDs, PGs, shards) are named in one note, fullest
# or first first; the rest are counted. Lists that grow with the cluster
# (an unreachable level, a host down) would otherwise bury the other notes.
# --full-lists (name_all_items) names them all.
MAX_NAMED = 10
_name_all = False


def name_all_items(enabled: bool = True) -> None:
    """Make named_list name every item, process-wide: --full-lists."""
    global _name_all
    _name_all = enabled


def named_list(items: list[str]) -> str:
    """Join items, naming at most MAX_NAMED: 'a, b, c, and 7 more'; all of
    them after name_all_items().

    Every subcommand that can reach this must take --full-lists
    (shared.add_full_lists_arg); test_backfillctl checks.
    """
    more = 0 if _name_all else len(items) - MAX_NAMED
    if more <= 0:
        return ", ".join(items)
    return ", ".join(items[:MAX_NAMED]) + f", and {more} more"


# ---------------------------------------------------------------------------
# NOTE cells: why a shard is moved or pinned
# ---------------------------------------------------------------------------


def blocking_reason(osd_id: int, projected: float) -> str:
    """Say why a shard headed for osd_id is a blocker, in the words every command uses.

    A blocker's target is projected, counting what every shard arriving on
    it has yet to copy, at or over backfillfull_ratio: Ceph refuses that
    backfill, and backfill_toofull then holds back the whole PG.
    """
    return f"osd.{osd_id} projected at {projected:.1f}%, at or over backfillfull_ratio"


def companion_note(shard: "int | str", *, of_blocker: bool = False) -> str:
    """Say which shard a pinned companion keeps valid: a requested one or a blocker."""
    return f"companion of {'blocker ' if of_blocker else ''}shard {shard}"


# ---------------------------------------------------------------------------
# Notes and warnings
# ---------------------------------------------------------------------------

# Footnote for PROG figures marked '~'. Pre-wrapped for printing as-is;
# stderr_para reflows it.
PROGRESS_APPROX_NOTE = (
    "~ marks PROG from Ceph's misplaced/degraded counters, used where\n"
    "backfill positions are unavailable. The counters are per PG and can read\n"
    "far too high after re-peering, even ~100% for a backfill a third done."
)


def print_progress_note(progress: Iterable[tuple[float | None, bool]]) -> None:
    """Print the '~' footnote if any (pct, exact) is an estimate from counters."""
    if any(pct is not None and not exact for pct, exact in progress):
        stderr_para(f"NOTE: {PROGRESS_APPROX_NOTE}")


def print_progress_held(max_pct: float, held: "ProgressHeld") -> None:
    """Report on stderr the shards --max-progress kept running, if any: how
    many, and the first few PGs' (named_list of pg_entries).
    """
    groups = [
        (held.past, f"further than {max_pct:g}%"),
        (held.estimated, "with progress only from Ceph's counters"),
    ]
    clauses = []
    for pins, why in groups:
        if pins:
            entries = pg_entries((c.pgid, c.shard) for c in pins)
            clauses.append(
                f"{len(pins)} shard(s) in {len(entries)} PG(s) {why} "
                f"({named_list(entries)})"
            )
    if clauses:
        stderr_para(
            "NOTE: --max-progress kept running "
            + "; ".join(clauses)
            + ". Pinning other shards of the same PGs does not cost these their "
            "progress: they resume where they were once the PG re-peers."
        )


# What a failed 'pg query' costs (print_query_failed's effect): PROG
# falls back on the counters, and projections count the PG's arriving shards
# in full, as not started. One query may serve both.
PROGRESS_QUERY_EFFECT = "their PROG comes from Ceph's counters (marked '~')"
PROJECTION_QUERY_EFFECT = (
    "the projections count their backfills as not started, which may overstate "
    "their targets"
)
PROGRESS_AND_PROJECTION_QUERY_EFFECT = (
    f"{PROGRESS_QUERY_EFFECT} where shown, and {PROJECTION_QUERY_EFFECT}"
)


def print_query_failed(failed: Iterable[str], total: int, effect: str) -> None:
    """Report on stderr the PGs whose 'ceph pg query' failed, out of total queried.

    effect says what the failure costs, e.g. "their PROG comes from
    Ceph's counters (marked '~')". Prints nothing if none failed.
    """
    failed = list(failed)
    if failed:
        stderr_para(
            f"NOTE: 'ceph pg query' failed for {len(failed)} of {total} PG(s) "
            f"({named_list(failed)}); "
            f"{effect}."
        )


def print_movement_summary(copies: int, pgs: int) -> None:
    """Sum up a table of copy movements (show-backfill's rows) on stderr."""
    stderr_para(f"{copies} copy movement(s) across {pgs} PG(s).")


def print_no_movements(filter_options: Iterable[str]) -> None:
    """Say on stderr that no movement is shown: none at all, or none matching filter_options."""
    options = "/".join(filter_options)
    stderr_para(
        f"No PG movements match {options}." if options else "No PG movements detected."
    )


def print_pgid_filter(
    option: str, f: "PgidFilter", matched: str, unmatched: str
) -> None:
    """Report on stderr what option's PG ids matched, naming those that did not.

    matched says what a match means ('have movement'); unmatched, what else
    than a typo a non-match may be ('not moving').
    """
    stderr_para(
        f"NOTE: {option}: {f.matched} of {f.given} given PG id(s) {matched}"
        + (
            f"; {len(f.unmatched)} matched nothing ({unmatched}, or a typo): "
            + ", ".join(f.unmatched)
            if f.unmatched
            else ""
        )
        + "."
    )


def warn_chains(chained: dict[str, list[tuple[int, int]]]) -> None:
    """Warn on stderr about PGs whose pins chain, with commands that apply them all."""
    stderr_para(
        f"WARNING: the pins of {len(chained)} PG(s) chain (A->B, B->C), which "
        "pgremapper cannot apply. Pins left out are "
        "listed above. To apply them all, run the (untested) commands below; "
        "each sets the PG's whole upmap entry, existing pairs included. "
        "pgremapper removes part of such a chain as stale when it later "
        "changes the PG."
    )
    for pgid, pairs in chained.items():
        # Not wrapped: for copy-pasting.
        print(f"  {upmap_items_command(pgid, pairs)}", file=sys.stderr)


def upmap_items_command(pgid: str, pairs: list[tuple[int, int]]) -> str:
    """Return the command that sets the PG's whole upmap entry to pairs."""
    if not pairs:
        return f"ceph osd rm-pg-upmap-items {pgid}"
    return f"ceph osd pg-upmap-items {pgid} " + " ".join(f"{f} {t}" for f, t in pairs)


# For any command that proposes upmaps.
BALANCER_ADVICE = (
    "turn off the upmap balancer ('ceph balancer off') for as long as these "
    "upmaps should hold, or it may undo them."
)


def print_balancer_warning() -> None:
    """Print BALANCER_ADVICE on stderr, as an emphasized WARNING.

    Emphasized because it closes a run, after many notes, and missing it
    lets the balancer quietly undo the upmaps.
    """
    stderr_para(f"WARNING: {BALANCER_ADVICE}", emphasized=True)


def whole_pg_upmap_error(pgids: list[str]) -> str:
    """Say why no upmaps are proposed on a cluster with pg_upmap entries."""
    return wrap_text(
        f"ERROR: {len(pgids)} PG(s) have a whole-PG upmap ('ceph osd pg-upmap', "
        f"'pg_upmap' in 'ceph osd dump'): {named_list(pgids)}. backfillctl supports "
        "only 'ceph osd pg-upmap-items' and would misjudge where CRUSH puts these "
        "PGs, so it proposes nothing."
    )


def print_whole_pg_upmap_warning(
    pgids: list[str], column: str, *, before_table: bool = False
) -> None:
    """Warn on stderr, emphasized, that column ignores pgids' pg_upmap entries.

    Prints nothing without any. For both before and after the table, which
    can be long enough to hide either; before_table adds a blank line.
    """
    if pgids:
        stderr_para(
            f"WARNING: {column} is unreliable for {len(pgids)} PG(s) with a "
            "whole-PG upmap ('ceph osd pg-upmap'), which backfillctl does not "
            f"support: {named_list(pgids)}.",
            emphasized=True,
        )
        if before_table:
            print(file=sys.stderr)


# ---------------------------------------------------------------------------
# Pins: cancel-backfill, cancel-uphill
# ---------------------------------------------------------------------------

CANCEL_NOTE = "NOTE: cancelling a running backfill discards its progress."

# Ends the example of a pin refused because it puts two shards on one host.
HOST_CLASH_EFFECT = (
    "Ceph silently drops an upmap that breaks the PG's host failure domain, so "
    "the pin would not hold."
)


def place_of(osd: int, osd_host: dict[int, str]) -> str:
    """Name where osd is for a host clash: its host, or itself if unknown."""
    return f"host {osd_host[osd]}" if osd in osd_host else f"osd.{osd}"


# Why a shard cannot be pinned, as (shard, reason, example) for Skipped.


def degraded_skip(shard: int, up_osd: int) -> tuple[int, str, str]:
    """An EC shard with no acting OSD: its backfill rebuilds it."""
    return (
        shard,
        "no acting OSD for this shard (degraded)",
        (
            f"shard {shard} has no acting OSD; its backfill onto osd.{up_osd} "
            "rebuilds it. A pin needs an OSD to send the shard back to, and stopping "
            "the rebuild would leave the PG degraded."
        ),
    )


def missing_replica_skip(up_osd: int) -> tuple[str, str, str]:
    """A replica arriving with none departing."""
    return (
        "-",
        "no acting OSD to pin to (missing replica)",
        (
            f"osd.{up_osd} is getting a replica that no OSD gives up. A pin needs an "
            "OSD to send it back to, and stopping the backfill would leave the PG a "
            "replica short."
        ),
    )


def ambiguous_pairing_skip(
    arriving: Iterable[int], departing: Iterable[int]
) -> tuple[str, str, str]:
    """Several replicas arriving and departing."""
    return (
        "-",
        "several replicas moving, pairing is ambiguous",
        (
            f"replicas arrive on {osd_list(arriving)} and leave {osd_list(departing)}; "
            "nothing says which departing OSD each arrival would be pinned back to."
        ),
    )


def print_pin_summary(
    intro: str,
    totals: "PinTotals",
    skipped: "list[Skipped]",
    *,
    share: str = "",
    unjudged: bool = False,
) -> None:
    """Sum up a cancel command's pins on stderr, and list what cannot be pinned,
    grouped by reason (skipped_by_reason), each with its first PG's example.

    intro names the requested shards ('12 uphill shard(s) in 9 PG(s)'); share
    follows their size (', 3.1% of its capacity'). With unjudged, skipped
    includes shards that could not be judged, not only ones that cannot be
    pinned.
    """
    t = totals
    stderr_para(
        f"{intro} can be pinned back, ~{format_bytes(t.size_bytes)} of data"
        + (f" (+{t.unknown_size} of unknown size)" if t.unknown_size else "")
        + f"{share}; {len(skipped)} cannot be "
        + ("judged or pinned." if unjudged else "pinned.")
        + (
            f" {t.others} more shard(s), moving to other OSDs, are pinned too "
            "(companions" + (f"; blockers: {t.blockers}" if t.blockers else "") + ")."
            if t.others
            else ""
        )
    )
    sys.stdout.flush()
    examples: dict[str, str] = {}  # reason: its first PG's example
    for s in skipped:
        if s.example:
            examples.setdefault(s.reason, f"e.g. {s.pgid}: {s.example}")
    for reason, pgs in skipped_by_reason(skipped).items():
        print(wrap_text(f"{reason}:", indent="  "), file=sys.stderr)
        if reason in examples:
            print(wrap_text(examples[reason], indent="    "), file=sys.stderr)
        # Not wrapped: one line, to copy or grep.
        print("    " + ", ".join(pgs), file=sys.stderr)


def pg_entries(shards: "Iterable[tuple[str, int | str]]") -> list[str]:
    """Merge (pgid, shard) into one entry per PG, in order of first appearance,
    e.g. ['24.d7(1,4)', '7.2']: a replicated PG's shards ('-') are left out.
    """
    by_pg: dict[str, list[str]] = {}
    for pgid, shard in shards:
        listed = by_pg.setdefault(pgid, [])
        if shard != "-":
            listed.append(str(shard))
    return [f"{pgid}({','.join(s)})" if s else pgid for pgid, s in by_pg.items()]


def skipped_by_reason(skipped: "Iterable[Skipped]") -> dict[str, list[str]]:
    """Group skipped shards by reason, in order of first appearance.

    Returns {reason: PG entries} (pg_entries).
    """
    groups: dict[str, list[tuple[str, int | str]]] = {}
    for s in skipped:
        groups.setdefault(s.reason, []).append((s.pgid, s.shard))
    return {reason: pg_entries(shards) for reason, shards in groups.items()}


def print_pin_footer(
    chained: dict[str, list[tuple[int, int]]], extra_notes: Iterable[str] = ()
) -> None:
    """Print a cancel command's closing notes: chained pins, extra_notes, the
    cost, the balancer advice.
    """
    if chained:
        warn_chains(chained)
    for note in extra_notes:
        stderr_para(note)
    stderr_para(CANCEL_NOTE)
    print_balancer_warning()


# ---------------------------------------------------------------------------
# Moves: balance, divert-toofull, drain
# ---------------------------------------------------------------------------


def unplaceable_note(guards: str | None = None) -> str:
    """Say what to do about shards no target was found for.

    guards, if given, says what a target also had to end up below.
    """
    held_back = (
        "targets ran out of room (--max-target-util)"
        if guards is None
        else f"no target at or below --max-target-util would end up below {guards}"
    )
    return (
        f"NOTE: {held_back}, or the greedy placement missed some. Apply these, let "
        "them finish, then re-run."
    )


# The NOTE of a move that sends a pinned shard back to the OSD CRUSH maps it
# to: pgremapper drops the existing pair instead of adding one.
UNPIN_NOTE = "back to its CRUSH OSD, dropping its upmap pair"


# Appended to targets_clause when a target must end up below its source.
RELIEVE_CLAUSE = ", ending up below the OSD they relieve"


def targets_clause(max_target_util: float, backfillfull_pct: float) -> str:
    """Return the limits every move target is held to, as a clause."""
    return (
        f"projected at or below --max-target-util {max_target_util:g}% "
        f"(backfillfull_ratio {backfillfull_pct:g}%)"
    )


def chained_text(count: int) -> str:
    """Count the PGs left alone as their existing upmap pairs chain."""
    return f"{count} whose upmap pairs chain (A->B, B->C), which pgremapper would break"


def print_unplaceable(
    shards: Iterable[tuple[str, "int | str", str]], guards: str | None = None
) -> None:
    """Name on stderr the first few (named_list) of the (pgid, shard, where) no
    target was found for, and say what to do. Not counted: both callers'
    summaries count them.

    where says where the shard is moving, e.g. '(headed for osd.31)'; guards,
    as in unplaceable_note. Prints nothing if shards is empty.
    """
    items = [f"{pgid} shard {shard} {where}" for pgid, shard, where in shards]
    if items:
        stderr_para(f"Shards with no legal target: {named_list(items)}.")
        stderr_para(unplaceable_note(guards))


# ---------------------------------------------------------------------------
# Shedding: drain, balance
# ---------------------------------------------------------------------------


def level_text(level: float) -> str:
    """Format a level: '55%', '72.25%', '52.35%' (at most two decimals)."""
    return f"{level:.2f}".rstrip("0").rstrip(".") + "%"


def left_alone_clause(unsettled: int, chained: int) -> str:
    """Return a sentence counting the PGs left alone, or '' if none were."""
    if not unsettled and not chained:
        return ""
    return (
        f" PGs left alone: {unsettled} not active, or degraded, undersized, "
        f"recovering or peering (re-run once they settle); {chained_text(chained)}."
    )


def blockers_clause(nearfull_pct: float) -> str:
    """Return a sentence saying which shards count as blockers."""
    return (
        "Blockers: other shards of a PG heading for an OSD projected at or over "
        "backfillfull_ratio or, if the PG is backfill_toofull now, onto an OSD "
        f"at or above nearfull_ratio {nearfull_pct:g}%."
    )


def print_shed_outcome(
    off: str,
    *,
    moved: int,
    moved_bytes: int,
    unplaceable: int,
    kept: int | None,
    diverted: int,
    pinned: int,
    stuck: list[str],
    unexplained: list[str],
) -> None:
    """Sum up on stderr the moves off the sources (off names them).

    kept: shards left on a source below the level; None without a level.
    stuck and unexplained: PGs that will stay backfill_toofull.
    """

    def pg_list(pgids: list[str]) -> str:
        return f"{len(pgids)} ({named_list(pgids)})" if pgids else "0"

    left = (
        "" if kept is None else f", {kept} left in place (their OSD is below the level)"
    )
    stderr_para(
        f"Proposed {moved} move(s) off {off}, {format_bytes(moved_bytes)}, "
        f"{unplaceable} unplaceable{left}; {diverted} blocking shard(s) diverted, "
        f"{pinned} pinned back. PGs that will stay backfill_toofull: "
        f"{pg_list(stuck)}; backfill_toofull now, blocker unidentified: "
        f"{pg_list(unexplained)}"
        + (". Their NOTE (JSON: 'note') says why." if stuck or unexplained else ".")
    )


def print_still_above(which: str, level: float, above: list[tuple[int, float]]) -> None:
    """Name on stderr the OSDs (which, e.g. 'source(s)') projected to stay at or
    above level, fullest first; above is (OSD, utilization). Prints nothing if
    it is empty.
    """
    if above:
        fullest = sorted(above, key=lambda ou: (-ou[1], ou[0]))
        named = named_list([f"osd.{o} ({u:.1f}%)" for o, u in fullest])
        stderr_para(
            f"{len(above)} {which} projected to stay at or above the "
            f"{level_text(level)} level: {named}."
        )


def print_level_unplaceable(count: int, guards: str) -> None:
    """Say on stderr what to do about count shards no target was found for,
    with a level; guards says what a target had to end up below.
    """
    if count:
        stderr_para(
            f"NOTE: {count} shard(s) found no target at or below --max-target-util "
            f"that would end up below {guards}. Apply these, let them finish, "
            "then re-run; if little moves, the level is out of reach."
        )


def print_stalled(pgids: list[str]) -> None:
    """Name on stderr the PGs a run leaves in backfill_toofull as they were.

    Each has a shard backfilling onto a source that Ceph refuses, and no
    proposed move to hold up. Prints nothing if pgids is empty.
    """
    if pgids:
        stderr_para(
            f"NOTE: {len(pgids)} PG(s) with no proposed move have a shard "
            "backfilling onto a source too full to take it (backfill_toofull), "
            f"and are left as they are: {named_list(pgids)}. See divert-toofull "
            "or cancel-backfill."
        )
